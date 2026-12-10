// Capture a persisted history from the pinned Go server and Go SDK worker.
// The original failovermanager workflow runs with controlled activity handlers.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"time"

	adminv1 "github.com/uber/cadence-idl/go/proto/admin/v1"
	apiv1 "github.com/uber/cadence-idl/go/proto/api/v1"
	"github.com/uber/cadence/common/constants"
	"github.com/uber/cadence/service/worker/failovermanager"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
	"go.uber.org/yarpc"
	"go.uber.org/yarpc/transport/grpc"
	"go.uber.org/yarpc/transport/tchannel"
)

const (
	domain          = constants.SystemLocalDomainName
	taskList        = "go-rebalance-history-capture"
	collectActivity = "cadence-sys-getRebalanceDomains-activity"
	applyActivity   = "cadence-sys-failover-activity"
)

var errCaptureFailover = errors.New("capture: fail zeta")

func main() {
	if err := capture(); err != nil {
		log.Fatal(err)
	}
}

func capture() error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	const frontend = "cadence-frontend"
	ch, err := tchannel.NewTransport(tchannel.ServiceName("rebalance-capture"))
	if err != nil {
		return err
	}
	dispatcher := yarpc.NewDispatcher(yarpc.Config{
		Name: "rebalance-capture",
		Outbounds: yarpc.Outbounds{
			frontend: {Unary: ch.NewSingleOutbound(os.Getenv("REBALANCE_CAPTURE_TCHANNEL"))},
		},
	})
	if err := dispatcher.Start(); err != nil {
		return err
	}
	defer dispatcher.Stop()
	rpc := workflowserviceclient.New(dispatcher.ClientConfig(frontend))

	historyDispatcher := yarpc.NewDispatcher(yarpc.Config{
		Name: "rebalance-capture-history",
		Outbounds: yarpc.Outbounds{
			frontend: {Unary: grpc.NewTransport().NewSingleOutbound(os.Getenv("REBALANCE_CAPTURE_GRPC"))},
		},
	})
	if err := historyDispatcher.Start(); err != nil {
		return err
	}
	defer historyDispatcher.Stop()
	cfg := historyDispatcher.ClientConfig(frontend)
	historyRPC := apiv1.NewWorkflowAPIYARPCClient(cfg)

	for {
		probe, stopProbe := context.WithTimeout(ctx, 3*time.Second)
		name := domain
		_, err := rpc.DescribeDomain(probe, &shared.DescribeDomainRequest{Name: &name})
		stopProbe()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return fmt.Errorf("wait for Go system domain: %w", err)
		}
		time.Sleep(time.Second)
	}

	if os.Getenv("WORKER_SYSTEM_CAPTURE") == "true" {
		return captureSystemWorkflows(ctx, rpc, historyRPC, adminv1.NewAdminAPIYARPCClient(cfg))
	}

	if phase := os.Getenv("REBALANCE_LIVE_PHASE"); phase != "" {
		if phase == "failed-batch-worker" {
			return runFailedBatchWorker(ctx, rpc)
		}
		return liveRebalance(ctx, phase, rpc, historyRPC, apiv1.NewDomainAPIYARPCClient(cfg))
	}

	decisions := rebalanceDecisionWorker(rpc, taskList)
	activities := worker.New(rpc, domain, taskList, worker.Options{DisableWorkflowWorker: true})
	activities.RegisterActivityWithOptions(
		func(context.Context) ([]*failovermanager.DomainRebalanceData, error) {
			return []*failovermanager.DomainRebalanceData{
				{DomainName: "z1", PreferredCluster: "zeta"},
				{DomainName: "a1", PreferredCluster: "alpha"},
				{DomainName: "a2", PreferredCluster: "alpha"},
			}, nil
		}, activity.RegisterOptions{Name: collectActivity},
	)
	activities.RegisterActivityWithOptions(
		func(_ context.Context, params *failovermanager.FailoverActivityParams) (*failovermanager.FailoverActivityResult, error) {
			if params.TargetCluster == "zeta" {
				return nil, errCaptureFailover
			}
			return &failovermanager.FailoverActivityResult{SuccessDomains: params.Domains}, nil
		}, activity.RegisterOptions{Name: applyActivity},
	)
	if err := activities.Start(); err != nil {
		return err
	}
	defer activities.Stop()
	if err := decisions.Start(); err != nil {
		return err
	}
	defer decisions.Stop()

	wfClient := client.NewClient(rpc, domain, nil)
	// Go map iteration may choose alpha first. Select a real run where zeta
	// went first so the capture exercises the order mismatch with Rust.
	for attempt := 1; attempt <= 16; attempt++ {
		options := client.StartWorkflowOptions{
			ID:                              fmt.Sprintf("legacy-rebalance-capture-%02d", attempt),
			TaskList:                        taskList,
			ExecutionStartToCloseTimeout:    time.Minute,
			DecisionTaskStartToCloseTimeout: 10 * time.Second,
		}
		run, err := wfClient.ExecuteWorkflow(ctx, options, failovermanager.RebalanceWorkflowTypeName,
			&failovermanager.RebalanceParams{BatchFailoverSize: 10})
		if err != nil {
			return err
		}
		var result failovermanager.RebalanceResult
		if err := run.Get(ctx, &result); err != nil {
			return err
		}
		if !slices.Equal(result.SuccessDomains, []string{"a1", "a2"}) ||
			!slices.Equal(result.FailedDomains, []string{"z1"}) {
			return fmt.Errorf("unexpected Go workflow result: %+v", result)
		}
		execution := &apiv1.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		history, err := readHistory(ctx, historyRPC, execution)
		if err != nil {
			return err
		}
		for _, event := range history.Events {
			scheduled := event.GetActivityTaskScheduledEventAttributes()
			if scheduled.GetActivityType().GetName() != applyActivity {
				continue
			}
			var params failovermanager.FailoverActivityParams
			if err := json.Unmarshal(scheduled.GetInput().GetData(), &params); err != nil {
				return err
			}
			log.Printf("workflow=%s run=%s first_apply=%s event=%d", run.GetID(), run.GetRunID(), params.TargetCluster, event.GetEventId())
			if params.TargetCluster == "zeta" {
				out := os.Getenv("REBALANCE_CAPTURE_OUT")
				return writeCapture(out, history, execution)
			}
			break
		}
	}
	return errors.New("no zeta-first Go workflow in 16 attempts")
}

func rebalanceDecisionWorker(rpc workflowserviceclient.Interface, list string) worker.Worker {
	// Resolve the production activity alias while a separate poller executes the test handler.
	decisions := worker.New(rpc, domain, list, worker.Options{DisableActivityWorker: true})
	decisions.RegisterWorkflowWithOptions(failovermanager.RebalanceWorkflow, workflow.RegisterOptions{
		Name: failovermanager.RebalanceWorkflowTypeName,
	})
	decisions.RegisterActivityWithOptions(failovermanager.FailoverActivity, activity.RegisterOptions{Name: applyActivity})
	return decisions
}

func readHistory(ctx context.Context, rpc apiv1.WorkflowAPIYARPCClient, execution *apiv1.WorkflowExecution) (*apiv1.History, error) {
	request := &apiv1.GetWorkflowExecutionHistoryRequest{
		Domain:                 domain,
		WorkflowExecution:      execution,
		HistoryEventFilterType: apiv1.EventFilterType_EVENT_FILTER_TYPE_ALL_EVENT,
		SkipArchival:           true,
	}
	history := &apiv1.History{}
	for {
		response, err := rpc.GetWorkflowExecutionHistory(ctx, request)
		if err != nil {
			return nil, err
		}
		if len(response.GetRawHistory()) != 0 {
			return nil, errors.New("Go history RPC returned raw persistence blobs")
		}
		history.Events = append(history.Events, response.GetHistory().GetEvents()...)
		request.NextPageToken = response.GetNextPageToken()
		if len(request.NextPageToken) == 0 {
			return history, nil
		}
	}
}

func writeCapture(out string, history *apiv1.History, execution *apiv1.WorkflowExecution) error {
	wire, err := history.Marshal()
	if err != nil {
		return err
	}
	metadata, err := execution.Marshal()
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "go-execution.pb"), metadata, 0644); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, "go-history.pb"), wire, 0644)
}
