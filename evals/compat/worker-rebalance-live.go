package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	gogotypes "github.com/gogo/protobuf/types"
	apiv1 "github.com/uber/cadence-idl/go/proto/api/v1"
	"github.com/uber/cadence/common/constants"
	"github.com/uber/cadence/service/worker/failovermanager"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
)

const (
	sourceCluster = "rebalance-source"
	targetCluster = "cluster0"
	handoffWait   = 30
	failedDomain  = "live-rebalance-a"
	nextDomain    = "live-rebalance-b"
)

func runFailedBatchWorker(ctx context.Context, rpc workflowserviceclient.Interface) error {
	list := failovermanager.TaskListName
	decisions := rebalanceDecisionWorker(rpc, list)
	activities := worker.New(rpc, domain, list, worker.Options{DisableWorkflowWorker: true})
	activities.RegisterActivityWithOptions(
		func(context.Context) ([]*failovermanager.DomainRebalanceData, error) {
			return []*failovermanager.DomainRebalanceData{
				{DomainName: failedDomain, PreferredCluster: targetCluster},
				{DomainName: nextDomain, PreferredCluster: targetCluster},
			}, nil
		}, activity.RegisterOptions{Name: collectActivity},
	)
	activities.RegisterActivityWithOptions(
		func(_ context.Context, params *failovermanager.FailoverActivityParams) (*failovermanager.FailoverActivityResult, error) {
			if params.TargetCluster != targetCluster || !slices.Equal(params.Domains, []string{failedDomain}) {
				return nil, fmt.Errorf("stub received unexpected batch: %+v", params)
			}
			return nil, errCaptureFailover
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
	<-ctx.Done()
	return ctx.Err()
}

func liveRebalance(
	ctx context.Context, phase string, rpc workflowserviceclient.Interface,
	historyRPC apiv1.WorkflowAPIYARPCClient, domainRPC apiv1.DomainAPIYARPCClient,
) error {
	out := os.Getenv("REBALANCE_CAPTURE_OUT")
	wf := client.NewClient(rpc, domain, nil)
	names := []string{failedDomain, nextDomain}
	failedBatch := os.Getenv("REBALANCE_FAILED_BATCH") == "1"
	source := os.Getenv("REBALANCE_LIVE_SOURCE_CLUSTER")
	if source == "" {
		source = sourceCluster
	}
	if phase == "register" || (phase == "checkpoint" && source == sourceCluster) {
		for _, name := range names {
			_, err := domainRPC.RegisterDomain(ctx, &apiv1.RegisterDomainRequest{
				Name: name, IsGlobalDomain: true, ActiveClusterName: source,
				WorkflowExecutionRetentionPeriod: gogotypes.DurationProto(24 * time.Hour),
				Clusters: []*apiv1.ClusterReplicationConfiguration{
					{ClusterName: source}, {ClusterName: targetCluster},
				},
				Data: map[string]string{
					constants.DomainDataKeyForManagedFailover:  "true",
					constants.DomainDataKeyForPreferredCluster: targetCluster,
				},
			})
			if err != nil {
				return fmt.Errorf("register %s: %w", name, err)
			}
		}
	}
	switch phase {
	case "register":
		return nil
	case "checkpoint":
		run, err := wf.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                              "live-legacy-rebalance",
			TaskList:                        failovermanager.TaskListName,
			ExecutionStartToCloseTimeout:    3 * time.Minute,
			DecisionTaskStartToCloseTimeout: 10 * time.Second,
		}, failovermanager.RebalanceWorkflowTypeName, &failovermanager.RebalanceParams{
			BatchFailoverSize: 1, BatchFailoverWaitTimeInSeconds: handoffWait,
		})
		if err != nil {
			return err
		}
		execution := &apiv1.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		log.Printf("workflow=%s run=%s", execution.WorkflowId, execution.RunId)
		return awaitRebalanceTimer(ctx, rpc, historyRPC, out, execution, names, source, failedBatch)
	case "resume":
		return verifyRebalanceResume(ctx, rpc, historyRPC, wf, out, names, source, failedBatch)
	default:
		return fmt.Errorf("unknown live phase %q", phase)
	}
}

func awaitRebalanceTimer(
	ctx context.Context, rpc workflowserviceclient.Interface, historyRPC apiv1.WorkflowAPIYARPCClient,
	out string, execution *apiv1.WorkflowExecution, names []string, source string, failedBatch bool,
) error {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	var history *apiv1.History
	defer func() {
		if history != nil {
			if err := writeCapture(out, history, execution); err != nil {
				log.Printf("save checkpoint diagnostic: %v", err)
			}
		}
	}()
	for {
		current, err := readHistory(ctx, historyRPC, execution)
		if err != nil {
			return err
		}
		history = current
		for i, event := range history.Events {
			timer := event.GetTimerStartedEventAttributes()
			if timer == nil {
				continue
			}
			batches, err := rebalanceBatches(history.Events[:i])
			if err != nil {
				return err
			}
			owner := decisionOwner(history, timer.DecisionTaskCompletedEventId)
			if i != len(history.Events)-1 || len(batches) != 1 || len(batches[0].params.Domains) != 1 ||
				timer.GetStartToFireTimeout().GetSeconds() != handoffWait || !isWorker(owner, false) {
				return fmt.Errorf("expected first Go batch timer as the history tail, timer=%d owner=%q batches=%v", event.EventId, owner, batches)
			}
			first := batches[0]
			if failedBatch {
				if first.params.Domains[0] != failedDomain {
					return fmt.Errorf("expected failed domain %q in the first apply: %+v", failedDomain, first.params)
				}
				if err := verifyFailedBatch(history, first.eventID, timer.DecisionTaskCompletedEventId); err != nil {
					return err
				}
			}
			for _, name := range names {
				want := source
				if !failedBatch && name == first.params.Domains[0] {
					want = targetCluster
				}
				if err := verifyDomainCluster(ctx, rpc, name, want); err != nil {
					return err
				}
			}
			log.Printf("handoff timer event=%d timer=%q decision=%d owner=%s batch=%v",
				event.EventId, timer.TimerId, timer.DecisionTaskCompletedEventId, owner, first.params.Domains)
			history = nil // The deferred write preserves diagnostics on failure.
			return writeCapture(out, current, execution)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for first persisted Go batch timer: %w", ctx.Err())
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func verifyFailedBatch(history *apiv1.History, applyID, timerDecisionID int64) error {
	for _, event := range history.Events {
		failure := event.GetActivityTaskFailedEventAttributes()
		if failure.GetScheduledEventId() != applyID {
			continue
		}
		if event.EventId >= timerDecisionID || !isWorker(failure.GetIdentity(), false) ||
			failure.GetFailure().GetReason() != "cadenceInternal:Generic" ||
			string(failure.GetFailure().GetDetails()) != errCaptureFailover.Error() {
			return fmt.Errorf("unexpected failure for first apply %d at event %d: %v", applyID, event.EventId, failure)
		}
		log.Printf("persisted failed apply=%d failure=%d owner=%s reason=%q details=%q",
			applyID, event.EventId, failure.GetIdentity(), failure.GetFailure().GetReason(), failure.GetFailure().GetDetails())
		return nil
	}
	return fmt.Errorf("no persisted failure for first apply %d", applyID)
}

func verifyRebalanceResume(
	ctx context.Context, rpc workflowserviceclient.Interface, historyRPC apiv1.WorkflowAPIYARPCClient,
	wf client.Client, out string, names []string, source string, failedBatch bool,
) error {
	execution := &apiv1.WorkflowExecution{}
	before := &apiv1.History{}
	for name, message := range map[string]proto.Message{"go-execution.pb": execution, "go-history.pb": before} {
		wire, err := os.ReadFile(filepath.Join(out, name))
		if err != nil {
			return err
		}
		if err := proto.Unmarshal(wire, message); err != nil {
			return err
		}
	}

	var sdkResult failovermanager.RebalanceResult
	resultErr := wf.GetWorkflow(ctx, execution.WorkflowId, execution.RunId).Get(ctx, &sdkResult)
	inspect, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	after, err := readHistory(inspect, historyRPC, execution)
	if err != nil {
		return fmt.Errorf("read final history (SDK result error: %v): %w", resultErr, err)
	}
	wire, err := after.Marshal()
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "resumed-history.pb"), wire, 0644); err != nil {
		return err
	}
	if resultErr != nil {
		return resultErr
	}
	if len(after.Events) <= len(before.Events) || !proto.Equal(before, &apiv1.History{Events: after.Events[:len(before.Events)]}) {
		return fmt.Errorf("final history does not extend the exact Go checkpoint")
	}

	timer := before.Events[len(before.Events)-1]
	suffix := after.Events[len(before.Events):]
	var firedID, nextID int64
	var nextOwner string
	for _, event := range suffix {
		if event.GetTimerFiredEventAttributes().GetStartedEventId() == timer.EventId {
			firedID = event.EventId
		}
		if nextID == 0 && event.GetDecisionTaskCompletedEventAttributes() != nil {
			nextID = event.EventId
			nextOwner = event.GetDecisionTaskCompletedEventAttributes().GetIdentity()
		}
	}
	rust := os.Getenv("REBALANCE_LIVE_ARM") == "rust"
	if firedID == 0 || nextID <= firedID || !isWorker(nextOwner, rust) {
		return fmt.Errorf("expected replacement to complete the next decision after timer %d, fired=%d decision=%d owner=%q", timer.EventId, firedID, nextID, nextOwner)
	}

	batches, err := rebalanceBatches(after.Events)
	if err != nil {
		return err
	}
	var nextBatchID int64
	for _, event := range suffix {
		activity := event.GetActivityTaskScheduledEventAttributes()
		if activity == nil || (source != sourceCluster && activity.GetActivityType().GetName() != applyActivity) {
			continue
		}
		if activity.GetActivityType().GetName() != applyActivity || activity.GetDecisionTaskCompletedEventId() != nextID {
			return fmt.Errorf("expected replacement decision %d to schedule the next apply, got activity event %d: %v", nextID, event.EventId, activity)
		}
		nextBatchID = event.EventId
		break
	}
	final := after.Events[len(after.Events)-1].GetWorkflowExecutionCompletedEventAttributes()
	finalOwner := decisionOwner(after, final.GetDecisionTaskCompletedEventId())
	if nextBatchID == 0 || final == nil || !isWorker(finalOwner, rust) {
		return fmt.Errorf("missing replacement apply or completion, apply=%d final owner=%q", nextBatchID, finalOwner)
	}
	var applyOwner string
	for _, event := range suffix {
		activity := event.GetActivityTaskCompletedEventAttributes()
		if activity.GetScheduledEventId() == nextBatchID {
			applyOwner = activity.GetIdentity()
			break
		}
	}
	if !isWorker(applyOwner, rust) {
		return fmt.Errorf("apply event %d was completed by %q", nextBatchID, applyOwner)
	}
	var persisted failovermanager.RebalanceResult
	if err := json.Unmarshal(final.GetResult().GetData(), &persisted); err != nil {
		return err
	}
	if len(batches) != 3 || len(batches[0].params.Domains) != 1 || len(batches[1].params.Domains) != 1 ||
		len(batches[2].params.Domains) != 0 || batches[1].eventID != nextBatchID {
		return fmt.Errorf("unexpected apply sequence: %v", batches)
	}
	wantSuccess := []string{batches[0].params.Domains[0], batches[1].params.Domains[0]}
	wantFailed := []string{}
	if failedBatch {
		next := batches[1].params
		if !slices.Equal(next.Domains, []string{nextDomain}) {
			return fmt.Errorf("unexpected replacement batch: %+v", next)
		}
		if err := writeRebalanceJSON(out, "next-apply.json", next); err != nil {
			return err
		}
		wantSuccess = []string{nextDomain}
		wantFailed = []string{failedDomain}
	}
	if !slices.Equal(sdkResult.SuccessDomains, wantSuccess) ||
		!slices.Equal(sdkResult.FailedDomains, wantFailed) ||
		!slices.Equal(sdkResult.SuccessDomains, persisted.SuccessDomains) ||
		!slices.Equal(sdkResult.FailedDomains, persisted.FailedDomains) {
		return fmt.Errorf("unexpected batches or completion: batches=%v sdk=%+v history=%+v", batches, sdkResult, persisted)
	}
	slices.Sort(sdkResult.SuccessDomains)
	if !failedBatch && !slices.Equal(sdkResult.SuccessDomains, names) {
		return fmt.Errorf("unexpected successful domains: %v", sdkResult.SuccessDomains)
	}
	for _, name := range names {
		want := targetCluster
		if slices.Contains(wantFailed, name) {
			want = source
		}
		if err := verifyDomainCluster(inspect, rpc, name, want); err != nil {
			return err
		}
	}
	log.Printf("workflow=%s run=%s timer_fired=%d next_decision=%d next_apply=%d decision_owner=%s apply_owner=%s final_owner=%s",
		execution.WorkflowId, execution.RunId, firedID, nextID, nextBatchID, nextOwner, applyOwner, finalOwner)
	if source != sourceCluster {
		nextDomain := batches[1].params.Domains[0]
		if err := os.WriteFile(filepath.Join(out, "post-handoff-domain.txt"), []byte(nextDomain+"\n"), 0644); err != nil {
			return err
		}
	}
	sdkResult.FailedDomains = wantFailed
	return writeRebalanceJSON(out, "outcome.json", sdkResult)
}

func writeRebalanceJSON(out, name string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, name), data, 0644)
}

func isWorker(identity string, rust bool) bool {
	prefix := os.Getenv("REBALANCE_WORKER_PID") + "@"
	if rust {
		return identity == prefix+"cadence-worker"
	}
	return strings.HasPrefix(identity, prefix) && strings.Contains(identity, "@"+failovermanager.TaskListName+"@")
}

func decisionOwner(history *apiv1.History, id int64) string {
	for _, event := range history.Events {
		if event.EventId == id {
			return event.GetDecisionTaskCompletedEventAttributes().GetIdentity()
		}
	}
	return ""
}

type rebalanceBatch struct {
	eventID int64
	params  failovermanager.FailoverActivityParams
}

func rebalanceBatches(events []*apiv1.HistoryEvent) ([]rebalanceBatch, error) {
	var batches []rebalanceBatch
	for _, event := range events {
		scheduled := event.GetActivityTaskScheduledEventAttributes()
		if scheduled.GetActivityType().GetName() != applyActivity {
			continue
		}
		var params failovermanager.FailoverActivityParams
		if err := json.Unmarshal(scheduled.GetInput().GetData(), &params); err != nil {
			return nil, err
		}
		if params.TargetCluster != targetCluster {
			return nil, fmt.Errorf("unexpected target %q at event %d", params.TargetCluster, event.EventId)
		}
		batches = append(batches, rebalanceBatch{eventID: event.EventId, params: params})
	}
	return batches, nil
}

func verifyDomainCluster(ctx context.Context, rpc workflowserviceclient.Interface, name, want string) error {
	description, err := rpc.DescribeDomain(ctx, &shared.DescribeDomainRequest{Name: &name})
	if err != nil {
		return err
	}
	if got := description.GetReplicationConfiguration().GetActiveClusterName(); got != want {
		return fmt.Errorf("domain %s active cluster=%q, want %q", name, got, want)
	}
	return nil
}
