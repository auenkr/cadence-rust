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
	"go.uber.org/cadence/client"
)

const (
	sourceCluster = "rebalance-source"
	targetCluster = "cluster0"
	handoffWait   = 30
)

func liveRebalance(
	ctx context.Context, phase string, rpc workflowserviceclient.Interface,
	historyRPC apiv1.WorkflowAPIYARPCClient, domainRPC apiv1.DomainAPIYARPCClient,
) error {
	out := os.Getenv("REBALANCE_CAPTURE_OUT")
	wf := client.NewClient(rpc, domain, nil)
	names := []string{"live-rebalance-a", "live-rebalance-b"}
	source := sourceCluster
	if configured := os.Getenv("REBALANCE_LIVE_SOURCE_CLUSTER"); configured != "" {
		source = configured
	}
	if phase == "register" || (phase == "checkpoint" && source == sourceCluster) {
		if err := registerRebalanceDomains(ctx, domainRPC, names, source); err != nil {
			return err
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
		return awaitRebalanceTimer(ctx, rpc, historyRPC, out, execution, names, source)
	case "resume":
		return verifyRebalanceResume(ctx, rpc, historyRPC, wf, out, names, source != sourceCluster)
	default:
		return fmt.Errorf("unknown live phase %q", phase)
	}
}

func registerRebalanceDomains(ctx context.Context, rpc apiv1.DomainAPIYARPCClient, names []string, source string) error {
	for _, name := range names {
		_, err := rpc.RegisterDomain(ctx, &apiv1.RegisterDomainRequest{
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
	return nil
}

func awaitRebalanceTimer(
	ctx context.Context, rpc workflowserviceclient.Interface, historyRPC apiv1.WorkflowAPIYARPCClient,
	out string, execution *apiv1.WorkflowExecution, names []string, source string,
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
			if i != len(history.Events)-1 || len(batches) != 1 || len(batches[0]) != 1 ||
				timer.GetStartToFireTimeout().GetSeconds() != handoffWait || !isWorker(owner, false) {
				return fmt.Errorf("expected first Go batch timer as the history tail, timer=%d owner=%q batches=%v", event.EventId, owner, batches)
			}
			for _, name := range names {
				want := source
				if name == batches[0][0] {
					want = targetCluster
				}
				if err := verifyDomainCluster(ctx, rpc, name, want); err != nil {
					return err
				}
			}
			log.Printf("handoff timer event=%d timer=%q decision=%d owner=%s batch=%v",
				event.EventId, timer.TimerId, timer.DecisionTaskCompletedEventId, owner, batches[0])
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

func verifyRebalanceResume(
	ctx context.Context, rpc workflowserviceclient.Interface, historyRPC apiv1.WorkflowAPIYARPCClient,
	wf client.Client, out string, names []string, twoCluster bool,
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
		if activity.GetActivityType().GetName() == applyActivity {
			if activity.GetDecisionTaskCompletedEventId() != nextID {
				return fmt.Errorf("next apply event %d was not scheduled by replacement decision %d", event.EventId, nextID)
			}
			nextBatchID = event.EventId
			break
		}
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
	if len(batches) != 3 || len(batches[0]) != 1 || len(batches[1]) != 1 || len(batches[2]) != 0 ||
		!slices.Equal(sdkResult.SuccessDomains, []string{batches[0][0], batches[1][0]}) ||
		!slices.Equal(sdkResult.SuccessDomains, persisted.SuccessDomains) ||
		len(sdkResult.FailedDomains) != 0 || len(persisted.FailedDomains) != 0 {
		return fmt.Errorf("unexpected batches or completion: batches=%v sdk=%+v history=%+v", batches, sdkResult, persisted)
	}
	slices.Sort(sdkResult.SuccessDomains)
	if !slices.Equal(sdkResult.SuccessDomains, names) {
		return fmt.Errorf("unexpected successful domains: %v", sdkResult.SuccessDomains)
	}
	for _, name := range names {
		if err := verifyDomainCluster(inspect, rpc, name, targetCluster); err != nil {
			return err
		}
	}
	log.Printf("workflow=%s run=%s timer_fired=%d next_decision=%d next_apply=%d decision_owner=%s apply_owner=%s final_owner=%s",
		execution.WorkflowId, execution.RunId, firedID, nextID, nextBatchID, nextOwner, applyOwner, finalOwner)
	if twoCluster {
		if err := os.WriteFile(filepath.Join(out, "post-handoff-domain.txt"), []byte(batches[1][0]+"\n"), 0644); err != nil {
			return err
		}
	}
	sdkResult.FailedDomains = []string{}
	outcome, err := json.MarshalIndent(sdkResult, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(out, "outcome.json"), outcome, 0644)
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

func rebalanceBatches(events []*apiv1.HistoryEvent) ([][]string, error) {
	var batches [][]string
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
		batches = append(batches, params.Domains)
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
