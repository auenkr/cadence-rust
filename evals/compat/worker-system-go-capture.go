// Capture histories executed by the pinned Go system workflow implementations.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	adminv1 "github.com/uber/cadence-idl/go/proto/admin/v1"
	apiv1 "github.com/uber/cadence-idl/go/proto/api/v1"
	"github.com/uber/cadence/common/types"
	"github.com/uber/cadence/service/worker/archiver"
	"github.com/uber/cadence/service/worker/batcher"
	"github.com/uber/cadence/service/worker/parentclosepolicy"
	_ "github.com/uber/cadence/service/worker/scanner"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
)

func captureSystemWorkflows(ctx context.Context, rpc workflowserviceclient.Interface, historyRPC apiv1.WorkflowAPIYARPCClient, adminRPC adminv1.AdminAPIYARPCClient) error {
	const captureList = "go-worker-system-replay"
	const scannerName = "cadence-sys-tl-scanner-workflow"
	const parentName = "cadence-sys-parent-close-policy-workflow"
	w := worker.New(rpc, domain, captureList, worker.Options{DisableStickyExecution: true})
	// The system packages register their production workflows at init. Override
	// only their activities on this task list to keep external state out of replay.
	w.RegisterActivityWithOptions(func() error { return nil },
		activity.RegisterOptions{Name: "cadence-sys-tl-scanner-scvg-activity", DisableAlreadyRegisteredCheck: true})
	w.RegisterActivityWithOptions(func(batcher.BatchParams) (batcher.HeartBeatDetails, error) {
		return batcher.HeartBeatDetails{}, nil
	}, activity.RegisterOptions{Name: "cadence-sys-batch-activity-v2", DisableAlreadyRegisteredCheck: true})
	w.RegisterActivityWithOptions(func(parentclosepolicy.Request) error { return nil },
		activity.RegisterOptions{Name: "cadence-sys-parent-close-policy-activity", DisableAlreadyRegisteredCheck: true})
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()

	c := client.NewClient(rpc, domain, nil)
	options := func(name, list string) client.StartWorkflowOptions {
		return client.StartWorkflowOptions{
			ID: "go-worker-replay-" + name, TaskList: list,
			ExecutionStartToCloseTimeout: 5 * time.Minute, DecisionTaskStartToCloseTimeout: 10 * time.Second,
		}
	}
	save := func(name string, execution *apiv1.WorkflowExecution, h *apiv1.History) error {
		output := filepath.Join(os.Getenv("REBALANCE_CAPTURE_OUT"), name)
		if err := os.MkdirAll(output, 0755); err != nil {
			return err
		}
		log.Printf("capture %s: workflow=%s run=%s events=%d", name, execution.WorkflowId, execution.RunId, len(h.Events))
		return writeCapture(output, h, execution)
	}
	saveRun := func(name string, run client.WorkflowRun, waitResult interface{}) error {
		if err := run.Get(ctx, waitResult); err != nil {
			return fmt.Errorf("%s completion: %w", name, err)
		}
		execution := &apiv1.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		h, err := readHistory(ctx, historyRPC, execution)
		if err != nil {
			return err
		}
		return save(name, execution, h)
	}

	run, err := c.ExecuteWorkflow(ctx, options("scanner", captureList), scannerName)
	if err != nil {
		return err
	}
	if err := saveRun("scanner", run, nil); err != nil {
		return err
	}
	run, err = c.ExecuteWorkflow(ctx, options("batcher", captureList), batcher.BatchWFV2TypeName, batcher.BatchParams{
		BatchType: batcher.BatchTypeTerminate, Reason: "replay capture",
		DomainName: domain, Query: "WorkflowID = 'replay-target'",
	})
	if err != nil {
		return err
	}
	var batchResult batcher.HeartBeatDetails
	if err := saveRun("batcher", run, &batchResult); err != nil {
		return err
	}

	parent := options("parent-close", captureList)
	parentRun, err := c.SignalWithStartWorkflow(ctx, parent.ID, "ParentClosePolicyProcessorChannelName",
		parentclosepolicy.Request{
			ParentExecution: types.WorkflowExecution{WorkflowID: "parent", RunID: "parent-run"},
			Executions: []parentclosepolicy.RequestDetail{{
				DomainName: domain, WorkflowID: "child", RunID: "child-run", Policy: types.ParentClosePolicyTerminate,
			}},
		}, parent, parentName)
	if err != nil {
		return err
	}
	if err := saveRun("parent-close", c.GetWorkflow(ctx, parentRun.ID, parentRun.RunID), nil); err != nil {
		return err
	}

	// The Go server Worker writes the real visibility and history archives. The
	// history path also records its local deleteHistoryActivity marker.
	archive := func(name string, request archiver.ArchiveRequest) error {
		opts := options(name, "cadence-archival-tl")
		archiveRun, err := c.SignalWithStartWorkflow(ctx, opts.ID, "cadence-archival-signal",
			request, opts, "archivalWorkflow", []archiver.ArchiveRequest(nil))
		if err != nil {
			return err
		}
		execution := &apiv1.WorkflowExecution{WorkflowId: archiveRun.ID, RunId: archiveRun.RunID}
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			h, err := readHistory(ctx, historyRPC, execution)
			if err != nil {
				return err
			}
			if len(h.Events) > 0 && h.Events[len(h.Events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes() != nil {
				return save(name, execution, h)
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("waiting for %s to continue as new: %w", name, ctx.Err())
			case <-ticker.C:
			}
		}
	}
	now := time.Now().UnixNano()
	domainName := domain
	described, err := rpc.DescribeDomain(ctx, &shared.DescribeDomainRequest{Name: &domainName})
	if err != nil {
		return err
	}
	domainID := described.GetDomainInfo().GetUUID()
	if err := archive("archiver", archiver.ArchiveRequest{
		DomainID: domainID, DomainName: domain,
		WorkflowID: "replay-archive-source", RunID: "0768c3a6-bc2c-4484-8f60-c388e6748d45",
		WorkflowTypeName: "ReplaySource", StartTimestamp: now - int64(time.Second), CloseTimestamp: now,
		VisibilityURI: "file://" + filepath.Join(os.Getenv("REBALANCE_CAPTURE_OUT"), "visibility-archive"),
		Targets:       []archiver.ArchivalTarget{archiver.ArchiveTargetVisibility},
	}); err != nil {
		return err
	}

	source, err := c.StartWorkflow(ctx, options("history-source", "no-application-poller"), "ReplayHistorySource")
	if err != nil {
		return err
	}
	if err := c.TerminateWorkflow(ctx, source.ID, source.RunID, "replay history fixture", nil); err != nil {
		return err
	}
	execution := &apiv1.WorkflowExecution{WorkflowId: source.ID, RunId: source.RunID}
	mutableState, err := adminRPC.DescribeWorkflowExecution(ctx, &adminv1.DescribeWorkflowExecutionRequest{
		Domain: domain, WorkflowExecution: execution,
	})
	if err != nil {
		return err
	}
	var state struct {
		ExecutionInfo struct{ BranchToken []byte }
		VersionHistories *struct {
			CurrentVersionHistoryIndex int
			Histories                   []struct{ BranchToken []byte }
		}
	}
	if err := json.Unmarshal([]byte(mutableState.GetMutableStateInDatabase()), &state); err != nil {
		return err
	}
	token := state.ExecutionInfo.BranchToken
	if versions := state.VersionHistories; versions != nil {
		token = versions.Histories[versions.CurrentVersionHistoryIndex].BranchToken
	}
	sourceHistory, err := readHistory(ctx, historyRPC, execution)
	if err != nil {
		return err
	}
	last := sourceHistory.Events[len(sourceHistory.Events)-1]
	return archive("archiver-history", archiver.ArchiveRequest{
		DomainID: domainID, DomainName: domain, WorkflowID: source.ID, RunID: source.RunID,
		ShardID: int(mutableState.GetShardId()), BranchToken: token,
		NextEventID: last.GetEventId() + 1, CloseFailoverVersion: last.GetVersion(),
		URI:     "file://" + filepath.Join(os.Getenv("REBALANCE_CAPTURE_OUT"), "history-archive"),
		Targets: []archiver.ArchivalTarget{archiver.ArchiveTargetHistory},
	})
}
