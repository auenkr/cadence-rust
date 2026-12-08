// Capture histories executed by the pinned Go system workflow implementations.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	apiv1 "github.com/uber/cadence-idl/go/proto/api/v1"
	"github.com/uber/cadence/common/types"
	"github.com/uber/cadence/service/worker/archiver"
	"github.com/uber/cadence/service/worker/batcher"
	"github.com/uber/cadence/service/worker/parentclosepolicy"
	"github.com/uber/cadence/service/worker/scanner"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/activity"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
)

func captureSystemWorkflows(ctx context.Context, rpc workflowserviceclient.Interface, historyRPC apiv1.WorkflowAPIYARPCClient) error {
	const captureList = "go-worker-system-replay"
	const scannerName = "cadence-sys-tl-scanner-workflow"
	const parentName = "cadence-sys-parent-close-policy-workflow"
	w := worker.New(rpc, domain, captureList, worker.Options{DisableStickyExecution: true})
	w.RegisterWorkflowWithOptions(scanner.TaskListScannerWorkflow, workflow.RegisterOptions{Name: scannerName})
	w.RegisterWorkflowWithOptions(batcher.BatchWorkflowV2, workflow.RegisterOptions{Name: batcher.BatchWFV2TypeName})
	w.RegisterWorkflowWithOptions(parentclosepolicy.ProcessorWorkflow, workflow.RegisterOptions{Name: parentName})
	// These controlled handlers keep external state out of replay. The actual
	// Go workflows still make every decision and persist it via Go Frontend.
	w.RegisterActivityWithOptions(func() error { return nil },
		activity.RegisterOptions{Name: "cadence-sys-tl-scanner-scvg-activity"})
	w.RegisterActivityWithOptions(func(batcher.BatchParams) (batcher.HeartBeatDetails, error) {
		return batcher.HeartBeatDetails{}, nil
	}, activity.RegisterOptions{Name: "cadence-sys-batch-activity-v2"})
	w.RegisterActivityWithOptions(func(parentclosepolicy.Request) error { return nil },
		activity.RegisterOptions{Name: "cadence-sys-parent-close-policy-activity"})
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

	// Use the Go server's own Worker for the archiver so SideEffect and
	// archival activity events come from its production registration.
	archive := options("archiver", "cadence-archival-tl")
	now := time.Now().UnixNano()
	archiveRun, err := c.SignalWithStartWorkflow(ctx, archive.ID, "cadence-archival-signal", archiver.ArchiveRequest{
		DomainID: "4b0356ce-1fa4-41d6-a0a3-9aaede3e2c81", DomainName: domain,
		WorkflowID: "replay-archive-source", RunID: "0768c3a6-bc2c-4484-8f60-c388e6748d45",
		WorkflowTypeName: "ReplaySource", StartTimestamp: now - int64(time.Second), CloseTimestamp: now,
		VisibilityURI: "file://" + filepath.Join(os.Getenv("REBALANCE_CAPTURE_OUT"), "visibility-archive"),
		Targets:       []archiver.ArchivalTarget{archiver.ArchiveTargetVisibility},
	}, archive, "archivalWorkflow", []archiver.ArchiveRequest(nil))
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
			return save("archiver", execution, h)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for the Go archiver to continue as new: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
