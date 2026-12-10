package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
)

const parentCloseProcessor = "cadence-sys-parent-close-policy-workflow"
const parentCloseReleaseSignal = "history-shards-transferred"

func ParentClosePolicyAfterTransfer(ctx workflow.Context) error {
	if err := ParentClosePolicyParent(ctx); err != nil {
		return err
	}
	workflow.GetSignalChannel(ctx, parentCloseReleaseSignal).Receive(ctx, nil)
	return nil
}

func parentCloseMain(rpc workflowserviceclient.Interface, domain, parent, marks string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	taskList := "parent-close-gate"
	w := worker.New(rpc, domain, taskList, worker.Options{DisableStickyExecution: true})
	w.RegisterWorkflow(ParentClosePolicyParent)
	w.RegisterWorkflow(ParentClosePolicyAfterTransfer)
	w.RegisterWorkflow(SignalQueryWorkflow)
	if err := w.Start(); err != nil {
		return fmt.Errorf("start SDK worker: %w", err)
	}
	defer w.Stop()
	c := client.NewClient(rpc, domain, &client.Options{})
	parentWorkflow := ParentClosePolicyParent
	parentTimeout := 2 * time.Minute
	if marks != "" {
		parentWorkflow = ParentClosePolicyAfterTransfer
		parentTimeout = 4 * time.Minute
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                              parent,
		TaskList:                        taskList,
		ExecutionStartToCloseTimeout:    parentTimeout,
		DecisionTaskStartToCloseTimeout: 10 * time.Second,
	}, parentWorkflow)
	if err != nil {
		return fmt.Errorf("start parent: %w", err)
	}
	terminate, cancelChild, abandonChild := parent+"-terminate", parent+"-cancel", parent+"-abandon"
	children := []string{terminate, cancelChild, abandonChild}
	childRuns := make(map[string]string, len(children))
	if marks != "" {
		if err := scenPoll(ctx, time.Minute, func() error {
			events, err := scenHistory(ctx, rpc, domain, parent, run.GetRunID())
			if err != nil {
				return err
			}
			for _, event := range events {
				if started := event.ChildWorkflowExecutionStartedEventAttributes; started != nil {
					execution := started.WorkflowExecution
					childRuns[execution.GetWorkflowId()] = execution.GetRunId()
				}
			}
			for _, wid := range children {
				if childRuns[wid] == "" {
					return fmt.Errorf("child %s has not started", wid)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		for _, wid := range children {
			fmt.Printf("child started workflow=%s run=%s\n", wid, childRuns[wid])
		}
		if err := os.WriteFile(filepath.Join(marks, "history-transfer-request"), nil, 0o644); err != nil {
			return err
		}
		if err := waitFile(filepath.Join(marks, "history-transfer-done"), 2*time.Minute); err != nil {
			return err
		}
		if err := c.SignalWorkflow(ctx, parent, run.GetRunID(), parentCloseReleaseSignal, nil); err != nil {
			return fmt.Errorf("release parent after History transfer: %w", err)
		}
	}
	if err := run.Get(ctx, nil); err != nil {
		return fmt.Errorf("parent did not complete successfully: %w", err)
	}
	fmt.Printf("parent completed workflow=%s run=%s\n", parent, run.GetRunID())

	if err := scenPoll(ctx, 2*time.Minute, func() error {
		events, err := scenHistory(ctx, rpc, "cadence-system", "parent-close-policy-workflow-0", "")
		if err != nil {
			return err
		}
		signaled := false
		var scheduled int64
		for _, event := range events {
			if signal := event.WorkflowExecutionSignaledEventAttributes; signal != nil &&
				signal.GetSignalName() == "ParentClosePolicyProcessorChannelName" &&
				bytes.Contains(signal.Input, []byte(terminate)) && bytes.Contains(signal.Input, []byte(cancelChild)) {
				signaled = true
			}
			if activity := event.ActivityTaskScheduledEventAttributes; signaled && activity != nil &&
				activity.ActivityType.GetName() == "cadence-sys-parent-close-policy-activity" {
				scheduled = event.GetEventId()
			}
			if completed := event.ActivityTaskCompletedEventAttributes; completed != nil &&
				scheduled != 0 && completed.GetScheduledEventId() == scheduled {
				fmt.Printf("system workflow processed child batch activityEvent=%d completionEvent=%d\n", scheduled, event.GetEventId())
				return nil
			}
		}
		return fmt.Errorf("processor has no completed activity for the child batch (signal=%t scheduled=%d)", signaled, scheduled)
	}); err != nil {
		return fmt.Errorf("async processor history: %w", err)
	}

	for _, wid := range []string{terminate, cancelChild} {
		events, err := scenHistory(ctx, rpc, domain, wid, childRuns[wid])
		if err != nil {
			return fmt.Errorf("read child %s: %w", wid, err)
		}
		var identity string
		var eventID int64
		for _, event := range events {
			if attrs := event.WorkflowExecutionTerminatedEventAttributes; wid == terminate && attrs != nil {
				identity, eventID = attrs.GetIdentity(), event.GetEventId()
			}
			if attrs := event.WorkflowExecutionCancelRequestedEventAttributes; wid == cancelChild && attrs != nil {
				identity, eventID = attrs.GetIdentity(), event.GetEventId()
			}
		}
		if identity != parentCloseProcessor {
			return fmt.Errorf("child %s policy event identity = %q, want %q", wid, identity, parentCloseProcessor)
		}
		fmt.Printf("child policy applied workflow=%s event=%d identity=%s\n", wid, eventID, identity)
	}
	abandon, err := scenDescribe(ctx, rpc, domain, abandonChild, childRuns[abandonChild])
	if err != nil {
		return fmt.Errorf("describe abandoned child: %w", err)
	}
	if abandon.WorkflowExecutionInfo == nil || abandon.WorkflowExecutionInfo.CloseStatus != nil {
		return fmt.Errorf("abandoned child should still be running")
	}
	return nil
}
