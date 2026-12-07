package main

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
)

const parentCloseProcessor = "cadence-sys-parent-close-policy-workflow"

func parentCloseMain(rpc workflowserviceclient.Interface, domain, parent string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	taskList := "parent-close-gate"
	w := worker.New(rpc, domain, taskList, worker.Options{DisableStickyExecution: true})
	w.RegisterWorkflow(ParentClosePolicyParent)
	w.RegisterWorkflow(SignalQueryWorkflow)
	if err := w.Start(); err != nil {
		return fmt.Errorf("start SDK worker: %w", err)
	}
	defer w.Stop()
	c := client.NewClient(rpc, domain, &client.Options{})
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                              parent,
		TaskList:                        taskList,
		ExecutionStartToCloseTimeout:    2 * time.Minute,
		DecisionTaskStartToCloseTimeout: 10 * time.Second,
	}, ParentClosePolicyParent)
	if err != nil {
		return fmt.Errorf("start parent: %w", err)
	}
	if err := run.Get(ctx, nil); err != nil {
		return fmt.Errorf("parent did not complete successfully: %w", err)
	}
	fmt.Printf("parent completed workflow=%s run=%s\n", parent, run.GetRunID())

	terminate, cancelChild := parent+"-terminate", parent+"-cancel"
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
		events, err := scenHistory(ctx, rpc, domain, wid, "")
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
	abandon, err := scenDescribe(ctx, rpc, domain, parent+"-abandon", "")
	if err != nil {
		return fmt.Errorf("describe abandoned child: %w", err)
	}
	if abandon.WorkflowExecutionInfo == nil || abandon.WorkflowExecutionInfo.CloseStatus != nil {
		return fmt.Errorf("abandoned child should still be running")
	}
	return nil
}
