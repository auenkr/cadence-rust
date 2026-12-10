package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
)

func workerAsyncRecovery(rpc workflowserviceclient.Interface, domain, phase string) error {
	const id = "async-worker-restart"
	const taskList = "async-worker-restart"
	const result = "queued-while-worker-was-down"
	ctx, cancel := context.WithTimeout(context.Background(), 140*time.Second)
	defer cancel()
	c := client.NewClient(rpc, domain, nil)
	switch phase {
	case "submit":
		_, err := c.StartWorkflowAsync(ctx, client.StartWorkflowOptions{
			ID: id, TaskList: taskList, ExecutionStartToCloseTimeout: 5 * time.Minute,
			DecisionTaskStartToCloseTimeout: 10 * time.Second,
			WorkflowIDReusePolicy:          client.WorkflowIDReusePolicyRejectDuplicate,
		}, EchoWorkflow, result)
		return err
	case "absent":
		_, err := c.DescribeWorkflowExecution(ctx, id, "")
		var missing *shared.EntityNotExistsError
		if !errors.As(err, &missing) {
			return fmt.Errorf("workflow should be absent while the system Worker is stopped, got %v", err)
		}
		return nil
	case "complete":
		w := worker.New(rpc, domain, taskList, worker.Options{DisableStickyExecution: true})
		w.RegisterWorkflow(EchoWorkflow)
		w.RegisterActivity(EchoActivity)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		for ctx.Err() == nil {
			attempt, stop := context.WithTimeout(ctx, 10*time.Second)
			_, err := c.DescribeWorkflowExecution(attempt, id, "")
			stop()
			if err == nil {
				var actual string
				if err := c.GetWorkflow(ctx, id, "").Get(ctx, &actual); err != nil {
					return err
				}
				if actual != result {
					return fmt.Errorf("workflow result %q, want %q", actual, result)
				}
				fmt.Printf("SDK workflow %s completed with result %q\n", id, actual)
				return nil
			}
			var missing *shared.EntityNotExistsError
			if !errors.As(err, &missing) {
				return fmt.Errorf("describe async workflow: %w", err)
			}
			time.Sleep(time.Second)
		}
		return ctx.Err()
	default:
		return fmt.Errorf("unknown async recovery phase %q", phase)
	}
}
