package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
)

const (
	schedulerGateID       = "worker-timer-restart"
	schedulerGateWorkflow = "cadence-scheduler:" + schedulerGateID
	schedulerGateTaskList = "worker-timer-target"
)

type schedulerCheckpoint struct {
	First          time.Time
	Second         time.Time
	SchedulerRunID string
	FirstRunID     string
	SecondTimerID  int64
}

func (cp schedulerCheckpoint) targetID(tick time.Time) string {
	return schedulerGateID + "-" + tick.UTC().Format(time.RFC3339)
}

type schedulerHistory struct {
	timers      []int64
	fired       map[int64]bool
	fireMarkers int
	completed   bool
}

func readSchedulerHistory(ctx context.Context, c client.Client, run string) (schedulerHistory, error) {
	state := schedulerHistory{fired: make(map[int64]bool)}
	it := c.GetWorkflowHistory(ctx, schedulerGateWorkflow, run, false, shared.HistoryEventFilterTypeAllEvent)
	for it.HasNext() {
		event, err := it.Next()
		if err != nil {
			return state, err
		}
		switch event.GetEventType() {
		case shared.EventTypeTimerStarted:
			state.timers = append(state.timers, event.GetEventId())
		case shared.EventTypeTimerFired:
			state.fired[event.TimerFiredEventAttributes.GetStartedEventId()] = true
		case shared.EventTypeMarkerRecorded:
			if event.MarkerRecordedEventAttributes.GetMarkerName() == "LocalActivity" {
				state.fireMarkers++
			}
		case shared.EventTypeWorkflowExecutionCompleted:
			state.completed = true
		}
	}
	return state, nil
}

func awaitScheduledResult(ctx context.Context, c client.Client, workflowID string) (string, error) {
	var runID string
	err := retryFor(ctx, func() error {
		desc, err := c.DescribeWorkflowExecution(ctx, workflowID, "")
		if err != nil {
			return err
		}
		runID = desc.WorkflowExecutionInfo.Execution.GetRunId()
		if runID == "" {
			return fmt.Errorf("scheduled workflow %s returned an empty run ID", workflowID)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	var result string
	if err := c.GetWorkflow(ctx, workflowID, runID).Get(ctx, &result); err != nil {
		return "", err
	}
	if result != "scheduled" {
		return "", fmt.Errorf("workflow %s returned %q", workflowID, result)
	}
	fmt.Printf("SDK completed workflow %s run %s with %q\n", workflowID, runID, result)
	return runID, nil
}

func workerSchedulerGate(rpc workflowserviceclient.Interface, domain, phase, marks string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	c := client.NewClient(rpc, domain, nil)
	path := filepath.Join(marks, "scheduler-checkpoint.json")
	var cp schedulerCheckpoint
	if phase != "checkpoint" {
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(body, &cp); err != nil {
			return err
		}
	}

	switch phase {
	case "checkpoint", "resume":
		// Poll only the application task list. The server Worker owns cadence-scheduler.
		w := worker.New(rpc, domain, schedulerGateTaskList, worker.Options{DisableStickyExecution: true})
		w.RegisterWorkflow(ScheduledWorkflow)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
	}

	switch phase {
	case "checkpoint":
		// Leave room for domain discovery and bound the schedule to exactly two ticks.
		cp.First = time.Now().UTC().Add(150 * time.Second).Truncate(time.Minute)
		cp.Second = cp.First.Add(2 * time.Minute)
		cron := fmt.Sprintf("CRON_TZ=UTC %d,%d * * * *", cp.First.Minute(), cp.Second.Minute())
		args := []string{
			"--address", os.Getenv("FE_GRPC"), "--transport", "grpc", "--domain", domain,
			"schedule", "create", "--sid", schedulerGateID, "--ce", cron,
			"--st", cp.First.Format(time.RFC3339), "--endt", cp.Second.Format(time.RFC3339),
			"--wt", "main.ScheduledWorkflow", "--tl", schedulerGateTaskList,
			"--workflow_id_prefix", schedulerGateID,
		}
		// A newly registered domain can be missing from the Go Frontend or History
		// cache while refresh is throttled. Both lookups precede workflow creation.
		const domainCacheMiss = "DefaultDomainCache encounter case where domain exists but cannot be loaded"
		for attempt := 1; ; attempt++ {
			out, err := exec.CommandContext(ctx, os.Getenv("FE_CLI"), args...).CombinedOutput()
			if err == nil {
				fmt.Printf("schedule ticks %s and %s\n%s", cp.First, cp.Second, out)
				break
			}
			if attempt == 6 || !strings.Contains(string(out), domainCacheMiss) {
				return fmt.Errorf("create schedule: %w: %s", err, out)
			}
			fmt.Printf("create schedule attempt %d waiting for domain cache: %s", attempt, out)
			select {
			case <-ctx.Done():
				return fmt.Errorf("waiting for domain cache before creating schedule: %w", ctx.Err())
			case <-time.After(2 * time.Second):
			}
		}
		firstRunID, err := awaitScheduledResult(ctx, c, cp.targetID(cp.First))
		if err != nil {
			return err
		}
		cp.FirstRunID = firstRunID
		desc, err := c.DescribeWorkflowExecution(ctx, schedulerGateWorkflow, "")
		if err != nil {
			return err
		}
		cp.SchedulerRunID = desc.WorkflowExecutionInfo.Execution.GetRunId()
		if cp.SchedulerRunID == "" {
			return fmt.Errorf("scheduler returned an empty run ID")
		}
		if err := retryFor(ctx, func() error {
			h, err := readSchedulerHistory(ctx, c, cp.SchedulerRunID)
			if err != nil {
				return err
			}
			if len(h.timers) != 2 || !h.fired[h.timers[0]] || h.fired[h.timers[1]] || h.fireMarkers != 1 {
				return fmt.Errorf("waiting for second timer after one recorded fire: %+v", h)
			}
			cp.SecondTimerID = h.timers[1]
			return nil
		}); err != nil {
			return err
		}
		body, err := json.MarshalIndent(cp, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(path, body, 0o644); err != nil {
			return err
		}
		fmt.Println("ORACLE first-target-completed one-fire-marker second-timer-persisted")
		return nil
	case "offline":
		if err := retryFor(ctx, func() error {
			h, err := readSchedulerHistory(ctx, c, cp.SchedulerRunID)
			if err != nil {
				return err
			}
			if !h.fired[cp.SecondTimerID] || h.fireMarkers != 1 {
				return fmt.Errorf("waiting for persisted timer to fire with Worker stopped: %+v", h)
			}
			return nil
		}); err != nil {
			return err
		}
		_, err := c.DescribeWorkflowExecution(ctx, cp.targetID(cp.Second), "")
		var missing *shared.EntityNotExistsError
		if !errors.As(err, &missing) {
			return fmt.Errorf("second target should be absent with Worker stopped, got %v", err)
		}
		fmt.Println("ORACLE second-timer-fired second-target-absent")
		return nil
	case "resume":
		if _, err := awaitScheduledResult(ctx, c, cp.targetID(cp.Second)); err != nil {
			return err
		}
		if err := retryFor(ctx, func() error {
			h, err := readSchedulerHistory(ctx, c, cp.SchedulerRunID)
			if err != nil {
				return err
			}
			if !h.completed || !h.fired[cp.SecondTimerID] || len(h.timers) != 2 || h.fireMarkers != 2 {
				return fmt.Errorf("waiting for the same scheduler run to finish with two recorded fires: %+v", h)
			}
			return nil
		}); err != nil {
			return err
		}
		desc, err := c.DescribeWorkflowExecution(ctx, cp.targetID(cp.First), "")
		if err != nil {
			return err
		}
		if runID := desc.WorkflowExecutionInfo.Execution.GetRunId(); runID != cp.FirstRunID {
			return fmt.Errorf("first target run changed from %s to %s after replay", cp.FirstRunID, runID)
		}
		fmt.Println("ORACLE second-target-completed original-scheduler-completed two-fire-markers first-target-run-unchanged")
		return nil
	default:
		return fmt.Errorf("unknown scheduler gate phase %q", phase)
	}
}
