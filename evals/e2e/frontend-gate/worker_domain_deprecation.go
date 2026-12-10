package main

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
)

func workerDomainDeprecation(rpc workflowserviceclient.Interface, domain string) (resultErr error) {
	if !strings.HasPrefix(domain, "worker-deprecation-gate-") {
		return fmt.Errorf("expected a disposable gate domain, got %q", domain)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel()
	if err := checkDeprecationDomain(ctx, rpc, domain, shared.DomainStatusRegistered, shared.ArchivalStatusEnabled); err != nil {
		return fmt.Errorf("before deprecation: %w", err)
	}
	// Wait for registration to reach Frontend's domain cache before starting
	// a workflow on an unpolled task list for the batch child to terminate.
	if err := scenPoll(ctx, 45*time.Second, func() error {
		resp, err := rpc.CountWorkflowExecutions(ctx, &shared.CountWorkflowExecutionsRequest{
			Domain: &domain,
			Query:  ptr("CloseTime = missing"),
		})
		if err == nil && resp.GetCount() != 0 {
			return fmt.Errorf("disposable domain has %d open workflows", resp.GetCount())
		}
		return err
	}); err != nil {
		return fmt.Errorf("check disposable domain visibility: %w", err)
	}
	victimID := "deprecation-victim-" + uuid.NewString()
	victimClient := client.NewClient(rpc, domain, &client.Options{})
	victim, err := victimClient.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                              victimID,
		TaskList:                        "deprecation-victim-unpolled",
		ExecutionStartToCloseTimeout:    time.Hour,
		DecisionTaskStartToCloseTimeout: time.Minute,
	}, "deprecation-victim")
	if err != nil {
		return fmt.Errorf("start deprecation victim: %w", err)
	}
	if err := scenPoll(ctx, 60*time.Second, func() error {
		resp, err := rpc.CountWorkflowExecutions(ctx, &shared.CountWorkflowExecutionsRequest{
			Domain: &domain,
			Query:  ptr("CloseTime = missing"),
		})
		if err == nil && resp.GetCount() != 1 {
			return fmt.Errorf("disposable domain has %d visible open workflows, want 1", resp.GetCount())
		}
		return err
	}); err != nil {
		return fmt.Errorf("wait for victim in visibility: %w", err)
	}
	if err := scenPoll(ctx, 65*time.Second, func() error {
		_, err := rpc.UpdateDomain(ctx, &shared.UpdateDomainRequest{
			Name:        &domain,
			UpdatedInfo: &shared.UpdateDomainInfo{Description: ptr("deprecation retry fixture")},
		})
		return err
	}); err != nil {
		return fmt.Errorf("arm the Frontend domain update cooldown: %w", err)
	}

	// Match the pinned Go CLI's system domain, task list, workflow type and
	// parameter keys. Force is false so the worker also checks active pollers.
	const systemDomain = "cadence-system"
	workflowID := "domain-deprecation-" + domain + "-" + uuid.NewString()
	c := client.NewClient(rpc, systemDomain, &client.Options{})
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                              workflowID,
		TaskList:                        "domain-deprecation-tasklist",
		ExecutionStartToCloseTimeout:    30 * 24 * time.Hour,
		DecisionTaskStartToCloseTimeout: 5 * time.Minute,
	}, "domain-deprecation-workflow", map[string]any{
		"domain_name": domain, "security_token": "", "force": false,
	})
	if err != nil {
		return fmt.Errorf("start domain deprecation: %w", err)
	}
	fmt.Printf("deprecation started domain=%s workflow=%s run=%s\n", domain, workflowID, run.GetRunID())
	defer func() {
		if resultErr != nil {
			logDeprecationFailure(rpc, systemDomain, workflowID, run.GetRunID())
		}
	}()
	if err := run.Get(ctx, nil); err != nil {
		return fmt.Errorf("wait for domain deprecation: %w", err)
	}

	events, err := scenHistory(ctx, rpc, systemDomain, workflowID, run.GetRunID())
	if err != nil {
		return fmt.Errorf("read domain deprecation history: %w", err)
	}
	scheduled := make(map[int64]string)
	var completed []string
	var archivalRetried bool
	for _, event := range events {
		if a := event.ActivityTaskScheduledEventAttributes; a != nil {
			scheduled[event.GetEventId()] = a.ActivityType.GetName()
		}
		if a := event.ActivityTaskCompletedEventAttributes; a != nil {
			completed = append(completed, scheduled[a.GetScheduledEventId()])
		}
		if a := event.ActivityTaskStartedEventAttributes; a != nil && scheduled[a.GetScheduledEventId()] == "disableArchival" {
			archivalRetried = a.GetAttempt() > 0 && strings.Contains(string(a.LastFailureDetails), "Domain update too frequent.")
			fmt.Printf("deprecation archival attempt=%d previous failure=%q\n", a.GetAttempt(), a.LastFailureDetails)
		}
		if a := event.ChildWorkflowExecutionCompletedEventAttributes; a != nil {
			completed = append(completed, a.WorkflowType.GetName())
		}
	}
	want := []string{"checkActivePollers", "disableArchival", "deprecateDomain", "cadence-sys-batch-workflow-v2", "checkOpenWorkflows"}
	if !slices.Equal(completed, want) {
		return fmt.Errorf("completed history steps = %v, want %v", completed, want)
	}
	if !archivalRetried {
		return fmt.Errorf("archival update did not retry after the Frontend cooldown rejection")
	}
	fmt.Printf("deprecation completed history steps=%v\n", completed)
	victimHistory, err := scenHistory(ctx, rpc, domain, victimID, victim.GetRunID())
	if err != nil {
		return fmt.Errorf("read victim history: %w", err)
	}
	if len(victimHistory) == 0 {
		return fmt.Errorf("no history for the deprecation victim")
	}
	termination := victimHistory[len(victimHistory)-1].WorkflowExecutionTerminatedEventAttributes
	if termination == nil || termination.GetReason() != "domain is deprecated" {
		return fmt.Errorf("deprecation batch did not terminate victim with the expected reason")
	}
	fmt.Printf("deprecation batch terminated victim workflow=%s run=%s\n", victimID, victim.GetRunID())
	if err := checkDeprecationDomain(ctx, rpc, domain, shared.DomainStatusDeprecated, shared.ArchivalStatusDisabled); err != nil {
		return fmt.Errorf("after deprecation: %w", err)
	}
	return nil
}

func logDeprecationFailure(rpc workflowserviceclient.Interface, domain, workflowID, runID string) {
	// The workflow deadline may already have expired. Leave time for the driver
	// to write evidence before the harness kills the process.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	logJSON := func(label string, value any, err error) {
		if err == nil {
			var data []byte
			data, err = json.Marshal(value)
			if err == nil {
				fmt.Printf("deprecation diagnostic %s %s\n", label, data)
				return
			}
		}
		fmt.Printf("deprecation diagnostic %s error=%v\n", label, err)
	}

	events, err := scenHistory(ctx, rpc, domain, workflowID, runID)
	logJSON("parent history", events, err)
	// Activity retry failures can appear in pending state before they reach history.
	description, err := scenDescribe(ctx, rpc, domain, workflowID, runID)
	logJSON("parent description", description, err)
	for _, event := range events {
		child := event.ChildWorkflowExecutionStartedEventAttributes
		if child == nil || child.WorkflowExecution == nil {
			continue
		}
		childDomain := child.GetDomain()
		if childDomain == "" {
			childDomain = domain
		}
		childID, childRunID := child.WorkflowExecution.GetWorkflowId(), child.WorkflowExecution.GetRunId()
		label := fmt.Sprintf("child domain=%s workflow=%s run=%s", childDomain, childID, childRunID)
		history, err := scenHistory(ctx, rpc, childDomain, childID, childRunID)
		logJSON(label+" history", history, err)
		description, err := scenDescribe(ctx, rpc, childDomain, childID, childRunID)
		logJSON(label+" description", description, err)
	}
}

func checkDeprecationDomain(ctx context.Context, rpc workflowserviceclient.Interface, domain string, status shared.DomainStatus, archival shared.ArchivalStatus) error {
	resp, err := rpc.DescribeDomain(ctx, &shared.DescribeDomainRequest{Name: &domain})
	if err != nil {
		return err
	}
	info, cfg := resp.DomainInfo, resp.Configuration
	if info == nil || info.Status == nil || cfg == nil || cfg.HistoryArchivalStatus == nil || cfg.VisibilityArchivalStatus == nil {
		return fmt.Errorf("describe %s returned no domain or archival status", domain)
	}
	if info.GetStatus() != status || cfg.GetHistoryArchivalStatus() != archival || cfg.GetVisibilityArchivalStatus() != archival {
		return fmt.Errorf("domain %s status=%v historyArchival=%v visibilityArchival=%v, want status=%v archival=%v",
			domain, info.GetStatus(), cfg.GetHistoryArchivalStatus(), cfg.GetVisibilityArchivalStatus(), status, archival)
	}
	fmt.Printf("domain=%s status=%v historyArchival=%v visibilityArchival=%v\n", domain, status, archival, archival)
	return nil
}
