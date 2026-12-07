package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
)

func workerDomainDeprecation(rpc workflowserviceclient.Interface, domain string) error {
	if !strings.HasPrefix(domain, "worker-deprecation-gate-") {
		return fmt.Errorf("expected a disposable gate domain, got %q", domain)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Minute)
	defer cancel()
	if err := checkDeprecationDomain(ctx, rpc, domain, shared.DomainStatusRegistered, shared.ArchivalStatusEnabled); err != nil {
		return fmt.Errorf("before deprecation: %w", err)
	}
	// Wait for registration to reach Frontend's domain cache and verify the
	// advanced-visibility query used by the Go batch child works in this lane.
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
	if err := run.Get(ctx, nil); err != nil {
		return fmt.Errorf("wait for domain deprecation: %w", err)
	}

	events, err := scenHistory(ctx, rpc, systemDomain, workflowID, run.GetRunID())
	if err != nil {
		return fmt.Errorf("read domain deprecation history: %w", err)
	}
	scheduled := make(map[int64]string)
	var completed []string
	for _, event := range events {
		if a := event.ActivityTaskScheduledEventAttributes; a != nil {
			scheduled[event.GetEventId()] = a.ActivityType.GetName()
		}
		if a := event.ActivityTaskCompletedEventAttributes; a != nil {
			completed = append(completed, scheduled[a.GetScheduledEventId()])
		}
		if a := event.ChildWorkflowExecutionCompletedEventAttributes; a != nil {
			completed = append(completed, a.WorkflowType.GetName())
		}
	}
	want := []string{"checkActivePollers", "disableArchival", "deprecateDomain", "cadence-sys-batch-workflow-v2", "checkOpenWorkflows"}
	if !slices.Equal(completed, want) {
		return fmt.Errorf("completed history steps = %v, want %v", completed, want)
	}
	fmt.Printf("deprecation completed history steps=%v\n", completed)
	if err := checkDeprecationDomain(ctx, rpc, domain, shared.DomainStatusDeprecated, shared.ArchivalStatusDisabled); err != nil {
		return fmt.Errorf("after deprecation: %w", err)
	}
	return nil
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
