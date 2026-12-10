package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
)

const scanMarker = "scan-count-parity"

func seedScanCount(ctx context.Context, rpc workflowserviceclient.Interface, domain string) error {
	w := worker.New(rpc, domain, scanMarker, worker.Options{DisableStickyExecution: true})
	w.RegisterWorkflow(ScheduledWorkflow)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	c := client.NewClient(rpc, domain, nil)
	for i := 0; i < 3; i++ {
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: fmt.Sprintf("%s-%d", scanMarker, i), TaskList: scanMarker,
			ExecutionStartToCloseTimeout: time.Minute, DecisionTaskStartToCloseTimeout: 10 * time.Second,
			SearchAttributes: map[string]interface{}{"CustomKeywordField": scanMarker, "CustomIntField": 40 + i},
		}, ScheduledWorkflow)
		if err != nil {
			return err
		}
		var result string
		if err := run.Get(ctx, &result); err != nil {
			return err
		}
		if result != "scheduled" {
			return fmt.Errorf("unexpected workflow result %q", result)
		}
	}
	query := "CustomKeywordField = 'scan-count-parity' and CloseStatus = 0"
	deadline := time.Now().Add(90 * time.Second)
	for {
		resp, err := rpc.CountWorkflowExecutions(ctx, &shared.CountWorkflowExecutionsRequest{Domain: &domain, Query: &query})
		if err == nil && resp.GetCount() == 3 {
			return nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("expected 3 indexed workflows, got %v, %v", resp, err)
		}
		time.Sleep(time.Second)
	}
}

type visibilityObservation struct {
	Error      string                          `json:"error,omitempty"`
	Message    string                          `json:"message,omitempty"`
	Count      *int64                          `json:"count,omitempty"`
	PageSizes  []int                           `json:"pageSizes,omitempty"`
	Executions []*shared.WorkflowExecutionInfo `json:"executions,omitempty"`
}

func visibilityError(err error) visibilityObservation {
	var bad *shared.BadRequestError
	var internal *shared.InternalServiceError
	var missing *shared.EntityNotExistsError
	switch {
	case errors.As(err, &bad):
		return visibilityObservation{Error: "BadRequest", Message: bad.Message}
	case errors.As(err, &internal):
		return visibilityObservation{Error: "Internal", Message: internal.Message}
	case errors.As(err, &missing):
		return visibilityObservation{Error: "EntityNotExists", Message: missing.Message}
	default:
		return visibilityObservation{Error: fmt.Sprintf("%T", err), Message: err.Error()}
	}
}

func waitForSQLVisibility(ctx context.Context, rpc workflowserviceclient.Interface, domain string) error {
	// Go's domain cache can still be refreshing immediately after registration.
	// Count reaches that cache and then returns the basic store's unsupported error.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		_, err := rpc.CountWorkflowExecutions(ctx, &shared.CountWorkflowExecutionsRequest{Domain: &domain})
		var bad *shared.BadRequestError
		if errors.As(err, &bad) && bad.Message == "Operation is not supported" {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("SQL visibility did not reach the unsupported query path: %v (%w)", err, ctx.Err())
		case <-ticker.C:
		}
	}
}

func scanCountMain(rpc workflowserviceclient.Interface, domain string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	advanced := os.Getenv("FE_SCAN_COUNT_ES") == "true"
	if !advanced {
		if err := waitForSQLVisibility(ctx, rpc, domain); err != nil {
			return err
		}
	}
	if advanced && os.Getenv("FE_SCAN_COUNT_SEED") == "true" {
		if err := seedScanCount(ctx, rpc, domain); err != nil {
			return err
		}
	}

	observations := map[string]visibilityObservation{}
	count := func(name, domain, query string) {
		resp, err := rpc.CountWorkflowExecutions(ctx, &shared.CountWorkflowExecutionsRequest{Domain: &domain, Query: &query})
		if err != nil {
			observations[name] = visibilityError(err)
		} else {
			observations[name] = visibilityObservation{Count: ptr(resp.GetCount())}
		}
	}
	scan := func(name, domain, query string, size int32, token []byte) {
		var observation visibilityObservation
		for page := 0; page < 10; page++ {
			resp, err := rpc.ScanWorkflowExecutions(ctx, &shared.ListWorkflowExecutionsRequest{
				Domain: &domain, Query: &query, PageSize: &size, NextPageToken: token,
			})
			if err != nil {
				observations[name] = visibilityError(err)
				return
			}
			observation.PageSizes = append(observation.PageSizes, len(resp.Executions))
			observation.Executions = append(observation.Executions, resp.Executions...)
			if len(resp.NextPageToken) == 0 {
				// Scan does not guarantee an order. Compare complete records and
				// the page boundaries, treating scroll IDs as opaque.
				sort.Slice(observation.Executions, func(i, j int) bool {
					return observation.Executions[i].Execution.GetWorkflowId() < observation.Executions[j].Execution.GetWorkflowId()
				})
				observations[name] = observation
				return
			}
			token = resp.NextPageToken
		}
		observations[name] = visibilityObservation{Error: "pagination did not terminate"}
	}
	queries := []struct{ name, query string }{
		{"empty", ""},
		{"whitespace", " "},
		{"custom", "CustomKeywordField = 'scan-count-parity' and CloseStatus = 0"},
		{"custom-range", "CustomKeywordField = 'scan-count-parity' and CustomIntField >= 41 and CustomIntField <= 42"},
		{"custom-between", "CustomIntField between 41 and 42"},
		{"no-matches", "CustomKeywordField = 'missing-marker'"},
		{"invalid-syntax", "CustomKeywordField = "},
		{"invalid-time", "StartTime > 'bad'"},
		{"invalid-status", "CloseStatus = 'bad'"},
		{"unknown-attribute", "NoSuchAttr = 'x'"},
	}
	for _, q := range queries {
		count("count-"+q.name, domain, q.query)
		scan("scan-"+q.name, domain, q.query, 1, nil)
	}
	count("count-missing-domain-invalid-query", "scan-count-absent", "CustomKeywordField = ")
	scan("scan-missing-domain-invalid-query", "scan-count-absent", "CustomKeywordField = ", 1, nil)
	scan("scan-bad-token", domain, "", 1, []byte("{x"))
	scan("scan-truncated-token", domain, "", 1, []byte("{"))
	scan("scan-token-field-type", domain, "", 1, []byte(`{"ScrollID":123}`))
	scan("scan-oversized-page", domain, "", 10001, nil)
	scan("scan-default-page", domain, "", -1, nil)
	scan("scan-order-only", domain, "order by CustomIntField desc", 2, nil)
	count("count-order-only", domain, "order by CustomIntField desc")

	if !advanced {
		_, err := rpc.ListOpenWorkflowExecutions(ctx, &shared.ListOpenWorkflowExecutionsRequest{
			Domain: &domain, MaximumPageSize: ptr(int32(1)), NextPageToken: []byte("{x"),
			StartTimeFilter: &shared.StartTimeFilter{EarliestTime: ptr(int64(0)), LatestTime: ptr(time.Now().UnixNano())},
		})
		if err == nil {
			return errors.New("malformed SQL visibility token unexpectedly succeeded")
		}
		observations["list-open-bad-sql-token"] = visibilityError(err)
	}
	data, err := json.MarshalIndent(observations, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(os.Getenv("FE_SCAN_COUNT_OUT"), data, 0600)
}
