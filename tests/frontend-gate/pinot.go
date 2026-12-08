package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"time"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
)

type pinotRow struct {
	ID      string                              `json:"workflowId"`
	Type    string                              `json:"workflowType"`
	Status  shared.WorkflowExecutionCloseStatus `json:"closeStatus"`
	Keyword json.RawMessage                     `json:"keyword"`
	Int     json.RawMessage                     `json:"int"`
}

type pinotPageResult struct {
	PageSizes []int      `json:"pageSizes"`
	Rows      []pinotRow `json:"rows"`
}

func pinotMain(rpc workflowserviceclient.Interface, domain string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	if err := seedScanCount(ctx, rpc, domain); err != nil {
		return err
	}
	attrs, err := rpc.GetSearchAttributes(ctx)
	if err != nil {
		return err
	}
	if attrs.Keys["CustomKeywordField"] != shared.IndexedValueTypeKeyword ||
		attrs.Keys["CustomIntField"] != shared.IndexedValueTypeInt {
		return fmt.Errorf("unexpected Pinot search attributes: %v", attrs.Keys)
	}
	result := map[string]interface{}{"search-attributes": attrs.Keys}
	queries := []struct {
		name   string
		filter string
		rows   []int
	}{
		{"all", "CustomKeywordField = 'scan-count-parity' and CloseStatus = 0", []int{0, 1, 2}},
		{"workflow-id", "CustomKeywordField = 'scan-count-parity' and WorkflowID = 'scan-count-parity-1'", []int{1}},
		{"empty", "CustomKeywordField = 'no-match'", nil},
	}
	for _, q := range queries {
		count, err := rpc.CountWorkflowExecutions(ctx, &shared.CountWorkflowExecutionsRequest{
			Domain: &domain, Query: &q.filter,
		})
		if err != nil || count.GetCount() != int64(len(q.rows)) {
			return fmt.Errorf("%s count = %v (%v), want %d", q.name, count, err, len(q.rows))
		}
		result["count-"+q.name] = count.GetCount()
		for _, method := range []string{"list", "scan"} {
			fetch := rpc.ListWorkflowExecutions
			if method == "scan" {
				fetch = rpc.ScanWorkflowExecutions
			}
			request := &shared.ListWorkflowExecutionsRequest{
				Domain: &domain, Query: &q.filter, PageSize: ptr(int32(1)),
			}
			var observed pinotPageResult
			for page := 0; page < 5; page++ {
				response, err := fetch(ctx, request)
				if err != nil {
					return fmt.Errorf("%s %s page %d: %w", method, q.name, page, err)
				}
				observed.PageSizes = append(observed.PageSizes, len(response.Executions))
				for _, row := range response.Executions {
					fields := row.GetSearchAttributes().GetIndexedFields()
					observed.Rows = append(observed.Rows, pinotRow{
						ID: row.Execution.GetWorkflowId(), Type: row.Type.GetName(), Status: row.GetCloseStatus(),
						Keyword: fields["CustomKeywordField"], Int: fields["CustomIntField"],
					})
				}
				request.NextPageToken = response.NextPageToken
				if len(request.NextPageToken) == 0 {
					break
				}
			}
			if len(request.NextPageToken) != 0 || len(observed.Rows) != len(q.rows) {
				return fmt.Errorf("%s %s did not paginate all results: %+v", method, q.name, observed)
			}
			sort.Slice(observed.Rows, func(i, j int) bool { return observed.Rows[i].ID < observed.Rows[j].ID })
			for i, row := range observed.Rows {
				ordinal := q.rows[i]
				if row.ID != fmt.Sprintf("%s-%d", scanMarker, ordinal) ||
					row.Type != "main.ScheduledWorkflow" || row.Status != shared.WorkflowExecutionCloseStatusCompleted ||
					string(row.Keyword) != fmt.Sprintf("%q", scanMarker) || string(row.Int) != fmt.Sprint(40+ordinal) {
					return fmt.Errorf("%s %s unexpected row: %+v", method, q.name, row)
				}
			}
			result[method+"-"+q.name] = observed
		}
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(os.Getenv("FE_SCAN_COUNT_OUT"), data, 0600)
}
