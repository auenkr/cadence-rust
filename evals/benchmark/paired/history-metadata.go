// Probes the public TChannel API and leaves each durable start in SQLite for inspection.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/yarpc"
	"go.uber.org/yarpc/transport/tchannel"
)

func ptr[T any](v T) *T { return &v }

type observation struct {
	Case       string `json:"case"`
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	ErrorType  string `json:"error_type"`
	Error      string `json:"error"`
}

func main() {
	tr, err := tchannel.NewTransport(tchannel.ServiceName("cadence-metadata-probe"))
	if err != nil {
		panic(err)
	}
	d := yarpc.NewDispatcher(yarpc.Config{
		Name: "cadence-metadata-probe",
		Outbounds: yarpc.Outbounds{
			"cadence-frontend": {Unary: tr.NewSingleOutbound("127.0.0.1:7933")},
		},
	})
	if err := d.Start(); err != nil {
		panic(err)
	}
	defer d.Stop()
	rpc := workflowserviceclient.New(d.ClientConfig("cadence-frontend"))
	probes := []struct {
		name    string
		ttl     time.Duration
		opts    []yarpc.CallOption
		success bool
	}{
		{"defaults", 5 * time.Second, nil, true},
		{"known-small", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("cadence-client-name", "uber-go")}, true},
		{"known-large", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("cadence-client-name", strings.Repeat("x", 10000))}, true},
		{"unknown", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("x-probe", "unknown")}, true},
		{"oversized", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("cadence-client-name", strings.Repeat("x", 17000))}, false},
		{"expired", time.Nanosecond, nil, false},
		{"recovery", 5 * time.Second, nil, true},
	}
	encoder := json.NewEncoder(os.Stdout)
	for _, probe := range probes {
		id := "metadata-parity-" + probe.name
		ctx, cancel := context.WithTimeout(context.Background(), probe.ttl)
		resp, err := rpc.StartWorkflowExecution(ctx, &shared.StartWorkflowExecutionRequest{
			Domain:                              ptr("benchmark"),
			WorkflowId:                          ptr(id),
			WorkflowType:                        &shared.WorkflowType{Name: ptr("metadata-parity")},
			TaskList:                            &shared.TaskList{Name: ptr("metadata-no-pollers")},
			ExecutionStartToCloseTimeoutSeconds: ptr(int32(3600)),
			TaskStartToCloseTimeoutSeconds:      ptr(int32(10)),
			RequestId:                           ptr(uuid.NewString()),
		}, probe.opts...)
		cancel()
		entry := observation{Case: probe.name, WorkflowID: id}
		if err == nil {
			entry.RunID = resp.GetRunId()
		} else {
			entry.Error, entry.ErrorType = err.Error(), fmt.Sprintf("%T", err)
		}
		if err := encoder.Encode(entry); err != nil {
			panic(err)
		}
		if probe.success != (entry.RunID != "") {
			panic(fmt.Sprintf("%s returned %+v", probe.name, entry))
		}
	}
}
