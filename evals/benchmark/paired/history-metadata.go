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
	"go.uber.org/yarpc/yarpcerrors"
)

func ptr[T any](v T) *T { return &v }

type observation struct {
	Case       string `json:"case"`
	WorkflowID string `json:"workflow_id"`
	RunID      string `json:"run_id"`
	ErrorType  string `json:"error_type"`
	ErrorCode  string `json:"error_code"`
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
	}{
		{"defaults", 5 * time.Second, nil},
		{"known-small", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("cadence-client-name", "uber-go")}},
		{"known-large", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("cadence-client-name", strings.Repeat("x", 10000))}},
		{"unknown", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("x-probe", "unknown")}},
		{"oversized", 5 * time.Second, []yarpc.CallOption{yarpc.WithHeader("cadence-client-name", strings.Repeat("x", 17000))}},
		{"expired", time.Nanosecond, nil},
		{"recovery", 5 * time.Second, nil},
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
			entry.Error = err.Error()
			entry.ErrorType = fmt.Sprintf("%T", err)
			entry.ErrorCode = yarpcerrors.FromError(err).Code().String()
		}
		if err := encoder.Encode(entry); err != nil {
			panic(err)
		}
	}
}
