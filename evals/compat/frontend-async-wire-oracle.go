// Decode Rust's nested async request payloads with the original Go consumer codec.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/uber/cadence/.gen/go/shared"
	"github.com/uber/cadence/.gen/go/sqlblobs"
	"github.com/uber/cadence/common/codec"
	"github.com/uber/cadence/common/constants"
)

func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}

func main() {
	require(len(os.Args) == 2, "expected fixture directory")
	encoder := codec.NewThriftRWEncoder()
	read := func(name string) []byte {
		payload, err := os.ReadFile(filepath.Join(os.Args[1], name))
		if err != nil {
			panic(err)
		}
		return payload
	}
	startPayload := read("start.bin")
	require(string(read("start.bin.encoding")) == string(constants.EncodingTypeThriftRW), "unsupported start encoding")
	var start shared.StartWorkflowExecutionAsyncRequest
	if err := encoder.Decode(startPayload, &start); err != nil {
		panic(fmt.Errorf("Go rejected Rust async start payload: %w", err))
	}
	require(start.Request != nil, "missing start request")
	require(start.Request.GetDomain() == "shop", "wrong start domain")
	require(start.Request.GetWorkflowId() == "order-17", "wrong start workflow ID")
	require(start.Request.GetWorkflowType().GetName() == "Order", "wrong start workflow type")
	require(start.Request.GetTaskList().GetName() == "orders", "wrong start task list")
	require(bytes.Equal(start.Request.GetInput(), []byte{1, 2}), "lost start input")
	var unversioned shared.StartWorkflowExecutionAsyncRequest
	require(encoder.Decode(startPayload[1:], &unversioned) != nil, "Go unexpectedly accepted unversioned payload")

	var signal shared.SignalWithStartWorkflowExecutionAsyncRequest
	require(string(read("signal-with-start.bin.encoding")) == string(constants.EncodingTypeThriftRW), "unsupported signal encoding")
	if err := encoder.Decode(read("signal-with-start.bin"), &signal); err != nil {
		panic(fmt.Errorf("Go rejected Rust async signal-with-start payload: %w", err))
	}
	require(signal.Request != nil, "missing signal-with-start request")
	require(signal.Request.GetDomain() == "shop", "wrong signal domain")
	require(signal.Request.GetWorkflowId() == "order-18", "wrong signal workflow ID")
	require(signal.Request.GetWorkflowType().GetName() == "Order", "wrong signal workflow type")
	require(signal.Request.GetTaskList().GetName() == "orders", "wrong signal task list")
	require(signal.Request.GetSignalName() == "refresh", "lost signal name")
	for i, kind := range []sqlblobs.AsyncRequestType{
		sqlblobs.AsyncRequestTypeStartWorkflowExecutionAsyncRequest,
		sqlblobs.AsyncRequestTypeSignalWithStartWorkflowExecutionAsyncRequest,
	} {
		var envelope sqlblobs.AsyncRequestMessage
		if err := encoder.Decode(read(fmt.Sprintf("history-%d.bin", i+1)), &envelope); err != nil {
			panic(fmt.Errorf("Go rejected Rust History envelope: %w", err))
		}
		require(envelope.GetPartitionKey() == "wf-1", "wrong History envelope partition key")
		require(envelope.GetType() == kind, "wrong History envelope type")
		require(envelope.GetDomainName() == "demo", "wrong History envelope domain")
		require(envelope.GetRequestID() == "request-1", "wrong History envelope request ID")
		require(envelope.GetEncoding() == "thriftrw", "wrong History envelope inner encoding")
		require(bytes.Equal(envelope.GetPayload(), []byte{0x59, 0}), "wrong History envelope payload")
		require(bytes.Equal(envelope.GetHeader().GetFields()["k"], []byte("v")), "wrong History envelope header")
	}
	if err := json.NewEncoder(os.Stdout).Encode(map[string]bool{
		"go_decodes_rust_history_envelope":        true,
		"go_decodes_rust_async_start":             true,
		"go_decodes_rust_async_signal_with_start": true,
		"go_rejects_unversioned_payload":          true,
		"go_accepts_rust_encoding_metadata":       true,
	}); err != nil {
		panic(err)
	}
}
