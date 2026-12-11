// Replays public Thrift arguments using the same YARPC TChannel client as the
// benchmark and checks the high-level Go SDK against both fixture histories.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
	"go.uber.org/yarpc"
	"go.uber.org/yarpc/api/transport"
	"go.uber.org/yarpc/transport/tchannel"
)

const caller = "cadence-benchmark"
const service = "cadence-frontend"
const domain = "frontend-budget"

type Call struct {
	Method    string
	Stage     string
	Request   []byte
	TimeoutMS int64 `json:"timeout_ms"`
}

type Case struct {
	Calls   []Call
	Headers map[string]string
}

type Event struct {
	ID        int64  `json:"eventId"`
	Type      string `json:"eventType"`
	Timestamp int64  `json:"timestamp"`
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func readJSON(path string, out any) {
	data, err := os.ReadFile(path)
	must(err)
	must(json.Unmarshal(data, out))
}

func verify(rpc workflowserviceclient.Interface, path, out string) {
	var captures map[string]struct {
		Workflow string  `json:"workflow_id"`
		Run      string  `json:"run_id"`
		Events   []Event `json:"sdk_history"`
	}
	readJSON(path, &captures)
	c := client.NewClient(rpc, domain, nil)
	payload := strings.Repeat("x", 1024)
	histories := make(map[string][]*shared.HistoryEvent)
	const taskList = "benchmark-b7c1d4c6-b298-4b91-9f4b-2fcc9c67aa19"
	for _, route := range []string{"local", "matching"} {
		capture := captures[route]
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: capture.Workflow, TaskList: taskList,
			ExecutionStartToCloseTimeout: time.Minute, DecisionTaskStartToCloseTimeout: 10 * time.Second,
		}, "main.flow", payload)
		must(err)
		if run.GetRunID() != capture.Run {
			panic("wrong SDK start run ID")
		}
		var decoded string
		must(run.Get(ctx, &decoded))
		if decoded != payload {
			panic("wrong SDK echo payload")
		}
		iter := c.GetWorkflowHistory(ctx, capture.Workflow, capture.Run, false, shared.HistoryEventFilterTypeAllEvent)
		var events []*shared.HistoryEvent
		for iter.HasNext() {
			event, err := iter.Next()
			must(err)
			events = append(events, event)
		}
		if len(events) != len(capture.Events) || len(events) != 11 {
			panic("wrong SDK event count")
		}
		for i, event := range events {
			want := capture.Events[i]
			if event.GetEventId() != want.ID || event.GetEventType().String() != want.Type ||
				event.GetTimestamp() != want.Timestamp {
				panic(fmt.Sprintf("wrong SDK history event %d: %s", i, event))
			}
		}
		if events[5].GetActivityTaskStartedEventAttributes().GetScheduledEventId() != 5 ||
			events[6].GetActivityTaskCompletedEventAttributes().GetStartedEventId() != 6 ||
			events[8].GetDecisionTaskStartedEventAttributes().GetScheduledEventId() != 8 ||
			events[10].GetWorkflowExecutionCompletedEventAttributes().GetDecisionTaskCompletedEventId() != 10 {
			panic("wrong SDK event links")
		}
		histories[route] = events
		fmt.Printf("sdk route=%s run=%s events=%d payload_bytes=%d\n", route, capture.Run, len(events), len(decoded))
		cancel()
	}
	if out != "" {
		data, err := json.MarshalIndent(histories, "", "  ")
		must(err)
		must(os.WriteFile(out, data, 0600))
	}
}

func replay(out transport.UnaryOutbound, cases []Case, count, concurrency int) int64 {
	var next, calls atomic.Int64
	var workers sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				index := int(next.Add(1)) - 1
				if index >= count {
					return
				}
				matching := (index%1000+1)*78/1000 != (index%1000)*78/1000
				c := cases[0]
				if matching {
					c = cases[1]
				}
				for _, call := range c.Calls {
					headers := transport.HeadersFromMap(c.Headers)
					headers = headers.With("frontend-budget-stage", call.Stage)
					ctx, cancel := context.WithTimeout(context.Background(), time.Duration(call.TimeoutMS)*time.Millisecond)
					reply, err := out.Call(ctx, &transport.Request{
						Caller: caller, Service: service, Encoding: "thrift",
						Procedure: "WorkflowService::" + call.Method, Headers: headers,
						Body: bytes.NewReader(call.Request),
					})
					if err != nil {
						panic(fmt.Errorf("%s: %w", call.Stage, err))
					}
					_, err = io.Copy(io.Discard, reply.Body)
					must(err)
					must(reply.Body.Close())
					cancel()
					if reply.ApplicationError {
						panic(fmt.Sprintf("unexpected %s exception: %+v", call.Stage, reply.ApplicationErrorMeta))
					}
					calls.Add(1)
				}
			}
		}()
	}
	workers.Wait()
	return calls.Load()
}

func main() {
	fixture := flag.String("fixture", "", "verify the original Go SDK against the captured histories")
	historyOut := flag.String("history-out", "", "record all SDK history fields for comparison")
	plan := flag.String("plan", "", "benchmark replay plan")
	out := flag.String("out", "", "measurement marker directory")
	count := flag.Int("count", 20000, "replayed workflows")
	concurrency := flag.Int("concurrency", 128, "concurrent workflow replays")
	flag.Parse()
	tr, err := tchannel.NewTransport(tchannel.ServiceName(caller))
	must(err)
	d := yarpc.NewDispatcher(yarpc.Config{
		Name:      caller,
		Outbounds: yarpc.Outbounds{service: {Unary: tr.NewSingleOutbound("127.0.0.1:17933")}},
	})
	must(d.Start())
	defer d.Stop()
	config := d.ClientConfig(service)
	if *fixture != "" {
		verify(workflowserviceclient.New(config), *fixture, *historyOut)
		return
	}
	var cases []Case
	readJSON(*plan, &cases)
	if len(cases) != 2 || len(cases[0].Calls) != 7 || len(cases[1].Calls) != 8 || *count%1000 != 0 {
		panic("invalid reference workload")
	}
	outbound := config.GetUnaryOutbound()
	if replay(outbound, cases, 1000, *concurrency) != 7078 {
		panic("wrong warmup count")
	}
	must(os.WriteFile(filepath.Join(*out, "ready"), nil, 0600))
	for {
		if _, err := os.Stat(filepath.Join(*out, "go")); err == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	calls := replay(outbound, cases, *count, *concurrency)
	must(os.WriteFile(filepath.Join(*out, "result"), []byte(fmt.Sprintf("%d\n", calls)), 0600))
}
