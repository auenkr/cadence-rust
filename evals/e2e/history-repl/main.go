// History replication gate SDK driver: runs a workload (signals, activity, timer, child workflow, query)
// against ONE cluster's Frontend (TChannel). The Python harness calls it per phase:
//   REPL_CMD=phase1  start workflow A (runs to completion) and B (parks waiting for "finish")
//   REPL_CMD=phase2  after failover: signal B "finish" and wait for it, start+complete workflow C
// Env: FE_TCHANNEL, FE_DOMAIN, REPL_TL, REPL_WID_B, REPL_RID_B (phase2).
// Output: "WF <name> <wid> <rid>" lines and "STEP <name> ok|FAIL <err>" lines.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/.gen/go/shared"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
	"go.uber.org/cadence/workflow"
	"go.uber.org/yarpc"
	"go.uber.org/yarpc/transport/tchannel"
)

func EchoActivity(_ context.Context, in string) (string, error) { return in, nil }

func DLQTimerWorkflow(ctx workflow.Context) (string, error) {
	if err := workflow.NewTimer(ctx, 2*time.Minute).Get(ctx, nil); err != nil {
		return "", err
	}
	return "dlq-timer-fired", nil
}

func FailoverSignalWorkflow(ctx workflow.Context) (string, error) {
	var value string
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, &value)
	return value, nil
}

func ReplChild(ctx workflow.Context, in string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToStartTimeout: time.Minute, StartToCloseTimeout: time.Minute})
	var out string
	err := workflow.ExecuteActivity(ctx, EchoActivity, "child-"+in).Get(ctx, &out)
	return out, err
}

// ReplWorkflow: signal s1 -> activity -> timer -> child workflow -> (park if parkForFinish) -> signal finish -> timer -> done.
func ReplWorkflow(ctx workflow.Context, parkForFinish bool) (string, error) {
	stage := "init"
	if err := workflow.SetQueryHandler(ctx, "stage", func() (string, error) { return stage, nil }); err != nil {
		return "", err
	}
	var s1 string
	workflow.GetSignalChannel(ctx, "s1").Receive(ctx, &s1)
	stage = "s1"
	actCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{ScheduleToStartTimeout: time.Minute, StartToCloseTimeout: time.Minute})
	var act string
	if err := workflow.ExecuteActivity(actCtx, EchoActivity, s1).Get(ctx, &act); err != nil {
		return "", err
	}
	if err := workflow.NewTimer(ctx, 2*time.Second).Get(ctx, nil); err != nil {
		return "", err
	}
	stage = "timer"
	childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{ExecutionStartToCloseTimeout: time.Minute})
	var child string
	if err := workflow.ExecuteChildWorkflow(childCtx, ReplChild, s1).Get(ctx, &child); err != nil {
		return "", err
	}
	stage = "child-done"
	if parkForFinish {
		stage = "waiting-finish"
	}
	var fin string
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, &fin)
	if err := workflow.NewTimer(ctx, 2*time.Second).Get(ctx, nil); err != nil {
		return "", err
	}
	stage = "done"
	return act + "|" + child + "|" + fin, nil
}

var failures int

func step(name string, err error) bool {
	if err != nil {
		failures++
		fmt.Printf("STEP %s FAIL %v\n", name, err)
		return false
	}
	fmt.Printf("STEP %s ok\n", name)
	return true
}

func main() {
	peer, domain, tl, cmd := os.Getenv("FE_TCHANNEL"), os.Getenv("FE_DOMAIN"), os.Getenv("REPL_TL"), os.Getenv("REPL_CMD")
	tr, err := tchannel.NewTransport(tchannel.ServiceName("history-repl-driver"))
	if err != nil {
		panic(err)
	}
	d := yarpc.NewDispatcher(yarpc.Config{Name: "history-repl-driver", Outbounds: yarpc.Outbounds{"cadence-frontend": {Unary: tr.NewSingleOutbound(peer)}}})
	if err := d.Start(); err != nil {
		panic(err)
	}
	defer d.Stop()
	rpc := workflowserviceclient.New(d.ClientConfig("cadence-frontend"))
	if cmd == "inspect" {
		if err := inspectDomain(rpc, domain); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	if cmd != "continue-parked" && cmd != "dlq-start" && cmd != "dlq-await" {
		w := worker.New(rpc, domain, tl, worker.Options{
			DisableStickyExecution: true,
			Identity:               os.Getenv("REPL_POLLER_IDENTITY"),
		})
		w.RegisterWorkflow(ReplWorkflow)
		w.RegisterWorkflow(ReplChild)
		w.RegisterWorkflow(DLQTimerWorkflow)
		w.RegisterWorkflow(FailoverSignalWorkflow)
		w.RegisterActivity(EchoActivity)
		if !step("worker-start", w.Start()) {
			os.Exit(2)
		}
		defer w.Stop()
	}
	c := client.NewClient(rpc, domain, nil)
	opts := func(id string) client.StartWorkflowOptions {
		return client.StartWorkflowOptions{ID: id, TaskList: tl, ExecutionStartToCloseTimeout: 10 * time.Minute, DecisionTaskStartToCloseTimeout: 10 * time.Second}
	}
	retry := func(f func() error) error {
		var err error
		for i := 0; i < 20; i++ {
			if err = f(); err == nil {
				return nil
			}
			time.Sleep(3 * time.Second)
		}
		return err
	}
	runFull := func(name string, parkFlag bool) {
		id := "repl-" + name + "-" + uuid.NewString()[:8]
		run, err := c.ExecuteWorkflow(ctx, opts(id), ReplWorkflow, parkFlag)
		if !step(name+"-start", err) {
			return
		}
		fmt.Printf("WF %s %s %s\n", name, run.GetID(), run.GetRunID())
		step(name+"-signal-s1", retry(func() error { return c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "s1", "one") }))
		if parkFlag {
			ok := false
			last := "no query result"
			for i := 0; i < 90 && !ok; i++ {
				resp, qerr := c.QueryWorkflow(ctx, run.GetID(), run.GetRunID(), "stage")
				var st string
				if qerr != nil {
					last = "query error: " + qerr.Error()
				} else if gerr := resp.Get(&st); gerr != nil {
					last = "decode error: " + gerr.Error()
				} else if st != "waiting-finish" {
					last = "stage=" + st
				} else {
					ok = true
				}
				if !ok {
					time.Sleep(2 * time.Second)
				}
			}
			var perr error
			if !ok {
				perr = fmt.Errorf("never reached waiting-finish: %s", last)
			}
			step(name+"-parked-waiting-finish", perr)
			return
		}
		step(name+"-signal-finish", retry(func() error { return c.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "finish", "fin") }))
		var out string
		step(name+"-completed", run.Get(ctx, &out))
	}
	switch cmd {
	case "failover-start":
		run, err := c.ExecuteWorkflow(ctx, opts("repl-failover-"+uuid.NewString()), FailoverSignalWorkflow)
		if step("start-signal-workflow", err) {
			fmt.Printf("WF B %s %s\n", run.GetID(), run.GetRunID())
			<-ctx.Done()
		}
	case "failover-finish":
		wid, rid := os.Getenv("REPL_WID_B"), os.Getenv("REPL_RID_B")
		if wid == "" || rid == "" {
			step("require-original-run-id", fmt.Errorf("both workflow ID and run ID are required"))
			break
		}
		if !step("signal-original-run", c.SignalWorkflow(ctx, wid, rid, "finish", "resumed-on-destination")) {
			break
		}
		var out string
		err := c.GetWorkflow(ctx, wid, rid).Get(ctx, &out)
		if err == nil && out != "resumed-on-destination" {
			err = fmt.Errorf("unexpected failover signal result %q", out)
		}
		if step("get-original-run-result", err) {
			fmt.Printf("WF B %s %s\n", wid, rid)
		}
	case "dlq-start":
		run, err := c.ExecuteWorkflow(ctx, opts("repl-dlq-"+uuid.NewString()), DLQTimerWorkflow)
		if step("dlq-workflow-start", err) {
			fmt.Printf("WF DLQ %s %s\n", run.GetID(), run.GetRunID())
		}
	case "dlq-await":
		var out string
		err := c.GetWorkflow(ctx, os.Getenv("REPL_WID_B"), os.Getenv("REPL_RID_B")).Get(ctx, &out)
		if err == nil && out != "dlq-timer-fired" {
			err = fmt.Errorf("unexpected DLQ timer result %q", out)
		}
		step("dlq-workflow-completed", err)
	case "phase1":
		runFull("A", false)
		runFull("B", true)
	case "park-and-poll":
		runFull("B", true)
		if failures == 0 {
			<-ctx.Done()
		}
	case "poll":
		<-ctx.Done()
	case "phase2", "continue-parked":
		wid, rid := os.Getenv("REPL_WID_B"), os.Getenv("REPL_RID_B")
		step("B-signal-finish-after-failover", retry(func() error { return c.SignalWorkflow(ctx, wid, rid, "finish", "fin") }))
		var out string
		step("B-completed-after-failover", c.GetWorkflow(ctx, wid, rid).Get(ctx, &out))
		if cmd == "phase2" {
			runFull("C", false)
		} else if out != "one|child-one|fin" {
			step("B-result-after-failover", fmt.Errorf("unexpected result %q", out))
		}
	default:
		step("unknown-cmd", fmt.Errorf("REPL_CMD=%q", cmd))
	}
	if failures > 0 {
		os.Exit(1)
	}
}

func inspectDomain(rpc workflowserviceclient.Interface, domain string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	description, err := rpc.DescribeDomain(ctx, &shared.DescribeDomainRequest{Name: &domain})
	if err != nil {
		return err
	}
	observed := struct {
		Domain *shared.DescribeDomainResponse       `json:"domain"`
		Polls  *shared.GetTaskListsByDomainResponse `json:"polls,omitempty"`
	}{Domain: description}
	if os.Getenv("REPL_INSPECT_POLLERS") == "1" {
		observed.Polls, err = rpc.GetTaskListsByDomain(ctx, &shared.GetTaskListsByDomainRequest{DomainName: &domain})
		if err != nil {
			return err
		}
	}
	return json.NewEncoder(os.Stdout).Encode(observed)
}
