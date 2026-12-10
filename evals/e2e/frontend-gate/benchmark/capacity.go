//go:build sdkcapacity

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"go.uber.org/cadence/.gen/go/cadence/workflowserviceclient"
	"go.uber.org/cadence/client"
	"go.uber.org/cadence/worker"
	"go.uber.org/yarpc"
	"go.uber.org/yarpc/transport/tchannel"
)

// The separate build tag keeps the frozen comparison binary reproducible.
func init() {
	if len(os.Args) > 1 && os.Args[1] == "capacity" {
		os.Exit(capacityMain(os.Args[2:]))
	}
}

type capacitySample struct {
	Sequence  int    `json:"seq"`
	Scheduled int64  `json:"scheduled_ns,omitempty"`
	Started   int64  `json:"started_ns,omitempty"`
	Completed int64  `json:"completed_ns,omitempty"`
	Latency   int64  `json:"latency_ns,omitempty"`
	Lag       int64  `json:"lag_ns,omitempty"`
	Workflow  string `json:"workflow_id,omitempty"`
	Run       string `json:"run_id,omitempty"`
	Error     string `json:"error,omitempty"`
	Dropped   bool   `json:"dropped,omitempty"`
}

type capacityReport struct {
	Shard        int              `json:"shard"`
	Shards       int              `json:"shards"`
	TaskList     string           `json:"task_list"`
	Sticky       bool             `json:"sticky"`
	Payload      int              `json:"payload_bytes"`
	Warmup       int              `json:"warmup"`
	Concurrency  int              `json:"concurrency"`
	Rate         int              `json:"rate"`
	DurationNS   int64            `json:"duration_ns"`
	WindowStart  int64            `json:"window_start_ns"`
	WindowEnd    int64            `json:"window_end_ns"`
	MeasuredFrom int64            `json:"measured_from_ns"`
	MeasuredTo   int64            `json:"measured_to_ns"`
	CPU          int64            `json:"cpu_ns"`
	GOMAXPROCS   int              `json:"gomaxprocs"`
	CPUStatus    string           `json:"cpu_status"`
	Samples      []capacitySample `json:"samples"`
}

func capacityMain(args []string) int {
	flags := flag.NewFlagSet("capacity", flag.ExitOnError)
	endpoint := flags.String("endpoint", "127.0.0.1:7933", "Frontend TChannel endpoint")
	domain := flags.String("domain", "benchmark", "pre-registered domain")
	queue := flags.String("task-list", "", "explicit task list for this driver")
	shard := flags.Int("shard", 0, "zero-based driver shard")
	shards := flags.Int("shards", 1, "total driver shards")
	requests := flags.Int("requests", 4000, "measured requests for unpaced mode")
	warmup := flags.Int("warmup", 200, "unpaced warmup workflows for this driver")
	concurrency := flags.Int("concurrency", 128, "maximum pending workflows for this driver")
	payloadBytes := flags.Int("payload-bytes", 1024, "activity input/output bytes")
	sticky := flags.Bool("sticky", false, "enable worker sticky execution")
	rate := flags.Int("rate", 0, "aggregate starts per second (0 = unpaced)")
	duration := flags.Duration("duration", 0, "fixed arrival duration, in whole seconds")
	barrier := flags.String("barrier", "", "file containing a shared future UTC epoch (Unix nanoseconds)")
	ready := flags.String("ready", "", "write this marker after warmup")
	output := flags.String("output", "", "result ledger path")
	profilePath := flags.String("cpu-profile", "", "optional measurement-only CPU profile")
	audit := flags.String("audit", "", "read selected tail/fast IDs from this JSON file and fetch their histories")
	flags.Parse(args)
	if *shards < 1 || *shard < 0 || *shard >= *shards || *concurrency < 1 ||
		*requests < 1 || *warmup < 0 || *payloadBytes < 0 || *output == "" ||
		*rate < 0 || *rate > 100000 || *duration < 0 || *duration > 10*time.Minute ||
		(*rate > 0 && (*duration < time.Second || *duration%time.Second != 0 || *barrier == "" || *ready == "")) ||
		(*audit == "" && *queue == "") {
		panic("invalid capacity parameters")
	}
	tr, err := tchannel.NewTransport(tchannel.ServiceName("cadence-benchmark"))
	capacityMust(err)
	d := yarpc.NewDispatcher(yarpc.Config{Name: "cadence-benchmark", Outbounds: yarpc.Outbounds{"cadence-frontend": {Unary: tr.NewSingleOutbound(*endpoint)}}})
	capacityMust(d.Start())
	defer d.Stop()
	rpc := workflowserviceclient.New(d.ClientConfig("cadence-frontend"))
	c := client.NewClient(rpc, *domain, nil)
	if *audit != "" {
		return capacityAudit(c, *audit, *output)
	}
	w := worker.New(rpc, *domain, *queue, worker.Options{DisableStickyExecution: !*sticky})
	w.RegisterWorkflow(flow)
	w.RegisterActivity(echo)
	capacityMust(w.Start())
	defer w.Stop()
	payload := strings.Repeat("x", *payloadBytes)
	execute := func(s *capacitySample, scheduled time.Time) {
		started := time.Now()
		s.Started = started.UnixNano()
		if !scheduled.IsZero() {
			s.Lag = started.Sub(scheduled).Nanoseconds()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		s.Workflow = uuid.NewString()
		wf, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: s.Workflow, TaskList: *queue, ExecutionStartToCloseTimeout: time.Minute,
			DecisionTaskStartToCloseTimeout: 10 * time.Second,
		}, flow, payload)
		if err == nil {
			s.Run = wf.GetRunID()
			var value string
			err = wf.Get(ctx, &value)
			if err == nil && value != payload {
				err = fmt.Errorf("activity output differs from input")
			}
		}
		completed := time.Now()
		s.Completed = completed.UnixNano()
		s.Latency = completed.Sub(started).Nanoseconds()
		if err != nil {
			s.Error = err.Error()
		}
	}

	for _, result := range capacityClosed(*warmup, *concurrency, execute) {
		if result.Error != "" {
			panic("warmup failed: " + result.Error)
		}
	}
	if *ready != "" {
		capacityMust(writeMarker(*ready))
	}

	report := capacityReport{
		Shard: *shard, Shards: *shards, TaskList: *queue, Sticky: *sticky,
		Payload: *payloadBytes, Warmup: *warmup, Concurrency: *concurrency,
		Rate: *rate, DurationNS: duration.Nanoseconds(), GOMAXPROCS: runtime.GOMAXPROCS(0),
	}
	status, err := os.ReadFile("/proc/self/status")
	capacityMust(err)
	for _, line := range strings.Split(string(status), "\n") {
		if strings.HasPrefix(line, "Cpus_allowed_list:") {
			report.CPUStatus = strings.TrimSpace(strings.TrimPrefix(line, "Cpus_allowed_list:"))
			break
		}
	}
	var begin time.Time
	if *rate > 0 {
		begin = capacityBarrier(*barrier)
		report.WindowStart, report.WindowEnd = begin.UnixNano(), begin.Add(*duration).UnixNano()
	}
	if *profilePath != "" {
		profile, err := os.Create(*profilePath)
		capacityMust(err)
		defer profile.Close()
		capacityMust(pprof.StartCPUProfile(profile))
	}
	capacitySleep(begin)
	before := capacityCPU()
	measuredFrom := time.Now()
	if *rate == 0 {
		report.Samples = capacityClosed(*requests, *concurrency, execute)
	} else {
		report.Samples = capacityPaced(begin, *duration, *rate, *shard, *shards, *concurrency, execute)
	}
	report.MeasuredFrom = measuredFrom.UnixNano()
	report.MeasuredTo = time.Now().UnixNano()
	report.CPU = capacityCPU() - before
	if *profilePath != "" {
		pprof.StopCPUProfile()
	}
	capacityWrite(*output, report)
	for _, result := range report.Samples {
		if result.Error != "" {
			return 1
		}
	}
	return 0
}

type capacityExecute func(*capacitySample, time.Time)

func capacityClosed(count, concurrency int, execute capacityExecute) []capacitySample {
	results := make([]capacitySample, count)
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(concurrency, count) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				index := int(next.Add(1)) - 1
				if index >= count {
					return
				}
				results[index].Sequence = index
				execute(&results[index], time.Time{})
			}
		}()
	}
	workers.Wait()
	return results
}

func capacityPaced(begin time.Time, duration time.Duration, rate, shard, shards, concurrency int, execute capacityExecute) []capacitySample {
	count := int(duration/time.Second) * rate
	results := make([]capacitySample, (count+shards-1-shard)/shards)
	slots := make(chan struct{}, concurrency)
	jobs := make(chan int, concurrency)
	var workers sync.WaitGroup
	for range concurrency {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				result := &results[index]
				execute(result, capacityDeadline(begin, result.Sequence, rate))
				<-slots
			}
		}()
	}
	for index := range results {
		sequence := shard + index*shards
		scheduled := capacityDeadline(begin, sequence, rate)
		capacitySleep(scheduled)
		result := &results[index]
		result.Sequence, result.Scheduled = sequence, scheduled.UnixNano()
		select {
		case slots <- struct{}{}:
			jobs <- index
		default:
			result.Dropped, result.Error = true, "inflight bound exceeded"
		}
	}
	close(jobs)
	workers.Wait()
	capacitySleep(begin.Add(duration))
	return results
}

func capacityDeadline(begin time.Time, sequence, rate int) time.Time {
	return begin.Add(time.Duration(int64(sequence) * int64(time.Second) / int64(rate)))
}

func capacityBarrier(path string) time.Time {
	deadline := time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			var unixNS int64
			if _, err = fmt.Sscan(string(raw), &unixNS); err != nil {
				panic(err)
			}
			now := time.Now()
			offset := time.Unix(0, unixNS).Sub(now)
			if offset < time.Second {
				panic("measurement epoch must be at least one second in the future")
			}
			return now.Add(offset)
		}
		if !os.IsNotExist(err) {
			panic(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	panic("timeout waiting for measurement epoch")
}

func capacitySleep(deadline time.Time) {
	if delay := time.Until(deadline); delay > 0 {
		time.Sleep(delay)
	}
}

func capacityCPU() int64 {
	var usage syscall.Rusage
	capacityMust(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	return usage.Utime.Nano() + usage.Stime.Nano()
}

func capacityAudit(c client.Client, input, output string) int {
	raw, err := os.ReadFile(input)
	capacityMust(err)
	type record struct {
		capacitySample
		Gaps map[string]float64 `json:"gaps_ms"`
	}
	var selected map[string][]capacitySample
	capacityMust(json.Unmarshal(raw, &selected))
	foundError := false
	audited := make(map[string][]record, len(selected))
	for kind, records := range selected {
		for _, result := range records {
			gaps := historyGaps(c, result.Workflow, result.Run)
			if len(gaps) != 11 {
				foundError = true
			}
			audited[kind] = append(audited[kind], record{result, gaps})
		}
	}
	capacityWrite(output, audited)
	if foundError {
		return 1
	}
	return 0
}

func capacityWrite(path string, value interface{}) {
	file, err := os.Create(path)
	capacityMust(err)
	capacityMust(json.NewEncoder(file).Encode(value))
	capacityMust(file.Close())
}

func capacityMust(err error) {
	if err != nil {
		panic(err)
	}
}
