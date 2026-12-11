package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func emit(fields ...any) {
	row := make(map[string]any, len(fields)/2)
	for i := 0; i < len(fields); i += 2 {
		row[fields[i].(string)] = fields[i+1]
	}
	must(json.NewEncoder(os.Stdout).Encode(row))
}

func cpuMillis() float64 {
	var usage syscall.Rusage
	must(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e6
}

type replayLane struct {
	journal *journal
	gate    sync.Mutex
}

type completion struct {
	latency time.Duration
	at      time.Duration
}

func diskStat() []uint64 {
	raw, err := os.ReadFile(os.Getenv("DURABLE_IO_DISK_STAT"))
	must(err)
	fields := strings.Fields(string(raw))
	stats := make([]uint64, len(fields))
	for i, field := range fields {
		stats[i], err = strconv.ParseUint(field, 10, 64)
		must(err)
	}
	if len(stats) < 17 {
		panic("expected Linux block stats including flush counters")
	}
	return stats
}

// /proc/stat includes all runnable work on the two selected logical CPUs,
// including IRQs, filesystem workers and background work on those CPUs.
func systemCPUTicks() (selected, guest [8]uint64) {
	raw, err := os.ReadFile("/proc/stat")
	must(err)
	wanted := strings.Split(os.Getenv("DURABLE_IO_CPUS"), ",")
	require(len(wanted), 2)
	matched := 0
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 9 {
			continue
		}
		switch fields[0] {
		case "cpu":
			for i := range guest {
				guest[i], err = strconv.ParseUint(fields[i+1], 10, 64)
				must(err)
			}
		case "cpu" + wanted[0], "cpu" + wanted[1]:
			matched++
			for i := range selected {
				value, err := strconv.ParseUint(fields[i+1], 10, 64)
				must(err)
				selected[i] += value
			}
		}
	}
	require(matched, 2)
	return selected, guest
}

func workerAffinities() []string {
	paths, err := filepath.Glob("/proc/self/task/*/status")
	must(err)
	affinities := make([]string, 0)
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			continue
		}
		must(err)
		lines := strings.Split(string(raw), "\n")
		if !strings.HasPrefix(lines[0], "Name:\tiou-wrk") {
			continue
		}
		for _, line := range lines {
			if label, cpus, found := strings.Cut(line, ":"); found && label == "Cpus_allowed_list" {
				affinities = append(affinities, strings.TrimSpace(cpus))
			}
		}
	}
	sort.Strings(affinities)
	return affinities
}

func replay(root, tag string, mode durability, shards, clients, total int, interval time.Duration) {
	if mode == queued {
		activeRing = startRing(false)
	}
	dir, err := os.MkdirTemp(root, "measure-")
	must(err)
	defer os.RemoveAll(dir)
	lanes := make([]replayLane, shards)
	for i := range lanes {
		lanes[i].journal = opened(filepath.Join(dir, fmt.Sprintf("shard-%d", i)), mode, shards)
	}
	samples := make([][]completion, clients)
	var next atomic.Uint32
	var workers sync.WaitGroup
	var inflight atomic.Int32
	done := make(chan struct{})
	depth := make(chan []int, 1)
	go func() {
		counts := make([]int, shards+1)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				counts[inflight.Load()]++
			case <-done:
				depth <- counts
				return
			}
		}
	}()
	diskBefore := diskStat()
	systemBefore, guestBefore := systemCPUTicks()
	cpu := cpuMillis()
	start := time.Now()
	for i := 0; i < clients; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			frame := make([]byte, slot)
			for total > 0 || time.Since(start) < interval {
				key := next.Add(1) - 1
				if total > 0 && uint64(key) >= uint64(total) {
					return
				}
				lane := &lanes[key%uint32(shards)]
				before := time.Now()
				for step := byte(1); step <= 6; step++ {
					for _, op := range [...]operation{{appendNode, step, key, 0}, {execution, step, key, 7}} {
						lane.gate.Lock()
						inflight.Add(1)
						status := lane.journal.commit(op, frame)
						inflight.Add(-1)
						lane.gate.Unlock()
						if status != "ok" {
							panic(status)
						}
					}
				}
				end := time.Now()
				samples[i] = append(samples[i], completion{end.Sub(before), end.Sub(start)})
			}
		}()
	}
	workers.Wait()
	elapsed := time.Since(start)
	cpu = cpuMillis() - cpu
	close(done)
	histogram := <-depth
	diskAfter := diskStat()
	systemAfter, guestAfter := systemCPUTicks()
	ioWorkers := workerAffinities()
	hz, err := strconv.Atoi(os.Getenv("DURABLE_IO_CLK_TCK"))
	must(err)
	latencies := make([]time.Duration, 0, total)
	buckets := make([]int, int(elapsed/time.Second)+1)
	middle := 0
	for _, client := range samples {
		for _, sample := range client {
			latencies = append(latencies, sample.latency)
			buckets[sample.at/time.Second]++
			if sample.at >= elapsed/4 && sample.at < 3*elapsed/4 {
				middle++
			}
		}
	}
	count := len(latencies)
	if count == 0 || (total > 0 && total != count) {
		panic("unexpected completion count")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	percentile := func(p int) float64 {
		rank := (p*count+99)/100 - 1
		return float64(latencies[rank]) / float64(time.Millisecond)
	}
	ioStats := map[string]int{}
	if mode == queued {
		activeRing.close()
		ioStats = map[string]int{
			"sqes": activeRing.submitted, "cqes": activeRing.completed, "submit_reap_calls": activeRing.batches,
			"peak_submit": activeRing.peakSubmit, "peak_reap": activeRing.peakReap,
			"submit_and_wait_attempts": activeRing.enterAttempts,
		}
	}
	var writes, bytes, flushes uint64
	recovered := 0
	for i := range lanes {
		j := lanes[i].journal
		writes += j.writes
		bytes += j.bytes
		flushes += j.syncs
		path := j.file.Name()
		must(j.file.Close())
		reopened, err := openJournal(path, false, mode, shards)
		must(err)
		for workflow, state := range reopened.state.workflows {
			if int(workflow%uint32(shards)) != i || int(workflow) >= count || state != (workflowState{nodes: 126, executed: 6}) {
				panic(fmt.Sprintf("unexpected recovered workflow %d: %+v", workflow, state))
			}
			recovered++
		}
		must(reopened.file.Close())
	}
	require(recovered, count)
	operations := 12 * count
	require(writes, uint64(operations))
	require(bytes, uint64(operations*slot))
	expectedFlushes := 0
	if mode == barrier {
		expectedFlushes = operations
	}
	require(flushes, uint64(expectedFlushes))
	if mode == queued {
		require(ioStats["sqes"], operations)
		require(ioStats["cqes"], operations)
	}
	cpuPerEcho := cpu / float64(count)
	var cpuByCategory, guestByCategory [8]float64
	for i := range cpuByCategory {
		// Linux iowait can decrease. Clamp individual deltas without treating
		// idle or iowait as compute.
		delta := int64(systemAfter[i]) - int64(systemBefore[i])
		guestDelta := int64(guestAfter[i]) - int64(guestBefore[i])
		cpuByCategory[i] = 1000 * float64(max(0, delta)) / float64(hz*count)
		guestByCategory[i] = 1000 * float64(max(0, guestDelta)) / float64(hz*count)
	}
	systemCpu := cpuByCategory[2] + cpuByCategory[5] + cpuByCategory[6]
	totalCpu := systemCpu + cpuByCategory[0] + cpuByCategory[1]
	guestSystemCpu := guestByCategory[2] + guestByCategory[5] + guestByCategory[6]
	guestCpu := guestSystemCpu + guestByCategory[0] + guestByCategory[1]
	const target = 3899
	const cpuBudgetMs = 2000.0 / target
	emit("case", "replay", "tag", tag, "arm", mode, "clients", clients, "shards", shards, "completions", count,
		"seconds", elapsed.Seconds(), "workflow_per_s", float64(count)/elapsed.Seconds(),
		"operations_per_s", float64(operations)/elapsed.Seconds(), "target_operations_per_s", 12*target,
		"middle_half_workflow_per_s", float64(middle)/(elapsed.Seconds()/2), "completions_by_elapsed_second", buckets,
		"cpu_ms_per_workflow", cpuPerEcho, "p50_ms", percentile(50), "p95_ms", percentile(95), "p99_ms", percentile(99),
		"write_completions", writes, "uring", ioStats, "io_wq_worker_affinities", ioWorkers,
		"selected_cpu_ids", os.Getenv("DURABLE_IO_CPUS"), "selected_cpu_busy_ms_per_workflow", totalCpu,
		"selected_cpu_system_irq_softirq_ms_per_workflow", systemCpu,
		"guest_cpu_busy_ms_per_workflow", guestCpu, "guest_cpu_system_irq_softirq_ms_per_workflow", guestSystemCpu,
		"selected_cpu_ms_per_workflow_user_nice_system_idle_iowait_irq_softirq_steal", cpuByCategory, "fdatasyncs", flushes, "journal_bytes", bytes, "journal_bytes_per_workflow", 12*slot,
		"device_writes", diskAfter[4]-diskBefore[4], "device_write_bytes", 512*(diskAfter[6]-diskBefore[6]),
		"device_flushes", diskAfter[15]-diskBefore[15], "inflight_10ms_samples", histogram,
		"remaining_cpu_ms_per_target_echo", cpuBudgetMs-cpuPerEcho, "replay_cpu_only_ceiling_workflow_per_s", 2000/cpuPerEcho)
}

func main() {
	mode, root := os.Args[1], os.Args[2]
	if mode == "child" {
		arm := durability(os.Args[3])
		if arm == queued {
			activeRing = startRing(false)
		}
		crashChild(root, arm, os.Args[4])
		return
	}
	must(os.MkdirAll(root, 0700))
	require(runtime.GOMAXPROCS(0), 2)
	switch mode {
	case "faults":
		activeRing = startRing(false)
		defer activeRing.close()
		for _, arm := range []durability{dsync, queued} {
			dir := filepath.Join(root, string(arm))
			must(os.Mkdir(dir, 0700))
			faults(dir, arm)
			crashes(dir, arm)
			if arm == queued {
				failedCQE(dir)
				shortCQE(dir)
			}
		}
	case "trace":
		trace(root, durability(os.Args[3]))
	case "measure":
		for index, arm := range []durability{dsync, queued, queued, dsync} {
			replay(root, fmt.Sprintf("depth-%d", index+1), arm, 32, 64, 0, 12*time.Second)
		}
	default:
		panic(mode)
	}
}
