package main

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"syscall"
)

func require(got, want any) {
	if !reflect.DeepEqual(got, want) {
		panic(fmt.Sprintf("got %#v, want %#v", got, want))
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func opened(path string, mode durability, shards int) *journal {
	j, err := openJournal(path, true, mode, shards)
	must(err)
	return j
}

func expected(ops ...operation) view {
	v := newView(baseShards)
	for _, op := range ops {
		require(v.validate(op), "")
		v.apply(op)
	}
	return v
}

func reopened(path string, mode durability, want view) {
	for i := 0; i < 2; i++ {
		j := opened(path, mode, baseShards)
		require(j.state, want)
		must(j.file.Close())
	}
}

func faults(root string, mode durability) {
	a := operation{appendNode, 1, 1, 0}
	b := operation{appendNode, 1, 2, 0}
	c := operation{appendNode, 1, 6, 0}
	aMutation := operation{execution, 1, 1, 7}
	bMutation := operation{execution, 1, 2, 7}
	renewB := operation{renew, 0, 2, 8}
	frame := make([]byte, slot)

	pathA := filepath.Join(root, "fence-a")
	pathB := filepath.Join(root, "fence-b")
	ja, jb := opened(pathA, mode, baseShards), opened(pathB, mode, baseShards)
	require(ja.commit(aMutation, frame), "condition")
	require(ja.commit(a, frame), "ok")
	require(ja.commit(a, frame), "duplicate")
	require(jb.commit(b, frame), "ok")
	require(jb.commit(renewB, frame), "ok")
	require(jb.commit(bMutation, frame), "fence")
	require(ja.commit(aMutation, frame), "ok")
	require(ja.commit(aMutation, frame), "condition")
	require(ja.commit(operation{execution, 2, 1, 7}, frame), "condition")
	must(ja.file.Close())
	must(jb.file.Close())
	reopened(pathA, mode, expected(a, aMutation))
	reopened(pathB, mode, expected(b, renewB))
	jb = opened(pathB, mode, baseShards)
	require(jb.commit(bMutation, frame), "fence")
	bMutation.fence = 8
	require(jb.commit(bMutation, frame), "ok")
	must(jb.file.Close())
	reopened(pathB, mode, expected(b, renewB, bMutation))
	emit("case", "ordering_fence_duplicate", "arm", mode, "stale_fence_rejected_after_reopen", true)

	for _, point := range []string{"certified_unwritten", "ambiguous_before_io", "ambiguous_after_durable_io", "short_retry", "short_eio", "full_before_ack"} {
		pathA = filepath.Join(root, point+"-a")
		pathB = filepath.Join(root, point+"-b")
		ja, jb = opened(pathA, mode, baseShards), opened(pathB, mode, baseShards)
		entered, release := make(chan struct{}), make(chan struct{})
		pause := func() {
			require(jb.state, expected())
			close(entered)
			<-release
		}
		write := jb.write
		flush := jb.flush
		if mode == barrier && (point == "ambiguous_after_durable_io" || point == "full_before_ack") {
			jb.flush = func() error {
				must(flush())
				pause()
				if point == "ambiguous_after_durable_io" {
					return syscall.EIO
				}
				return nil
			}
		} else {
			jb.write = func(op operation, data []byte, off int64) (int, error) {
				require(op, b)
				switch point {
				case "certified_unwritten":
					pause()
					return 0, knownUnwritten
				case "ambiguous_before_io":
					pause()
					return -1, syscall.EIO
				case "ambiguous_after_durable_io", "full_before_ack":
					n, err := write(op, data, off)
					must(err)
					require(n, slot)
					pause()
					if point == "ambiguous_after_durable_io" {
						return -1, syscall.EIO
					}
					return n, nil
				case "short_retry", "short_eio":
					if len(data) == slot {
						return write(op, data[:137], off)
					}
					require(off, int64(137))
					require(len(data), slot-137)
					pause()
					if point == "short_eio" {
						return -1, syscall.EIO
					}
					return write(op, data, off)
				}
				panic(point)
			}
		}
		result := make(chan string, 1)
		go func() { result <- jb.commit(b, make([]byte, slot)) }()
		<-entered
		require(ja.commit(a, frame), "ok")
		require(len(result), 0)
		close(release)
		status := <-result
		wantStatus, wantB := "ok", expected(b)
		switch point {
		case "certified_unwritten":
			wantStatus, wantB = "write EIO", expected()
		case "ambiguous_before_io", "short_eio":
			wantStatus, wantB = "unknown write", expected()
		case "ambiguous_after_durable_io":
			wantStatus = "unknown write"
			if mode == barrier {
				wantStatus = "unknown sync"
			}
		}
		require(status, wantStatus)
		if status == "ok" {
			require(jb.state, wantB)
			if point == "short_retry" {
				require(jb.writes, uint64(2))
			}
			require(jb.bytes, uint64(slot))
		} else {
			require(jb.state, expected())
			if status == "write EIO" {
				jb.write = write
				require(jb.commit(c, frame), "ok")
				wantB = expected(c)
			} else {
				require(jb.commit(c, frame), "stopped")
			}
		}
		if point == "short_eio" {
			info, err := jb.file.Stat()
			must(err)
			require(info.Size(), int64(137))
		}
		must(ja.file.Close())
		must(jb.file.Close())
		reopened(pathA, mode, expected(a))
		reopened(pathB, mode, wantB)
		jb = opened(pathB, mode, baseShards)
		retry := jb.commit(b, frame)
		_, present := wantB.workflows[b.workflow]
		if present {
			require(retry, "duplicate")
		} else {
			require(retry, "ok")
		}
		must(jb.file.Close())
		emit("case", point, "arm", mode, "a_acknowledged_while_b_blocked", true, "b_result", status, "b_recovered_before_retry", present, "b_retry", retry)
	}

	// Two independent requests can still share a filesystem/device failure.
	// Supply identical EIO results with different durable outcomes.
	for _, keepA := range []bool{false, true} {
		pathA = filepath.Join(root, fmt.Sprintf("shared-error-%t-a", keepA))
		pathB = filepath.Join(root, fmt.Sprintf("shared-error-%t-b", keepA))
		ja, jb = opened(pathA, mode, baseShards), opened(pathB, mode, baseShards)
		realWrite, realFlush := ja.write, ja.flush
		ja.write = func(op operation, data []byte, off int64) (int, error) {
			if keepA {
				n, err := realWrite(op, data, off)
				must(err)
				require(n, slot)
				if mode == barrier {
					must(realFlush())
				}
			}
			return -1, syscall.EIO
		}
		jb.write = func(operation, []byte, int64) (int, error) { return -1, syscall.EIO }
		var aResult, bResult string
		ended := make(chan struct{})
		go func() {
			aResult = ja.commit(a, make([]byte, slot))
			close(ended)
		}()
		bResult = jb.commit(b, frame)
		<-ended
		require(aResult, "unknown write")
		require(bResult, "unknown write")
		must(ja.file.Close())
		must(jb.file.Close())
		wantA := expected()
		if keepA {
			wantA = expected(a)
		}
		reopened(pathA, mode, wantA)
		reopened(pathB, mode, expected())
		emit("case", "shared_device_eio_model", "arm", mode, "a_result", aResult, "b_result", bResult, "a_recovered", keepA)
	}

	for _, corrupt := range []int64{header, slot + header} {
		path := filepath.Join(root, fmt.Sprintf("damaged-slot-%d", corrupt))
		j := opened(path, mode, baseShards)
		require(j.commit(a, frame), "ok")
		require(j.commit(operation{appendNode, 1, 5, 0}, frame), "ok")
		_, err := j.file.WriteAt([]byte{0}, corrupt)
		must(err)
		must(j.flush())
		must(j.file.Close())
		j, err = openJournal(path, true, mode, baseShards)
		if err == nil {
			j.file.Close()
			panic("corrupt complete slot must fail closed")
		}
		emit("case", "torn_complete_slot", "arm", mode, "tail", corrupt >= slot, "action", "fail_closed")
	}
}

// Match the actual reopened bytes, including removal of a partial tail.
func exactPrefix(path string, ops ...operation) {
	actual, err := os.ReadFile(path)
	must(err)
	want := make([]byte, len(ops)*slot)
	frame := make([]byte, slot)
	for i, op := range ops {
		op.encode(frame)
		copy(want[i*slot:], frame)
	}
	if !bytes.Equal(actual, want) {
		panic(fmt.Sprintf("reopened prefix differs at %s: got %d bytes, want %d", path, len(actual), len(want)))
	}
}

func failedCQE(root string) {
	pathA := filepath.Join(root, "failed-cqe-a")
	pathB := filepath.Join(root, "failed-cqe-b")
	ja, jb := opened(pathA, queued, baseShards), opened(pathB, queued, baseShards)
	a := operation{appendNode, 1, 1, 0}
	b := operation{appendNode, 1, 2, 0}
	readOnly, err := os.Open(pathB)
	must(err)
	received, release := make(chan struct{}), make(chan struct{})
	jb.write = func(op operation, data []byte, off int64) (int, error) {
		n, err := activeRing.write(int(readOnly.Fd()), data, off, make(chan int, 1))
		require(n, -1)
		require(err, error(syscall.EBADF))
		close(received)
		<-release
		return n, err
	}
	outcome := make(chan string, 1)
	go func() { outcome <- jb.commit(b, make([]byte, slot)) }()
	<-received
	require(ja.commit(a, make([]byte, slot)), "ok")
	require(len(outcome), 0)
	close(release)
	require(<-outcome, "unknown write")
	require(jb.commit(b, make([]byte, slot)), "stopped")
	must(readOnly.Close())
	must(ja.file.Close())
	must(jb.file.Close())
	reopened(pathA, queued, expected(a))
	reopened(pathB, queued, expected())
	exactPrefix(pathA, a)
	exactPrefix(pathB)
	emit("case", "failed_cqe", "arm", queued, "cqe_errno", int(syscall.EBADF),
		"a_acknowledged_while_b_outcome_held", true, "b_result", "unknown write")
}

// Use an actual short CQE for a full-length SQE, in addition to the prior
// controlled partial-record cases. Restore the process limit before retry.
func shortCQE(root string) {
	path := filepath.Join(root, "short-cqe")
	j := opened(path, queued, baseShards)
	a := operation{appendNode, 1, 1, 0}
	b := operation{appendNode, 1, 5, 0}
	frame := make([]byte, slot)
	require(j.commit(a, frame), "ok")
	write := j.write
	j.write = func(op operation, data []byte, off int64) (int, error) {
		if off == slot {
			var previous syscall.Rlimit
			must(syscall.Getrlimit(syscall.RLIMIT_FSIZE, &previous))
			limited := previous
			limited.Cur = slot + 137
			must(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &limited))
			n, err := write(op, data, off)
			must(syscall.Setrlimit(syscall.RLIMIT_FSIZE, &previous))
			must(err)
			require(len(data), slot)
			require(n, 137)
			require(j.state, expected(a))
			return n, nil
		}
		require(off, int64(slot+137))
		require(len(data), slot-137)
		return write(op, data, off)
	}
	require(j.commit(b, frame), "ok")
	require(j.writes, uint64(3))
	require(j.bytes, uint64(2*slot))
	must(j.file.Close())
	reopened(path, queued, expected(a, b))
	exactPrefix(path, a, b)
	emit("case", "short_cqe", "arm", queued, "cqe_bytes", 137,
		"first_sqe_bytes", slot, "retry_offset", slot+137, "result", "ok")
}

func crashChild(path string, mode durability, point string) {
	j := opened(path, mode, baseShards)
	frame := make([]byte, slot)
	a := operation{appendNode, 1, 1, 0}
	b := operation{appendNode, 1, 5, 0}
	require(j.commit(a, frame), "ok")
	fmt.Println("ack-a")

	stop := func() {
		fmt.Println(point)
		must(syscall.Kill(os.Getpid(), syscall.SIGSTOP))
		panic("child must be killed at checkpoint")
	}
	write, flush := j.write, j.flush
	switch point {
	case "before_write":
		stop()
	case "partial_tail":
		j.write = func(op operation, data []byte, off int64) (int, error) {
			n, err := write(op, data[:137], off)
			must(err)
			require(n, 137)
			stop()
			return n, nil
		}
	case "complete_before_sync":
		require(mode, barrier)
		j.flush = func() error {
			stop()
			return nil
		}
	case "after_durable_io_before_ack":
		if mode != barrier {
			j.write = func(op operation, data []byte, off int64) (int, error) {
				n, err := write(op, data, off)
				must(err)
				require(n, slot)
				stop()
				return n, nil
			}
		} else {
			j.flush = func() error {
				must(flush())
				stop()
				return nil
			}
		}
	case "after_ack":
		require(j.commit(b, frame), "ok")
		fmt.Println("ack-b")
		stop()
	default:
		panic(point)
	}
	j.commit(b, frame)
	panic("missed checkpoint")
}

func crashes(root string, mode durability) {
	points := []string{"before_write", "partial_tail", "after_durable_io_before_ack", "after_ack"}
	if mode == barrier {
		points = append(points, "complete_before_sync")
	}
	for _, point := range points {
		path := filepath.Join(root, "kill-"+point)
		child := exec.Command(os.Args[0], "child", path, string(mode), point)
		child.Stderr = os.Stderr
		out, err := child.StdoutPipe()
		must(err)
		must(child.Start())
		defer child.Process.Kill()
		lines := bufio.NewScanner(out)
		require(lines.Scan(), true)
		require(lines.Text(), "ack-a")
		if point == "after_ack" {
			require(lines.Scan(), true)
			require(lines.Text(), "ack-b")
		}
		require(lines.Scan(), true)
		require(lines.Text(), point)
		var status syscall.WaitStatus
		_, err = syscall.Wait4(child.Process.Pid, &status, syscall.WUNTRACED, nil)
		must(err)
		require(status.StopSignal(), syscall.SIGSTOP)
		must(child.Process.Kill())
		err = child.Wait()
		require(err.(*exec.ExitError).Sys().(syscall.WaitStatus).Signal(), syscall.SIGKILL)
		a := operation{appendNode, 1, 1, 0}
		b := operation{appendNode, 1, 5, 0}
		keptB := point == "complete_before_sync" || point == "after_durable_io_before_ack" || point == "after_ack"
		want := expected(a)
		if keptB {
			want.apply(b)
		}
		reopened(path, mode, want)
		if keptB {
			exactPrefix(path, a, b)
		} else {
			exactPrefix(path, a)
		}
		j := opened(path, mode, baseShards)
		retry := j.commit(b, make([]byte, slot))
		if keptB {
			require(retry, "duplicate")
		} else {
			require(retry, "ok")
		}
		must(j.file.Close())
		reopened(path, mode, expected(a, b))
		exactPrefix(path, a, b)
		emit("case", "sigkill", "arm", mode, "point", point, "a_recovered", true, "b_acknowledged", point == "after_ack", "b_recovered", keptB, "b_retry", retry)
	}
}

func trace(root string, mode durability) {
	if mode == queued {
		activeRing = startRing(true)
		defer activeRing.close()
	}
	path := filepath.Join(root, "trace-"+string(mode))
	j := opened(path, mode, baseShards)
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, j.file.Fd(), syscall.F_GETFL, 0)
	require(errno, syscall.Errno(0))
	require(flags&syscall.O_DSYNC, uintptr(syscall.O_DSYNC))
	fmt.Fprintf(os.Stderr, "%s F_GETFL=%#x O_DSYNC=%#x\n", mode, flags, syscall.O_DSYNC)
	frame := make([]byte, slot)
	a := operation{appendNode, 1, 1, 0}
	b := operation{execution, 1, 1, 7}
	require(j.commit(a, frame), "ok")
	require(j.commit(b, frame), "ok")
	require(j.writes, uint64(2))
	require(j.bytes, uint64(2*slot))
	require(j.syncs, uint64(0))
	must(j.file.Close())
	exactPrefix(path, a, b)
	fmt.Fprintf(os.Stderr, "%s records=2 bytes=8192 operation_fdatasyncs=0 reopened_exact=true\n", mode)
}
