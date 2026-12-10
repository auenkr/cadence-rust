package main

import (
	"bufio"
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

func opened(path string) *journal {
	j, err := openJournal(path, true)
	must(err)
	return j
}

func reopened(path string, expected view) {
	for i := 0; i < 2; i++ {
		j := opened(path)
		require(j.state, expected)
		must(j.file.Close())
	}
}

func fault(root string) {
	a := operation{appendNode, 1, 1, 0}
	b := operation{appendNode, 1, 2, 0}
	c := operation{appendNode, 1, 3, 0}
	aMutation := operation{execution, 1, 1, 7}
	bMutation := operation{execution, 1, 2, 7}
	onlyA := newView()
	onlyA.apply(a)

	path := filepath.Join(root, "semantic")
	j := opened(path)
	frame := make([]byte, slot)
	require(j.commit(aMutation, frame), "condition")
	require(j.commit(a, frame), "ok")
	require(j.commit(a, frame), "duplicate")
	require(j.commit(b, frame), "ok")
	require(j.commit(operation{renew, 0, 2, 8}, frame), "ok")
	require(j.commit(bMutation, frame), "fence")
	require(j.commit(aMutation, frame), "ok")
	require(j.commit(aMutation, frame), "condition")
	require(j.commit(operation{execution, 2, 1, 7}, frame), "condition")
	require(j.state.workflows[2], workflowState{nodes: 2})
	require(j.state.workflows[1], workflowState{nodes: 2, executed: 1})
	require(j.syncs, uint64(4))
	expected := j.state
	must(j.file.Close())
	reopened(path, expected)
	emit("case", "ordering_fence_duplicate", "initial_b_retained", true, "mutation_b", "fence", "mutation_a", "ok")

	path = filepath.Join(root, "write-eio")
	j = opened(path)
	write := j.write
	hits := 0
	j.write = func(op operation, data []byte, off int64) (int, error) {
		if op == b {
			hits++
			return 0, knownUnwritten
		}
		return write(op, data, off)
	}
	require(j.share(a, b, c), []string{"ok", "write EIO", "ok"})
	require(hits, 1)
	require(j.syncs, uint64(1))
	expected = newView()
	expected.apply(a)
	expected.apply(c)
	require(j.state, expected)
	must(j.file.Close())
	reopened(path, expected)
	emit("case", "targeted_b_write_eio", "arm", "shared", "statuses", []string{"ok", "write EIO", "ok"}, "syncs", 1)

	path = filepath.Join(root, "short-retry")
	j = opened(path)
	write = j.write
	hits = 0
	j.write = func(op operation, data []byte, off int64) (int, error) {
		if op == b && len(data) == slot {
			hits++
			return write(op, data[:137], off)
		}
		return write(op, data, off)
	}
	require(j.share(a, b), []string{"ok", "ok"})
	require(hits, 1)
	expected = newView()
	expected.apply(a)
	expected.apply(b)
	must(j.file.Close())
	reopened(path, expected)
	emit("case", "short_write_retry", "arm", "shared", "statuses", []string{"ok", "ok"})

	path = filepath.Join(root, "partial-then-eio")
	j = opened(path)
	write = j.write
	hits = 0
	j.write = func(op operation, data []byte, off int64) (int, error) {
		if op == b {
			hits++
			if len(data) == slot {
				return write(op, data[:137], off)
			}
			return -1, syscall.EIO
		}
		return write(op, data, off)
	}
	require(j.share(a, b, c), []string{"ok", "unknown write", "stopped"})
	require(hits, 2)
	require(j.state, onlyA)
	info, err := j.file.Stat()
	must(err)
	require(info.Size(), int64(slot+137))
	must(j.file.Close())
	reopened(path, onlyA)
	j = opened(path)
	require(j.commit(b, frame), "ok")
	must(j.file.Close())
	expected = newView()
	expected.apply(a)
	expected.apply(b)
	reopened(path, expected)
	emit("case", "partial_b_then_eio", "arm", "shared", "statuses", []string{"ok", "unknown write", "stopped"}, "b_retry", "ok")

	// The injector delivers the same file-level EIO in two worlds. In the first,
	// an independent A reached storage and B's frame was lost. In the second,
	// neither frame reached storage. The writer has the same inputs in both.
	for _, keepA := range []bool{true, false} {
		path = filepath.Join(root, fmt.Sprintf("shared-sync-eio-%t", keepA))
		j = opened(path)
		realFlush := j.flush
		j.flush = func() error {
			require(j.state, newView())
			end := int64(0)
			if keepA {
				end = slot
			}
			must(j.file.Truncate(end))
			must(realFlush())
			return syscall.EIO
		}
		statuses := j.share(a, b)
		require(statuses, []string{"unknown sync", "unknown sync"})
		require(j.commit(c, frame), "stopped")
		require(j.state, newView())
		must(j.file.Close())
		expected = newView()
		if keepA {
			expected = onlyA
		}
		reopened(path, expected)
		emit("case", "sync_eio_counterexample", "arm", "shared", "statuses", statuses, "a_recovered", keepA, "b_recovered", false)
	}

	for _, kind := range []string{"write", "sync"} {
		pathA := filepath.Join(root, "isolated-"+kind+"-a")
		pathB := filepath.Join(root, "isolated-"+kind+"-b")
		ja, jb := opened(pathA), opened(pathB)
		bReachedFault, aAcknowledged := make(chan struct{}), make(chan struct{})
		awaitA := func() {
			close(bReachedFault)
			<-aAcknowledged
		}
		if kind == "write" {
			jb.write = func(op operation, data []byte, off int64) (int, error) {
				require(op, b)
				awaitA()
				return -1, syscall.EIO
			}
		} else {
			flush := jb.flush
			jb.flush = func() error {
				require(jb.state, newView())
				awaitA()
				// Keep the complete frame, modeling an ambiguous failure after data landed.
				must(flush())
				return syscall.EIO
			}
		}
		bResult := make(chan string, 1)
		go func() { bResult <- jb.commit(b, make([]byte, slot)) }()
		<-bReachedFault
		require(ja.commit(a, frame), "ok")
		close(aAcknowledged)
		status := <-bResult
		require(status, "unknown "+kind)
		require(jb.state, newView())
		must(ja.file.Close())
		must(jb.file.Close())
		reopened(pathA, onlyA)
		expected = newView()
		if kind == "sync" {
			expected.apply(b)
		}
		reopened(pathB, expected)
		emit("case", "targeted_b_"+kind+"_eio", "arm", "independent_files", "statuses", []string{"ok", status}, "b_recovered", kind == "sync")
	}

	for _, corrupt := range []int64{header, slot + header} {
		path = filepath.Join(root, fmt.Sprintf("damaged-slot-%d", corrupt))
		j = opened(path)
		require(j.commit(a, frame), "ok")
		require(j.commit(b, frame), "ok")
		_, err = j.file.WriteAt([]byte{0}, corrupt)
		must(err)
		must(j.file.Close())
		j, err = openJournal(path, true)
		if err == nil {
			j.file.Close()
			panic("corrupt complete slot must fail closed")
		}
		emit("case", "corrupt_complete_slot", "tail", corrupt >= slot, "action", "fail_closed")
	}
}

func crashChild(path, point string) {
	j := opened(path)
	frame := make([]byte, slot)
	a := operation{appendNode, 1, 1, 0}
	b := operation{appendNode, 1, 2, 0}
	require(j.commit(a, frame), "ok")
	fmt.Println("ack-a")

	stop := func() {
		fmt.Println(point)
		must(syscall.Kill(os.Getpid(), syscall.SIGSTOP))
		panic("child must be killed at checkpoint")
	}
	switch point {
	case "before_write":
		stop()
	case "partial_tail":
		write := j.write
		j.write = func(op operation, data []byte, off int64) (int, error) {
			n, err := write(op, data[:137], off)
			must(err)
			require(n, 137)
			stop()
			return 0, nil
		}
	case "complete_before_sync":
		j.flush = func() error {
			stop()
			return nil
		}
	case "after_sync_before_ack":
		flush := j.flush
		j.flush = func() error {
			must(flush())
			stop()
			return nil
		}
	default:
		panic(point)
	}
	j.commit(b, frame)
	panic("missed checkpoint")
}

func crashes(root string) {
	for _, point := range []string{"before_write", "partial_tail", "complete_before_sync", "after_sync_before_ack"} {
		path := filepath.Join(root, "kill-"+point)
		child := exec.Command(os.Args[0], "child", path, point)
		child.Stderr = os.Stderr
		out, err := child.StdoutPipe()
		must(err)
		must(child.Start())
		defer child.Process.Kill()
		lines := bufio.NewScanner(out)
		require(lines.Scan(), true)
		require(lines.Text(), "ack-a")
		require(lines.Scan(), true)
		require(lines.Text(), point)
		var status syscall.WaitStatus
		_, err = syscall.Wait4(child.Process.Pid, &status, syscall.WUNTRACED, nil)
		must(err)
		require(status.StopSignal(), syscall.SIGSTOP)
		must(child.Process.Kill())
		err = child.Wait()
		require(err.(*exec.ExitError).Sys().(syscall.WaitStatus).Signal(), syscall.SIGKILL)
		expected := newView()
		expected.apply(operation{appendNode, 1, 1, 0})
		if point == "complete_before_sync" || point == "after_sync_before_ack" {
			expected.apply(operation{appendNode, 1, 2, 0})
		}
		reopened(path, expected)
		j := opened(path)
		retry := j.commit(operation{appendNode, 1, 2, 0}, make([]byte, slot))
		if _, present := expected.workflows[2]; present {
			require(retry, "duplicate")
		} else {
			require(retry, "ok")
		}
		must(j.file.Close())
		emit("case", "sigkill", "point", point, "acknowledged", []string{"a"}, "b_recovered", retry == "duplicate", "b_retry", retry)
	}
}
