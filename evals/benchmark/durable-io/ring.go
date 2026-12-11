package main

/*
#cgo pkg-config: liburing
#cgo CFLAGS: -Wall -Wextra -Werror
#include "ring.h"
*/
import "C"

import (
	"fmt"
	"runtime"
	"syscall"
	"unsafe"
)

type writeRequest struct {
	fd     int
	data   []byte
	offset int64
	result chan int
}

type queuedWriter struct {
	input chan writeRequest
	done  chan struct{}

	// Only the ring owner writes these counters. Read after close.
	submitted, completed, batches, enterAttempts, peakSubmit, peakReap int
}

var activeRing *queuedWriter

func startRing(trace bool) *queuedWriter {
	ring := &queuedWriter{
		input: make(chan writeRequest, C.ring_depth),
		done:  make(chan struct{}),
	}
	started := make(chan error, 1)
	go ring.run(started, trace)
	must(<-started)
	return ring
}

func (ring *queuedWriter) close() {
	close(ring.input)
	<-ring.done
	require(ring.submitted, ring.completed)
}

func (ring *queuedWriter) writer(fd int) func(operation, []byte, int64) (int, error) {
	result := make(chan int, 1) // One outstanding operation per shard journal.
	return func(_ operation, data []byte, offset int64) (int, error) {
		return ring.write(fd, data, offset, result)
	}
}

func (ring *queuedWriter) write(fd int, data []byte, offset int64, result chan int) (int, error) {
	// The kernel can retain this pointer from SQE submission through the CQE.
	var pin runtime.Pinner
	pin.Pin(&data[0])
	ring.input <- writeRequest{fd, data, offset, result}
	n := <-result
	pin.Unpin()
	if n < 0 {
		return -1, syscall.Errno(-n)
	}
	return n, nil
}

func (ring *queuedWriter) run(started chan<- error, trace bool) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	defer close(ring.done)
	var status C.int
	var tracing C.int
	if trace {
		tracing = 1
	}
	handle := C.new_ring(&status, tracing)
	if handle == nil {
		started <- fmt.Errorf("io_uring setup or io-wq CPU affinity: %w", syscall.Errno(-status))
		return
	}
	defer C.delete_ring(handle)
	started <- nil

	inflight := make(map[uint64]chan int, C.ring_depth)
	var nextID uint64
	var batch [C.ring_depth]C.struct_request
	var results [C.ring_depth]C.struct_result
	queue := func(req writeRequest, index int) {
		nextID++
		inflight[nextID] = req.result
		batch[index] = C.struct_request{
			data: unsafe.Pointer(&req.data[0]), id: C.uint64_t(nextID),
			offset: C.int64_t(req.offset), fd: C.int(req.fd), length: C.uint(len(req.data)),
		}
	}

	input := ring.input
	for input != nil || len(inflight) != 0 {
		count := 0
		if len(inflight) == 0 {
			req, open := <-input
			if !open {
				return
			}
			queue(req, count)
			count++
		}
	drain:
		for input != nil && len(inflight) < C.ring_depth {
			select {
			case req, open := <-input:
				if !open {
					input = nil
					break drain
				}
				queue(req, count)
				count++
			default:
				break drain
			}
		}
		var attempts C.uint
		n := int(C.ring_step(handle, &batch[0], C.uint(count), &results[0], &attempts, tracing))
		clear(batch[:count]) // No stale Go pointers after an operation can unpin.
		if n <= 0 {
			panic(fmt.Sprintf("io_uring submit/reap returned %d", n))
		}
		ring.batches++
		ring.enterAttempts += int(attempts)
		ring.submitted += count
		ring.completed += n
		ring.peakSubmit = max(ring.peakSubmit, count)
		ring.peakReap = max(ring.peakReap, n)
		for _, result := range results[:n] {
			id := uint64(result.id)
			waiter, exists := inflight[id]
			if !exists {
				panic(fmt.Sprintf("unexpected CQE id %d", id))
			}
			delete(inflight, id)
			waiter <- int(result.res)
		}
	}
}
