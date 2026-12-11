// This standalone replay implements a subset of History's persistence boundaries.
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

const (
	slot       = 4096
	header     = 24
	appendNode = 1
	execution  = 2
	renew      = 3
	baseShards = 4
)

var (
	magic        = []byte("CAD-EV01")
	trailer      = []byte("CAD-END!")
	crc          = crc32.MakeTable(crc32.Castagnoli)
	historyBytes = bytes.Repeat([]byte("h"), 640)
	stateBytes   = bytes.Repeat([]byte("s"), 1200)
	taskBytes    = bytes.Repeat([]byte("t"), 256)
)

type operation struct {
	kind, step byte
	workflow   uint32
	fence      uint64
}

func (op operation) size() int {
	switch op.kind {
	case appendNode:
		if op.step == 1 {
			return 640 + 160
		}
		return 640
	case execution:
		if op.step == 1 || op.step == 3 {
			return 1200 + 256 + 256
		}
		return 1200 + 256
	default:
		return 0
	}
}

func (op operation) encode(frame []byte) {
	copy(frame, magic)
	frame[8], frame[9] = op.kind, op.step
	binary.LittleEndian.PutUint16(frame[10:], uint16(op.size()))
	binary.LittleEndian.PutUint32(frame[12:], op.workflow)
	binary.LittleEndian.PutUint64(frame[16:], op.fence)
	if op.kind == appendNode {
		copy(frame[header:], historyBytes)
		if op.step == 1 {
			copy(frame[header+640:], stateBytes[:160])
		}
	}
	if op.kind == execution {
		copy(frame[header:], stateBytes)
		copy(frame[header+1200:], taskBytes)
		if op.step == 1 || op.step == 3 {
			copy(frame[header+1456:], taskBytes)
		}
	}
	end := header + op.size()
	binary.LittleEndian.PutUint32(frame[end:], crc32.Checksum(frame[:end], crc))
	copy(frame[slot-len(trailer):], trailer)
}

func decode(frame []byte) (operation, error) {
	op := operation{
		kind: frame[8], step: frame[9],
		workflow: binary.LittleEndian.Uint32(frame[12:]),
		fence:    binary.LittleEndian.Uint64(frame[16:]),
	}
	end := header + op.size()
	if !bytes.Equal(frame[:8], magic) || !bytes.Equal(frame[slot-len(trailer):], trailer) ||
		(op.kind != appendNode && op.kind != execution && op.kind != renew) ||
		int(binary.LittleEndian.Uint16(frame[10:])) != op.size() ||
		binary.LittleEndian.Uint32(frame[end:]) != crc32.Checksum(frame[:end], crc) {
		return operation{}, errors.New("invalid complete frame")
	}
	return op, nil
}

type workflowState struct {
	nodes    byte
	executed byte
}

type view struct {
	ranges    []uint64
	workflows map[uint32]workflowState
}

func newView(shards int) view {
	ranges := make([]uint64, shards)
	for i := range ranges {
		ranges[i] = 7
	}
	return view{ranges: ranges, workflows: make(map[uint32]workflowState)}
}

func (v view) shard(op operation) uint32 { return op.workflow % uint32(len(v.ranges)) }

func (v view) validate(op operation) string {
	if op.kind == renew {
		if op.step != 0 || op.fence != v.ranges[v.shard(op)]+1 {
			return "fence"
		}
		return ""
	}
	if op.step < 1 || op.step > 6 {
		return "bad step"
	}
	state := v.workflows[op.workflow]
	if op.kind == appendNode {
		if state.nodes&(1<<op.step) != 0 {
			return "duplicate"
		}
		if op.step > 1 && state.nodes&2 == 0 {
			return "missing branch"
		}
		return ""
	}
	if op.fence != v.ranges[v.shard(op)] {
		return "fence"
	}
	if state.executed+1 != op.step || state.nodes&(1<<op.step) == 0 {
		return "condition"
	}
	return ""
}

func (v *view) apply(op operation) {
	if op.kind == renew {
		v.ranges[v.shard(op)] = op.fence
		return
	}
	state := v.workflows[op.workflow]
	if op.kind == appendNode {
		state.nodes |= 1 << op.step
	} else {
		state.executed = op.step
	}
	v.workflows[op.workflow] = state
}

type durability string

const (
	barrier durability = "fdatasync"
	dsync   durability = "odsync"
	queued  durability = "uring_odsync"
)

type journal struct {
	mode    durability
	writes  uint64
	bytes   uint64
	file    *os.File
	state   view
	offset  int64
	stopped bool
	syncs   uint64
	write   func(operation, []byte, int64) (int, error)
	flush   func() error
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func openJournal(path string, recoverTail bool, mode durability, shards int) (*journal, error) {
	flags := os.O_CREATE | os.O_RDWR
	if mode != barrier {
		flags |= syscall.O_DSYNC
	}
	file, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, err
	}
	j := &journal{file: file, state: newView(shards), mode: mode}
	actual, _, errno := syscall.Syscall(syscall.SYS_FCNTL, file.Fd(), syscall.F_GETFL, 0)
	if errno != 0 || (actual&syscall.O_DSYNC != 0) != (mode != barrier) {
		file.Close()
		return nil, fmt.Errorf("F_GETFL: wanted %s, got %#x (%v)", mode, actual, errno)
	}
	j.write = func(_ operation, frame []byte, off int64) (int, error) {
		return syscall.Pwrite(int(file.Fd()), frame, off)
	}
	if mode == queued {
		j.write = activeRing.writer(int(file.Fd()))
	}
	j.flush = func() error { return syscall.Fdatasync(int(file.Fd())) }
	if err := j.recover(recoverTail); err != nil {
		file.Close()
		return nil, err
	}
	return j, nil
}

func (j *journal) recover(recoverTail bool) error {
	// The controller provides exclusive, single-writer ownership of each file.
	// Durably link newly created files and anchor any valid recovered prefix before serving.
	frame := make([]byte, slot)
	for {
		n, err := j.file.ReadAt(frame, j.offset)
		if errors.Is(err, io.EOF) {
			if n > 0 {
				if !recoverTail {
					return fmt.Errorf("short tail at %d", j.offset)
				}
				if err := j.file.Truncate(j.offset); err != nil {
					return err
				}
			}
			break
		}
		if err != nil {
			return err
		}
		op, err := decode(frame)
		if err != nil {
			return fmt.Errorf("offset %d: %w", j.offset, err)
		}
		if status := j.state.validate(op); status != "" {
			return fmt.Errorf("offset %d: replay %v: %s", j.offset, op, status)
		}
		j.state.apply(op)
		j.offset += slot
	}
	if err := j.flush(); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(j.file.Name()))
}

// stage writes a frame at a private offset. Only a fault injector can certify
// zero bytes touched on EIO. The real syscall path treats EIO as ambiguous.
var knownUnwritten = errors.New("injected EIO before pwrite")

func (j *journal) stage(op operation, frame []byte) string {
	if j.stopped {
		return "stopped"
	}
	op.encode(frame)
	for written := 0; written < slot; {
		n, err := j.write(op, frame[written:], j.offset+int64(written))
		j.writes++
		if n > 0 {
			j.bytes += uint64(n)
		}
		if errors.Is(err, syscall.EINTR) && n <= 0 {
			continue
		}
		if written == 0 && n == 0 && errors.Is(err, knownUnwritten) {
			return "write EIO"
		}
		if err != nil || n <= 0 {
			j.stopped = true
			return "unknown write"
		}
		written += n
	}
	j.offset += slot
	return ""
}

func (j *journal) sync() error {
	j.syncs++
	return j.flush()
}

func (j *journal) commit(op operation, frame []byte) string {
	if j.stopped {
		return "stopped"
	}
	if status := j.state.validate(op); status != "" {
		return status
	}
	if status := j.stage(op, frame); status != "" {
		return status
	}
	if j.mode == barrier && j.sync() != nil {
		j.stopped = true
		return "unknown sync"
	}
	j.state.apply(op)
	return "ok"
}
