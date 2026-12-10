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
	shards     = 4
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

func (op operation) shard() uint32 { return op.workflow % shards }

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
	ranges    [shards]uint64
	workflows map[uint32]workflowState
}

func newView() view {
	return view{ranges: [shards]uint64{7, 7, 7, 7}, workflows: make(map[uint32]workflowState)}
}

func (v view) validate(op operation) string {
	if op.kind == renew {
		if op.step != 0 || op.fence != v.ranges[op.shard()]+1 {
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
	if op.fence != v.ranges[op.shard()] {
		return "fence"
	}
	if state.executed+1 != op.step || state.nodes&(1<<op.step) == 0 {
		return "condition"
	}
	return ""
}

func (v *view) apply(op operation) {
	if op.kind == renew {
		v.ranges[op.shard()] = op.fence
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

type journal struct {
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

func openJournal(path string, recoverTail bool) (*journal, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	j := &journal{file: file, state: newView()}
	j.write = func(_ operation, frame []byte, off int64) (int, error) {
		return syscall.Pwrite(int(file.Fd()), frame, off)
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
	if j.sync() != nil {
		j.stopped = true
		return "unknown sync"
	}
	j.state.apply(op)
	return "ok"
}

// share demonstrates the strongest result available from a single shared
// barrier for disjoint records. No dependency may cross within this cohort.
func (j *journal) share(ops ...operation) []string {
	frame := make([]byte, slot)
	statuses := make([]string, len(ops))
	accepted := make([]int, 0, len(ops))
	keys := make(map[uint32]bool)
	for i, op := range ops {
		if op.kind == renew || keys[op.workflow] {
			panic("cohort must have disjoint workflow keys and no fence renewal")
		}
		keys[op.workflow] = true
		statuses[i] = j.state.validate(op)
		if statuses[i] == "" {
			statuses[i] = j.stage(op, frame)
			if statuses[i] == "" {
				accepted = append(accepted, i)
			}
		}
	}
	if len(accepted) > 0 {
		if j.sync() != nil {
			j.stopped = true
			for _, i := range accepted {
				statuses[i] = "unknown sync"
			}
		} else {
			for _, i := range accepted {
				j.state.apply(ops[i])
				statuses[i] = "ok"
			}
		}
	}
	return statuses
}
