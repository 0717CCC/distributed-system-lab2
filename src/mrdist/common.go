// Package mrdist is the distributed version of the MapReduce lab
// (advanced part, DESIGN.md sections 3–6).
//
// Differences from the basic part (package mr):
//   - RPC runs over TCP, and every worker also runs an RPC server that
//     serves its intermediate files to reducers (no shared file system).
//   - The user uploads the input files to the coordinator; Map tasks carry
//     the file content; Reduce outputs are uploaded back to the coordinator.
//   - Workers send heartbeats with task progress; the coordinator detects
//     dead workers, re-executes lost Map output, persists its state for
//     restarts, and can speculatively re-execute slow tasks.
package mrdist

import (
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"path/filepath"
	"strings"

	"6.5840/mr"
)

// KeyValue is a type alias (note the "="), not a new type: the plugins in
// mrapps/ return []mr.KeyValue, and the worker's type assertion on the
// plugin's Map function only succeeds with exactly that type.
type KeyValue = mr.KeyValue

// MapFunc and ReduceFunc are the signatures of the plugin functions.
type MapFunc = func(string, string) []mr.KeyValue
type ReduceFunc = func(string, []string) string

// TaskType tells a worker what to do. It starts at 1 because gob does not
// transmit zero values: a meaningful value is never 0.
type TaskType int

const (
	MapTask TaskType = iota + 1
	ReduceTask
	WaitTask
	ExitTask
)

func (t TaskType) String() string {
	switch t {
	case MapTask:
		return "map"
	case ReduceTask:
		return "reduce"
	case WaitTask:
		return "wait"
	case ExitTask:
		return "exit"
	}
	return fmt.Sprintf("type(%d)", int(t))
}

// TaskState is the coordinator's view of one task.
type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Completed
)

func (s TaskState) String() string {
	switch s {
	case Idle:
		return "idle"
	case InProgress:
		return "in-progress"
	case Completed:
		return "completed"
	}
	return fmt.Sprintf("state(%d)", int(s))
}

// ihash picks the bucket of a key: ihash(key) % nReduce.
// Same function as in the basic part (FNV-1a), so both parts partition
// identically.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// intermediateName is the file name of bucket y of Map task x.
func intermediateName(x, y int) string { return fmt.Sprintf("mr-%d-%d", x, y) }

// outputName is the file name of the output of Reduce task y.
func outputName(y int) string { return fmt.Sprintf("mr-out-%d", y) }

// logf prints one log line in the form used by the demo:
//
//	15:04:05.000000 [coord] ASSIGN map=3 worker=2 attempt=1
func logf(role, event, format string, args ...interface{}) {
	msg := fmt.Sprintf(format, args...)
	if msg != "" {
		msg = " " + msg
	}
	log.Printf("[%s] %s%s", role, event, msg)
}

func init() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
}

// writeFileAtomic writes data to path so that a reader (or a crash) only
// ever sees the old file or the complete new file:
// temp file in the same directory → write → (fsync) → close → rename.
//
// syncToDisk adds fsync calls. The coordinator uses it for its state and
// outputs, which must survive a machine crash, not only a process crash.
// The temp file name starts with "tmp-" so it never matches "mr-out*".
func writeFileAtomic(path string, data []byte, syncToDisk bool) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "tmp-"+filepath.Base(path)+"-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() { tmp.Close(); os.Remove(tmpName) }

	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if syncToDisk {
		if err := tmp.Sync(); err != nil {
			cleanup()
			return err
		}
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		os.Remove(tmpName)
		return err
	}
	if syncToDisk {
		// Make the rename itself durable (the directory entry).
		if d, err := os.Open(dir); err == nil {
			d.Sync()
			d.Close()
		}
	}
	return nil
}

// cleanTempFiles removes leftover "tmp-*" files in dir (from a crash).
func cleanTempFiles(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "tmp-") {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}
