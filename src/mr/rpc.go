package mr

//
// RPC definitions shared by the coordinator and the workers.
//
// Two RPCs exist (DESIGN.md section 2.2):
//   - Coordinator.GetTask:    a worker asks for work.
//   - Coordinator.ReportTask: a worker reports that a task's files are in place.
//
// RPC rules that shape these types:
//   - Every field name starts with a capital letter. net/rpc encodes with
//     encoding/gob, which silently drops unexported (lowercase) fields.
//   - gob does not send zero-valued fields. That is why TaskType starts at 1:
//     a meaningful value is never 0, so a stale reply can never be mistaken
//     for a valid "MapTask". Callers must still pass a fresh reply every time.
//

import (
	"os"
	"strconv"
)

// TaskType tells the worker what to do next.
type TaskType int

const (
	MapTask    TaskType = iota + 1 // run mapf on one input file
	ReduceTask                     // merge one bucket of every Map task
	WaitTask                       // nothing to hand out right now; ask again later
	ExitTask                       // the job is finished; the worker should exit
)

// String makes log lines readable ("map" instead of "1").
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
	return "unknown(" + strconv.Itoa(int(t)) + ")"
}

// GetTaskArgs is empty: in the basic part workers have no identity.
type GetTaskArgs struct{}

// GetTaskReply describes one task.
type GetTaskReply struct {
	Type     TaskType
	TaskID   int    // Map task number X, or Reduce task number Y
	Filename string // MapTask: the input file to read
	NReduce  int    // MapTask: number of buckets to split the output into
	NMap     int    // ReduceTask: number of intermediate files mr-*-Y to read
}

// ReportTaskArgs identifies a finished task. (Type, TaskID) is all the
// coordinator needs: it does not matter which worker finished it.
type ReportTaskArgs struct {
	Type   TaskType
	TaskID int
}

// ReportTaskReply is empty: the report is only an acknowledgement.
type ReportTaskReply struct{}

// coordinatorSock returns a unique-ish UNIX-domain socket name in /var/tmp
// for the coordinator. (Unchanged from the lab skeleton; test-mr.sh relies on
// this exact path in the crash test.)
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
