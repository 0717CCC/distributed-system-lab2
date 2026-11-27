package mr

//
// Coordinator: hands out Map and Reduce tasks and tracks their state.
// See DESIGN.md section 2.
//
// Concurrency model: net/rpc runs every incoming RPC in its own goroutine,
// and main/mrcoordinator.go calls Done() from the main goroutine once per
// second. All of them read and write the task tables, so every exported
// method takes c.mu for its whole body.
//

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// taskTimeout is how long a task may stay InProgress before the coordinator
// assumes its worker died and hands the task to someone else.
const taskTimeout = 10 * time.Second

// TaskState is the lifecycle of one task:
//
//	Idle ──assign──▶ InProgress ──first report──▶ Completed
//	 ▲                   │
//	 └──── 10 s, no report (checked lazily in GetTask)
type TaskState int

const (
	Idle TaskState = iota
	InProgress
	Completed
)

// Task is the coordinator's record of one Map or Reduce task.
type Task struct {
	State     TaskState
	StartTime time.Time // when the current attempt was handed out
}

type Coordinator struct {
	mu sync.Mutex // protects every field below

	files       []string // files[X] is the input of Map task X
	nReduce     int      // number of Reduce tasks (= number of buckets)
	mapTasks    []Task   // len M
	reduceTasks []Task   // len R

	// Counters make the phase check O(1): the Reduce phase starts only when
	// mapsDone == M, and the job is done when reducesDone == R.
	mapsDone    int
	reducesDone int
}

//
// ---------------------------------------------------------------------------
// RPC handlers (called by workers through call())
// ---------------------------------------------------------------------------
//

// GetTask hands out one task, or tells the worker to wait or to exit.
//
// The whole check-and-assign runs under c.mu, so two workers can never
// receive the same Idle task (that would fail the job count test).
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch {
	case c.mapsDone < len(c.mapTasks): // Map phase
		if x, ok := c.pickTask(c.mapTasks); ok {
			reply.Type = MapTask
			reply.TaskID = x
			reply.Filename = c.files[x]
			reply.NReduce = c.nReduce
		} else {
			// Every Map task is assigned but not all are finished. Reduce
			// cannot start yet: any unfinished Map may still produce keys
			// for any bucket.
			reply.Type = WaitTask
		}

	case c.reducesDone < c.nReduce: // Reduce phase
		if y, ok := c.pickTask(c.reduceTasks); ok {
			reply.Type = ReduceTask
			reply.TaskID = y
			reply.NMap = len(c.mapTasks)
		} else {
			reply.Type = WaitTask
		}

	default: // every Reduce task is Completed
		reply.Type = ExitTask
	}
	return nil
}

// ReportTask marks a task Completed.
//
// It is idempotent: if a task was reassigned after a timeout, both the slow
// original and the new worker may finish and report. Whichever report
// arrives first counts; later ones are ignored. This is safe because tasks
// are deterministic and their files are written with an atomic rename, so
// both copies are identical.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.Type {
	case MapTask:
		if args.TaskID < 0 || args.TaskID >= len(c.mapTasks) {
			return nil // malformed report; ignore
		}
		if c.mapTasks[args.TaskID].State != Completed {
			c.mapTasks[args.TaskID].State = Completed
			c.mapsDone++
		}
	case ReduceTask:
		if args.TaskID < 0 || args.TaskID >= len(c.reduceTasks) {
			return nil
		}
		if c.reduceTasks[args.TaskID].State != Completed {
			c.reduceTasks[args.TaskID].State = Completed
			c.reducesDone++
		}
	}
	return nil
}

//
// ---------------------------------------------------------------------------
// Helpers (unexported, so rpc.Register does not inspect them)
// ---------------------------------------------------------------------------
//

// pickTask returns the index of a task that can be handed out: an Idle task,
// or an InProgress task whose attempt is older than taskTimeout (its worker
// is presumed dead). The chosen task becomes InProgress with a fresh
// StartTime. Must be called with c.mu held.
//
// Checking the timeout here ("lazily") instead of in a timer goroutine is
// enough: while tasks are outstanding, idle workers ask again every 500 ms,
// so an expired task is noticed quickly.
func (c *Coordinator) pickTask(tasks []Task) (int, bool) {
	now := time.Now()
	for i := range tasks {
		t := &tasks[i]
		expired := t.State == InProgress && now.Sub(t.StartTime) > taskTimeout
		if t.State == Idle || expired {
			t.State = InProgress
			t.StartTime = now
			return i, true
		}
	}
	return 0, false
}

// server starts the RPC server on a UNIX-domain socket (lab skeleton).
// http.Serve runs in its own goroutine and, for every connection, net/rpc
// runs each request in a separate goroutine.
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// Done is called by main/mrcoordinator.go once per second. It only reports
// whether the whole job is finished; mrcoordinator.go exits one second after
// it first returns true.
//
// Done is not an RPC (it has no args/reply), which is why rpc.Register
// prints "method Done has 1 input parameters; needs exactly three".
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reducesDone == c.nReduce
}

// MakeCoordinator creates a Coordinator with one Map task per input file and
// nReduce Reduce tasks, all Idle. main/mrcoordinator.go calls this function.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files:       files,
		nReduce:     nReduce,
		mapTasks:    make([]Task, len(files)),
		reduceTasks: make([]Task, nReduce),
	}
	c.server()
	return &c
}
