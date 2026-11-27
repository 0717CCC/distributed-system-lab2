package mrdist

//
// RPC message types and the TCP call helpers (DESIGN.md section 3.3).
//
// Rules (same as the basic part):
//   - All fields are capitalized: gob ignores lowercase fields.
//   - Every call gets a fresh, zero-valued reply: gob does not send zero
//     values, so a reused reply could keep stale fields. callWithRetry takes
//     a reset function for exactly this reason.
//

import (
	"errors"
	"net"
	"net/rpc"
	"time"
)

// ---------------------------------------------------------------------------
// User → coordinator
// ---------------------------------------------------------------------------

// InputFile is one input split uploaded by the user. Name is passed to the
// application's Map function unchanged (indexer.go writes it into its output).
type InputFile struct {
	Name    string
	Content []byte
}

type SubmitJobArgs struct {
	Files   []InputFile
	NReduce int
}

type SubmitJobReply struct {
	JobID   string
	Created bool // false: an identical job already existed (a retried submit)
}

type JobStatusArgs struct{}

type JobStatusReply struct {
	HasJob         bool
	JobID          string
	NMap           int
	NReduce        int
	MapsDone       int
	ReducesDone    int
	Done           bool
	LiveWorkers    int
	BackupsStarted int     // speculative attempts launched so far
	ReExecutions   int     // attempts beyond the first, over all tasks
	ElapsedSec     float64 // since submission (until completion if done)
}

type FetchOutputArgs struct {
	ReduceID int
}

type FetchOutputReply struct {
	Data []byte
}

// ---------------------------------------------------------------------------
// Worker → coordinator
// ---------------------------------------------------------------------------

type RegisterArgs struct {
	Addr string // address other workers use to reach this worker's file server
}

type RegisterReply struct {
	WorkerID int
}

type GetTaskArgs struct {
	WorkerID int
}

// MapLocation says where the output of one Map task lives.
type MapLocation struct {
	WorkerID int
	Addr     string
}

type GetTaskReply struct {
	Type    TaskType
	JobID   string
	TaskID  int
	Attempt int // 1 for the first attempt of a task, 2 for the next, ...

	// MapTask
	Filename string
	Content  []byte
	NReduce  int

	// ReduceTask
	NMap         int
	MapLocations []MapLocation // index x → holder of Map x's output

	// The coordinator does not know this WorkerID (for example, it was
	// restarted with -fresh). The worker must register again.
	UnknownWorker bool
}

type ReportTaskArgs struct {
	WorkerID int
	JobID    string
	Type     TaskType
	TaskID   int
	Attempt  int
	Output   []byte // ReduceTask: content of mr-out-Y
}

type ReportTaskReply struct {
	UnknownWorker bool
}

type HeartbeatArgs struct {
	WorkerID int
	JobID    string
	Busy     bool // false: the fields below are unused
	Type     TaskType
	TaskID   int
	Attempt  int
	Progress float64 // 0 … 1, see DESIGN.md section 6.1
}

type HeartbeatReply struct {
	Abort         bool // the current attempt is no longer needed; stop it
	UnknownWorker bool
}

// FetchAction is the coordinator's answer to a failed fetch.
type FetchAction int

const (
	FetchRetry FetchAction = iota + 1 // holder looks alive: wait and retry
	FetchAbort                        // Map output is being re-executed: stop this attempt
)

type FetchFailedArgs struct {
	WorkerID int
	JobID    string
	ReduceID int
	Attempt  int // the reducer's attempt
	MapID    int
}

type FetchFailedReply struct {
	Action FetchAction
}

// ---------------------------------------------------------------------------
// Worker → worker
// ---------------------------------------------------------------------------

type FetchPartitionArgs struct {
	JobID    string
	HolderID int // the WorkerID the coordinator believes holds the file
	MapID    int
	ReduceID int
}

type FetchPartitionReply struct {
	Data []byte
}

// ---------------------------------------------------------------------------
// Call helpers
// ---------------------------------------------------------------------------

const (
	dialTimeout = 3 * time.Second
	callTimeout = 30 * time.Second // generous: some replies carry whole files
)

var errCallTimeout = errors.New("rpc call timed out")

// callOnce opens a TCP connection to addr, makes one RPC, and closes the
// connection. One connection per call keeps reconnection trivial: after a
// coordinator restart the next call simply dials again.
func callOnce(addr, method string, args, reply interface{}) error {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return err
	}
	client := rpc.NewClient(conn)
	defer client.Close()

	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		return call.Error
	case <-time.After(callTimeout):
		return errCallTimeout
	}
}

// retryPolicy controls callWithRetry. While the coordinator is down, the
// caller keeps trying with back-off instead of concluding "job done".
type retryPolicy struct {
	Budget   time.Duration // give up after this long (0: try once)
	MinDelay time.Duration
	MaxDelay time.Duration
	Role     string // for log lines
}

// callWithRetry calls method until it succeeds or the budget runs out.
// reset is called before every attempt to zero the reply (see file header).
// Returns the last error, or nil on success.
func callWithRetry(addr, method string, args, reply interface{}, reset func(), p retryPolicy) error {
	deadline := time.Now().Add(p.Budget)
	delay := p.MinDelay
	failed := false
	for {
		reset()
		err := callOnce(addr, method, args, reply)
		if err == nil {
			if failed {
				logf(p.Role, "RECONNECTED", "addr=%s", addr)
			}
			return nil
		}
		// An error returned by the remote handler itself (rpc.ServerError)
		// is an answer, not an unreachable server: do not retry it.
		if _, isServerErr := err.(rpc.ServerError); isServerErr {
			return err
		}
		if time.Now().Add(delay).After(deadline) {
			logf(p.Role, "GIVE_UP", "addr=%s method=%s err=%q", addr, method, err)
			return err
		}
		logf(p.Role, "UNREACHABLE", "addr=%s method=%s retry_in=%v err=%q", addr, method, delay, err)
		failed = true
		time.Sleep(delay)
		delay *= 2
		if delay > p.MaxDelay {
			delay = p.MaxDelay
		}
	}
}
