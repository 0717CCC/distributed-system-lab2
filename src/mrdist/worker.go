package mrdist

//
// Distributed worker (DESIGN.md sections 4–6).
//
// Three goroutines:
//   - main loop:   GetTask → run the task → ReportTask, until ExitTask;
//   - heartbeats:  every second, tell the coordinator "alive" plus the
//                  progress of the current attempt; obey Abort;
//   - file server: serve this worker's intermediate files (mr-X-Y) to
//                  reducers on other machines (rpc service "Worker").
//
// Shared between them: the WorkerID and the current attempt (w.mu), and
// the abort flag (atomic).
//

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// WorkerConfig holds the worker's settings (all exposed as flags).
type WorkerConfig struct {
	CoordAddr string // coordinator address, e.g. "10.0.1.10:9000"
	Listen    string // where this worker's file server listens, e.g. ":9100"
	Advertise string // address others use to reach the file server
	DataDir   string // local directory for intermediate files

	Heartbeat    time.Duration // heartbeat interval (1 s)
	PollInterval time.Duration // sleep after a WaitTask reply (500 ms)
	RetryBudget  time.Duration // how long to keep retrying an unreachable coordinator (120 s)
	Slowdown     float64       // >1 makes this worker artificially slower (straggler demo)
}

func DefaultWorkerConfig() WorkerConfig {
	return WorkerConfig{
		CoordAddr:    "127.0.0.1:9000",
		Listen:       ":9100",
		DataDir:      "worker-data",
		Heartbeat:    time.Second,
		PollInterval: 500 * time.Millisecond,
		RetryBudget:  120 * time.Second,
		Slowdown:     1,
	}
}

// current describes the attempt this worker is executing.
type current struct {
	Busy     bool
	JobID    string
	Type     TaskType
	TaskID   int
	Attempt  int
	Progress float64
}

type Worker struct {
	cfg     WorkerConfig
	mapf    MapFunc
	reducef ReduceFunc

	mu    sync.Mutex
	id    int     // WorkerID from Register
	jobID string  // job of the most recent task (checked by the file server)
	cur   current // what the heartbeat reports

	abort atomic.Bool // set by the heartbeat goroutine, polled by the task
}

var errAborted = errors.New("attempt aborted")

// RunWorker starts a worker and returns when the job is finished (nil) or
// the coordinator stayed unreachable for longer than cfg.RetryBudget.
func RunWorker(cfg WorkerConfig, mapf MapFunc, reducef ReduceFunc) error {
	w := &Worker{cfg: cfg, mapf: mapf, reducef: reducef}

	// Start from an empty data directory: files from an earlier run must
	// never be served as if they belonged to this run.
	os.RemoveAll(cfg.DataDir)
	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return err
	}

	// File server.
	srv := rpc.NewServer()
	if err := srv.RegisterName("Worker", &fileServer{w}); err != nil {
		return err
	}
	l, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	if w.cfg.Advertise == "" {
		// Local testing default: same machine.
		w.cfg.Advertise = fmt.Sprintf("127.0.0.1:%d", l.Addr().(*net.TCPAddr).Port)
	}
	go srv.Accept(l)

	if err := w.register(); err != nil {
		return err
	}
	go w.heartbeatLoop()
	return w.loop()
}

func (w *Worker) policy() retryPolicy {
	return retryPolicy{Budget: w.cfg.RetryBudget, MinDelay: time.Second, MaxDelay: 5 * time.Second, Role: "worker"}
}

func (w *Worker) getID() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.id
}

// register obtains a WorkerID. Called at startup, and again if the
// coordinator answers "unknown worker" (it lost its state).
func (w *Worker) register() error {
	args := RegisterArgs{Addr: w.cfg.Advertise}
	var reply RegisterReply
	if err := callWithRetry(w.cfg.CoordAddr, "Coordinator.Register", &args, &reply,
		func() { reply = RegisterReply{} }, w.policy()); err != nil {
		return fmt.Errorf("cannot register with coordinator: %v", err)
	}
	w.mu.Lock()
	w.id = reply.WorkerID
	w.mu.Unlock()
	logf("worker", "REGISTERED", "worker=%d addr=%s", reply.WorkerID, w.cfg.Advertise)
	return nil
}

// loop is the main loop. Unlike the basic part, an unreachable coordinator
// does NOT mean the job is done: callWithRetry keeps trying with back-off,
// and the worker exits only on ExitTask (or after RetryBudget, as an error).
func (w *Worker) loop() error {
	for {
		args := GetTaskArgs{WorkerID: w.getID()}
		var reply GetTaskReply
		if err := callWithRetry(w.cfg.CoordAddr, "Coordinator.GetTask", &args, &reply,
			func() { reply = GetTaskReply{} }, w.policy()); err != nil {
			return fmt.Errorf("coordinator unreachable, giving up (not a successful exit): %v", err)
		}

		if reply.UnknownWorker {
			if err := w.register(); err != nil {
				return err
			}
			continue
		}

		switch reply.Type {
		case MapTask, ReduceTask:
			if err := w.runTask(&reply); err != nil {
				return err
			}
		case WaitTask:
			time.Sleep(w.cfg.PollInterval)
		case ExitTask:
			logf("worker", "EXIT", "worker=%d job done", w.getID())
			return nil
		default:
			time.Sleep(w.cfg.PollInterval)
		}
	}
}

// runTask executes one attempt and reports it. Returns an error only if the
// coordinator is unreachable for good.
func (w *Worker) runTask(t *GetTaskReply) error {
	w.mu.Lock()
	w.jobID = t.JobID
	w.cur = current{Busy: true, JobID: t.JobID, Type: t.Type, TaskID: t.TaskID, Attempt: t.Attempt}
	w.mu.Unlock()
	w.abort.Store(false)
	defer func() {
		w.mu.Lock()
		w.cur = current{}
		w.mu.Unlock()
	}()

	logf("worker", "TASK_START", "%s=%d attempt=%d", t.Type, t.TaskID, t.Attempt)
	start := time.Now()

	var output []byte
	var err error
	if t.Type == MapTask {
		err = w.doMap(t)
	} else {
		output, err = w.doReduce(t)
	}
	if err != nil {
		// Aborted, or the task could not be completed: report nothing.
		// The coordinator reschedules the task if needed.
		logf("worker", "TASK_STOPPED", "%s=%d attempt=%d reason=%q", t.Type, t.TaskID, t.Attempt, err)
		return nil
	}
	logf("worker", "TASK_DONE", "%s=%d attempt=%d took=%.2fs", t.Type, t.TaskID, t.Attempt, time.Since(start).Seconds())

	// Report. If the coordinator is down, the result stays in memory and
	// callWithRetry delivers it after the coordinator restarts. The report
	// is self-describing (job, task, worker, output), so a restarted
	// coordinator can accept it even though it never assigned this attempt.
	args := ReportTaskArgs{
		WorkerID: w.getID(), JobID: t.JobID, Type: t.Type,
		TaskID: t.TaskID, Attempt: t.Attempt, Output: output,
	}
	var reply ReportTaskReply
	if err := callWithRetry(w.cfg.CoordAddr, "Coordinator.ReportTask", &args, &reply,
		func() { reply = ReportTaskReply{} }, w.policy()); err != nil {
		if _, isServerErr := err.(rpc.ServerError); isServerErr {
			logf("worker", "REPORT_REJECTED", "%s=%d err=%q", t.Type, t.TaskID, err)
			return nil
		}
		return fmt.Errorf("cannot report %s %d: %v", t.Type, t.TaskID, err)
	}
	if reply.UnknownWorker {
		return w.register() // result dropped; the task will be redone
	}
	return nil
}

func (w *Worker) setProgress(p float64) {
	w.mu.Lock()
	w.cur.Progress = p
	w.mu.Unlock()
}

// ===========================================================================
// Map
// ===========================================================================

// doMap runs mapf on the input carried by the task and writes nReduce
// intermediate files into this worker's own data directory.
// Progress: 0.5 once mapf returns, then +0.5/R per bucket written.
func (w *Worker) doMap(t *GetTaskReply) error {
	th := newThrottle(w.cfg.Slowdown)

	kva := w.mapf(t.Filename, string(t.Content)) // name passed unchanged
	th.step()
	w.setProgress(0.5)
	if w.abort.Load() {
		return errAborted
	}

	buckets := make([][]KeyValue, t.NReduce)
	for _, kv := range kva {
		y := ihash(kv.Key) % t.NReduce
		buckets[y] = append(buckets[y], kv)
	}

	for y := 0; y < t.NReduce; y++ {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		for i := range buckets[y] {
			if err := enc.Encode(&buckets[y][i]); err != nil {
				return err
			}
		}
		// Every bucket gets a file, even an empty one. Atomic write, so a
		// reducer fetching concurrently never sees half a file.
		path := filepath.Join(w.cfg.DataDir, intermediateName(t.TaskID, y))
		if err := writeFileAtomic(path, buf.Bytes(), false); err != nil {
			return err
		}
		th.step()
		w.setProgress(0.5 + 0.5*float64(y+1)/float64(t.NReduce))
		if w.abort.Load() {
			return errAborted
		}
	}
	return nil
}

// ===========================================================================
// Reduce
// ===========================================================================

// doReduce fetches bucket Y of every Map task from the workers holding
// them, sorts, calls reducef once per key, and returns the output bytes.
// Progress (LATE's three phases): fetch 0 → 1/3, sort → 2/3, reduce → 1.
func (w *Worker) doReduce(t *GetTaskReply) ([]byte, error) {
	th := newThrottle(w.cfg.Slowdown)

	// 1. Fetch.
	var kva []KeyValue
	for x := 0; x < t.NMap; x++ {
		data, err := w.fetchPartition(t, x)
		if err != nil {
			return nil, err
		}
		dec := json.NewDecoder(bytes.NewReader(data))
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err == io.EOF {
				break
			} else if err != nil {
				return nil, fmt.Errorf("corrupt partition from map %d: %v", x, err)
			}
			kva = append(kva, kv)
		}
		th.step()
		w.setProgress(float64(x+1) / float64(t.NMap) / 3)
		if w.abort.Load() {
			return nil, errAborted
		}
	}

	// 2. Sort.
	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })
	th.step()
	w.setProgress(2.0 / 3)

	// 3. Reduce, one call per key, output in "%v %v\n" format.
	var out bytes.Buffer
	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}
		values := make([]string, 0, j-i)
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		fmt.Fprintf(&out, "%v %v\n", kva[i].Key, w.reducef(kva[i].Key, values))
		i = j

		th.step()
		w.setProgress(2.0/3 + float64(i)/float64(len(kva))/3)
		if w.abort.Load() {
			return nil, errAborted
		}
	}

	// Keep a local copy for debugging; the real output goes to the coordinator.
	writeFileAtomic(filepath.Join(w.cfg.DataDir, outputName(t.TaskID)), out.Bytes(), false)
	w.setProgress(1)
	return out.Bytes(), nil
}

// fetchPartition gets mr-x-Y from the worker holding Map x's output.
// On failure it asks the coordinator what to do: retry (holder probably
// alive) or abort (Map x is being re-executed).
func (w *Worker) fetchPartition(t *GetTaskReply, x int) ([]byte, error) {
	loc := t.MapLocations[x]
	for {
		args := FetchPartitionArgs{JobID: t.JobID, HolderID: loc.WorkerID, MapID: x, ReduceID: t.TaskID}
		var reply FetchPartitionReply
		var err error
		if loc.Addr == "" {
			err = errors.New("no holder address")
		} else {
			err = callOnce(loc.Addr, "Worker.FetchPartition", &args, &reply)
		}
		if err == nil {
			return reply.Data, nil
		}
		logf("worker", "FETCH_FAILED", "map=%d reduce=%d holder=%d addr=%s err=%q", x, t.TaskID, loc.WorkerID, loc.Addr, err)

		fargs := FetchFailedArgs{WorkerID: w.getID(), JobID: t.JobID, ReduceID: t.TaskID, Attempt: t.Attempt, MapID: x}
		var freply FetchFailedReply
		if err := callWithRetry(w.cfg.CoordAddr, "Coordinator.FetchFailed", &fargs, &freply,
			func() { freply = FetchFailedReply{} }, w.policy()); err != nil {
			return nil, err
		}
		if freply.Action != FetchRetry {
			return nil, fmt.Errorf("map %d output lost; coordinator re-executes it", x)
		}
		time.Sleep(time.Second)
		if w.abort.Load() {
			return nil, errAborted
		}
	}
}

// ===========================================================================
// Heartbeats
// ===========================================================================

// heartbeatLoop sends one heartbeat per interval. A failed heartbeat is not
// retried: the next tick simply tries again.
func (w *Worker) heartbeatLoop() {
	for {
		time.Sleep(w.cfg.Heartbeat)

		w.mu.Lock()
		args := HeartbeatArgs{
			WorkerID: w.id, JobID: w.cur.JobID, Busy: w.cur.Busy,
			Type: w.cur.Type, TaskID: w.cur.TaskID, Attempt: w.cur.Attempt, Progress: w.cur.Progress,
		}
		w.mu.Unlock()

		reply := HeartbeatReply{}
		if err := callOnce(w.cfg.CoordAddr, "Coordinator.Heartbeat", &args, &reply); err != nil {
			continue // coordinator down; the main loop logs and retries
		}
		if reply.Abort && args.Busy {
			// Abort only if we are still on the same attempt.
			w.mu.Lock()
			same := w.cur.Busy && w.cur.Type == args.Type && w.cur.TaskID == args.TaskID && w.cur.Attempt == args.Attempt
			w.mu.Unlock()
			if same && !w.abort.Load() {
				w.abort.Store(true)
				logf("worker", "ABORT", "%s=%d attempt=%d (another attempt finished first)", args.Type, args.TaskID, args.Attempt)
			}
		}
	}
}

// ===========================================================================
// File server
// ===========================================================================

// fileServer is the RPC service "Worker". It has a single method, so
// rpc.RegisterName registers nothing else.
type fileServer struct{ w *Worker }

// FetchPartition returns this worker's mr-X-Y. It refuses requests meant for
// another WorkerID or job (for example after this worker re-registered
// under a new ID), so a reducer never receives data the coordinator did not
// intend.
func (fs *fileServer) FetchPartition(args *FetchPartitionArgs, reply *FetchPartitionReply) error {
	fs.w.mu.Lock()
	id, job := fs.w.id, fs.w.jobID
	fs.w.mu.Unlock()
	if args.HolderID != id {
		return fmt.Errorf("worker %d is not holder %d", id, args.HolderID)
	}
	if args.JobID != job {
		return fmt.Errorf("unknown job %s", args.JobID)
	}
	data, err := os.ReadFile(filepath.Join(fs.w.cfg.DataDir, intermediateName(args.MapID, args.ReduceID)))
	if err != nil {
		return err
	}
	reply.Data = data
	return nil
}

// ===========================================================================
// Artificial slowdown (straggler demo, DESIGN.md section 6.4)
// ===========================================================================

// throttle makes a worker `factor` times slower: after each unit of work it
// sleeps (factor − 1) × the time that unit took. Small debts are accumulated
// so that thousands of tiny steps do not each pay sleep overhead. The
// progress rate seen by the coordinator drops by the same factor.
type throttle struct {
	factor float64
	last   time.Time
	debt   time.Duration
}

func newThrottle(factor float64) *throttle {
	return &throttle{factor: factor, last: time.Now()}
}

func (t *throttle) step() {
	if t.factor <= 1 {
		return
	}
	work := time.Since(t.last)
	t.debt += time.Duration(float64(work) * (t.factor - 1))
	if t.debt >= 5*time.Millisecond {
		time.Sleep(t.debt)
		t.debt = 0
	}
	t.last = time.Now()
}
