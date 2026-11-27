package mrdist

//
// Distributed coordinator: RPC handlers and the coordinator's data.
// Scheduling, failure handling, speculation and persistence are in
// coordinator_sched.go and coordinator_state.go.
//
// Concurrency: one goroutine per incoming RPC plus the monitor goroutine.
// Every handler takes c.mu for its whole body; every state transition that
// must survive a crash is persisted (c.persistLocked) before the handler
// replies.
//

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// CoordinatorConfig holds every tunable value (all exposed as flags).
type CoordinatorConfig struct {
	Listen  string // TCP address to listen on, e.g. ":9000"
	DataDir string // state.json, inputs/, out/
	Fresh   bool   // delete any saved state at startup

	TaskTimeout time.Duration // reassign a task not completed within this (10 s)
	DeadAfter   time.Duration // a worker without heartbeats for this long is dead
	ReduceDelay time.Duration // demo knob: delay Reduce assignment after the Map phase

	// Speculative execution (DESIGN.md section 6.2).
	Speculate   bool
	MinRuntime  time.Duration // do not judge an attempt younger than this
	MinFactor   float64       // ... nor younger than MinFactor × normal duration
	SlowFactor  float64       // slow if rate < SlowFactor × reference rate
	WorthFactor float64       // worth it if time left > WorthFactor × normal duration
	BackupCap   float64       // max running backups = max(1, BackupCap × live workers)
}

// DefaultCoordinatorConfig returns the values used in DESIGN.md.
func DefaultCoordinatorConfig() CoordinatorConfig {
	return CoordinatorConfig{
		Listen:      ":9000",
		DataDir:     "coord-data",
		TaskTimeout: 10 * time.Second,
		DeadAfter:   5 * time.Second,
		MinRuntime:  1 * time.Second,
		MinFactor:   2,
		SlowFactor:  0.5,
		WorthFactor: 1.5,
		BackupCap:   0.1,
	}
}

// attempt is one execution of a task on one worker. Attempts are volatile:
// they are not persisted, because a restarted coordinator cannot know what
// its workers are doing until they report or send a heartbeat.
type attempt struct {
	ID         int // 1, 2, ... per task
	WorkerID   int
	Start      time.Time
	Progress   float64 // last progress reported by heartbeat
	FetchedAll bool    // Reduce only: all partitions fetched (progress ≥ 1/3)
	Backup     bool    // started speculatively next to a running attempt
}

// task is the coordinator's record of one Map or Reduce task.
type task struct {
	// Persisted (see coordinator_state.go).
	State    TaskState
	Attempts int // attempts started so far; the next one gets Attempts+1
	Holder   int // Map only: WorkerID whose disk holds the output (0: none)

	// Volatile.
	lastAssigned  time.Time        // start of the newest attempt (timeout clock)
	running       map[int]*attempt // attempts that may still be executing
	fetchFailures int              // Map only: failed fetches while the holder looked alive
	adoptable     bool             // InProgress when the coordinator restarted: adopt attempts from heartbeats
}

// workerInfo is the coordinator's record of one worker.
type workerInfo struct {
	Addr     string    // persisted
	lastSeen time.Time // volatile: last RPC or heartbeat
	dead     bool      // volatile: declared dead by the monitor
	exited   bool      // volatile: received ExitTask; its silence is expected
}

// jobInfo describes the submitted job (persisted).
type jobInfo struct {
	JobID     string
	Inputs    []string // Inputs[x] is the name passed to Map x
	NReduce   int
	Submitted time.Time
	DoneAt    time.Time // zero until every Reduce task is Completed
}

type Coordinator struct {
	cfg CoordinatorConfig
	mu  sync.Mutex

	job          *jobInfo // nil until the user submits a job
	nextWorkerID int
	workers      map[int]*workerInfo
	mapTasks     []*task
	reduceTasks  []*task

	// Volatile statistics.
	durations      map[TaskType][]float64 // seconds taken by completed attempts
	backups        int                    // speculative attempts launched
	mapsCompleteAt time.Time              // when the Map phase last became complete
}

// NewCoordinator loads any saved state from cfg.DataDir (unless cfg.Fresh),
// starts the RPC server on cfg.Listen and the monitor goroutine.
func NewCoordinator(cfg CoordinatorConfig) (*Coordinator, error) {
	c := &Coordinator{
		cfg:          cfg,
		nextWorkerID: 1,
		workers:      make(map[int]*workerInfo),
		durations:    make(map[TaskType][]float64),
	}

	if cfg.Fresh {
		os.RemoveAll(cfg.DataDir)
	}
	for _, d := range []string{cfg.DataDir, c.inputsDir(), c.outDir()} {
		if err := os.MkdirAll(d, 0755); err != nil {
			return nil, err
		}
	}
	cleanTempFiles(cfg.DataDir)
	cleanTempFiles(c.inputsDir())
	cleanTempFiles(c.outDir())

	if err := c.loadState(); err != nil {
		return nil, fmt.Errorf("loading saved state: %v", err)
	}

	// A dedicated rpc.Server (instead of the global one) registered under
	// the name "Coordinator". Only methods with the RPC shape
	// func (c *Coordinator) Name(args *A, reply *R) error are exported.
	srv := rpc.NewServer()
	if err := srv.RegisterName("Coordinator", c); err != nil {
		return nil, err
	}
	l, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, err
	}
	go srv.Accept(l) // one goroutine per connection, one per request

	go c.monitor()

	logf("coord", "LISTEN", "addr=%s data=%s speculate=%v", cfg.Listen, cfg.DataDir, cfg.Speculate)
	return c, nil
}

func (c *Coordinator) inputsDir() string { return filepath.Join(c.cfg.DataDir, "inputs") }
func (c *Coordinator) outDir() string    { return filepath.Join(c.cfg.DataDir, "out") }
func (c *Coordinator) inputPath(x int) string {
	return filepath.Join(c.inputsDir(), fmt.Sprintf("input-%d", x))
}

// ===========================================================================
// User RPCs
// ===========================================================================

// SubmitJob stores the input files and creates the tasks.
// Idempotent: resubmitting the same file names and nReduce (for example
// after the coordinator crashed during the first submit) returns the
// existing job.
func (c *Coordinator) SubmitJob(args *SubmitJobArgs, reply *SubmitJobReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(args.Files) == 0 || args.NReduce <= 0 {
		return errors.New("need at least one input file and NReduce > 0")
	}
	if c.job != nil {
		if sameJob(c.job, args) {
			reply.JobID = c.job.JobID
			reply.Created = false
			return nil
		}
		return errors.New("a different job already exists; restart the coordinator with -fresh")
	}

	// 1. Inputs first (durably), then the state that refers to them. A crash
	//    in between leaves orphan inputs that a resubmit overwrites.
	names := make([]string, len(args.Files))
	for x, f := range args.Files {
		if err := writeFileAtomic(c.inputPath(x), f.Content, true); err != nil {
			return fmt.Errorf("storing input %d: %v", x, err)
		}
		names[x] = f.Name
	}

	// 2. The job and its tasks, all Idle.
	c.job = &jobInfo{
		JobID:     newJobID(),
		Inputs:    names,
		NReduce:   args.NReduce,
		Submitted: time.Now(),
	}
	c.mapTasks = newTasks(len(names))
	c.reduceTasks = newTasks(args.NReduce)
	if err := c.persistLocked(); err != nil {
		return err
	}

	reply.JobID = c.job.JobID
	reply.Created = true
	logf("coord", "JOB_SUBMITTED", "job=%s maps=%d reduces=%d", c.job.JobID, len(names), args.NReduce)
	return nil
}

// JobStatus reports progress counters to the user.
func (c *Coordinator) JobStatus(args *JobStatusArgs, reply *JobStatusReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.job == nil {
		return nil // HasJob stays false
	}
	reply.HasJob = true
	reply.JobID = c.job.JobID
	reply.NMap = len(c.mapTasks)
	reply.NReduce = len(c.reduceTasks)
	reply.MapsDone = countCompleted(c.mapTasks)
	reply.ReducesDone = countCompleted(c.reduceTasks)
	reply.Done = c.jobDoneLocked()
	reply.LiveWorkers = c.liveWorkersLocked()
	reply.BackupsStarted = c.backups
	reply.ReExecutions = reExecutions(c.mapTasks) + reExecutions(c.reduceTasks)
	end := time.Now()
	if !c.job.DoneAt.IsZero() {
		end = c.job.DoneAt
	}
	reply.ElapsedSec = end.Sub(c.job.Submitted).Seconds()
	return nil
}

// FetchOutput returns mr-out-Y once Reduce task Y is Completed.
func (c *Coordinator) FetchOutput(args *FetchOutputArgs, reply *FetchOutputReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.job == nil || args.ReduceID < 0 || args.ReduceID >= len(c.reduceTasks) {
		return errors.New("no such output")
	}
	if c.reduceTasks[args.ReduceID].State != Completed {
		return fmt.Errorf("reduce %d is not completed yet", args.ReduceID)
	}
	data, err := os.ReadFile(filepath.Join(c.outDir(), outputName(args.ReduceID)))
	if err != nil {
		return err
	}
	reply.Data = data
	return nil
}

// ===========================================================================
// Worker RPCs
// ===========================================================================

// Register gives a worker its WorkerID and records its file-server address.
// The registration is persisted before the reply, so a restarted coordinator
// always recognises every WorkerID it has handed out.
func (c *Coordinator) Register(args *RegisterArgs, reply *RegisterReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	id := c.nextWorkerID
	c.nextWorkerID++
	c.workers[id] = &workerInfo{Addr: args.Addr, lastSeen: time.Now()}
	if err := c.persistLocked(); err != nil {
		return err
	}
	reply.WorkerID = id
	logf("coord", "WORKER_REGISTERED", "worker=%d addr=%s", id, args.Addr)
	return nil
}

// GetTask hands out a task (DESIGN.md sections 2.4 and 6.2):
//  1. no job yet                → Wait
//  2. job done                  → Exit
//  3. Map phase not complete    → an Idle/expired Map, else a speculative
//     Map backup, else Wait
//  4. Map phase complete        → same for Reduce (after -reduce-delay)
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.touchWorkerLocked(args.WorkerID) {
		reply.UnknownWorker = true
		return nil
	}
	if c.job == nil {
		reply.Type = WaitTask
		return nil
	}
	reply.JobID = c.job.JobID
	if c.jobDoneLocked() {
		reply.Type = ExitTask
		c.workers[args.WorkerID].exited = true // do not report it as dead later
		return nil
	}

	now := time.Now()
	if !c.allCompletedLocked(c.mapTasks) {
		if x, ok := c.pickIdleOrExpired(MapTask, c.mapTasks, now); ok {
			return c.assignMapLocked(x, args.WorkerID, false, reply)
		}
		if x, ok := c.pickSpeculative(MapTask, c.mapTasks, args.WorkerID, now); ok {
			return c.assignMapLocked(x, args.WorkerID, true, reply)
		}
		reply.Type = WaitTask
		return nil
	}

	if c.cfg.ReduceDelay > 0 && now.Sub(c.mapsCompleteAt) < c.cfg.ReduceDelay {
		reply.Type = WaitTask
		return nil
	}
	if y, ok := c.pickIdleOrExpired(ReduceTask, c.reduceTasks, now); ok {
		return c.assignReduceLocked(y, args.WorkerID, false, reply)
	}
	if y, ok := c.pickSpeculative(ReduceTask, c.reduceTasks, args.WorkerID, now); ok {
		return c.assignReduceLocked(y, args.WorkerID, true, reply)
	}
	reply.Type = WaitTask
	return nil
}

// ReportTask records a finished attempt. Idempotent: the first report for a
// task wins, later ones are ignored. Reports are accepted even if the
// attempt is unknown (assigned by a coordinator that has since restarted, or
// timed out but finished anyway): tasks are deterministic, so any finished
// attempt produced the correct result.
func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.touchWorkerLocked(args.WorkerID) {
		reply.UnknownWorker = true
		return nil
	}
	if c.job == nil || args.JobID != c.job.JobID {
		return nil // report from an old job: ignore
	}

	switch args.Type {
	case MapTask:
		if args.TaskID < 0 || args.TaskID >= len(c.mapTasks) {
			return nil
		}
		t := c.mapTasks[args.TaskID]
		if t.State == Completed {
			logf("coord", "DUPLICATE_REPORT", "map=%d worker=%d attempt=%d (ignored)", args.TaskID, args.WorkerID, args.Attempt)
			return nil
		}
		t.Holder = args.WorkerID // its disk now holds mr-X-*
		c.completeLocked(MapTask, args.TaskID, t, args.WorkerID, args.Attempt)
		if c.allCompletedLocked(c.mapTasks) {
			c.mapsCompleteAt = time.Now()
			logf("coord", "MAP_PHASE_DONE", "")
		}

	case ReduceTask:
		if args.TaskID < 0 || args.TaskID >= len(c.reduceTasks) {
			return nil
		}
		t := c.reduceTasks[args.TaskID]
		if t.State == Completed {
			logf("coord", "DUPLICATE_REPORT", "reduce=%d worker=%d attempt=%d (ignored)", args.TaskID, args.WorkerID, args.Attempt)
			return nil
		}
		// The output must be durable before the task counts as Completed.
		path := filepath.Join(c.outDir(), outputName(args.TaskID))
		if err := writeFileAtomic(path, args.Output, true); err != nil {
			return fmt.Errorf("storing %s: %v", outputName(args.TaskID), err)
		}
		c.completeLocked(ReduceTask, args.TaskID, t, args.WorkerID, args.Attempt)
		if c.jobDoneLocked() && c.job.DoneAt.IsZero() {
			c.job.DoneAt = time.Now()
			logf("coord", "JOB_DONE", "job=%s elapsed=%.2fs backups=%d re_executions=%d",
				c.job.JobID, c.job.DoneAt.Sub(c.job.Submitted).Seconds(), c.backups,
				reExecutions(c.mapTasks)+reExecutions(c.reduceTasks))
		}

	default:
		return nil
	}
	return c.persistLocked()
}

// Heartbeat records that a worker is alive and the progress of its current
// attempt. The reply tells the worker to abort an attempt that is no longer
// needed (another attempt of the same task already completed).
func (c *Coordinator) Heartbeat(args *HeartbeatArgs, reply *HeartbeatReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.touchWorkerLocked(args.WorkerID) {
		reply.UnknownWorker = true
		return nil
	}
	if !args.Busy || c.job == nil {
		return nil
	}
	if args.JobID != c.job.JobID {
		reply.Abort = true // left over from an old job
		return nil
	}
	t := c.taskLocked(args.Type, args.TaskID)
	if t == nil {
		return nil
	}
	if t.State == Completed {
		reply.Abort = true // another attempt already finished this task
		return nil
	}

	a := t.running[args.Attempt]
	if a == nil && t.adoptable && t.State == InProgress && args.Attempt <= t.Attempts {
		// After a coordinator restart the running attempts are unknown.
		// Adopt the attempt the worker is executing, so its progress is
		// tracked again (its start time is unknown: use now).
		a = &attempt{ID: args.Attempt, WorkerID: args.WorkerID, Start: time.Now()}
		t.running[args.Attempt] = a
		logf("coord", "ADOPT_ATTEMPT", "%s=%d worker=%d attempt=%d", args.Type, args.TaskID, args.WorkerID, args.Attempt)
	}
	if a != nil && a.WorkerID == args.WorkerID {
		a.Progress = args.Progress
		if args.Type == ReduceTask && args.Progress >= 1.0/3 {
			a.FetchedAll = true
		}
	}
	return nil
}

// FetchFailed is called by a reducer that could not fetch mr-X-Y from the
// worker holding Map X's output (DESIGN.md section 4.6).
//   - Holder dead (or repeated failures): re-execute Map X, stop the reducer.
//   - Holder alive: probably a transient error; the reducer retries.
func (c *Coordinator) FetchFailed(args *FetchFailedArgs, reply *FetchFailedReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.touchWorkerLocked(args.WorkerID)
	if c.job == nil || args.JobID != c.job.JobID ||
		args.MapID < 0 || args.MapID >= len(c.mapTasks) ||
		args.ReduceID < 0 || args.ReduceID >= len(c.reduceTasks) {
		reply.Action = FetchAbort
		return nil
	}
	m := c.mapTasks[args.MapID]

	if m.State == Completed {
		w := c.workers[m.Holder]
		dead := w == nil || w.dead || time.Since(w.lastSeen) > c.cfg.DeadAfter
		m.fetchFailures++
		if !dead && m.fetchFailures < 3 {
			reply.Action = FetchRetry
			logf("coord", "FETCH_RETRY", "map=%d holder=%d reduce=%d failures=%d", args.MapID, m.Holder, args.ReduceID, m.fetchFailures)
			return nil
		}
		reason := "holder-dead"
		if !dead {
			reason = "repeated-fetch-failures"
		}
		c.resetMapLocked(args.MapID, reason)
	}

	// Map X is (now) being re-executed: this reducer attempt cannot finish.
	c.dropAttemptLocked(c.reduceTasks[args.ReduceID], args.Attempt, args.WorkerID)
	reply.Action = FetchAbort
	return c.persistLocked()
}

// ===========================================================================
// Small helpers
// ===========================================================================

func newTasks(n int) []*task {
	ts := make([]*task, n)
	for i := range ts {
		ts[i] = &task{running: make(map[int]*attempt)}
	}
	return ts
}

func newJobID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func sameJob(j *jobInfo, args *SubmitJobArgs) bool {
	if j.NReduce != args.NReduce || len(j.Inputs) != len(args.Files) {
		return false
	}
	for i, f := range args.Files {
		if j.Inputs[i] != f.Name {
			return false
		}
	}
	return true
}

func countCompleted(ts []*task) int {
	n := 0
	for _, t := range ts {
		if t.State == Completed {
			n++
		}
	}
	return n
}

func reExecutions(ts []*task) int {
	n := 0
	for _, t := range ts {
		if t.Attempts > 1 {
			n += t.Attempts - 1
		}
	}
	return n
}

func (c *Coordinator) allCompletedLocked(ts []*task) bool {
	return countCompleted(ts) == len(ts)
}

func (c *Coordinator) jobDoneLocked() bool {
	return c.job != nil && c.allCompletedLocked(c.reduceTasks)
}

func (c *Coordinator) taskLocked(t TaskType, id int) *task {
	switch t {
	case MapTask:
		if id >= 0 && id < len(c.mapTasks) {
			return c.mapTasks[id]
		}
	case ReduceTask:
		if id >= 0 && id < len(c.reduceTasks) {
			return c.reduceTasks[id]
		}
	}
	return nil
}

// touchWorkerLocked marks a worker as alive. Returns false for an unknown
// WorkerID. A worker previously declared dead that talks again (it was only
// unreachable) is revived; its lost work has already been rescheduled, which
// is harmless.
func (c *Coordinator) touchWorkerLocked(id int) bool {
	w := c.workers[id]
	if w == nil {
		return false
	}
	w.lastSeen = time.Now()
	if w.dead {
		w.dead = false
		logf("coord", "WORKER_REVIVED", "worker=%d", id)
	}
	return true
}

func (c *Coordinator) liveWorkersLocked() int {
	n := 0
	for _, w := range c.workers {
		if !w.dead {
			n++
		}
	}
	return n
}
