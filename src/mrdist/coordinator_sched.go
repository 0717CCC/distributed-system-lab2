package mrdist

//
// Coordinator scheduling: assignment, completion, timeouts, dead workers,
// lost Map output (DESIGN.md section 4) and speculation (section 6).
// Every function here must be called with c.mu held.
//

import (
	"math"
	"os"
	"sort"
	"time"
)

// pickIdleOrExpired returns a task that can be (re)assigned: an Idle task,
// or an InProgress task whose newest attempt started more than TaskTimeout
// ago (its worker is presumed dead or stuck).
func (c *Coordinator) pickIdleOrExpired(tt TaskType, ts []*task, now time.Time) (int, bool) {
	for i, t := range ts {
		if t.State == Idle {
			return i, true
		}
	}
	for i, t := range ts {
		if t.State == InProgress && now.Sub(t.lastAssigned) > c.cfg.TaskTimeout {
			logf("coord", "TIMEOUT", "%s=%d attempt=%d after=%v", tt, i, t.Attempts, c.cfg.TaskTimeout)
			return i, true
		}
	}
	return 0, false
}

// startAttemptLocked records a new attempt of t on workerID.
// A normal (non-backup) attempt replaces all running attempts: they timed
// out or their worker died. If one of them still finishes first, its report
// is accepted anyway. A backup runs next to the original.
func (c *Coordinator) startAttemptLocked(t *task, workerID int, backup bool) *attempt {
	now := time.Now()
	t.Attempts++
	a := &attempt{ID: t.Attempts, WorkerID: workerID, Start: now, Backup: backup}
	if !backup {
		t.running = make(map[int]*attempt)
		t.adoptable = false // a new attempt replaces any pre-restart one
	}
	t.running[a.ID] = a
	t.State = InProgress
	t.lastAssigned = now
	if backup {
		c.backups++
	}
	return a
}

func (c *Coordinator) assignMapLocked(x, workerID int, backup bool, reply *GetTaskReply) error {
	content, err := os.ReadFile(c.inputPath(x))
	if err != nil {
		return err
	}
	t := c.mapTasks[x]
	a := c.startAttemptLocked(t, workerID, backup)

	reply.Type = MapTask
	reply.TaskID = x
	reply.Attempt = a.ID
	reply.Filename = c.job.Inputs[x]
	reply.Content = content
	reply.NReduce = len(c.reduceTasks)

	logAssign(MapTask, x, workerID, a)
	return c.persistLocked()
}

func (c *Coordinator) assignReduceLocked(y, workerID int, backup bool, reply *GetTaskReply) error {
	t := c.reduceTasks[y]
	a := c.startAttemptLocked(t, workerID, backup)

	reply.Type = ReduceTask
	reply.TaskID = y
	reply.Attempt = a.ID
	reply.NMap = len(c.mapTasks)
	reply.MapLocations = make([]MapLocation, len(c.mapTasks))
	for x, m := range c.mapTasks {
		loc := MapLocation{WorkerID: m.Holder}
		if w := c.workers[m.Holder]; w != nil {
			loc.Addr = w.Addr
		}
		reply.MapLocations[x] = loc
	}

	logAssign(ReduceTask, y, workerID, a)
	return c.persistLocked()
}

func logAssign(tt TaskType, id, workerID int, a *attempt) {
	event := "ASSIGN"
	if a.Backup {
		event = "ASSIGN_BACKUP"
	}
	logf("coord", event, "%s=%d worker=%d attempt=%d", tt, id, workerID, a.ID)
}

// completeLocked marks t Completed and records statistics. The caller
// persists afterwards.
func (c *Coordinator) completeLocked(tt TaskType, id int, t *task, workerID, attemptID int) {
	if a := t.running[attemptID]; a != nil && a.WorkerID == workerID {
		c.durations[tt] = append(c.durations[tt], time.Since(a.Start).Seconds())
		if len(t.running) > 1 {
			winner := "original"
			if a.Backup {
				winner = "backup"
			}
			logf("coord", "SPECULATION_RESULT", "%s=%d winner=%s attempt=%d", tt, id, winner, attemptID)
		}
	}
	t.State = Completed
	t.running = make(map[int]*attempt) // losers get Abort in their next heartbeat
	t.fetchFailures = 0
	t.adoptable = false
	logf("coord", "COMPLETE", "%s=%d worker=%d attempt=%d", tt, id, workerID, attemptID)
}

// dropAttemptLocked forgets one attempt (its worker died or it was aborted).
// A task with no attempt left goes back to Idle, so it is reassigned at once
// instead of after the timeout.
func (c *Coordinator) dropAttemptLocked(t *task, attemptID, workerID int) {
	if t.State != InProgress {
		return
	}
	if a := t.running[attemptID]; a != nil && a.WorkerID == workerID {
		delete(t.running, attemptID)
	}
	if len(t.running) == 0 {
		t.State = Idle
	}
}

// resetMapLocked sends a Completed Map task back to Idle because its output
// is lost (holder dead) or cannot be fetched. The caller persists.
func (c *Coordinator) resetMapLocked(x int, reason string) {
	m := c.mapTasks[x]
	logf("coord", "RESET", "map=%d holder=%d reason=%s", x, m.Holder, reason)
	m.State = Idle
	m.Holder = 0
	m.fetchFailures = 0
	m.adoptable = false
	m.running = make(map[int]*attempt)
}

// mapOutputNeededLocked reports whether some Reduce task may still have to
// fetch Map output: a Reduce task that is not Completed and none of whose
// running attempts has fetched all its partitions yet.
//
// If a reducer that already fetched everything dies later, its new attempt
// will fail to fetch and the FetchFailed path re-executes the Map then.
func (c *Coordinator) mapOutputNeededLocked() bool {
	for _, r := range c.reduceTasks {
		if r.State == Completed {
			continue
		}
		fetched := false
		for _, a := range r.running {
			if a.FetchedAll {
				fetched = true
				break
			}
		}
		if !fetched {
			return true
		}
	}
	return false
}

// ===========================================================================
// Monitor: dead-worker detection
// ===========================================================================

// monitor runs once per second and declares workers dead after DeadAfter
// without any RPC or heartbeat.
func (c *Coordinator) monitor() {
	for {
		time.Sleep(time.Second)
		c.mu.Lock()
		changed := false
		for id, w := range c.workers {
			if !w.dead && !w.exited && time.Since(w.lastSeen) > c.cfg.DeadAfter {
				c.declareDeadLocked(id)
				changed = true
			}
		}
		if changed {
			c.persistLocked()
		}
		c.mu.Unlock()
	}
}

// declareDeadLocked handles a worker that stopped sending heartbeats:
//   - its running attempts are dropped (tasks go back to Idle at once);
//   - Map outputs on its disk that some reducer still needs are re-executed.
//
// Completed Reduce tasks are never touched: their output is on the
// coordinator's disk.
func (c *Coordinator) declareDeadLocked(id int) {
	c.workers[id].dead = true
	logf("coord", "WORKER_DEAD", "worker=%d silent_for=%v", id, c.cfg.DeadAfter)
	if c.job == nil {
		return
	}

	for _, ts := range [][]*task{c.mapTasks, c.reduceTasks} {
		for _, t := range ts {
			for aid, a := range t.running {
				if a.WorkerID == id {
					c.dropAttemptLocked(t, aid, id)
				}
			}
		}
	}

	if c.jobDoneLocked() || !c.mapOutputNeededLocked() {
		return
	}
	for x, m := range c.mapTasks {
		if m.State == Completed && m.Holder == id {
			c.resetMapLocked(x, "lost-output")
		}
	}
}

// ===========================================================================
// Speculative execution (DESIGN.md section 6.2)
// ===========================================================================

// pickSpeculative chooses a task to back up on workerID, or returns false.
// Called only when no Idle or expired task exists.
//
// For each running attempt a (elapsed t, progress p):
//
//	rate r = p / t            time left L = (1 − p) / r   (∞ if p = 0)
//
// Reference rate  = median of 1/duration over completed tasks of this type
// and of the rates of the other running attempts.
// Normal duration = median duration of completed tasks of this type.
//
// a is a candidate if
//
//	t ≥ max(MinRuntime, MinFactor × normal) (enough evidence)
//	r < SlowFactor × reference rate        (clearly slower than its peers)
//	L > WorthFactor × normal duration      (a fresh copy would finish first)
//
// and the candidate with the largest L is chosen (Longest Approximate Time
// to End). With equally fast workers no attempt passes the second test, so
// no backup is ever launched.
func (c *Coordinator) pickSpeculative(tt TaskType, ts []*task, workerID int, now time.Time) (int, bool) {
	if !c.cfg.Speculate {
		return 0, false
	}
	done := c.durations[tt]
	if len(done) == 0 {
		return 0, false // no completed task yet: nothing to compare with
	}

	// Cap on simultaneous backups.
	running := 0
	for _, ts2 := range [][]*task{c.mapTasks, c.reduceTasks} {
		for _, t := range ts2 {
			for _, a := range t.running {
				if a.Backup {
					running++
				}
			}
		}
	}
	limit := int(math.Floor(c.cfg.BackupCap * float64(c.liveWorkersLocked())))
	if limit < 1 {
		limit = 1
	}
	if running >= limit {
		return 0, false
	}

	// "Normal" duration: median of completed attempts (robust to outliers).
	// An attempt is judged only after max(MinRuntime, MinFactor × normal):
	// short delays from scheduling noise must not trigger backups.
	normal := median(done)
	minRun := c.cfg.MinRuntime.Seconds()
	if f := c.cfg.MinFactor * normal; f > minRun {
		minRun = f
	}

	// Rates of the attempts currently running (only single-attempt tasks:
	// a task that already has a backup is not considered again).
	type cand struct {
		idx  int
		rate float64
		left float64
		el   float64
	}
	var cands []cand
	for i, t := range ts {
		if t.State != InProgress || len(t.running) != 1 {
			continue
		}
		for _, a := range t.running {
			if a.WorkerID == workerID {
				continue // never back up a task on the worker running it
			}
			el := now.Sub(a.Start).Seconds()
			if el < minRun {
				continue
			}
			r := a.Progress / el
			left := math.Inf(1)
			if r > 0 {
				left = (1 - a.Progress) / r
			}
			cands = append(cands, cand{i, r, left, el})
		}
	}
	if len(cands) == 0 {
		return 0, false
	}

	best := -1
	bestLeft := 0.0
	for _, cd := range cands {
		// Reference: completed tasks + the other running attempts.
		var rates []float64
		for _, d := range done {
			if d > 0 {
				rates = append(rates, 1/d)
			}
		}
		for _, o := range cands {
			if o.idx != cd.idx {
				rates = append(rates, o.rate)
			}
		}
		ref := median(rates)
		if cd.rate >= c.cfg.SlowFactor*ref {
			continue // not clearly slower than its peers
		}
		if cd.left <= c.cfg.WorthFactor*normal {
			continue // will finish before a copy could
		}
		if best < 0 || cd.left > bestLeft {
			best, bestLeft = cd.idx, cd.left
		}
	}
	if best < 0 {
		return 0, false
	}
	logf("coord", "SPECULATE", "%s=%d time_left=%.2fs normal=%.2fs", tt, best, bestLeft, normal)
	return best, true
}

func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	ys := append([]float64(nil), xs...)
	sort.Float64s(ys)
	n := len(ys)
	if n%2 == 1 {
		return ys[n/2]
	}
	return (ys[n/2-1] + ys[n/2]) / 2
}
