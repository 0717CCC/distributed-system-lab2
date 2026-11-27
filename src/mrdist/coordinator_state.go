package mrdist

//
// Coordinator persistence (DESIGN.md sections 5.2 and 5.3).
//
// What is saved: the job, the worker table, and for every task its State,
// number of Attempts and (Map) Holder. What is not saved: attempt start
// times, progress and worker liveness. They describe the running system
// and are rebuilt after a restart from fresh heartbeats.
//
// When: after every state transition, before the RPC that caused it
// replies, while c.mu is held. How: write state.tmp, fsync, rename. A crash
// leaves either the previous or the new state, never a mix.
//

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

type savedTask struct {
	State    TaskState
	Attempts int
	Holder   int
}

type savedState struct {
	Job          *jobInfo
	NextWorkerID int
	Workers      map[int]string // WorkerID → file-server address
	MapTasks     []savedTask
	ReduceTasks  []savedTask
}

func (c *Coordinator) statePath() string { return filepath.Join(c.cfg.DataDir, "state.json") }

// persistLocked saves the coordinator state. Must be called with c.mu held.
func (c *Coordinator) persistLocked() error {
	s := savedState{
		Job:          c.job,
		NextWorkerID: c.nextWorkerID,
		Workers:      make(map[int]string, len(c.workers)),
		MapTasks:     saveTasks(c.mapTasks),
		ReduceTasks:  saveTasks(c.reduceTasks),
	}
	for id, w := range c.workers {
		s.Workers[id] = w.Addr
	}
	data, err := json.MarshalIndent(&s, "", "  ")
	if err != nil {
		return err
	}
	if err := writeFileAtomic(c.statePath(), data, true); err != nil {
		logf("coord", "PERSIST_FAILED", "err=%q", err)
		return err
	}
	return nil
}

func saveTasks(ts []*task) []savedTask {
	out := make([]savedTask, len(ts))
	for i, t := range ts {
		out[i] = savedTask{State: t.State, Attempts: t.Attempts, Holder: t.Holder}
	}
	return out
}

// loadState restores a saved state, if any (called once, at startup).
//
// Recovery rules:
//   - InProgress tasks stay InProgress with their timeout clock restarted:
//     the worker that was running them gets a full TaskTimeout to report,
//     so a coordinator restart does not by itself cause re-execution.
//   - Every known worker gets lastSeen = now: a grace period of DeadAfter
//     before it can be declared dead.
//   - A Completed Reduce task whose output file is missing is redone.
func (c *Coordinator) loadState() error {
	data, err := os.ReadFile(c.statePath())
	if os.IsNotExist(err) {
		return nil // first start
	}
	if err != nil {
		return err
	}
	var s savedState
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}

	now := time.Now()
	c.job = s.Job
	if s.NextWorkerID > c.nextWorkerID {
		c.nextWorkerID = s.NextWorkerID
	}
	for id, addr := range s.Workers {
		c.workers[id] = &workerInfo{Addr: addr, lastSeen: now}
	}
	c.mapTasks = loadTasks(s.MapTasks, now)
	c.reduceTasks = loadTasks(s.ReduceTasks, now)

	for y, t := range c.reduceTasks {
		if t.State != Completed {
			continue
		}
		if _, err := os.Stat(filepath.Join(c.outDir(), outputName(y))); err != nil {
			logf("coord", "RESET", "reduce=%d reason=output-missing", y)
			t.State = Idle
		}
	}
	if c.job != nil && c.allCompletedLocked(c.mapTasks) {
		c.mapsCompleteAt = now.Add(-c.cfg.ReduceDelay) // no second demo delay
	}

	if c.job != nil {
		logf("coord", "RECOVERED", "job=%s maps_done=%d/%d reduces_done=%d/%d workers=%d",
			c.job.JobID, countCompleted(c.mapTasks), len(c.mapTasks),
			countCompleted(c.reduceTasks), len(c.reduceTasks), len(c.workers))
	} else {
		logf("coord", "RECOVERED", "no job yet, workers=%d", len(c.workers))
	}
	return nil
}

func loadTasks(saved []savedTask, now time.Time) []*task {
	ts := newTasks(len(saved))
	for i, st := range saved {
		ts[i].State = st.State
		ts[i].Attempts = st.Attempts
		ts[i].Holder = st.Holder
		if st.State == InProgress {
			ts[i].lastAssigned = now // full timeout for the worker still running it
			ts[i].adoptable = true   // its attempts are re-learned from heartbeats
		}
	}
	return ts
}
