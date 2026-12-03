# TDA596 Lab 2: MapReduce

A MapReduce system in Go, built on the MIT 6.5840 lab skeleton: a basic version that runs on one machine with a shared file system, and a distributed version (advanced part) that runs on several machines without one.

Full design notes: [`docs/DESIGN.md`](docs/DESIGN.md).

## Contents

- [Folder architecture](#folder-architecture)
- [Design overview](#design-overview)
	- [Basic part](#basic-part)
	- [Advanced part](#advanced-part)
- [Quick start](#quick-start)
	  - [Basic part](#basic-part-1)
	  - [Advanced part on one machine](#advanced-part-on-one-machine)
	  - [Advanced part on several machines (AWS)](#advanced-part-on-several-machines-aws)
- [Testing](#testing)
	  - [Basic implementation](#basic-implementation)
	  - [Advanced 2.1: distribution and worker failures](#advanced-21-distribution-and-worker-failures)
		- [Test 1: RPC, local intermediate files, outputs on the coordinator](#test-1-rpc-local-intermediate-files-outputs-on-the-coordinator)
		- [Test 2: no task runs more than once when nothing fails](#test-2-no-task-runs-more-than-once-when-nothing-fails)
		- [Test 3: a task not completed within 10 s is reassigned](#test-3-a-task-not-completed-within-10-s-is-reassigned)
		- [Test 4: a dead worker is detected through heartbeats](#test-4-a-dead-worker-is-detected-through-heartbeats)
		- [Test 5: lost Map output is re-executed](#test-5-lost-map-output-is-re-executed)
		- [Test 6: only the Map tasks that need it are re-executed](#test-6-only-the-map-tasks-that-need-it-are-re-executed)
	  - [Advanced 2.2: coordinator failure](#advanced-22-coordinator-failure)
	  - [Advanced 2.3: straggler mitigation](#advanced-23-straggler-mitigation)
    
## Folder architecture

```
6.5840/
|-- README.md
|-- docs/
|   |-- DESIGN.md               design notes
|   |-- ASSIGNMENT.pdf          lab requirement
|
|-- scripts/
|   |-- build.sh                build the advanced binaries + plugins into bin/
|   |-- local-cluster.sh        run coordinator, workers, and user on one machine
|
|-- bin/                        build output (not in git)
|
|-- src/
    |-- go.mod, go.sum          Go module "6.5840"
    |
    |-- mr/                     BASIC PART (our implementation of the skeleton)
    |   |-- rpc.go                GetTask / ReportTask messages
    |   |-- coordinator.go        task tables, 10 s timeout, Done()
    |   |-- worker.go             worker loop, doMap, doReduce, atomic writes
    |
    |-- mrdist/                 ADVANCED PART (library)
    |   |-- common.go             shared types, ihash, logging, atomic file writes
    |   |-- rpc.go                all RPC messages, TCP call + retry helpers
    |   |-- worker.go             worker loop, heartbeats, file server, slowdown
    |   |-- user.go               submit / status / fetch
    |   |-- coordinator.go        coordinator data + RPC handlers
    |   |-- coordinator_state.go  persistence and restart recovery
    |   |-- coordinator_sched.go  assignment, timeouts, dead workers, lost Map output, speculation
    |
    |-- cmd/                    ADVANCED PART (programs)
    |   |-- mrdist-coordinator/
    |   |-- mrdist-worker/
    |   |-- mrdist-user/
    |
    |-- main/                   skeleton : mrcoordinator.go, mrworker.go, pg-*.txt,
    |                           mrsequential.go, test-mr.sh, test-mr-many.sh, 
    |-- mrapps/                 skeleton : wc.go, indexer.go and test plugins
    |
    |-- raft/ kvraft/ shardctrler/ shardkv/ labrpc/ labgob/ porcupine/ models/
        ( other MIT labs; not used by this lab )
```


## Design overview

### Basic part

One coordinator and several workers on **one machine**. Workers pull tasks over RPC (Unix socket); all data moves through the **shared directory**.

```
+----------------- Coordinator process -----------------+
| main goroutine: for !Done() { sleep 1 s }             |
| RPC server (Unix socket), one goroutine per RPC       |
|   GetTask    -> pick a task, mark InProgress          |
|   ReportTask -> mark Completed                        |
| state: mapTasks[M], reduceTasks[R], counters, mu      |
+---------------------------^---------------------------+
                            | RPC (control only): worker -> coordinator
          +-----------------+-----------------+
       Worker 1          Worker 2          Worker 3
          |                 |                 |
          v                 v                 v
+------------- shared directory (data) -----------------+
| pg-*.txt  ->  mr-X-Y (M x R files)  ->  mr-out-Y (R)  |
+-------------------------------------------------------+
```

- **Map task X** reads input file X, partitions its output with `ihash(key) % nReduce`, and writes `mr-X-0 … mr-X-(R−1)`. 
- **Reduce task Y** starts only after every Map task is done, reads `mr-0-Y … mr-(M−1)-Y`, sorts, and writes `mr-out-Y`.
- A task not completed within **10 s** is given to another worker. The first completion wins; tasks are deterministic and files are written with temp + rename, so a duplicate is harmless.
- Workers exit when they receive `ExitTask`, or when the coordinator has already exited.

### Advanced part

Coordinator, workers and user on **separate machines, with no shared file system**. Every worker also runs an RPC server, so other workers can fetch its Map output.

```
                                                                             
┌────────────────────── Coordinator (machine A) ────────────────────────┐    
│    RPC server :9000   state.json   inputs/pg-*.txt   out/mr-out-Y     │    
└───────────▲─────────────────────▲───────────────────────────────▲─────┘          
			│                     │                               │          
SubmitJob,  │       Register,     │                               │          
JobStatus,  │       GetTask,      │                               │          
FetchOutput │       Heartbeat,    │                  (SAME RPCs)  │          
			│		ReportTask,   │                               │          
			│		FetchFailed   │                               │          
   ┌────────┴─────┐       ┌───────┴──────────┐           ┌────────┴─────────┐
   │ User         │       │ Worker 1 (B)     │           │ Worker 2 (C)     │
   │ (machine U)  │       │ RPC server :9100 │◀────────▶│ RPC server :9100 │
   └──────────────┘       │ data/mr-X-Y      │ Fetch     │ data/mr-X-Y      │
						  └──────────────────┘ Partition └──────────────────┘

```

|Requirement|Mechanism|
|---|---|
|2.1 Distribution|`net/rpc` over TCP; Map output stays on the Map worker; reducers fetch it; outputs are uploaded to the coordinator|
|2.1 Worker failures|Heartbeat every 1 s (dead after 5 s of silence) + 10 s task timeout|
|2.1 Lost Map output|When a worker dies, its Map outputs that a reducer still needs are re-executed|
|2.1 No unnecessary re-execution|Only needed tasks are redone; every assignment is logged with its attempt number|
|2.2 Coordinator failure|Workers and user retry with back-off (never "job done"); state saved to `state.json` after every change; restart resumes it|
|2.3 Straggler mitigation|Progress in every heartbeat; LATE-style speculation: back up a clearly slow task on an idle worker; first copy to finish wins|


## Quick start

### Basic part

```bash
cd src/main
bash test-mr.sh                # expected: *** PASSED ALL TESTS
```

### Advanced part on one machine

```bash
bash scripts/build.sh          # -> bin/: mrdist/, wc.so, indexer.so, mrsequential
bash scripts/local-cluster.sh  # expected: *** output matches mrsequential
```

Rebuild with `build.sh` after **every** code change: the worker and the plugins must come from the same build. `RACE=-race bash scripts/build.sh` builds everything with the race detector.

`local-cluster.sh` options (environment variables):

|Variable|Default|Meaning|
|---|---|---|
|`WORKERS`|2|Number of workers|
|`APP`|wc|`wc` or `indexer`|
|`NREDUCE`|10|Number of Reduce tasks|
|`SPECULATE`|0|`1` = coordinator runs with `-speculate`|
|`SLOW`|(none)|The last worker is this many times slower|

Logs of each run stay in the printed run directory (`/tmp/mrdist-run.XXXX`).

### dvanced part on several machines (AWS)
-- TODO


## Testing

### Basic implementation

From the repository root:

```bash
cd src/main
bash test-mr.sh                     # expected: *** PASSED ALL TESTS
bash test-mr-many.sh 10             # expected: *** PASSED ALL 10 TESTING TRIALS
```

Race check without editing the original script (run in `src/main`):

```bash
sed 's/^# RACE=-race/RACE=-race/' test-mr.sh > test-mr-race.sh
bash test-mr-race.sh 2>&1 | tee race.log
grep -c "DATA RACE" race.log        # expected: 0
rm test-mr-race.sh race.log
```

Do not run two test scripts at the same time: they share the coordinator socket.

### Advanced 2.1: distribution and worker failures

All commands below are run from the repository root, each process in its own terminal (T1 = coordinator, T2/T3 = workers, T4 = user). "Kill" means pressing **Ctrl-C** in that terminal.

#### Test 1: RPC, local intermediate files, outputs on the coordinator

Run a normal job, then check where the files ended up.

```bash
# T1: coordinator
bin/mrdist-coordinator -listen :9000 -data coord-data -fresh 2>&1 | tee coord.log

# T2, T3: workers (each with its own port and data directory)
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9101 -data w1-data -plugin bin/wc.so
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9102 -data w2-data -plugin bin/wc.so

# T4: user
(cd src/main && ../../bin/mrdist-user -coord 127.0.0.1:9000 run -nreduce 10 -out results pg-*.txt)

# Expected intermediate files: mr-X-Y, split between the two workers
ls w1-data w2-data
# Expected output Files: mr-out-0 ... mr-out-9 is on the coordinator        
ls coord-data/out         
```

#### Test 2: no task runs more than once when nothing fails

Using the log of test 1:

```bash
# lists every second (or later) execution
grep "attempt=" coord.log | grep -v "attempt=1"    
```

Expected: no output, and the user's last line shows `re-executions=0`.

#### Test 3: a task not completed within 10 s is reassigned

Slow the workers down so a task is still running when you kill its worker, and delay dead-worker detection to 30 s, so that only the 10 s task timeout can act.

```bash
# T1: coordinator, heartbeat-based detection pushed out to 30 s
bin/mrdist-coordinator -listen :9000 -data coord-data -fresh -dead-after 30s 2>&1 | tee coord.log

# T2, T3: workers, 5x slower
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9101 -data w1-data -plugin bin/wc.so -slowdown 5
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9102 -data w2-data -plugin bin/wc.so -slowdown 5

# T4: user
(cd src/main && ../../bin/mrdist-user -coord 127.0.0.1:9000 run -nreduce 10 -out results pg-*.txt)

# as soon as T2 prints "TASK_START map=...", kill T2 (Ctrl-C)
```

Expected in T1, 10 s after the task was assigned:

```
[coord] TIMEOUT map=1 attempt=1 after=10s
[coord] ASSIGN map=1 worker=2 attempt=2
[coord] COMPLETE map=1 worker=2 attempt=2
```

The job then completes, and the user shows `re-executions=1`.

#### Test 4: a dead worker is detected through heartbeats

Same as test 3, but with the default detection (5 s without heartbeats):

```bash
# T1: coordinator (default -dead-after 5s)
bin/mrdist-coordinator -listen :9000 -data coord-data -fresh 2>&1 | tee coord.log

# T2, T3: workers, 5x slower
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9101 -data w1-data -plugin bin/wc.so -slowdown 5
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9102 -data w2-data -plugin bin/wc.so -slowdown 5

# T4: user
(cd src/main && ../../bin/mrdist-user -coord 127.0.0.1:9000 run -nreduce 10 -out results pg-*.txt)

# while T2 is running a Map, kill T2 (Ctrl-C)
```

Expected in T1, within 5 s (before the 10 s timeout):

```
[coord] WORKER_DEAD worker=1 silent_for=5s
[coord] ASSIGN map=... worker=2 attempt=2
```

#### Test 5: lost Map output is re-executed

Delay the Reduce phase, so you can kill a worker after its Map tasks are completed but before any reducer has fetched its output.

```bash
# T1: coordinator, waits 8 s between the Map phase and the Reduce phase
bin/mrdist-coordinator -listen :9000 -data coord-data -fresh -reduce-delay 8s 2>&1 | tee coord.log

# T2, T3: workers
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9101 -data w1-data -plugin bin/wc.so
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9102 -data w2-data -plugin bin/wc.so

# T4: user
(cd src/main && ../../bin/mrdist-user -coord 127.0.0.1:9000 run -nreduce 10 -out results pg-*.txt)

# as soon as T1 prints "MAP_PHASE_DONE", kill T2 (Ctrl-C)
```

Expected in T1:

```
[coord] MAP_PHASE_DONE
[coord] WORKER_DEAD worker=1 silent_for=5s
[coord] RESET map=0 holder=1 reason=lost-output
[coord] RESET map=3 holder=1 reason=lost-output
[coord] ASSIGN map=0 worker=2 attempt=2
...
```

#### Test 6: only the Map tasks that need it are re-executed

This test reuses the log of test 5. First, list which worker completed each Map task; then list which Map tasks were reset. The two lists should match: every reset Map was completed by the killed worker, and no Map of the surviving worker was reset.

```bash
# who completed each Map the first time
grep "COMPLETE map" coord.log | grep "attempt=1"    

# which Maps were reset
grep "RESET" coord.log                              
```

Expected: only the Maps completed by the killed worker appear in `RESET`.

### Advanced 2.2: coordinator failure

One run covers all four requirements: kill the coordinator in the middle of a job, wait, and restart it.

```bash
# T1: coordinator
bin/mrdist-coordinator -listen :9000 -data coord-data -fresh 2>&1 | tee coord.log

# T2, T3: workers, 4x slower so the job lasts long enough
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9101 -data w1-data -plugin bin/wc.so -slowdown 4
bin/mrdist-worker -coord 127.0.0.1:9000 -listen :9102 -data w2-data -plugin bin/wc.so -slowdown 4

# T4: user
(cd src/main && ../../bin/mrdist-user -coord 127.0.0.1:9000 run -nreduce 10 -out results pg-*.txt)

# when a few "COMPLETE reduce=..." lines have appeared in T1, kill T1 (Ctrl-C)
# wait about 5 s, then restart it in T1:
#   - the same command WITHOUT -fresh (so it loads coord-data/state.json)
#   - tee -a appends to the old log instead of overwriting it
bin/mrdist-coordinator -listen :9000 -data coord-data 2>&1 | tee -a coord.log
```

**Requirement 1: workers detect the outage and do not treat it as "job done".** While the coordinator is down, T2 and T3 keep running and retry with growing delays:

```
[worker] UNREACHABLE addr=127.0.0.1:9000 method=Coordinator.GetTask retry_in=1s ...
[worker] UNREACHABLE addr=127.0.0.1:9000 method=Coordinator.GetTask retry_in=2s ...
[worker] UNREACHABLE addr=127.0.0.1:9000 method=Coordinator.GetTask retry_in=4s ...
```

**Requirement 2: the coordinator resumes from its saved state.** After the restart, T1 shows:

```
[coord] RECOVERED job=... maps_done=8/8 reduces_done=3/10 workers=2
```

Tasks completed before the crash are not assigned again.

**Requirement 3: workers reconnect and continue.** T2 and T3 show `RECONNECTED`, followed by `TASK_START` lines, and the user finishes normally.

**Requirement 4: reports for tasks assigned by the old coordinator are accepted.** Tasks that were running during the crash completed with their original attempt number:

```bash
# lines after the restart
sed -n '/RECOVERED/,$p' coord.log | grep -E "ADOPT_ATTEMPT|COMPLETE"   
# expected: empty
grep "attempt=" coord.log | grep -v "attempt=1"                        
```

To look at the saved state itself (`State`: 0 = Idle, 1 = InProgress, 2 = Completed):

```bash
cat coord-data/state.json
```

### Advanced 2.3: straggler mitigation

The comparison is easiest with `local-cluster.sh`. Run each command three times and report the median job time.

```bash
# Run A: 10 s timeout only, the third worker is 40x slower
WORKERS=3 SLOW=40 bash scripts/local-cluster.sh
#   expected: backups=0; the slow worker's tasks stay below 10 s, so the timeout never helps

# Run B: speculation on, same slow worker
WORKERS=3 SLOW=40 SPECULATE=1 bash scripts/local-cluster.sh
#   expected: backups >= 1 and a shorter job time than run A

# Run C: speculation on, all workers normal
WORKERS=3 SPECULATE=1 bash scripts/local-cluster.sh
#   expected: backups=0 (no unnecessary work)
```

To see what happened in run B, look in the run directory printed at its start:

```bash
RUN=/tmp/mrdist-run.XXXX       # replace with the directory printed by run B

# the coordinator saw a slow task, backed it up, and the backup won
grep -E "SPECULATE|ASSIGN_BACKUP|SPECULATION_RESULT" $RUN/coord.log
#   [coord] SPECULATE map=2 time_left=+Infs normal=0.06s
#   [coord] ASSIGN_BACKUP map=2 worker=2 attempt=2
#   [coord] SPECULATION_RESULT map=2 winner=backup attempt=2

# the slow worker (always the last one) was told to stop its copy
grep -E "ABORT|TASK_STOPPED" $RUN/w3.log
```

`SLOW=40` is for a normal build. A slow task is only judged after `max(1 s, 2 × normal task time)`, so it must run longer than that. With a race build (`RACE=-race bash scripts/build.sh`), everything is slower, and `SLOW=8` is enough.

To show the same thing live in four terminals: add `-speculate` to the coordinator and `-slowdown 40` to one worker.
