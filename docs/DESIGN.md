# TDA596 Lab 2 Design Notes: MapReduce

## Contents

- [0. Scope and code layout](#0-scope-and-code-layout)
- [1. Roles and relationships](#1-roles-and-relationships)
- [2. Basic part](#2-basic-part)
    - [2.1 Task lifecycle](#21-task-lifecycle)
    - [2.2 RPCs](#22-rpcs)
    - [2.3 Worker lifecycle](#23-worker-lifecycle)
    - [2.4 Flow of each handler and task](#24-flow-of-each-handler-and-task)
    - [2.5 Files](#25-files)
    - [2.6 Failures and edge cases](#26-failures-and-edge-cases)
    - [2.7 Data structures and mechanisms](#27-data-structures-and-mechanisms)
- [3. Advanced part: overview](#3-advanced-part-overview)
- [4. Advanced 2.1: distribution and worker failures](#4-advanced-21-distribution-and-worker-failures)
- [5. Advanced 2.2: coordinator failure](#5-advanced-22-coordinator-failure)
- [6. Advanced 2.3: straggler mitigation](#6-advanced-23-straggler-mitigation)
- [7. Demo plan](#7-demo-plan)
- [8. Implementation roadmap](#8-implementation-roadmap)
- [9. Open questions](#9-open-questions)

---

## 0. Scope and code layout

The basic part is graded by `test-mr.sh` with the **original** `main/mrcoordinator.go` and `main/mrworker.go`, which run everything on one machine over a Unix socket. The advanced part needs TCP addresses, a worker-side server, persistence and a user program, so it lives in a **separate package with its own binaries**. The spec allows this: the advanced part does not have to be integrated with the basic part.

| Part     | Location                         | Entry points                                                   | Checked by                 |
| -------- | -------------------------------- | -------------------------------------------------------------- | -------------------------- |
| Basic    | `src/mr/` (`coordinator.go`, `worker.go`, `rpc.go`) | `main/mrcoordinator.go`, `main/mrworker.go` (unchanged) | `test-mr.sh`, `test-mr-many.sh` |
| Advanced | `src/mrdist/` (library)          | `src/cmd/mrdist-coordinator`, `src/cmd/mrdist-worker`, `src/cmd/mrdist-user` | Live demo (section 7)       |

`mrdist` imports `6.5840/mr` only for the `KeyValue` type, so the same plugins (`wc.so`, `indexer.so`) work in both parts.

---

## 1. Roles and relationships

### 1.1 The roles (basic part)

| Role            | What it is                                             | Where it lives                       | In the code                               |
| --------------- | ------------------------------------------------------ | ------------------------------------ | ----------------------------------------- |
| **Coordinator** | One process that hands out tasks and tracks them       | `mrcoordinator` process              | `Coordinator` struct in `mr/coordinator.go` |
| **Worker**      | One or more processes that run tasks                   | `mrworker` processes                 | `Worker()` loop in `mr/worker.go`         |
| **Application** | The Map and Reduce functions                           | Plugin `.so`, loaded by each worker  | `mapf`, `reducef`                         |
| **Map task X**  | Run `mapf` on input file X, write `nReduce` buckets    | Executed by some worker              | `mapTasks[X]`                             |
| **Reduce task Y** | Merge bucket Y of every Map task, write `mr-out-Y`   | Executed by some worker              | `reduceTasks[Y]`                          |

### 1.2 Containment

```
┌──────────────── Coordinator process ────────────────┐
│  main goroutine: for !Done() { sleep 1 s }          │
│  RPC server (Unix socket), one goroutine per RPC    │
│  ├ GetTask    → pick a task, mark InProgress        │
│  └ ReportTask → mark Completed                      │
│  state: mapTasks[M], reduceTasks[R], counters, mu   │
└──────────────────────────▲──────────────────────────┘
                           │ RPC (control only): worker → coordinator
          ┌────────────────┼────────────────┐
       Worker 1         Worker 2         Worker 3
          │                │                │
          ▼                ▼                ▼
┌──────────── shared directory (data) ────────────────┐
│ pg-*.txt  →  mr-X-Y (M × R files)  →  mr-out-Y (R)  │
└─────────────────────────────────────────────────────┘
```

### 1.3 Key ideas

- **Workers pull, the coordinator only answers.** The coordinator never contacts a worker; every interaction starts with a worker's `call()`. Telling a worker to stop is done by answering its next `GetTask` with `Exit`.
- **Control over RPC, data over files.** RPCs carry small messages ("do Map 3"); input, intermediate and output data move through the shared file system.
- **Tasks are deterministic and their outputs are written atomically.** Running a task twice produces the same files, and a reader never sees a partial file. So duplicate execution is harmless, and the first completion report wins.
- **One mutex protects all coordinator state.** Every RPC runs in its own goroutine, and `Done()` runs in the main goroutine.

### 1.4 Identifiers

- **Map task X**: `0 … M−1`, where M is the number of input files. X is assigned by the coordinator, not derived from the file name.
- **Reduce task Y**: `0 … R−1`, where R = `nReduce` (10, passed by `mrcoordinator.go`). Y is also the bucket number.
- A task is identified by `(Type, TaskID)`. Workers have no identity in the basic part.

---

## 2. Basic part

### 2.1 Task lifecycle

```
            assigned by GetTask             ReportTask (first one)
   Idle ──────────────────────────▶ InProgress ──────────────────────▶ Completed
    ▲                                   │
    └──── not completed within 10 s ────┘   (checked lazily inside GetTask)
```

The job has three phases, derived from counters rather than stored:

| Phase  | Condition                         | `GetTask` hands out             |
| ------ | --------------------------------- | ------------------------------- |
| Map    | `mapsDone < M`                    | Map tasks, otherwise `Wait`     |
| Reduce | `mapsDone == M && reducesDone < R` | Reduce tasks, otherwise `Wait`  |
| Done   | `reducesDone == R`                | `Exit`                          |

**Why Reduce waits for every Map:** any Map task may produce keys for bucket Y. Starting Reduce Y early would miss those keys, and the wrong output could not be fixed afterwards.

### 2.2 RPCs

| RPC          | Caller → callee       | Args                 | Reply                                          | When                          |
| ------------ | --------------------- | -------------------- | ---------------------------------------------- | ----------------------------- |
| `GetTask`    | worker → coordinator  | (none)               | `Type`, `TaskID`, `Filename`, `NReduce`, `NMap` | Whenever the worker is free   |
| `ReportTask` | worker → coordinator  | `Type`, `TaskID`     | (none)                                         | After a task's files are renamed into place |

```go
// mr/rpc.go
type TaskType int

const (
    MapTask TaskType = iota + 1 // start at 1: gob does not send zero values
    ReduceTask
    WaitTask
    ExitTask
)

type GetTaskArgs struct{}

type GetTaskReply struct {
    Type     TaskType
    TaskID   int
    Filename string // Map: input file
    NReduce  int    // Map: number of buckets
    NMap     int    // Reduce: number of intermediate files to read
}

type ReportTaskArgs struct {
    Type   TaskType
    TaskID int
}

type ReportTaskReply struct{}
```

RPC rules applied: every field is capitalized, and every call uses a fresh `reply := T{}` declared inside the loop.

### 2.3 Worker lifecycle

```
Worker(mapf, reducef):
  loop:
    reply := GetTaskReply{}                 fresh reply on every call
    call("Coordinator.GetTask") fails?      → return (coordinator exited, job done)
    switch reply.Type:
      MapTask    → doMap    → call ReportTask (fails → return)
      ReduceTask → doReduce → call ReportTask (fails → return)
      WaitTask   → sleep 500 ms
      ExitTask   → return
```

The worker ends in one of two ways. Normally it gets `Exit` while the coordinator is still in its final one-second sleep. If it misses that window, its next `call()` fails, and it exits as well.

### 2.4 Flow of each handler and task

#### GetTask (coordinator)

```
mu.Lock
→ phase Map?
     pick a Map task that is Idle, or InProgress for more than 10 s
       found → State = InProgress, StartTime = now
               reply {MapTask, X, files[X], R}
       none  → reply {WaitTask}
→ phase Reduce?
     same with reduceTasks → reply {ReduceTask, Y, NMap: M} or {WaitTask}
→ phase Done → reply {ExitTask}
mu.Unlock
```

- **Lazy timeout check.** A task is reassigned only when some worker asks for work and the task has been InProgress for more than 10 s. Waiting workers poll every 500 ms, so a timed-out task is noticed quickly, and no timer goroutine is needed.
- **No early reassignment.** A healthy task is never reassigned before 10 s, so a run without crashes executes each task exactly once (job count test).

#### ReportTask (coordinator)

```
mu.Lock
→ task := mapTasks[ID] or reduceTasks[ID]
→ task.State != Completed?
     yes → State = Completed, mapsDone++ or reducesDone++
     no  → duplicate report (a reassigned task finished twice): ignore
mu.Unlock
```

- **Who reported does not matter.** If the original worker finishes after the 10-second reassignment but before the new one, its result is accepted. Both copies produce identical files.

#### Done (coordinator, called by `mrcoordinator.go` once per second)

```
mu.Lock → return reducesDone == R → mu.Unlock
```

`Done()` only reports the status. `mrcoordinator.go` exits one second after it first returns `true`.

#### doMap (worker)

```
content = os.ReadFile(Filename)
kva     = mapf(Filename, content)          pass the file name unchanged (indexer prints it)
buckets[ihash(kv.Key) % NReduce] += kv
for y in 0 … NReduce−1:                    every bucket, even if empty
    tmp = os.CreateTemp(".", "tmp-map-*")
    json.Encoder(tmp).Encode(each kv in buckets[y])
    tmp.Close()
    os.Rename(tmp, "mr-X-y")               atomic: complete file or nothing
```

#### doReduce (worker)

```
for x in 0 … NMap−1:
    open "mr-x-Y" (missing → abort this task, report nothing; it will be reassigned)
    json.Decoder: Decode until EOF → append to kva
sort kva by Key
tmp = os.CreateTemp(".", "tmp-reduce-*")
for each run of equal keys kva[i … j−1]:
    fmt.Fprintf(tmp, "%v %v\n", key, reducef(key, values))
tmp.Close()
os.Rename(tmp, "mr-out-Y")
```

### 2.5 Files

| File         | Written by     | Read by            | Format                                  | Count  |
| ------------ | -------------- | ------------------ | --------------------------------------- | ------ |
| `pg-*.txt`   | (given)        | Map task X         | Plain text                              | M      |
| `mr-X-Y`     | Map task X     | Reduce task Y      | One JSON object per line: `{"Key":"the","Value":"1"}` | M × R  |
| `mr-out-Y`   | Reduce task Y  | Test script        | One line per key: `%v %v\n`             | R      |
| `tmp-map-*`, `tmp-reduce-*` | Any task | Nobody | Partial file before rename      | Leftovers after crashes |

- Temp files are created in `"."`, so `os.Rename` stays on the same file system and is atomic.
- Temp names must **not** start with `mr-out`, because the test reads `mr-out*`; a crashed reducer's leftover would corrupt the result.
- Intermediate files are never deleted during the job: a reassigned Reduce task may still need them.

### 2.6 Failures and edge cases

| Situation                                               | What happens                                                                                    |
| ------------------------------------------------------- | ----------------------------------------------------------------------------------------------- |
| Worker crashes during a task                            | Task stays InProgress; after 10 s the next `GetTask` reassigns it                               |
| Worker crashes while writing a file                     | Only a `tmp-*` file is left; the real name never appears half-written                           |
| Worker is slow (alive) and the task is reassigned       | Both copies run; the first `ReportTask` wins; the second is ignored; files are identical       |
| No task available (all assigned, phase not finished)    | `WaitTask`; the worker sleeps 500 ms and asks again                                             |
| Bucket is empty                                         | An empty `mr-X-Y` is still created, so Reduce can treat a missing file as an error             |
| `ReportTask` arrives for a Completed task               | Ignored (idempotent)                                                                           |
| Job is done                                             | `GetTask` replies `Exit`; workers that miss it fail their next `call()` and exit               |
| A reply struct is reused across calls                   | Prevented: a fresh reply is declared inside the loop (stale zero-value fields)                  |

### 2.7 Data structures and mechanisms

#### Coordinator state

```go
type TaskState int

const (
    Idle TaskState = iota
    InProgress
    Completed
)

type Task struct {
    State     TaskState
    StartTime time.Time // set on every assignment
}

type Coordinator struct {
    mu          sync.Mutex
    files       []string // input file of each Map task
    nReduce     int
    mapTasks    []Task   // len M
    reduceTasks []Task   // len R
    mapsDone    int
    reducesDone int
}
```

| Mechanism                 | Data structure                     | Problem it solves                                                              |
| ------------------------- | ---------------------------------- | ------------------------------------------------------------------------------ |
| Protect shared state      | `mu sync.Mutex`                    | RPC goroutines and `Done()` read and write the same tables (data races)        |
| Check-and-assign atomically | Whole `GetTask` under `mu`      | Two workers can never receive the same Idle task                               |
| Phase from counters       | `mapsDone`, `reducesDone`          | O(1) phase check; Reduce starts only after every Map                           |
| Timeout                   | `StartTime` + lazy check in `GetTask` | Crashed workers' tasks are reassigned after 10 s, healthy ones never earlier |
| Idempotent completion     | `if State != Completed`            | Duplicate reports from reassigned tasks are harmless                           |

#### Worker side

| Mechanism                 | Data structure / call              | Problem it solves                                                       |
| ------------------------- | ---------------------------------- | ----------------------------------------------------------------------- |
| Partitioning              | `ihash(key) % NReduce`             | The same key always reaches the same Reduce task                        |
| Serialization             | `encoding/json` Encoder / Decoder  | Keys and values with spaces or newlines survive the round trip          |
| Atomic output             | `os.CreateTemp(".")` + `os.Rename` | No partial files after crashes; duplicates overwrite with identical content |
| Grouping                  | `sort.Sort(ByKey)` + two pointers  | `reducef` is called exactly once per key with all its values            |
| Fresh RPC reply           | `reply := T{}` inside the loop     | gob does not send zero values, so a reused reply could keep stale fields |

---

## 3. Advanced part: overview

### 3.1 What changes

Every change follows from one fact: **there is no shared file system any more.** Each machine sees only its own disk, so data must travel over the network, and data stored on a worker disappears with it.

| Concern               | Basic                                  | Advanced                                                          |
| --------------------- | -------------------------------------- | ----------------------------------------------------------------- |
| Transport             | `net/rpc` over a Unix socket           | `net/rpc` over **TCP**                                            |
| Who runs a server     | Coordinator only                       | Coordinator **and every worker** (serves intermediate files)      |
| Input files           | In the shared directory                | Uploaded by the **user** to the coordinator, sent inside Map tasks |
| Intermediate files    | Shared directory                       | **Local disk of the Map worker**; reducers fetch them by RPC      |
| Output files          | Shared directory                       | **Uploaded to the coordinator** with the Reduce report            |
| Completed Map task    | Permanent                              | **Can be lost** with its worker and must then be re-executed     |
| Worker liveness       | 10 s task timeout only                 | Heartbeats + 10 s task timeout                                     |
| Coordinator crash     | Out of scope                           | State persisted to local disk; restart resumes the job            |
| Slow workers          | 10 s timeout only                      | Progress reports + speculative execution                          |

### 3.2 Roles (advanced)

| Role                    | What it is                                                    | Binary                 |
| ----------------------- | ------------------------------------------------------------- | ---------------------- |
| **User**                | Submits a job (input files), watches its status, downloads the results | `mrdist-user`  |
| **Coordinator**         | Schedules tasks, tracks workers, stores inputs, outputs and its own state | `mrdist-coordinator` |
| **Worker**              | Runs tasks; its built-in **file server** serves its intermediate files | `mrdist-worker` |

```
           ┌──────────────────────── Coordinator (machine A) ────────────────────────┐
           │ RPC server :9000   state.json   inputs/pg-*.txt   out/mr-out-Y           │
           └───────▲───────────────────────▲──────────────────────────▲─────────────┘
 SubmitJob, Status,│        Register, GetTask, ReportTask,             │
 FetchOutput       │        Heartbeat, FetchFailed                     │
           ┌───────┴──────┐        ┌───────┴──────────┐       ┌────────┴─────────┐
           │ User         │        │ Worker 1 (B)     │       │ Worker 2 (C)     │
           │ (machine U)  │        │ RPC server :9100 │◀─────▶│ RPC server :9100 │
           └──────────────┘        │ data/mr-X-Y      │ Fetch │ data/mr-X-Y      │
                                   └──────────────────┘ Partition └──────────────┘
```

### 3.3 All RPCs (advanced)

| RPC                          | Caller → callee        | Purpose                                                               |
| ---------------------------- | ---------------------- | --------------------------------------------------------------------- |
| `Coordinator.SubmitJob`      | user → coordinator     | Upload input files and `nReduce`; start the job                        |
| `Coordinator.JobStatus`      | user → coordinator     | Progress counters; `Done` flag                                         |
| `Coordinator.FetchOutput`    | user → coordinator     | Download `mr-out-Y`                                                   |
| `Coordinator.Register`       | worker → coordinator   | Announce the worker's file-server address; receive a `WorkerID`        |
| `Coordinator.GetTask`        | worker → coordinator   | Ask for work (Map task carries the input content; Reduce task carries map locations) |
| `Coordinator.ReportTask`     | worker → coordinator   | Map: "my files are ready on my disk"; Reduce: carries `mr-out-Y` bytes |
| `Coordinator.Heartbeat`      | worker → coordinator   | Liveness every second + progress of the current task; reply may say `Abort` |
| `Coordinator.FetchFailed`    | worker → coordinator   | A reducer could not fetch `mr-X-Y` from its holder                     |
| `Worker.FetchPartition`      | worker → worker        | Return the bytes of a local `mr-X-Y`                                   |

### 3.4 Timing parameters

| Parameter                         | Value                                  | Used by       |
| --------------------------------- | -------------------------------------- | ------------- |
| Task timeout                      | 10 s after assignment                  | Coordinator   |
| Heartbeat interval                | 1 s                                    | Worker        |
| Worker considered dead            | No heartbeat for 5 s                   | Coordinator   |
| Poll interval after `Wait`        | 500 ms                                 | Worker        |
| RPC retry while coordinator is down | 1 s, backing off to 5 s; give up after 120 s | Worker, user |
| Speculation parameters            | Min age max(1 s, 2 × normal), slow < 0.5 × reference rate, worth > 1.5 × normal, cap max(1, 10 % of workers) (section 6.2) | Coordinator   |

All values are command-line flags, so they can be shortened for the demo.

---

## 4. Advanced 2.1: distribution and worker failures

### 4.1 Processes and command lines

```
mrdist-coordinator -listen :9000 -data ./coord-data [-speculate]
mrdist-worker      -coord 10.0.1.10:9000 -listen :9100 -advertise 10.0.1.11:9100 \
                   -data ./worker-data -plugin wc.so [-slowdown 20]
mrdist-user        -coord 10.0.1.10:9000 submit -nreduce 10 pg-*.txt
mrdist-user        -coord 10.0.1.10:9000 status
mrdist-user        -coord 10.0.1.10:9000 fetch -out ./results
```

- `-advertise` is the address other machines use to reach this worker (its private IP on AWS).
- The plugin and the worker binary must be built from the same source with the same Go toolchain and flags. Build them together (`scripts/build.sh`) and copy both to every worker machine.
- Every job gets a random `JobID`. Tasks, reports, heartbeats and fetches carry it, so messages left over from an earlier job are ignored.

### 4.2 Job submission and input distribution

```
user: SubmitJob{Files: [{Name, Content}], NReduce}
→ coordinator writes each input to data/inputs/ (temp + rename), creates M Map and R Reduce tasks,
  persists its state, replies {OK}
→ GetTask for Map X carries {Filename, Content, NReduce}
```

Workers therefore need no copy of the inputs, and nothing relies on shared storage. The `pg-*.txt` files are small enough to travel inside an RPC.

### 4.3 Map tasks: local output and a location registry

```
worker: doMap as in the basic part, but writes into its own data directory
→ ReportTask{WorkerID, MapTask, X, Attempt}
coordinator: first report for X?
     → State = Completed, Holder = WorkerID   (the holder's address is in the worker table)
```

`Holder` is the only place that knows where Map X's output lives. If two attempts of Map X both finish, the first holder is recorded; both copies are identical.

### 4.4 Reduce tasks: fetch, reduce, upload

```
GetTask (Reduce phase) → {ReduceTask, Y, Attempt, NMap, MapLocations[x] = holder address}
worker:
  for x in 0 … NMap−1:
      Worker.FetchPartition{x, Y} at MapLocations[x]
        fails → FetchFailed{x, Y, Attempt}
                  reply Retry → wait 1 s, fetch again
                  reply Abort → stop this attempt (no output, no report)
  sort, group, reducef → write mr-out-Y locally (temp + rename)
  ReportTask{WorkerID, ReduceTask, Y, Attempt, Output: file bytes}
coordinator: first report for Y?
     → write data/out/mr-out-Y (temp + fsync + rename), State = Completed
```

A completed Reduce task is never lost: its output is on the coordinator's disk.

### 4.5 Worker liveness

```
worker:      every 1 s → Heartbeat{WorkerID, current (Type, TaskID, Attempt), Progress}
coordinator: lastSeen[WorkerID] = now
background:  every 1 s, for each worker with now − lastSeen > 5 s → declare dead (section 4.6)
```

Heartbeats run in their own goroutine, so they keep flowing while the worker computes. A process that is still alive but stuck inside a task is caught by the 10 s task timeout instead.

- Any RPC from a worker (not only a heartbeat) refreshes `lastSeen`.
- A worker that has received `Exit` is marked as exited and is never reported dead.
- A worker declared dead that talks again (it was only unreachable) is revived. Its lost work has already been rescheduled, which is harmless.

### 4.6 Lost Map output: detection and recovery

A Map output is **needed** while some Reduce task is not Completed and its current attempt has not yet fetched all its partitions (reported through heartbeat progress, section 6.1: Reduce progress ≥ 1/3 means "fetch finished").

```
on worker W declared dead:
  for each task InProgress on W           → State = Idle (reassign now, no need to wait 10 s)
  for each Map X with Holder == W, Completed:
      needed?  yes → State = Idle, mapsDone−−   (Reduce assignment pauses until X is redone)
               no  → keep Completed              (all reducers already have its data)

on FetchFailed{x, Y} from a reducer:
  holder of x dead (no heartbeat for 5 s), or 3 failed fetches of x already?
      yes → Map x = Idle; drop the reducer's attempt (Reduce Y = Idle if none left); reply Abort
      no  → reply Retry: the reducer waits 1 s and retries (transient network error)
```

The second path is a safety net: it catches a lost output even if the reducer notices before the coordinator's dead-worker check.

A worker's file server answers only for its own WorkerID and the current job. A worker restarted on the same address (new WorkerID, empty data directory) therefore refuses requests meant for its predecessor, and the reducer takes the FetchFailed path.

### 4.7 Avoiding unnecessary re-execution

| Rule                                                              | Prevents                                                       |
| ----------------------------------------------------------------- | -------------------------------------------------------------- |
| Task timeout stays at 10 s; inputs are sized so tasks finish well within it | Healthy but long tasks being duplicated                |
| A worker is dead only after 5 missed heartbeats                   | One delayed packet causing re-execution                        |
| Only **needed** Map outputs of a dead worker are reset            | Redoing Maps whose data every reducer already has              |
| Completed Reduce tasks are never reset                            | Redoing work whose output is already at the coordinator        |
| Every assignment is logged with its attempt number                | Proof in the demo: a run without failures shows `attempt=1` everywhere |

### 4.8 Failures and edge cases

| Situation                                                   | Result                                                                  |
| ----------------------------------------------------------- | ----------------------------------------------------------------------- |
| Worker dies during a Map or Reduce                          | Detected within 5 s (heartbeat) or 10 s (timeout); task reassigned      |
| Worker dies after finishing Maps, before all reducers fetched | Its needed Maps are re-executed elsewhere; Reduce assignment pauses meanwhile |
| Reducer cannot reach a holder that is still alive           | `Retry`; no re-execution                                                |
| Reducer dies after uploading its output                     | Nothing to do: the output is at the coordinator                         |
| Two attempts of the same task both report                   | First wins; the second is ignored                                       |
| A dead worker comes back (was only partitioned)             | Its reports are still accepted if the task is not Completed (identical output) |

---

## 5. Advanced 2.2: coordinator failure

### 5.1 Worker and user side: unreachable is not done

| Basic part                                | Advanced part                                                         |
| ----------------------------------------- | --------------------------------------------------------------------- |
| `call()` fails → assume the job is done   | `call()` fails → **coordinator is down**; retry with back-off         |
| `log.Fatal` when dialing fails            | Removed; dial errors are returned to the retry loop                   |
| Exit on failure or `Exit`                 | Exit **only** on an explicit `Exit` (or after the 120 s give-up limit, logged as an error, never as success) |

```
callWithRetry(name, args, newReply):
  delay = 1 s
  until 120 s have passed:
      reply = newReply()                      fresh reply on every attempt
      ok → return reply
      log "coordinator unreachable, retrying in <delay>"
      sleep delay; delay = min(2·delay, 5 s)
  give up
```

While the coordinator is down, a worker keeps a finished but unreported result in memory and reports it after reconnecting. Its file server keeps running, so other reducers can still fetch from it.

### 5.2 What is persisted

```go
type PersistentState struct {
    Job          JobSpec        // input names, NReduce, M
    NextWorkerID int
    Workers      map[int]string // WorkerID → file-server address
    MapTasks     []TaskRecord   // State, Attempts, Holder
    ReduceTasks  []TaskRecord   // State, Attempts
}
```

| Stored on the coordinator's disk          | Not stored (volatile, rebuilt after restart)           |
| ----------------------------------------- | ------------------------------------------------------ |
| `state.json` (above)                      | `StartTime` of attempts, progress, `lastSeen`          |
| `inputs/` (submitted input files)         | Speculation bookkeeping                                |
| `out/mr-out-Y` (finished outputs)         |                                                        |

**When:** after every state transition (job submitted, worker registered, task assigned, completed, or reset), while still holding `mu`.
**How:** write `state.tmp`, `fsync`, rename to `state.json`. A crash leaves either the old or the new state, never a mix. At this job size the file is a few KB, so writing it on every change is cheap.

### 5.3 Restart and recovery

```
start:
  data/state.json exists?
     no  → wait for SubmitJob
     yes → load it, then:
           every InProgress task → keep InProgress, StartTime = now
                 (its original worker gets 10 s to report; avoids duplicates)
           every known worker    → lastSeen = now (grace period before declaring death)
           Completed Reduce outputs are already in out/
```

Workers reconnect by themselves through `callWithRetry`. The coordinator must listen on the **same address** after a restart (same machine and port), so the workers' `-coord` flag stays valid.

### 5.4 Reports for tasks assigned by the old coordinator

| Requirement                                             | How it is met                                                                      |
| ------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| The new coordinator must recognise the task             | Tasks are identified by `(Type, TaskID)`, which are stable and persisted           |
| It must know where a Map output lives                   | `ReportTask` carries the `WorkerID`, and the worker table (with addresses) is persisted |
| It must receive a Reduce output it never saw            | `ReportTask` carries the output bytes                                              |
| It must not be confused by a report it did not expect   | Reports are idempotent: accept if not Completed, ignore otherwise; attempt numbers are used only for logging |
| An unknown `WorkerID` (registered after the last save)  | Impossible: registration is persisted before it is acknowledged. If the state was deleted (`-fresh`), replies carry `UnknownWorker` and the worker registers again |
| Progress tracking of attempts started before the crash  | The first heartbeat of such an attempt re-creates ("adopts") its record, so timeouts and speculation work again |

### 5.5 Failures and edge cases

| Situation                                                           | Result                                                                       |
| ------------------------------------------------------------------- | ---------------------------------------------------------------------------- |
| Coordinator crashes while workers are idle                          | Workers retry `GetTask`; after restart they continue                         |
| Crash after writing `mr-out-Y` but before persisting Completed      | Worker retries its report, or the task is redone; identical file replaces it |
| Crash during `SubmitJob`                                            | The user's call fails; the user resubmits (no state was persisted, or the job is already there and `SubmitJob` is idempotent) |
| Coordinator stays down for longer than 120 s                        | Workers log a failure and exit (never "job done")                            |

---

## 6. Advanced 2.3: straggler mitigation

### 6.1 Progress reports

Progress `p ∈ [0, 1]` is measured in the steps the worker controls; `mapf` itself is a black box.

| Task   | Step                                   | Progress                 |
| ------ | -------------------------------------- | ------------------------ |
| Map    | Input received and `mapf` returned     | 0.5                      |
| Map    | Bucket k of R written                  | 0.5 + 0.5 · k / R        |
| Reduce | Fetched x of M partitions              | (1/3) · x / M            |
| Reduce | Sorted                                 | 2/3                      |
| Reduce | Reduced k of K keys                    | 2/3 + (1/3) · k / K      |

The Reduce split into three equal phases follows the LATE paper. Progress travels in the 1-second heartbeat, which already exists for liveness.

### 6.2 Speculation rule

Evaluated in `GetTask` when a worker asks for work and **no Idle task exists**.

```
For each running attempt a without a backup:
    t = now − a.StartTime
    rate      r = p / t
    time left L = (1 − p) / r
T_new = median duration of Completed tasks of the same type (robust to outliers)

Candidate if all hold:
    t ≥ max(1 s, 2 · T_new)           enough evidence; ignores short scheduling noise
    r < 0.5 · median(rates of running attempts of the same type)   clearly slower than peers
    L > 1.5 · T_new                    a fresh copy would finish first
Choose the candidate with the largest L (Longest Approximate Time to End).
Also require: backups running < max(1, 10 % of live workers);
              the requesting worker is not the one running the original.
```

| Condition                      | Why                                                                               |
| ------------------------------ | --------------------------------------------------------------------------------- |
| No Idle task                   | Real work always comes first                                                      |
| Minimum age `max(1 s, 2 · T_new)` | A task that is just a little late (CPU noise) is not judged yet. In testing, a 1 s minimum alone still produced occasional backups on a loaded machine |
| Relative threshold (0.5 × median), not a percentile | A percentile always flags the slowest 25 %, even when all workers are equally fast |
| `L > 1.5 · T_new`              | A copy is only useful if it can overtake the original                            |
| Largest `L` first              | That task delays the job the most                                                 |
| Cap on backups                 | Backups must not crowd out other work                                             |
| No `T_new` yet (nothing completed) | No speculation: the estimate would be a guess                               |

With equally fast workers, no attempt is below half the median rate and none has a long `L`, so **no backup is ever launched**.

### 6.3 Two attempts of one task

```
original attempt a1 on worker W1, backup a2 on worker W2
first ReportTask (a1 or a2) → Completed
the other attempt: next Heartbeat reply {Abort: true}
    → worker sets an atomic abort flag, checked between buckets / keys
    → discards its temp files, reports nothing, asks for new work
```

### 6.4 Evaluation plan

| Run | Coordinator           | Workers                          | Measure                          |
| --- | --------------------- | -------------------------------- | -------------------------------- |
| A   | timeout only          | 3 workers, one with `-slowdown 20` | Job time (submit → done)       |
| B   | `-speculate`          | same as A                        | Job time, number of backups      |
| C   | `-speculate`          | 3 normal workers                 | Number of backups (expected: 0)  |

`-slowdown N` makes a worker N times slower: after each unit of work (the `mapf` call, each bucket, each fetched partition, the sort, each key) it sleeps N − 1 times as long as that unit took, so its progress rate drops by the same factor. Each run is repeated three times, and the median job time is reported. Expected: B finishes earlier than A, because a slow task that would take less than 10 s is never caught by the timeout in A, while B launches a backup within about a second.

---

## 7. Demo plan

Layout: one `tmux` window with four panes (user, coordinator, worker 1, worker 2), each an SSH session to its own EC2 instance. A third worker is optional.

Every log line has the form `time [role] EVENT key=value`, for example `[coord] ASSIGN map=3 worker=2 attempt=1`.

| # | Action                                                       | What the audience should see                                                       |
| - | ------------------------------------------------------------ | ----------------------------------------------------------------------------------- |
| 1 | Normal run                                                   | Every `ASSIGN` has `attempt=1`; the user downloads results that match `mrsequential` |
| 2 | Kill a worker during a Map                                   | `WORKER_DEAD` within 5 s, `ASSIGN … attempt=2`, job completes                       |
| 3 | Kill a worker right after its Maps complete (coordinator flag `-reduce-delay 5s` keeps reducers from fetching yet) | `RESET map=X reason=lost-output` only for that worker's Maps          |
| 4 | Kill the coordinator mid-job, then restart it                | Workers log `coordinator unreachable, retrying`; after restart `RECOVERED state`; completed tasks are not redone |
| 5 | One worker with `-slowdown 20`, coordinator with `-speculate` | `BACKUP task=… left=…s`; job time compared with run A                                |
| 6 | All normal, `-speculate`                                     | No `BACKUP` lines                                                                    |

---

## 8. Implementation roadmap

Each step ends with a check that must pass before moving on.

| Step | Goal                                                           | Done when                                                                 |
| ---- | -------------------------------------------------------------- | ------------------------------------------------------------------------- |
| B1   | RPC types; `GetTask` hands out Map tasks; worker prints them   | Workers print every input file exactly once                               |
| B2   | `doMap` writes `mr-X-Y` (temp + rename, all buckets)           | M × R files exist; JSON decodes back                                      |
| B3   | `ReportTask`, phase counters, `Wait`, Reduce phase, `doReduce` | wc and indexer tests pass                                                 |
| B4   | `Done()`, `Exit`, worker exit on call failure                  | early exit test passes; no process hangs                                  |
| B5   | 10 s lazy timeout                                              | crash test passes                                                         |
| B6   | Hardening                                                      | `go run -race` clean; `test-mr-many.sh 50` passes                         |
| A1   | `mrdist`: TCP transport, `Register`, worker file server, user `SubmitJob` | Job runs on two local processes with separate data directories |
| A2   | Fetch partitions over RPC; upload outputs; user `FetchOutput`   | Output matches `mrsequential` with no shared directory (Docker or two machines) |
| A3   | Heartbeats, dead-worker detection, lost-output recovery, `FetchFailed` | Demo scenarios 2 and 3 work; scenario 1 shows only `attempt=1`   |
| A4   | `callWithRetry`, persistence, restart recovery                 | Demo scenario 4 works, including a crash between output write and persist |
| A5   | Progress in heartbeats, speculation, abort                     | Demo scenarios 5 and 6 work; evaluation table filled in                  |
| A6   | Deploy on AWS (coordinator, two or three workers, user)        | All six demo scenarios run on EC2                                          |

Local multi-machine rehearsal: one Docker container per role on a user-defined network. Containers have separate file systems by default, which matches the "no shared file system" rule.

---

## 9. Open questions

To confirm with the lab assistants:

1. **The "user" in the demo.** This design makes it a separate client that submits the job and downloads the results. Is that the intended role?
2. **10-second timeout and long tasks.** The spec keeps the 10 s rule from the basic part, but it also forbids re-execution without failures. This design keeps tasks small enough to finish well within 10 s. Would it be acceptable to measure the timeout from the last progress report instead?
3. **Reassigning before 10 s.** A worker declared dead after 5 missed heartbeats has its tasks reassigned immediately. Is that acceptable alongside the 10 s rule?
4. **Input distribution.** Inputs travel from the user to the coordinator and then inside Map tasks. Is that acceptable, or should workers read them from somewhere else (for example S3)?
