# TDA596 Lab 2 Design Notes: MapReduce

## Contents

- [0. Scope and code layout](#0-scope-and-code-layout)
- [1. Roles and relationships](#1-roles-and-relationships)
	- [1.1 The roles (basic part)](#11-the-roles-basic-part)
	- [1.2 Containment](#12-containment)
	- [1.3 Key ideas](#13-key-ideas)
- [2. Basic part](#2-basic-part)
    - [2.1 Task lifecycle](#21-task-lifecycle)
    - [2.2 RPCs (worker → coordinator)](#22-rpcs-worker--coordinator)
    - [2.3 Worker lifecycle](#23-worker-lifecycle)
    - [2.4 Flow of each handler and task](#24-flow-of-each-handler-and-task)
        - [GetTask (coordinator)](#gettask-coordinator)
        - [ReportTask (coordinator)](#reporttask-coordinator)
        - [Done (coordinator, called by `mrcoordinator.go` once per second)](#done-coordinator-called-by-mrcoordinatorgo-once-per-second)
        - [doMap (worker)](#domap-worker)
        - [doReduce (worker)](#doreduce-worker)
    - [2.5 Files](#25-files)
- [3. Advanced part: overview](#3-advanced-part-overview)
    - [3.1 Roles (advanced)](#31-roles-advanced)
    - [3.2 What changes](#32-what-changes)
    - [3.3 All RPCs (advanced)](#33-all-rpcs-advanced)
    - [3.4 Timing parameters](#34-timing-parameters)
- [4. Advanced 2.1: distribution and worker failures](#4-advanced-21-distribution-and-worker-failures)
    - [4.1 Job submission and input distribution](#41-job-submission-and-input-distribution)
    - [4.2 Map tasks: local output and a location registry](#42-map-tasks-local-output-and-a-location-registry)
    - [4.3 Reduce tasks: fetch, reduce, upload](#43-reduce-tasks-fetch-reduce-upload)
    - [4.4 Worker liveness](#44-worker-liveness)
    - [4.5 Lost Map output: detection and recovery](#45-lost-map-output-detection-and-recovery)
- [5. Advanced 2.2: coordinator failure](#5-advanced-22-coordinator-failure)
    - [5.1 Worker and user side: unreachable is not done](#51-worker-and-user-side-unreachable-is-not-done)
    - [5.2 What is persisted](#52-what-is-persisted)
    - [5.3 Restart and recovery](#53-restart-and-recovery)
- [6. Advanced 2.3: straggler mitigation](#6-advanced-23-straggler-mitigation)
    - [6.1 Progress reports](#61-progress-reports)
    - [6.2 Speculation rule](#62-speculation-rule)
    - [6.3 Two attempts of one task](#63-two-attempts-of-one-task)
    - [6.4 Evaluation plan](#64-evaluation-plan)
- [7. Goroutines](#7-goroutines)
    - [7.1 Overview](#71-overview)
    - [7.2 Basic coordinator](#72-basic-coordinator)
    - [7.3 Basic worker](#73-basic-worker)
    - [7.4 Advanced coordinator](#74-advanced-coordinator)
    - [7.5 Advanced worker](#75-advanced-worker)
    - [7.6 Advanced user](#76-advanced-user)

## 0. Scope and code layout

The basic part is graded by `test-mr.sh` with the **original** `main/mrcoordinator.go` and `main/mrworker.go`, which run everything on one machine over a Unix socket. The advanced part needs TCP addresses, a worker-side server, persistence, and a user program, so it lives in a **separate package with its own binaries**.

|Part|Location|Entry points|Checked by|
|---|---|---|---|
|Basic|`src/mr/` (`coordinator.go`, `worker.go`, `rpc.go`)|`main/mrcoordinator.go`, `main/mrworker.go` (unchanged)|`test-mr.sh`, `test-mr-many.sh`|
|Advanced|`src/mrdist/` (library)|`src/cmd/mrdist-coordinator`, `src/cmd/mrdist-worker`, `src/cmd/mrdist-user`|Live demo|

```
                Library (logic)                 Entry point (func main)
Basic:          src/mr/                   <--   src/main/mrcoordinator.go
                  coordinator.go          <--   src/main/mrworker.go
                  worker.go
                  rpc.go

Advanced:       src/mrdist/               <--   src/cmd/mrdist-coordinator/main.go
                  common.go               <--   src/cmd/mrdist-worker/main.go
                  rpc.go                  <--   src/cmd/mrdist-user/main.go
                  coordinator.go
                  coordinator_sched.go
                  coordinator_state.go
                  worker.go
                  user.go
```

A library package has no `main()` and cannot run by itself; each entry point parses its flags and calls the library. `mrdist` imports `6.5840/mr` only for the `KeyValue` type (`type KeyValue = mr.KeyValue`, a type alias), so the same plugins (`wc.so`, `indexer.so`) work in both parts.


## 1. Roles and relationships

### 1.1 The roles (basic part)

|Role|What it is|Where it lives|In the code|
|---|---|---|---|
|**Coordinator**|One process that hands out tasks and tracks them|`mrcoordinator` process|`Coordinator` struct in `mr/coordinator.go`|
|**Worker**|One or more processes that run tasks|`mrworker` processes|`Worker()` loop in `mr/worker.go`|
|**Application**|The Map and Reduce functions|Plugin `.so`, loaded by each worker|`mapf`, `reducef`|
|**Map task X**|Run `mapf` on input file X, write `nReduce` buckets (X = `0 … M−1`)|Executed by some worker|`mapTasks[X]`|
|**Reduce task Y**|Merge bucket Y of every Map task, write `mr-out-Y` (Y = `0 … R−1`)|Executed by some worker|`reduceTasks[Y]`|

M = number of input files; R = `nReduce` (10, passed by `mrcoordinator.go`).

### 1.2 Containment

```
+----------------- Coordinator process -----------------+
| main goroutine: for !Done() { sleep 1 s }             |
| RPC server (Unix socket), one goroutine per RPC       |
|   GetTask    -> pick a task, mark InProgress          |
|   ReportTask -> mark Completed                        |
| state: mapTasks[M], reduceTasks[R], counters, mu      |
+---------------------------^---------------------------+
                            | RPC: worker -> coordinator
          +-----------------+-----------------+
       Worker 1          Worker 2          Worker 3
          |                 |                 |
          v                 v                 v
+------------- shared directory (data) -----------------+
| pg-*.txt  ->  mr-X-Y (M x R files)  ->  mr-out-Y (R)  |
+-------------------------------------------------------+
```

### 1.3 Key ideas

- **Workers pull; the coordinator only answers.** Every interaction starts with a worker's `call()`. Telling a worker to stop is done by answering its next `GetTask` with `Exit`.

```
Worker                                      Coordinator
  |                                              |
  | call("Coordinator.GetTask", &args, &reply)   |
  | ------------------- request ---------------> |
  |                                              | runs GetTask(args, reply)
  |                                              | fills in reply {MapTask, 3, ...}
  | <------------------- reply ----------------- |
  |                                              |
  | reads reply.Type -> starts Map 3             |
```

- **Control over RPC, data over files.** RPCs carry small messages ("do Map 3"); input, intermediate, and output data move through the shared file system.
- **Tasks are deterministic, and their outputs are written atomically.** Running a task twice produces the same files, and a reader never sees a partial file. So duplicate execution is harmless, and the first completion report wins.
- **One mutex protects all coordinator state.** Every RPC runs in its own goroutine, and `Done()` runs in the main goroutine (section 7).


## 2. Basic part

### 2.1 Task lifecycle

Every state change happens inside a coordinator RPC handler, while it holds `c.mu`. A worker only _calls_ the RPC; the coordinator's handler changes the state.

```
        +------+
        | Idle |
        +--+---+
            | (1) a worker calls GetTask -> the coordinator's GetTask handler
            |     (pickTask) chooses this task and sets
            v     State = InProgress, StartTime = now
      +------------+ <--+ (3) a worker calls GetTask while now - StartTime > 10 s
      | InProgress |    |     -> pickTask hands the task to that worker:
      +-----+------+ ---+     StartTime = now (State stays InProgress)
            | (2) a worker calls ReportTask -> the coordinator's ReportTask
            |     handler sets State = Completed and counter++
            v     (only if not Completed yet; later reports are ignored)
      +-----------+
      | Completed |
      +-----------+
```

The job has three phases, derived from the two counters:

|Phase|Condition|`GetTask` hands out|
|---|---|---|
|Map|`mapsDone < M`|Map tasks, otherwise `Wait`|
|Reduce|`mapsDone == M && reducesDone < R`|Reduce tasks, otherwise `Wait`|
|Done|`reducesDone == R`|`Exit`|

### 2.2 RPCs (worker → coordinator)

|RPC|Args|Reply|When|
|---|---|---|---|
|`GetTask`|(none)|`Type`, `TaskID`, `Filename`, `NReduce`, `NMap`|Whenever the worker is free|
|`ReportTask`|`Type`, `TaskID`|(none)|After the task's files are renamed into place|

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

### 2.3 Worker lifecycle

```
Worker(mapf, reducef):
  loop:
    reply := GetTaskReply{}          fresh reply; let call() fill it in
    call("Coordinator.GetTask")      fails -> return (coordinator exited, job done)
    switch reply.Type:
      MapTask    -> doMap    -> call ReportTask (fails -> return)
      ReduceTask -> doReduce -> call ReportTask (fails -> return)
      WaitTask   -> sleep 500 ms
      ExitTask   -> return
```

The worker exits in one of two ways:

- **`ExitTask`**: after `Done()` returns `true`, the coordinator keeps running for one more second. A worker that calls `GetTask` during that second receives `ExitTask`.
- **A failed `call()`**: a worker that calls after the coordinator has exited cannot connect. The coordinator only exits when the job is done, so the worker exits too.

### 2.4 Flow of each handler and task

#### GetTask (coordinator)

```
mu.Lock
-> phase Map?
     pick a Map task that is Idle, or InProgress for more than 10 s
       found -> State = InProgress, StartTime = now
                reply {MapTask, X, files[X], R}
       none  -> reply {WaitTask}
-> phase Reduce?
     same with reduceTasks -> reply {ReduceTask, Y, NMap: M} or {WaitTask}
-> phase Done -> reply {ExitTask}
mu.Unlock
```

- **Lazy timeout check.** The 10 s check is part of `pickTask`; there is no timer goroutine. Waiting workers poll every 500 ms, so a timed-out task is noticed quickly.
- **No early reassignment.** A healthy task is never reassigned before 10 s, so a run without crashes executes each task exactly once (job count test).

#### ReportTask (coordinator)

```
mu.Lock
-> task := mapTasks[ID] or reduceTasks[ID]
-> task.State != Completed?
     yes -> State = Completed, mapsDone++ or reducesDone++
     no  -> duplicate report (a reassigned task finished twice): ignore
mu.Unlock
```

Who reported does not matter: if the original worker finishes after the reassignment but before the new worker, its result is accepted. Both copies produce identical files.

#### Done (coordinator, called by `mrcoordinator.go` once per second)

```
mu.Lock -> return reducesDone == R -> mu.Unlock
```

`Done()` only reports the status. `mrcoordinator.go` exits one second after it first returns `true`.

```
time ------------------------------------------------------------------------>

tasks:          Map 0..M-1 finish -> Reduce 0..R-1 finish (last ReportTask)
                                                |
mrcoordinator:  Done()=false ... Done()=false ... Done()=true -> sleep 1 s -> exit
                                                                  |
                                       the RPC server still runs; a worker that
                                       calls GetTask now receives ExitTask
```

#### doMap (worker)

```
content = os.ReadFile(Filename)
kva     = mapf(Filename, content)          pass the file name unchanged
buckets[ihash(kv.Key) % NReduce] += kv
for y in 0 ... NReduce-1:                  every bucket, even if empty
    tmp = os.CreateTemp(".", "tmp-map-*")
    json.Encoder(tmp).Encode(each kv in buckets[y])
    tmp.Close()
    os.Rename(tmp, "mr-X-y")               atomic: complete file or nothing
```

#### doReduce (worker)

```
for x in 0 ... NMap-1:
    open "mr-x-Y"                          missing or corrupt -> abort, report nothing
    json.Decoder: Decode until EOF -> append to kva
sort kva by Key
tmp = os.CreateTemp(".", "tmp-reduce-*")
for each run of equal keys kva[i ... j-1]:
    fmt.Fprintf(tmp, "%v %v\n", key, reducef(key, values))
tmp.Close()
os.Rename(tmp, "mr-out-Y")
```

### 2.5 Files

|File|Written by|Read by|Format|Count|
|---|---|---|---|---|
|`pg-*.txt`|(given)|Map task X|Plain text|M|
|`mr-X-Y`|Map task X|Reduce task Y|One JSON object per line: `{"Key":"the","Value":"1"}`|M × R|
|`mr-out-Y`|Reduce task Y|Test script|One line per key: `%v %v\n`|R|
|`tmp-map-*`, `tmp-reduce-*`|Any task|Nobody|Partial file before the rename|0 normally; leftovers after crashes|

- Temp files are created in `"."`, so `os.Rename` stays on the same file system and is atomic.
- Temp names must **not** start with `mr-out`, because the test reads `mr-out*`; a crashed reducer's leftover would corrupt the result.
- Intermediate files are never deleted: a reassigned Reduce task may still need them.



## 3. Advanced part: overview

```
+---------------------- Coordinator (machine A) ------------------------+
|    RPC server :9000   state.json   inputs/pg-*.txt   out/mr-out-Y     |
+-----------^---------------------^-------------------------------^-----+
            |                     |                               |
SubmitJob,  |       Register,     |                               |
JobStatus,  |       GetTask,      |                               |
FetchOutput |       Heartbeat,    |                  (SAME RPCs)  |
            |       ReportTask,   |                               |
            |       FetchFailed   |                               |
   +--------+-----+       +-------+----------+           +--------+---------+
   | User         |       | Worker 1 (B)     |           | Worker 2 (C)     |
   | (machine U)  |       | RPC server :9100 |<--------->| RPC server :9100 |
   +--------------+       | data/mr-X-Y      |   Fetch   | data/mr-X-Y      |
                          +------------------+ Partition +------------------+
```

### 3.1 Roles (advanced)

|Role|What it is|Binary|
|---|---|---|
|**User**|Submits the job (uploads the input files and `nReduce`)  <br>Watches the job's progress  <br>Downloads the `mr-out-Y` files when the job is done|`mrdist-user`|
|**Coordinator**|Stores the inputs and creates Map and Reduce tasks  <br>Hands out tasks and records completions  <br>Tracks workers through heartbeats  <br>Tells reducers which worker holds each Map output  <br>Stores the output files and serves them to the user  <br>Saves its state, so it can resume after a restart  <br>Optionally starts backup copies of slow tasks|`mrdist-coordinator`|
|**Worker**|Registers with the coordinator, then loops:  <br>`GetTask` → run the task → `ReportTask`, until `ExitTask`  <br>Sends a heartbeat every second with its task's progress, and stops a task when told to abort  <br>Serves its intermediate files to other workers (`Worker.FetchPartition`)  <br>Keeps retrying if the coordinator is unreachable; exits only on `ExitTask`|`mrdist-worker`|

### 3.2 What changes

**There is no shared file system anymore.** Each machine sees only its own disk, so data must travel over the network, and data stored on a worker disappears with it.

|Concern|Basic|Advanced|
|---|---|---|
|Transport|`net/rpc` over a Unix socket|`net/rpc` over **TCP**|
|Who runs a server|Coordinator only|Coordinator **and every worker**  <br>(for intermediate files)|
|Input files|In the shared directory|Uploaded by the **user** to the coordinator, sent inside Map tasks to the workers|
|Intermediate files|Shared directory|**Local disk of the Map worker**  <br>Reducers fetch them by RPC|
|Output files|Shared directory|**Uploaded to the coordinator** with the Reduce report|
|Completed Map task|Permanent|**Can be lost** with its worker; re-executed only if a reducer still needs it|
|Worker liveness|10 s task timeout|Heartbeat every 1 s (dead after 5 s of silence) + 10 s task timeout|
|Coordinator crash|Out of scope|State persisted to local disk  <br>Restart resumes the job|
|Slow workers|10 s timeout only|Progress reports + speculative execution|

Every job also gets a random `JobID`. Tasks, reports, heartbeats, and fetches carry it, so messages left over from an earlier job are ignored.

### 3.3 All RPCs (advanced)

|RPC|Caller → callee|Purpose|
|---|---|---|
|`Coordinator.SubmitJob`|user → coordinator|Upload input and `nReduce`; start the job|
|`Coordinator.JobStatus`|user → coordinator|Progress counters; `Done` flag  <br>(for the user to check the job's progress)|
|`Coordinator.FetchOutput`|user → coordinator|Download `mr-out-Y`|
|`Coordinator.Register`|worker → coordinator|Announce the worker's file-server address; receive a `WorkerID`|
|`Coordinator.GetTask`|worker → coordinator|Ask for work (Map task carries the input content; Reduce task carries the map locations)|
|`Coordinator.ReportTask`|worker → coordinator|Map: "my files are ready on my disk"; Reduce: carries the `mr-out-Y` bytes|
|`Coordinator.Heartbeat`|worker → coordinator|Liveness every second + progress of the current task; the reply may say `Abort`|
|`Coordinator.FetchFailed`|worker → coordinator|A reducer could not fetch `mr-X-Y` from its holder; the reply says `Retry` or `Abort`|
|`Worker.FetchPartition`|worker → worker|Return the bytes of a local `mr-X-Y`|

Replies that can mean "I don't know you" (`GetTask`, `ReportTask`, `Heartbeat`) carry `UnknownWorker`; the worker then registers again. This only happens if the coordinator's state was deleted (`-fresh`).

### 3.4 Timing parameters

|Parameter|Value|Used by|
|---|---|---|
|Task timeout|10 s after assignment|Coordinator|
|Heartbeat interval|1 s|Worker|
|Worker considered dead|No RPC or heartbeat for 5 s|Coordinator|
|Poll interval after `Wait`|500 ms|Worker|
|RPC retry while the coordinator is down|1 s, backing off to 5 s;  <br>give up after 120 s in total|Worker, user|
|Speculation parameters|See section 6.2|Coordinator|

All values are command-line flags (`-task-timeout`, `-dead-after`, `-heartbeat`, `-retry-budget`, `-spec-*`).


## 4. Advanced 2.1: distribution and worker failures

### 4.1 Job submission and input distribution

```
user: SubmitJob{Files: [{Name, Content}], NReduce}
coordinator:
  -> writes each input to data/inputs/input-X (temp + fsync + rename)
  -> creates M Map tasks and R Reduce tasks, all Idle
  -> persists its state (state.json), then replies {JobID, Created}
worker:
  -> calls GetTask; the reply for Map X carries {JobID, X, Attempt, Filename, Content, NReduce}
```

Workers therefore need no copy of the inputs, and nothing relies on shared storage. `Created = false` means an identical job already existed, so `SubmitJob` is safe to repeat.

### 4.2 Map tasks: local output and a location registry

```
worker:
  -> kva = mapf(Filename, Content)          the input came inside the task
  -> partition and write mr-X-Y into its own data directory (temp + rename)
  -> ReportTask{WorkerID, JobID, MapTask, X, Attempt}

coordinator: first report for X?
  -> State = Completed, Holder = WorkerID, persist
     (the holder's address is in the worker table, filled by Register)
```

- **X** is the Map task number (`0 … M−1`). **Attempt** says which execution of the task this is (1 for the first, 2 after a reassignment or for a backup, …).
- `Holder` is the only place that knows where Map X's output lives. If two attempts of Map X both finish, the first holder is recorded; both copies are identical.

### 4.3 Reduce tasks: fetch, reduce, upload

```
GetTask (Reduce phase)
  -> {ReduceTask, JobID, Y, Attempt, NMap, MapLocations[x] = {holder WorkerID, address}}

worker:
  for x in 0 ... NMap-1:
      Worker.FetchPartition{JobID, HolderID, x, Y} at MapLocations[x]
        fails -> FetchFailed{x, Y, Attempt}       ask the coordinator what to do
                   reply Retry -> wait 1 s, fetch again
                   reply Abort -> stop this attempt (no output, no report)
  sort, group, reducef -> output bytes  (a local copy of mr-out-Y is kept)
  ReportTask{WorkerID, JobID, ReduceTask, Y, Attempt, Output: the bytes}

coordinator: first report for Y?
  -> write data/out/mr-out-Y (temp + fsync + rename)
  -> State = Completed, persist
```

- A completed Reduce task is never lost: its output is on the coordinator's disk.
- A worker's file server answers only for its own WorkerID and the current job. A worker restarted on the same address (new WorkerID, empty data directory) refuses requests meant for its predecessor, and the reducer takes the `FetchFailed` path.

### 4.4 Worker liveness

```
worker:
  every 1 s -> Heartbeat{WorkerID, JobID, Busy, current (Type, TaskID, Attempt), Progress}

coordinator:
  any RPC from a worker (not only a heartbeat) -> lastSeen[WorkerID] = now

monitor goroutine:
  every 1 s, for each worker that is not dead, has not received Exit,
  and has now - lastSeen > 5 s -> declare it dead (section 4.5)
```

- Heartbeats run in their own goroutine, so they keep flowing while the worker computes.
- A worker that has received `Exit` is never reported dead.
- A worker declared dead that talks again (it was only unreachable) is revived. Its lost work has already been rescheduled, which is harmless.
- A process that is alive but stuck inside a task keeps sending heartbeats; the 10 s task timeout catches it instead.

### 4.5 Lost Map output: detection and recovery

A Map output is **needed** while some Reduce task is not Completed and none of its running attempts has fetched all its partitions yet (Reduce progress ≥ 1/3, through heartbeats).

```
Coordinator, when its monitor declares worker W dead:

  1. Tasks W was running:
       for each attempt running on W
         -> drop the attempt
         -> if the task has no other running attempt: State = Idle
            (reassigned at once, no need to wait for the 10 s timeout)

  2. Map output stored on W's disk:
       if a Map output is still needed:
            for each Completed Map X with Holder == W
              -> State = Idle (counts as one Map fewer done)
              -> new Reduce tasks are not assigned until X is redone
       else:
            keep those Maps Completed (every reducer already has their data)


Coordinator, when it receives FetchFailed{x, Y, Attempt} from a reducer:

  if Map x is still Completed:
      holder of x dead (no heartbeat for 5 s), or 3 failed fetches of x already?
        yes -> Map x = Idle (it will be redone)
        no  -> reply Retry: the reducer waits 1 s and fetches again
               (probably a short network error) -- stop here
  drop the reducer's attempt (Reduce Y = Idle if it has no other running attempt)
  reply Abort: the reducer stops this attempt (no output, no report)
```


## 5. Advanced 2.2: coordinator failure

### 5.1 Worker and user side: unreachable is not done

| Basic part                                   | Advanced part                                                                                  |
| -------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `call()` fails  <br>→ assume the job is done | `call()` fails → **coordinator is down**; retry with back-off                                  |
| Exit on failure or `Exit`                    | Exit **only** on an explicit `Exit` <br>(or after the 120 s give-up limit, logged as an error) |

```
callWithRetry(addr, method, args, reply, reset):
  delay = 1 s
  until 120 s have passed:
      reset()                                 fresh reply on every attempt
      callOnce(...) ok -> return
      error returned by the handler itself    -> return it
      log "UNREACHABLE ... retry_in=<delay>"
      sleep delay; delay = min(2 * delay, 5 s)
  give up
```

While the coordinator is down, a worker keeps its finished result in memory and reports it after reconnecting. Its file server keeps running, so other reducers can still fetch from it.

### 5.2 What is persisted

```go
// mrdist/coordinator_state.go
type savedState struct {
    Job          *jobInfo       // JobID, input names, NReduce, Submitted, DoneAt
    NextWorkerID int
    Workers      map[int]string // WorkerID -> file-server address
    MapTasks     []savedTask    // State, Attempts, Holder
    ReduceTasks  []savedTask    // State, Attempts
}
```

**What:** `state.json` (above), `inputs/input-X` (submitted input files), `out/mr-out-Y` (finished outputs). Not saved: attempt start times, progress, `lastSeen`; they are rebuilt after a restart.  
**When:** after every state transition (job submitted, worker registered, task assigned, completed, or reset), while still holding `mu`, and **before** the RPC that caused it replies. 
**How:** write a temp file, `fsync` it (force the data onto the disk), rename it to `state.json`,  
**Order:** data first, then the state that refers to it (inputs before the job record). A crash in between only leaves an unused file, never a state that points to a missing file.

### 5.3 Restart and recovery

```
start:
  data/state.json exists?
     no  -> wait for SubmitJob
     yes -> load it, then:
            every InProgress task -> keep InProgress, StartTime = now
               (its original worker gets 10 s to report; no immediate reassignment)
            every known worker    -> lastSeen = now
               (grace period of 5 s before it can be declared dead)
            every Completed Reduce -> its output is already in out/
               (if the file is missing, the task goes back to Idle)
```

Workers and the user reconnect by themselves through `callWithRetry`. The coordinator must listen on the **same address** after a restart.


## 6. Advanced 2.3: straggler mitigation

### 6.1 Progress reports

Progress `p ∈ [0, 1]` is measured in the steps the worker controls (`mapf` itself is a black box).

|Task|Step|Progress|
|---|---|---|
|Map|`mapf` returned|0.5|
|Map|Bucket k of R written|0.5 + 0.5 · k / R|
|Reduce|Fetched x of M partitions|(1/3) · x / M|
|Reduce|Sorted|2/3|
|Reduce|Reduced the first i of N key/value pairs|2/3 + (1/3) · i / N|

### 6.2 Speculation rule

Evaluated in `GetTask` when a worker asks for work and **no Idle or timed-out task exists**.

```
T_new = median duration of Completed tasks of the same type (Map or Reduce)
        (no Completed task of that type yet -> no speculation)

For each task with exactly one running attempt a (i.e. without a backup):
    t = now - a.StartTime
    rate      r = p / t
    time left L = (1 - p) / r              

Candidate if all hold:
    t >= max(1 s, 2 * T_new)               ignores short scheduling noise
    r < 0.5 * reference rate               clearly slower than its peers
    reference rate = median of { 1 / duration of each Completed task of the type }
                     and the rates of the other running attempts
    L > 1.5 * T_new                         a fresh copy would finish first
Choose the candidate with the largest L.

Also require: backups running < max(1, floor(10 % of live workers));
              the requesting worker is not the one running the original
(possible when the coordinator's record lags behind, e.g. right after an abort).
```

|Condition|Why|
|---|---|
|No Idle task|Real work always comes first|
|`t ≥ max(1 s, 2 · T_new)`|A task that is just a little late (CPU noise) is not judged yet; with a 1 s minimum alone, tests on a loaded machine still produced occasional backups|
|Relative threshold (0.5 × reference)|A percentile always flags the slowest 25 %, even when all workers are equally fast|
|`L > 1.5 · T_new`|A copy is only useful if it can overtake the original|
|Largest `L` first|That task delays the job the most|
|Cap on backups|Backups must not crowd out other work; `max(1, …)` keeps speculation possible with only 2–9 workers|

With equally fast workers, no attempt is below half the reference rate and none has a long `L`, so **no backup is ever launched**.

### 6.3 Two attempts of one task

```
original attempt a1 on worker W1, backup a2 on worker W2
first ReportTask (a1 or a2) → Completed
the other attempt: next Heartbeat reply {Abort: true}
    → worker sets an atomic abort flag
    → stops at the next check, reports nothing, asks for new work
    (files it already wrote are complete and identical to the winner's)
```

```
time (s)              |------------------------------------------------------->
W1: a1 (original)     [...............................X aborted at the next check
W2: a2 (backup)                   [==============] done
Coordinator           |           |              |  |
                      |           |              |  W1's heartbeat: {Abort: true} 
                      |           |    ReportTask(a2) arrives first
                      |   a1 looks slow: start backup a2
	            assign a1 to W1
```

### 6.4 Evaluation plan

| Run | Coordinator  | Workers                         | Measure                         |
| --- | ------------ | ------------------------------- | ------------------------------- |
| A   | timeout only | 3 workers, one is `-slowdown N` | Job time (submit → done)        |
| B   | `-speculate` | same as A                       | Job time, number of backups     |
| C   | `-speculate` | 3 normal workers                | Number of backups (expected: 0) |

`-slowdown N` makes a worker N times slower: after each unit of work, it sleeps N − 1 times as long as that unit took, so its progress rate drops by the same factor. Expected: B finishes earlier than A, because a slow task that would take less than 10 s is never caught by the timeout in A, while B launches a backup within one to two seconds.


## 7. Goroutines

### 7.1 Overview

|Process|Goroutines|
|---|---|
|Basic coordinator|main (`Done` loop), accept, one per connection, one per RPC request|
|Basic worker|main only (+ a short-lived RPC client reader during each `call()`)|
|Advanced coordinator|main (idle), accept, one per connection, one per RPC request, monitor|
|Advanced worker|main loop, heartbeat, file-server accept, one per connection, one per `FetchPartition` request (+ RPC client readers)|
|Advanced user|main only (+ an RPC client reader during each call)|

Where the "per connection" and "per request" goroutines come from (Go standard library):

- `http.Serve` and `rpc.Server.Accept` start one goroutine per accepted connection;
- inside it, `net/rpc` reads requests and starts **one goroutine per request** (`go service.call(...)`), which runs the handler;
- on the client side, `rpc.NewClient` / `rpc.DialHTTP` starts one reader goroutine (`go client.input()`) per connection; it ends when the connection is closed.

### 7.2 Basic coordinator

```
mrcoordinator starts
  |
  v
main goroutine (main/mrcoordinator.go):
  MakeCoordinator(files, 10)       all tasks Idle
    server():
      rpc.Register(c)              GetTask, ReportTask become RPCs
      net.Listen("unix", sock)
      go http.Serve(l, nil)        start the accept goroutine
  loop:
    Done()?                        takes c.mu; reducesDone == R?
      no  -> sleep 1 s, ask again
      yes -> sleep 1 s -> return   process exits; every goroutine ends
  |
  v
accept goroutine (http.Serve):
  l.Accept()                       waits for a worker's call() to connect
  go serve(conn)                   start a connection goroutine
  back to Accept                   does not wait for it
  |
  v
connection goroutine (one per call()):
  rpc ServeHTTP: hijack the HTTP connection -> ServeConn
  read the request (gob)
  go service.call(...)             start a request goroutine
  read the next request            the worker closes the connection -> end
  |
  v
request goroutine (one per RPC):
  GetTask or ReportTask
    c.mu.Lock()                    one handler at a time touches the task tables
    pickTask / mark Completed      (section 2.4)
    c.mu.Unlock()
  write the reply (gob)            -> end
```

### 7.3 Basic worker

```
mrworker starts
  |
  v
main goroutine (main/mrworker.go -> mr.Worker):
  loadPlugin(wc.so)
  loop:
    reply := GetTaskReply{}
    call("Coordinator.GetTask")    blocks until the reply arrives
      rpc.DialHTTP                 starts a reader goroutine for this connection
      c.Call(...)                  waits until the reader delivers the reply
      c.Close()                    the reader goroutine ends
    doMap / doReduce               all the work runs here, one task at a time
    call("Coordinator.ReportTask")
    WaitTask -> sleep 500 ms; ExitTask -> return -> process exits
```

The basic worker does all its work on one goroutine, so it needs no locks.

### 7.4 Advanced coordinator

```
mrdist-coordinator starts
  |
  v
main goroutine (cmd/mrdist-coordinator):
  parse flags
  NewCoordinator(cfg):
    -fresh? -> delete the data directory
    loadState()                    state.json -> job, workers, tasks (section 5.3)
    srv.RegisterName("Coordinator", c)
    net.Listen("tcp", ":9000")
    go srv.Accept(l)               start the accept goroutine
    go c.monitor()                 start the monitor goroutine
  select {}                        the process lives until it is killed
  |
  +--> accept goroutine (rpc.Server.Accept):
  |      l.Accept()                a worker or the user connects
  |      go srv.ServeConn(conn)    start a connection goroutine
  |      back to Accept
  |        |
  |        v
  |      connection goroutine (one per callOnce):
  |        read the request (gob)
  |        go service.call(...)    start a request goroutine
  |        read the next request   connection closed -> end
  |          |
  |          v
  |        request goroutine (one per RPC):
  |          SubmitJob | JobStatus | FetchOutput | Register |
  |          GetTask | ReportTask | Heartbeat | FetchFailed
  |            c.mu.Lock()
  |            touchWorkerLocked   lastSeen = now
  |            change the state;   persistLocked() if it must survive a crash
  |            c.mu.Unlock()
  |          write the reply       -> end
  |
  +--> monitor goroutine (c.monitor):
         loop every 1 s:
           c.mu.Lock()
           each worker: not dead, not exited, silent > 5 s?
             yes -> declareDeadLocked (section 4.5) -> persistLocked()
           c.mu.Unlock()
```

Disk writes (`persistLocked`, inputs, outputs) happen while `c.mu` is held. This keeps every saved state consistent; the cost is that other RPCs wait during the write.

### 7.5 Advanced worker

```
mrdist-worker starts
  |
  v
main goroutine (cmd/mrdist-worker -> RunWorker):
  loadPlugin(wc.so)
  wipe the data directory
  srv.RegisterName("Worker", fileServer); net.Listen("tcp", ":9100")
  go srv.Accept(l)                 start the file-server accept goroutine
  register()                       Register (with retry) -> WorkerID
  go w.heartbeatLoop()             start the heartbeat goroutine
  loop():                          the main loop runs on this goroutine
    GetTask (callWithRetry)        UnknownWorker -> register again
    MapTask / ReduceTask -> runTask:
      w.mu: cur = {Busy, JobID, Type, TaskID, Attempt}; abort = false
      doMap / doReduce
        after each step: w.mu: cur.Progress = p; abort set? -> stop
        Reduce: FetchPartition on other workers (callOnce)
                failure -> FetchFailed -> Retry or Abort
      ReportTask (callWithRetry; result waits in memory if the coordinator is down)
      w.mu: cur = {}
    WaitTask -> sleep 500 ms
    ExitTask -> return -> process exits
  |
  +--> heartbeat goroutine (heartbeatLoop):
  |      loop every 1 s:
  |        w.mu: copy WorkerID and cur
  |        Heartbeat (callOnce, no retry; the next tick tries again)
  |        reply.Abort and still the same attempt? -> abort.Store(true)
  |
  +--> file-server accept goroutine (rpc.Server.Accept):
         l.Accept()                another worker's reducer connects
         go srv.ServeConn(conn)
           |
           v
         connection goroutine -> request goroutine (one per FetchPartition):
           w.mu: read id, jobID
           HolderID or JobID does not match -> error
           os.ReadFile(data/mr-X-Y) -> reply with the bytes
```

### 7.6 Advanced user

```
mrdist-user run -nreduce 10 -out results pg-*.txt
  |
  v
main goroutine:
  SubmitJob (callWithRetry)        upload every input file
  loop every 1 s:
    JobStatus (callWithRetry)      print the status line when it changes
    Done? no -> continue
  for y in 0 ... R-1:
    FetchOutput{y} -> write results/mr-out-y
  print the job time, backups and re-executions
```
