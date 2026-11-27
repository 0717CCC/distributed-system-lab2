# TDA596 Lab 2: MapReduce

Design: [`docs/DESIGN.md`](docs/DESIGN.md).

**Setup:** copy this folder's contents into the root of your `6.5840` clone (next to `Makefile`): `src/mr/` replaces the skeleton's three files, `src/mrdist/` and `src/cmd/` are new, and `scripts/` and `docs/` go at the top level. Nothing in `src/main/` or `src/mrapps/` is changed.

```
src/
├── mr/                      basic part (graded by test-mr.sh)
│   ├── rpc.go               GetTask / ReportTask messages
│   ├── coordinator.go       task tables, 10 s lazy timeout, Done()
│   └── worker.go            worker loop, doMap, doReduce, atomic writes
├── mrdist/                  advanced part (library)
│   ├── common.go            shared types, ihash, logging, atomic file writes
│   ├── rpc.go               all RPC messages, TCP call + retry helpers
│   ├── coordinator.go       coordinator data + RPC handlers
│   ├── coordinator_sched.go assignment, timeouts, dead workers, lost Map output, speculation
│   ├── coordinator_state.go persistence and restart recovery
│   ├── worker.go            worker loop, heartbeats, file server, slowdown
│   └── user.go              submit / status / fetch helpers
├── cmd/
│   ├── mrdist-coordinator/  advanced coordinator binary
│   ├── mrdist-worker/       advanced worker binary
│   └── mrdist-user/         advanced user binary
├── main/  mrapps/           lab skeleton (unchanged)
scripts/
├── build.sh                 build the advanced binaries + plugins into bin/
└── local-cluster.sh         run one coordinator, N workers and the user locally
```

## Basic part

```bash
cd src/main
bash test-mr.sh            # one run
bash test-mr-many.sh 20    # 20 runs, as in grading
```

To run the tests with the race detector, uncomment `RACE=-race` at the top of `test-mr.sh` (temporarily).

## Advanced part

### Build

```bash
bash scripts/build.sh          # → bin/mrdist-coordinator, bin/mrdist-worker, bin/mrdist-user, bin/wc.so, bin/indexer.so
RACE=-race bash scripts/build.sh   # same, with the race detector
```

The worker binary and the plugins must come from the same build (same source, Go version and flags); `build.sh` builds them together. Go plugins need cgo, so `gcc` must be installed.

### Run on one machine

```bash
bash scripts/local-cluster.sh                 # 2 workers, compares the result with mrsequential
WORKERS=3 SPECULATE=1 SLOW=20 bash scripts/local-cluster.sh   # third worker 20× slower
```

### Run on several machines (AWS)

Open TCP 9000 (coordinator) and 9100 (workers) between the instances in the security group. Copy `bin/` to every instance.

```bash
# machine A (coordinator)
bin/mrdist-coordinator -listen :9000 -data coord-data -fresh [-speculate]

# machines B, C (workers), each with its own private IP
bin/mrdist-worker -coord <A-ip>:9000 -listen :9100 -advertise <own-ip>:9100 -data worker-data -plugin bin/wc.so

# user (any machine with the input files)
bin/mrdist-user -coord <A-ip>:9000 run -nreduce 10 -out results pg-*.txt
```

Restarting the coordinator after a crash: run the same command **without** `-fresh`; it resumes from `coord-data/state.json`.

### Demo knobs

| Flag                          | Where        | Effect                                                         |
| ----------------------------- | ------------ | -------------------------------------------------------------- |
| `-speculate`                  | coordinator  | enable speculative execution (2.3)                             |
| `-reduce-delay 8s`            | coordinator  | pause before Reduce, to kill a worker that holds Map output    |
| `-task-timeout`, `-dead-after`| coordinator  | 10 s and 5 s by default                                        |
| `-slowdown 20`                | worker       | make this worker 20× slower (straggler)                        |
| `-retry-budget 120s`          | worker       | how long to wait for a crashed coordinator                     |

Useful log filters during the demo:

```bash
grep -E "ASSIGN|COMPLETE|TIMEOUT|WORKER_DEAD|RESET|SPECULATE|RECOVERED|JOB_DONE" coord.log
grep "attempt=" coord.log | grep -v "attempt=1"     # empty when nothing failed
```
