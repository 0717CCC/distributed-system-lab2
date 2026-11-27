// mrdist-coordinator: the distributed MapReduce coordinator.
//
//	mrdist-coordinator -listen :9000 -data ./coord-data [-speculate] [-fresh]
//
// It keeps running after the job is done, so the user can download the
// results and late workers receive ExitTask. Stop it with Ctrl-C. To
// simulate a crash, kill it (kill -9) and start it again with the same
// -listen and -data: it resumes from data/state.json.
package main

import (
	"flag"
	"log"

	"6.5840/mrdist"
)

func main() {
	cfg := mrdist.DefaultCoordinatorConfig()
	flag.StringVar(&cfg.Listen, "listen", cfg.Listen, "TCP address to listen on")
	flag.StringVar(&cfg.DataDir, "data", cfg.DataDir, "directory for state.json, inputs/ and out/")
	flag.BoolVar(&cfg.Fresh, "fresh", false, "delete any saved state and start empty")
	flag.DurationVar(&cfg.TaskTimeout, "task-timeout", cfg.TaskTimeout, "reassign a task not completed within this time")
	flag.DurationVar(&cfg.DeadAfter, "dead-after", cfg.DeadAfter, "declare a worker dead after this long without heartbeats")
	flag.DurationVar(&cfg.ReduceDelay, "reduce-delay", 0, "demo: wait this long after the Map phase before assigning Reduce tasks")
	flag.BoolVar(&cfg.Speculate, "speculate", false, "enable speculative execution of slow tasks")
	flag.DurationVar(&cfg.MinRuntime, "spec-min-runtime", cfg.MinRuntime, "speculation: minimum attempt age before judging it")
	flag.Float64Var(&cfg.MinFactor, "spec-min-factor", cfg.MinFactor, "speculation: judge an attempt only after this × normal duration")
	flag.Float64Var(&cfg.SlowFactor, "spec-slow", cfg.SlowFactor, "speculation: slow if rate < this × reference rate")
	flag.Float64Var(&cfg.WorthFactor, "spec-worth", cfg.WorthFactor, "speculation: worth it if time left > this × normal duration")
	flag.Float64Var(&cfg.BackupCap, "spec-cap", cfg.BackupCap, "speculation: max running backups as a fraction of live workers (at least 1)")
	flag.Parse()

	if _, err := mrdist.NewCoordinator(cfg); err != nil {
		log.Fatalf("coordinator: %v", err)
	}
	select {} // serve forever; all work happens in RPC and monitor goroutines
}
