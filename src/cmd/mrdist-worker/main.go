// mrdist-worker: a distributed MapReduce worker.
//
//	mrdist-worker -coord 10.0.1.10:9000 -listen :9100 -advertise 10.0.1.11:9100 \
//	              -data ./worker-data -plugin wc.so [-slowdown 20]
//
// The plugin must be built from the same source tree and with the same Go
// toolchain and flags as this binary (Go plugin rule).
package main

import (
	"flag"
	"log"
	"os"
	"plugin"

	"6.5840/mr"
	"6.5840/mrdist"
)

func main() {
	cfg := mrdist.DefaultWorkerConfig()
	pluginPath := flag.String("plugin", "", "application plugin (.so), e.g. wc.so")
	flag.StringVar(&cfg.CoordAddr, "coord", cfg.CoordAddr, "coordinator address host:port")
	flag.StringVar(&cfg.Listen, "listen", cfg.Listen, "address for this worker's file server")
	flag.StringVar(&cfg.Advertise, "advertise", "", "address other workers use to reach this worker (default 127.0.0.1:<port>)")
	flag.StringVar(&cfg.DataDir, "data", cfg.DataDir, "local directory for intermediate files (wiped at start)")
	flag.DurationVar(&cfg.Heartbeat, "heartbeat", cfg.Heartbeat, "heartbeat interval")
	flag.DurationVar(&cfg.RetryBudget, "retry-budget", cfg.RetryBudget, "keep retrying an unreachable coordinator for this long")
	flag.Float64Var(&cfg.Slowdown, "slowdown", 1, "demo: make this worker N times slower (straggler)")
	flag.Parse()

	if *pluginPath == "" {
		log.Fatal("worker: -plugin is required")
	}
	mapf, reducef := loadPlugin(*pluginPath)

	if err := mrdist.RunWorker(cfg, mapf, reducef); err != nil {
		log.Printf("worker: %v", err)
		os.Exit(1)
	}
}

// loadPlugin loads Map and Reduce from a plugin, exactly like
// main/mrworker.go. The type assertions only succeed because mrdist uses
// mr.KeyValue itself (a type alias), not a look-alike type.
func loadPlugin(filename string) (mrdist.MapFunc, mrdist.ReduceFunc) {
	p, err := plugin.Open(filename)
	if err != nil {
		log.Fatalf("cannot load plugin %v: %v", filename, err)
	}
	xmapf, err := p.Lookup("Map")
	if err != nil {
		log.Fatalf("cannot find Map in %v", filename)
	}
	xreducef, err := p.Lookup("Reduce")
	if err != nil {
		log.Fatalf("cannot find Reduce in %v", filename)
	}
	mapf := xmapf.(func(string, string) []mr.KeyValue)
	reducef := xreducef.(func(string, []string) string)
	return mapf, reducef
}
