// mrdist-user: the user of the distributed MapReduce.
//
//	mrdist-user -coord HOST:9000 submit -nreduce 10 pg-*.txt
//	mrdist-user -coord HOST:9000 status [-watch]
//	mrdist-user -coord HOST:9000 fetch  -out results
//	mrdist-user -coord HOST:9000 run    -nreduce 10 -out results pg-*.txt
//
// "run" = submit + watch until done + fetch, and prints the job time.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"6.5840/mrdist"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: mrdist-user -coord HOST:PORT <command> [flags] [files]
commands:
  submit -nreduce N FILES...         upload inputs and start the job
  status [-watch]                    show progress (-watch: until done)
  fetch  -out DIR                    download mr-out-* when the job is done
  run    -nreduce N -out DIR FILES   submit, watch, fetch`)
	os.Exit(2)
}

func main() {
	coord := flag.String("coord", "127.0.0.1:9000", "coordinator address")
	flag.Usage = usage
	flag.Parse()
	if flag.NArg() < 1 {
		usage()
	}
	cmd, rest := flag.Arg(0), flag.Args()[1:]

	switch cmd {
	case "submit":
		fs := flag.NewFlagSet("submit", flag.ExitOnError)
		n := fs.Int("nreduce", 10, "number of reduce tasks")
		fs.Parse(rest)
		submit(*coord, fs.Args(), *n)

	case "status":
		fs := flag.NewFlagSet("status", flag.ExitOnError)
		watch := fs.Bool("watch", false, "repeat until the job is done")
		fs.Parse(rest)
		if *watch {
			if _, err := mrdist.UserWatch(*coord); err != nil {
				log.Fatal(err)
			}
			return
		}
		st, err := mrdist.UserStatus(*coord)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(mrdist.FormatStatus(st))

	case "fetch":
		fs := flag.NewFlagSet("fetch", flag.ExitOnError)
		out := fs.String("out", "results", "output directory")
		fs.Parse(rest)
		fetch(*coord, *out)

	case "run":
		fs := flag.NewFlagSet("run", flag.ExitOnError)
		n := fs.Int("nreduce", 10, "number of reduce tasks")
		out := fs.String("out", "results", "output directory")
		fs.Parse(rest)
		submit(*coord, fs.Args(), *n)
		st, err := mrdist.UserWatch(*coord)
		if err != nil {
			log.Fatal(err)
		}
		fetch(*coord, *out)
		fmt.Printf("job %s finished in %.2fs (backups=%d, re-executions=%d)\n",
			st.JobID, st.ElapsedSec, st.BackupsStarted, st.ReExecutions)

	default:
		usage()
	}
}

func submit(coord string, files []string, nReduce int) {
	if len(files) == 0 {
		log.Fatal("no input files")
	}
	r, err := mrdist.UserSubmit(coord, files, nReduce)
	if err != nil {
		log.Fatal(err)
	}
	if r.Created {
		fmt.Printf("submitted job %s (%d inputs, %d reduce tasks)\n", r.JobID, len(files), nReduce)
	} else {
		fmt.Printf("job %s already exists (identical submit)\n", r.JobID)
	}
}

func fetch(coord, out string) {
	st, err := mrdist.UserStatus(coord)
	if err != nil {
		log.Fatal(err)
	}
	if !st.Done {
		log.Fatalf("job not done yet: %s", mrdist.FormatStatus(st))
	}
	if err := mrdist.UserFetch(coord, st.NReduce, out); err != nil {
		log.Fatal(err)
	}
}
