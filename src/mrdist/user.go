package mrdist

//
// User-side helpers used by cmd/mrdist-user: submit a job, watch its
// status, download the outputs. Like the workers, the user treats an
// unreachable coordinator as "down, retry", never as "done".
//

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func userPolicy() retryPolicy {
	return retryPolicy{Budget: 120 * time.Second, MinDelay: time.Second, MaxDelay: 5 * time.Second, Role: "user"}
}

// UserSubmit uploads the input files and creates the job.
// Each path is also the name passed to Map (as mrsequential would see it).
func UserSubmit(coord string, paths []string, nReduce int) (*SubmitJobReply, error) {
	args := SubmitJobArgs{NReduce: nReduce}
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		args.Files = append(args.Files, InputFile{Name: p, Content: data})
	}
	var reply SubmitJobReply
	err := callWithRetry(coord, "Coordinator.SubmitJob", &args, &reply,
		func() { reply = SubmitJobReply{} }, userPolicy())
	if err != nil {
		return nil, err
	}
	return &reply, nil
}

// UserStatus returns the job's progress counters.
func UserStatus(coord string) (*JobStatusReply, error) {
	var reply JobStatusReply
	err := callWithRetry(coord, "Coordinator.JobStatus", &JobStatusArgs{}, &reply,
		func() { reply = JobStatusReply{} }, userPolicy())
	if err != nil {
		return nil, err
	}
	return &reply, nil
}

// UserWatch prints the status every second until the job is done.
func UserWatch(coord string) (*JobStatusReply, error) {
	last := ""
	for {
		st, err := UserStatus(coord)
		if err != nil {
			return nil, err
		}
		line := FormatStatus(st)
		if line != last {
			logf("user", "STATUS", "%s", line)
			last = line
		}
		if st.Done {
			return st, nil
		}
		time.Sleep(time.Second)
	}
}

// FormatStatus renders a status reply as one line.
func FormatStatus(st *JobStatusReply) string {
	if !st.HasJob {
		return "no job submitted"
	}
	return fmt.Sprintf("job=%s maps=%d/%d reduces=%d/%d live_workers=%d backups=%d re_executions=%d elapsed=%.2fs done=%v",
		st.JobID, st.MapsDone, st.NMap, st.ReducesDone, st.NReduce, st.LiveWorkers,
		st.BackupsStarted, st.ReExecutions, st.ElapsedSec, st.Done)
}

// UserFetch downloads every mr-out-Y into outDir.
func UserFetch(coord string, nReduce int, outDir string) error {
	if err := os.MkdirAll(outDir, 0755); err != nil {
		return err
	}
	for y := 0; y < nReduce; y++ {
		args := FetchOutputArgs{ReduceID: y}
		var reply FetchOutputReply
		if err := callWithRetry(coord, "Coordinator.FetchOutput", &args, &reply,
			func() { reply = FetchOutputReply{} }, userPolicy()); err != nil {
			return fmt.Errorf("fetching %s: %v", outputName(y), err)
		}
		if err := writeFileAtomic(filepath.Join(outDir, outputName(y)), reply.Data, false); err != nil {
			return err
		}
	}
	logf("user", "FETCHED", "outputs=%d dir=%s", nReduce, outDir)
	return nil
}
