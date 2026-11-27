package mr

//
// Worker: repeatedly asks the coordinator for a task, runs it, and reports.
// See DESIGN.md sections 2.3 and 2.4.
//
// Files (all in the current directory, shared by every worker):
//   input       pg-*.txt          given
//   mr-X-Y      intermediate      written by Map task X, read by Reduce task Y
//   mr-out-Y    output            written by Reduce task Y
//   tmp-*       partial files     before the atomic rename; never start with
//                                 "mr-out", because the test reads mr-out*
//

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// waitInterval is how long a worker sleeps after a WaitTask reply.
const waitInterval = 500 * time.Millisecond

// KeyValue is the type returned by the application's Map function.
// (Unchanged from the skeleton: the plugins in mrapps/ depend on it.)
type KeyValue struct {
	Key   string
	Value string
}

// ByKey sorts a slice of KeyValue by key (same as in mrsequential.go).
type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// ihash chooses the reduce task number for a key: ihash(key) % NReduce.
// FNV-1a is deterministic across processes (unlike Go's map hash), so every
// worker puts the same key in the same bucket.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// Worker is called by main/mrworker.go. It loops until the job is done.
//
// The coordinator never contacts a worker; every interaction starts here.
// The worker stops in one of two ways:
//   - it receives ExitTask (the coordinator is in its final 1 s sleep), or
//   - a call() fails, meaning the coordinator has already exited, which
//     only happens after the job is done.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	for {
		// A fresh, zero-valued reply on every iteration. gob does not send
		// zero values, so a reused reply could keep a stale Type or TaskID.
		reply := GetTaskReply{}
		if !call("Coordinator.GetTask", &GetTaskArgs{}, &reply) {
			return
		}

		switch reply.Type {
		case MapTask:
			if doMap(mapf, reply.TaskID, reply.Filename, reply.NReduce) {
				if !report(MapTask, reply.TaskID) {
					return
				}
			}
		case ReduceTask:
			if doReduce(reducef, reply.TaskID, reply.NMap) {
				if !report(ReduceTask, reply.TaskID) {
					return
				}
			}
		case WaitTask:
			time.Sleep(waitInterval)
		case ExitTask:
			return
		default:
			// Unknown type (should not happen): back off and ask again.
			time.Sleep(waitInterval)
		}
	}
}

// report tells the coordinator that a task's files are in place.
// Returns false if the coordinator could not be reached.
func report(t TaskType, id int) bool {
	reply := ReportTaskReply{}
	return call("Coordinator.ReportTask", &ReportTaskArgs{Type: t, TaskID: id}, &reply)
}

// doMap runs Map task mapID: read the input, call mapf, split the result into
// nReduce buckets with ihash, and write one intermediate file per bucket.
// Returns false if the task could not be completed (nothing is reported then,
// and the coordinator reassigns the task after its timeout).
func doMap(mapf func(string, string) []KeyValue, mapID int, filename string, nReduce int) bool {
	content, err := os.ReadFile(filename)
	if err != nil {
		log.Printf("map %d: cannot read %v: %v", mapID, filename, err)
		return false
	}

	// Pass the file name exactly as received: indexer.go writes it into its
	// output, which must match mrsequential's.
	kva := mapf(filename, string(content))

	// Partition: the same key always lands in the same bucket, whichever Map
	// task produced it, so Reduce task Y sees every value of its keys.
	buckets := make([][]KeyValue, nReduce)
	for _, kv := range kva {
		y := ihash(kv.Key) % nReduce
		buckets[y] = append(buckets[y], kv)
	}

	// Write every bucket, even an empty one, so that a Reduce task can treat
	// a missing mr-X-Y as an error rather than as "no data".
	for y := 0; y < nReduce; y++ {
		name := fmt.Sprintf("mr-%d-%d", mapID, y)
		if err := writeAtomically(name, "tmp-map-*", func(f *os.File) error {
			enc := json.NewEncoder(f) // one JSON object per line
			for i := range buckets[y] {
				if err := enc.Encode(&buckets[y][i]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			log.Printf("map %d: cannot write %v: %v", mapID, name, err)
			return false
		}
	}
	return true
}

// doReduce runs Reduce task reduceID: read bucket reduceID from every Map
// task, sort by key, call reducef once per key, and write mr-out-<reduceID>.
// Returns false if the task could not be completed.
func doReduce(reducef func(string, []string) string, reduceID int, nMap int) bool {
	// 1. Collect bucket Y from all M Map tasks.
	var kva []KeyValue
	for x := 0; x < nMap; x++ {
		name := fmt.Sprintf("mr-%d-%d", x, reduceID)
		f, err := os.Open(name)
		if err != nil {
			// Every Map task writes all its buckets before reporting, so a
			// missing file is an error. Give up; the task will be reassigned.
			log.Printf("reduce %d: cannot open %v: %v", reduceID, name, err)
			return false
		}
		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err == io.EOF {
				break // whole file read
			} else if err != nil {
				f.Close()
				log.Printf("reduce %d: corrupt %v: %v", reduceID, name, err)
				return false
			}
			kva = append(kva, kv)
		}
		f.Close()
	}

	// 2. Sort so that equal keys are adjacent.
	sort.Sort(ByKey(kva))

	// 3. For each run of equal keys kva[i..j-1], call reducef once with all
	//    of the key's values, and write "key value" (the format required by
	//    the test; see mrsequential.go).
	name := fmt.Sprintf("mr-out-%d", reduceID)
	err := writeAtomically(name, "tmp-reduce-*", func(f *os.File) error {
		i := 0
		for i < len(kva) {
			j := i + 1
			for j < len(kva) && kva[j].Key == kva[i].Key {
				j++
			}
			values := make([]string, 0, j-i)
			for k := i; k < j; k++ {
				values = append(values, kva[k].Value)
			}
			output := reducef(kva[i].Key, values)
			if _, err := fmt.Fprintf(f, "%v %v\n", kva[i].Key, output); err != nil {
				return err
			}
			i = j
		}
		return nil
	})
	if err != nil {
		log.Printf("reduce %d: cannot write %v: %v", reduceID, name, err)
		return false
	}
	return true
}

// writeAtomically writes a file so that readers only ever see the complete
// file or no file at all: write into a temp file in the current directory,
// close it, then rename it to the final name.
//
// The temp file must be in the same directory (same file system) as the
// target: os.Rename is atomic only within one file system. If the rename
// replaces an existing file (a duplicate attempt), the replacement is atomic
// too, and the contents are identical anyway.
func writeAtomically(name, tmpPattern string, write func(*os.File) error) error {
	tmp, err := os.CreateTemp(".", tmpPattern)
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if err := write(tmp); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, name); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}

// call sends an RPC request to the coordinator and waits for the response.
// Returns true on success, false if something went wrong.
// (Unchanged from the skeleton: if the coordinator's socket is gone, Dial
// fails and log.Fatal ends the worker. That is the "coordinator exited, so
// the job is done" path.)
func call(rpcname string, args interface{}, reply interface{}) bool {
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
