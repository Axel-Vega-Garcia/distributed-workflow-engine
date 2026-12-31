package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5"
)

// This opt-in test exercises actual process death, excluding graceful shutdown.
func TestCoordinatorCrash(t *testing.T) { processes(t, 0) }

func trialCount(t *testing.T) int {
	trials := 1
	if v := os.Getenv("DWE_TRIALS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			t.Fatal("DWE_TRIALS must be 1..100")
		}
		trials = n
	}
	return trials
}

func TestWorkerRecovery(t *testing.T) { processes(t, trialCount(t)) }

type processHarness struct {
	url    string
	spawn  func(string, ...string) *exec.Cmd
	get    func(string, any) bool
	crash  func(*exec.Cmd)
	client *http.Client
}

const base = "http://127.0.0.1:8080"

func newHarness(t *testing.T, verbose bool) processHarness {
	if os.Getenv("DWE_PROCESS_TESTS") != "1" {
		t.Skip("set DWE_PROCESS_TESTS=1 with ports 8080 and 9090 free")
	}
	url := testURL(t)
	folder := t.TempDir()
	for _, name := range []string{"coordinator", "worker"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(folder, name+".exe"), "./cmd/"+name)
		cmd.Dir = "../.."
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v %s", name, err, out)
		}
	}
	// The worker needs no database settings.
	spawn := func(name string, args ...string) *exec.Cmd {
		cmd := exec.Command(filepath.Join(folder, name+".exe"), args...)
		for _, entry := range os.Environ() {
			if !strings.HasPrefix(entry, "DWE_") {
				cmd.Env = append(cmd.Env, entry)
			}
		}
		if name == "coordinator" {
			cmd.Env = append(cmd.Env, "DWE_DATABASE_URL="+url)
		}
		if verbose {
			cmd.Stderr = os.Stderr
		}
		check(t, cmd.Start())
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				cmd.Process.Kill()
				cmd.Wait()
			}
		})
		return cmd
	}
	client := http.Client{Timeout: 3 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	get := func(path string, dst any) bool {
		res, err := client.Get(base + path)
		if err != nil {
			return false
		}
		defer res.Body.Close()
		return res.StatusCode == 200 && json.NewDecoder(res.Body).Decode(dst) == nil
	}
	crash := func(cmd *exec.Cmd) {
		check(t, cmd.Process.Kill())
		if err := cmd.Wait(); err == nil {
			t.Fatal("expected forced termination")
		}
		client.CloseIdleConnections()
	}
	return processHarness{url, spawn, get, crash, &client}
}

func (h processHarness) start(t *testing.T, extra ...string) *exec.Cmd {
	for _, addr := range []string{"127.0.0.1:8080", "127.0.0.1:9090"} {
		l, err := net.Listen("tcp", addr)
		check(t, err)
		l.Close()
	}
	args := append([]string{"-storage", "postgres", "-mode", "distributed", "-worker-wait", "30s"}, extra...)
	cmd := h.spawn("coordinator", args...)
	waitFor(t, func() bool { return h.get("/workflows", new(any)) })
	return cmd
}

func processes(t *testing.T, trials int) {
	h := newHarness(t, trials == 0)
	url, spawn, get, crash, client := h.url, h.spawn, h.get, h.crash, h.client
	start := func(types ...string) *exec.Cmd {
		var args []string
		if trials > 0 {
			args = []string{"-lease", "600ms", "-worker-timeout", "1s"}
		}
		cmd := h.start(t, args...)
		for _, kind := range types {
			spawn("worker", "-id", kind, "-types", kind)
		}
		waitFor(t, func() bool {
			var view struct{ Workers []any }
			return get("/workers", &view) && len(view.Workers) == len(types)
		})
		return cmd
	}
	submit := func(ms uint32, policy ...workflow.RetryPolicy) string {
		d := chain()
		d.Tasks[1].Type, d.Tasks[1].DurationMS = "work", ms
		d.Tasks = append(d.Tasks, workflow.TaskDefinition{ID: "c", Type: "noop", DependsOn: []string{"b"}})
		if len(policy) > 0 {
			d.Tasks[1].Retry = policy[0]
		}
		if ms == 0 {
			d.Tasks[1].Type = "fail"
		}
		body, err := json.Marshal(d)
		check(t, err)
		res, err := client.Post(base+"/workflows", "application/json", bytes.NewReader(body))
		check(t, err)
		defer res.Body.Close()
		var accepted struct{ ID string }
		check(t, json.NewDecoder(res.Body).Decode(&accepted))
		if res.StatusCode != 202 || accepted.ID == "" {
			t.Fatal(res.StatusCode)
		}
		return "/workflows/" + accepted.ID
	}
	read := func(path string, status workflow.TaskStatus) workflow.Execution {
		var r workflow.Execution
		waitFor(t, func() bool {
			r = workflow.Execution{}
			return get(path, &r) && len(r.Tasks) == 3 && r.Tasks[1].Status == status && (status != workflow.TaskSucceeded || r.Status == workflow.WorkflowSucceeded)
		})
		return r
	}
	preserved := func(before, after workflow.Execution) {
		a, b := before.Tasks[0], after.Tasks[0]
		if a.Status != workflow.TaskSucceeded || b.Status != a.Status || a.AssignmentID == "" || b.AssignmentID != a.AssignmentID || !b.FinishedAt.Truncate(time.Microsecond).Equal(a.FinishedAt.Truncate(time.Microsecond)) {
			t.Fatalf("first task changed: %v => %v", a, b)
		}
	}

	if trials > 0 {
		server := start()
		workers := map[string]*exec.Cmd{}
		join := func(id, kinds string) {
			workers[id] = spawn("worker", "-id", id, "-types", kinds, "-heartbeat", "100ms")
			waitFor(t, func() bool {
				var v struct{ Workers []struct{ ID string } }
				return get("/workers", &v) && slices.ContainsFunc(v.Workers, func(w struct{ ID string }) bool { return w.ID == id })
			})
		}
		join("prefix", "noop,fail")
		join("one", "work")
		join("two", "work")
		db, err := pgx.Connect(t.Context(), url)
		check(t, err)
		defer db.Close(context.Background())
		var detect, replace, completed, finish []time.Duration
		var stale []workflow.Execution
		policy := workflow.RetryPolicy{MaxAttempts: 2, Uncertain: true, InitialMS: 50}
		for i := range trials {
			path := submit(850, policy)
			active := read(path, workflow.TaskRunning)
			prev := active.Tasks[1]
			if prev.Number != 1 {
				t.Fatal(active)
			}
			// Capture the exact original revision for a stale completion injection.
			check(t, db.QueryRow(t.Context(), "SELECT revision FROM executions WHERE id=$1", active.ID).Scan(&active.Revision))
			stale = append(stale, active)
			startKill := time.Now()
			crash(workers[prev.WorkerID])
			waitFor(t, func() bool {
				var view struct{ Workers []struct{ ID string } }
				if !get("/workers", &view) {
					return false
				}
				for _, w := range view.Workers {
					if w.ID == prev.WorkerID {
						return false
					}
				}
				return true
			})
			detect = append(detect, time.Since(startKill))
			var current workflow.Execution
			waitFor(t, func() bool {
				current = workflow.Execution{}
				return get(path, &current) && current.Tasks[1].Number == 2 && current.Tasks[1].Status == workflow.TaskRunning
			})
			replace = append(replace, time.Since(startKill))
			waitFor(t, func() bool {
				var r workflow.Execution
				return get(path, &r) && r.Tasks[1].Status == workflow.TaskSucceeded
			})
			completed = append(completed, time.Since(startKill))
			done := read(path, workflow.TaskSucceeded)
			finish = append(finish, time.Since(startKill))
			preserved(active, done)
			last := done.Tasks[1]
			if last.Number != 2 || last.WorkerID == prev.WorkerID || last.AssignmentID == prev.AssignmentID || last.StartedAt.Before(prev.LeaseUntil) || !last.LeaseUntil.After(current.Tasks[1].LeaseUntil) || done.Tasks[2].StartedAt.Before(last.FinishedAt) {
				t.Fatal(done)
			}
			t.Logf("trial %d %s -> %s: detected %v, running %v, complete %v", i+1, prev.WorkerID, last.WorkerID, detect[i], replace[i], finish[i])
			join(prev.WorkerID, "work")
		}
		exhausted := read(submit(0, workflow.RetryPolicy{MaxAttempts: 3, Failures: true, InitialMS: 10}), workflow.TaskFailed)
		if exhausted.Tasks[1].Number != 3 || exhausted.Status != workflow.WorkflowFailed || exhausted.Tasks[2].Status != workflow.TaskSkipped {
			t.Fatal(exhausted)
		}
		unsafe := submit(2000)
		original := read(unsafe, workflow.TaskRunning)
		crash(workers[original.Tasks[1].WorkerID])
		lost := read(unsafe, workflow.TaskLost)
		if lost.Tasks[1].Number != 1 || lost.Status != workflow.WorkflowFailed {
			t.Fatal(lost)
		}
		preserved(original, lost)
		// Recover a live lease after a hard coordinator restart as well.
		path := submit(850, policy)
		original = read(path, workflow.TaskRunning)
		crash(server)
		server = start()
		join("new", "noop,work")
		recovered := read(path, workflow.TaskSucceeded)
		preserved(original, recovered)
		if recovered.Tasks[1].Number != 2 || recovered.Tasks[1].StartedAt.Before(original.Tasks[1].LeaseUntil) {
			t.Fatal(recovered)
		}
		crash(server)
		s := openTest(t, url)
		rejected := 0
		for _, before := range stale {
			after := before
			after.Revision++
			after.Tasks = slices.Clone(before.Tasks)
			after.Tasks[1].Status = workflow.TaskSucceeded
			after.Tasks[1].FinishedAt = time.Now()
			if !errors.Is(s.Commit(before, after), ErrStale) {
				t.Fatal("accepted obsolete completion")
			}
			rejected++
		}
		var losses, successes, roots int
		check(t, db.QueryRow(t.Context(), `SELECT
 count(*) FILTER (WHERE task_id='b' AND status='lost' AND retryable),
 count(*) FILTER (WHERE task_id='b' AND status='succeeded' AND attempt_no=2),
 count(*) FILTER (WHERE task_id='a' AND status='succeeded')
 FROM assignments`).Scan(&losses, &successes, &roots))
		if losses != trials+1 || successes != trials+1 || roots != trials+3 {
			t.Fatal(losses, successes, roots)
		}
		percentiles := func(data []time.Duration) string {
			slices.Sort(data)
			return fmt.Sprintf("%v / %v", data[(len(data)+1)/2-1], data[(95*len(data)+99)/100-1])
		}
		t.Logf("%d/%d recovered, %d stale DB results rejected. P50/P95 detection %s, running %s, task %s, workflow %s", len(finish), trials, rejected, percentiles(detect), percentiles(replace), percentiles(completed), percentiles(finish))
		t.Log("verified three-attempt exhaustion, single unsafe loss and coordinator restart with an outstanding lease")
		return
	}
	first := start("noop")
	safe := submit(20)
	waiting := read(safe, workflow.TaskWaiting)
	if waiting.Tasks[1].AssignmentID != "" {
		t.Fatal(waiting)
	}
	crash(first)
	second := start("noop", "work")
	completed := read(safe, workflow.TaskSucceeded)
	preserved(waiting, completed)
	t.Log("kill 1: succeeded/waiting/pending -> succeeded/succeeded/succeeded, first assignment preserved")
	unsafe := submit(5000)
	active := read(unsafe, workflow.TaskRunning)
	crash(second)
	third := start()
	failed := read(unsafe, workflow.TaskLost)
	preserved(active, failed)
	if failed.Status != workflow.WorkflowFailed || failed.Tasks[2].Status != workflow.TaskSkipped || active.Tasks[1].AssignmentID == "" || failed.Tasks[1].AssignmentID != active.Tasks[1].AssignmentID {
		t.Fatal(failed)
	}
	preserved(completed, read(safe, workflow.TaskSucceeded))
	crash(third)
	s := openTest(t, url)
	var starts, lost int
	check(t, s.pool.QueryRow(t.Context(), "SELECT count(*) FROM execution_events WHERE task_id='a' AND status='running'").Scan(&starts))
	check(t, s.pool.QueryRow(t.Context(), "SELECT count(*) FROM assignments WHERE status='lost'").Scan(&lost))
	if starts != 2 || lost != 1 {
		t.Fatal(starts, lost)
	}
	t.Log("kill 2: succeeded/running/pending -> succeeded/lost/skipped, workflow failed, previous completion still available")
}
