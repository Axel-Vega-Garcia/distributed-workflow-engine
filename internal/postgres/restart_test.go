package postgres

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

// This opt-in test exercises actual process death, excluding graceful shutdown.
func TestCoordinatorCrash(t *testing.T) {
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
		cmd.Stderr = os.Stderr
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
	defer client.CloseIdleConnections()
	const base = "http://127.0.0.1:8080"
	get := func(path string, dst any) bool {
		res, err := client.Get(base + path)
		if err != nil {
			return false
		}
		defer res.Body.Close()
		return res.StatusCode == 200 && json.NewDecoder(res.Body).Decode(dst) == nil
	}
	start := func(types ...string) *exec.Cmd {
		for _, addr := range []string{"127.0.0.1:8080", "127.0.0.1:9090"} {
			l, err := net.Listen("tcp", addr)
			check(t, err)
			l.Close()
		}
		cmd := spawn("coordinator", "-storage", "postgres", "-mode", "distributed", "-worker-wait", "30s")
		waitFor(t, func() bool { return get("/workflows", new(any)) })
		for _, kind := range types {
			spawn("worker", "-id", kind, "-types", kind)
		}
		waitFor(t, func() bool {
			var view struct{ Workers []any }
			return get("/workers", &view) && len(view.Workers) == len(types)
		})
		return cmd
	}
	crash := func(cmd *exec.Cmd) {
		check(t, cmd.Process.Kill())
		if err := cmd.Wait(); err == nil {
			t.Fatal("expected forced termination")
		}
		client.CloseIdleConnections()
	}
	submit := func(ms uint32) string {
		d := chain()
		d.Tasks[1].Type, d.Tasks[1].DurationMS = "work", ms
		d.Tasks = append(d.Tasks, workflow.TaskDefinition{ID: "c", Type: "noop", DependsOn: []string{"b"}})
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
		if a.Status != workflow.TaskSucceeded || b.Status != a.Status || a.AssignmentID == "" || b.AssignmentID != a.AssignmentID || !b.FinishedAt.Equal(a.FinishedAt.Truncate(time.Microsecond)) {
			t.Fatalf("first task changed: %v => %v", a, b)
		}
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
