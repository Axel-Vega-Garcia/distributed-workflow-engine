package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

func testRoutes(t testing.TB, engine workflow.Engine, limit int) http.Handler {
	t.Helper()
	m := workflow.NewManager(engine, limit)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := m.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return Routes(m)
}

func request(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // Simulate the request ending immediately after the response.
	req := httptest.NewRequest(method, path, strings.NewReader(body)).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func checkResponse(t testing.TB, rec *httptest.ResponseRecorder, want int, dest any) {
	t.Helper()
	if rec.Code != want || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("got %d %s, want JSON %d", rec.Code, rec.Body, want)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), dest); err != nil {
		t.Fatal(err)
	}
}

func submit(t testing.TB, h http.Handler, body string) string {
	t.Helper()
	rec := request(h, "POST", "/workflows", body)
	var reply struct{ ID string }
	checkResponse(t, rec, 202, &reply)
	if reply.ID == "" || rec.Header().Get("Location") != "/workflows/"+reply.ID {
		t.Fatalf("missing ID or location: %v", rec)
	}
	return reply.ID
}

func status(t testing.TB, h http.Handler, id string) workflow.Execution {
	t.Helper()
	var run workflow.Execution
	checkResponse(t, request(h, "GET", "/workflows/"+id, ""), 200, &run)
	if run.ID != id {
		t.Fatalf("wrong execution %q", run.ID)
	}
	return run
}

func terminal(t testing.TB, h http.Handler, id string) workflow.Execution {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		run := status(t, h, id)
		if !run.FinishedAt.IsZero() {
			return run
		}
		runtime.Gosched()
	}
	t.Fatal("execution did not finish")
	return workflow.Execution{}
}

func TestWorkflowErrors(t *testing.T) {
	h := testRoutes(t, DemoEngine(), 1)
	for _, tc := range []struct {
		name, method, path, body string
		code                     int
	}{
		{"malformed", "POST", "/workflows", "{", 400},
		{"excessive work duration", "POST", "/workflows", `{"id":"w","tasks":[{"id":"a","type":"work","duration_ms":5001}]}`, 422},
		{"trailing", "POST", "/workflows", "{} {}", 400},
		{"unknown field", "POST", "/workflows", `{"command":"ignored"}`, 400},
		{"oversize", "POST", "/workflows", strings.Repeat(" ", maxBody+1), 413},
		{"invalid graph", "POST", "/workflows", `{"id":"w","tasks":[{"id":"a","type":"noop","depends_on":["b"]}]}`, 422},
		{"unknown handler", "POST", "/workflows", `{"id":"w","tasks":[{"id":"a","type":"shell"}]}`, 422},
		{"missing", "GET", "/workflows/unknown", "", 404},
		{"missing cancellation", "POST", "/workflows/unknown/cancel", "", 404},
		{"cancel payload", "POST", "/workflows/id/cancel", "{}", 400},
		{"method", "DELETE", "/workflows/id", "", 405},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reply struct{ Error string }
			checkResponse(t, request(h, tc.method, tc.path, tc.body), tc.code, &reply)
			if reply.Error == "" {
				t.Fatal("empty error")
			}
		})
	}
	var list struct{ Executions []workflow.Execution }
	checkResponse(t, request(h, "GET", "/workflows", ""), 200, &list)
	if list.Executions == nil || len(list.Executions) != 0 {
		t.Fatalf("unexpected list: %+v", list)
	}
}

func TestDemoWorkflows(t *testing.T) {
	h := testRoutes(t, DemoEngine(), 1)
	for _, name := range []string{"branching", "failure", "linear", "cancellation"} {
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile("../../examples/" + name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			id := submit(t, h, string(data))
			cancelPath := "/workflows/" + id + "/cancel"
			if name == "linear" || name == "cancellation" {
				var reply struct{ ID string }
				checkResponse(t, request(h, "POST", cancelPath, ""), 202, &reply)
				if reply.ID != id {
					t.Fatal("wrong cancel ID")
				}
			}
			run := terminal(t, h, id)
			if run.StartedAt.IsZero() || run.CreatedAt.IsZero() || run.FinishedAt.Before(run.StartedAt) {
				t.Fatalf("timestamps: %+v", run)
			}
			switch name {
			case "branching":
				if run.Status != workflow.WorkflowSucceeded || run.Tasks[3].Status != workflow.TaskSucceeded {
					t.Fatalf("merge: %+v", run)
				}
			case "failure":
				if run.Status != workflow.WorkflowFailed || run.ErrorMessage == "" || run.Tasks[1].ErrorMessage == "" || run.Tasks[2].Status != workflow.TaskSkipped {
					t.Fatalf("failure: %+v", run)
				}
			default:
				if run.Status != workflow.WorkflowCanceled {
					t.Fatalf("cancel: %+v", run)
				}
			}
			var reply map[string]string
			checkResponse(t, request(h, "POST", cancelPath, ""), 409, &reply)
		})
	}
}

func TestConcurrentWorkflows(t *testing.T) {
	const limit = 8
	entered := make(chan struct{}, limit)
	release := make(chan struct{})
	engine := DemoEngine()
	engine["hold"] = func(ctx context.Context, _ workflow.TaskDefinition) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h := testRoutes(t, engine, limit)
	const body = `{"id":"w","tasks":[{"id":"a","type":"noop"},{"id":"b","type":"hold","depends_on":["a"]},{"id":"c","type":"noop","depends_on":["b"]}]}`
	first := submit(t, h, body)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var wg sync.WaitGroup
	for i := 0; i < 2*limit; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := request(h, "POST", "/workflows", body)
			if rec.Code != 202 && rec.Code != 429 {
				t.Errorf("submission returned %d", rec.Code)
			}
			for _, path := range []string{"/workflows", "/workflows/" + first} {
				if got := request(h, "GET", path, ""); got.Code != 200 {
					t.Errorf("read returned %d", got.Code)
				}
			}
		}()
	}
	wg.Wait()
	for i := 1; i < limit; i++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	var list struct{ Executions []workflow.Execution }
	checkResponse(t, request(h, "GET", "/workflows", ""), 200, &list)
	if len(list.Executions) != limit {
		t.Fatalf("got %d executions", len(list.Executions))
	}
	ids := map[string]bool{}
	for _, summary := range list.Executions {
		if ids[summary.ID] || summary.Tasks != nil {
			t.Fatalf("invalid summary: %+v", summary)
		}
		ids[summary.ID] = true
		run := status(t, h, summary.ID)
		if run.Status != workflow.WorkflowRunning || run.Tasks[0].Status != workflow.TaskSucceeded || run.Tasks[1].Status != workflow.TaskRunning || run.Tasks[2].Status != workflow.TaskPending {
			t.Fatalf("progress: %+v", run)
		}
	}
	var reply map[string]string
	checkResponse(t, request(h, "POST", "/workflows", body), 429, &reply)
	checkResponse(t, request(h, "POST", "/workflows/"+first+"/cancel", ""), 202, &reply)
	canceled := terminal(t, h, first)
	if canceled.Tasks[1].Status != workflow.TaskCanceled || canceled.Tasks[2].Status != workflow.TaskSkipped {
		t.Fatalf("canceled: %+v", canceled)
	}
	close(release)
	for id := range ids {
		if id != first && terminal(t, h, id).Status != workflow.WorkflowSucceeded {
			t.Fatalf("cancellation leaked to %s", id)
		}
	}
}

func TestParallelHTTPIsolation(t *testing.T) {
	entered := make(chan struct{}, 6)
	stopping := make(chan struct{}, 4)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	engine := DemoEngine()
	engine["hold"] = func(ctx context.Context, _ workflow.TaskDefinition) error {
		entered <- struct{}{}
		select {
		case <-ctx.Done():
			stopping <- struct{}{}
			<-release // cancellation requested, but the handler has not returned
			return ctx.Err()
		case <-release:
			return nil
		}
	}
	m := workflow.NewManagerWithWorkers(engine, 2, 2)
	h := Routes(m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer func() {
		unblock()
		if err := m.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	}()
	const body = `{"id":"pair","tasks":[{"id":"a","type":"hold"},{"id":"b","type":"hold"},{"id":"c","type":"hold"}]}`
	first := submit(t, h, body)
	second := submit(t, h, body)
	for range 4 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("both workflows should reach two handlers")
		}
	}
	for _, id := range []string{first, second} {
		run := status(t, h, id)
		if run.Tasks[0].Status != workflow.TaskRunning || run.Tasks[1].Status != workflow.TaskRunning || run.Tasks[2].Status != workflow.TaskReady {
			t.Fatalf("unexpected snapshot: %+v", run)
		}
	}
	var reply map[string]string
	checkResponse(t, request(h, "POST", "/workflows/"+first+"/cancel", ""), 202, &reply)
	for range 2 {
		select {
		case <-stopping:
		case <-ctx.Done():
			t.Fatal("cancellation did not reach both workers")
		}
	}
	if run := status(t, h, first); run.Status != workflow.WorkflowRunning || !run.FinishedAt.IsZero() {
		t.Fatal("premature terminal state")
	}
	checkResponse(t, request(h, "POST", "/workflows/"+first+"/cancel", ""), 409, &reply)
	checkResponse(t, request(h, "POST", "/workflows", body), 429, &reply)
	var readers sync.WaitGroup
	for _, id := range []string{first, second} {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for range 20 {
				var run workflow.Execution
				rec := request(h, "GET", "/workflows/"+id, "")
				if err := json.Unmarshal(rec.Body.Bytes(), &run); err != nil || run.ID != id {
					t.Errorf("bad snapshot: %v", err)
					return
				}
				for _, task := range run.Tasks {
					if run.Status != workflow.WorkflowRunning && task.FinishedAt.IsZero() {
						t.Errorf("terminal snapshot has unfinished task: %+v", task)
					}
				}
			}
		}()
	}
	unblock()
	readers.Wait()
	if run := terminal(t, h, first); run.Status != workflow.WorkflowCanceled || run.Tasks[2].Status != workflow.TaskSkipped {
		t.Fatalf("cancellation: %+v", run)
	}
	if run := terminal(t, h, second); run.Status != workflow.WorkflowSucceeded {
		t.Fatalf("unrelated execution: %+v", run)
	}
}

func BenchmarkExecutionStatus(b *testing.B) {
	for _, size := range []int{10, 100, 1000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			h := testRoutes(b, DemoEngine(), 1)
			d := workflow.Definition{ID: "status", Tasks: make([]workflow.TaskDefinition, size)}
			for i := range d.Tasks {
				d.Tasks[i] = workflow.TaskDefinition{ID: fmt.Sprint(i), Type: "noop"}
			}
			data, err := json.Marshal(d)
			if err != nil {
				b.Fatal(err)
			}
			id := submit(b, h, string(data))
			if terminal(b, h, id).Status != workflow.WorkflowSucceeded {
				b.Fatal("failed setup")
			}
			req := httptest.NewRequest("GET", "/workflows/"+id, nil)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != 200 {
					b.Fatal(rec.Code)
				}
			}
		})
	}
}
