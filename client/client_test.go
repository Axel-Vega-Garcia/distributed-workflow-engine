package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/client"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
)

func connect(t *testing.T, h http.Handler, timeout time.Duration) *client.Client {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	c, err := client.New(s.URL+"/", timeout)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestCoordinatorLifecycle(t *testing.T) {
	c := connect(t, coordinator.NewHandler(), time.Second*5)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := c.Health(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		kind string
		ms   uint32
		want client.Status
	}{
		{"noop", 0, client.Succeeded},
		{"fail", 0, client.Failed},
		{"work", 5000, client.Canceled},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			id, err := c.Submit(ctx, client.Definition{ID: "demo", Tasks: []client.TaskDefinition{{ID: "task", Type: tc.kind, DurationMS: tc.ms}}})
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == client.Canceled {
				if err := c.Cancel(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			r, err := c.Wait(ctx, id, time.Millisecond)
			if err != nil || r.Status != tc.want || r.WorkflowID != "demo" || len(r.Tasks) != 1 || r.Tasks[0].TaskID != "task" {
				t.Fatalf("run %+v, error %v", r, err)
			}
		})
	}
	list, err := c.List(ctx)
	if err != nil || len(list) != 3 {
		t.Fatalf("list %v, error %v", list, err)
	}
}

func TestWorkerAndPollRequests(t *testing.T) {
	var calls atomic.Int32
	c := connect(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.EscapedPath() {
		case "GET /workers":
			fmt.Fprint(w, `{"workers":[{"id":"w","capacity":2,"assignments":[{"task_id":"x"}]}]}`)
		case "GET /workflows/a%2Fb":
			if calls.Add(1) == 1 {
				fmt.Fprint(w, `{"id":"a/b","status":"running"}`)
				return
			}
			fmt.Fprint(w, `{"id":"a/b","status":"succeeded","tasks":[{"task_id":"x","attempt":2,"worker_id":"w"}]}`)
		default:
			http.NotFound(w, r)
		}
	}), time.Second)
	workers, err := c.Workers(t.Context())
	if err != nil || len(workers) != 1 || workers[0].Capacity != 2 || len(workers[0].Assignments) != 1 || workers[0].Assignments[0].TaskID != "x" {
		t.Fatalf("workers %v, %v", workers, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	run, err := c.Wait(ctx, "a/b", time.Millisecond)
	if err != nil || calls.Load() != 2 || len(run.Tasks) != 1 || run.Tasks[0].Number != 2 || run.Tasks[0].WorkerID != "w" {
		t.Fatalf("poll %+v, %v", run, err)
	}
}

func TestSubmissionErrorsDoNotReplay(t *testing.T) {
	for _, tc := range []struct {
		code      int
		body, msg string
	}{
		{422, `{"error":"invalid graph"}`, "invalid graph"},
		{307, "redirect", "redirect"},
		{503, "storage unavailable", "storage unavailable"},
		{202, "{}", ""},
		{202, "{", ""},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			var calls atomic.Int32
			c := connect(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				var d client.Definition
				if r.Method != "POST" || r.URL.Path != "/workflows" || r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&d) != nil || d.ID != "sample" {
					t.Error("wrong submission request")
				}
				w.Header().Set("Location", "/again")
				w.WriteHeader(tc.code)
				fmt.Fprint(w, tc.body)
			}), 2*time.Second)
			id, err := c.Submit(t.Context(), client.Definition{ID: "sample"})
			if err == nil || id != "" || calls.Load() != 1 {
				t.Fatalf("id=%s error=%v calls=%d", id, err, calls.Load())
			}
			var api *client.APIError
			if tc.msg != "" && (!errors.As(err, &api) || api.StatusCode != tc.code || api.Message != tc.msg) {
				t.Fatalf("error %v", err)
			}
		})
	}
}

func TestMissingCollections(t *testing.T) {
	c := connect(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "{}")
	}), time.Second)
	if _, err := c.List(t.Context()); err == nil {
		t.Error("missing executions treated as an empty history")
	}
	if _, err := c.Workers(t.Context()); err == nil {
		t.Error("missing workers treated as zero capacity")
	}
}

func TestDeadlineAndCancellation(t *testing.T) {
	c := connect(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }), 100*time.Millisecond)
	if err := c.Health(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Wait(ctx, "run", time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation %v", err)
	}
}
