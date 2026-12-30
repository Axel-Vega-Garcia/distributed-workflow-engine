package remote

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/tasks"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type fixture struct {
	t    *testing.T
	ctx  context.Context
	r    *Registry
	m    *workflow.Manager
	conn *grpc.ClientConn
}

func setup(t *testing.T, engine workflow.Engine, limit int) *fixture {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry(3 * time.Second)
	server := grpc.NewServer()
	pb.RegisterWorkerServiceServer(server, registry)
	go server.Serve(lis)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	manager := workflow.NewDistributedManager(engine, 4, limit, registry)
	t.Cleanup(func() {
		if err := manager.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		cancel()
		conn.Close()
		server.Stop()
	})
	return &fixture{t, ctx, registry, manager, conn}
}

// Observe public snapshots, with a deadline only to bound a broken test.
func (f *fixture) until(predicate func() bool) {
	f.t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !predicate() {
		select {
		case <-ticker.C:
		case <-f.ctx.Done():
			f.t.Fatalf("timeout: workers=%+v runs=%+v", f.r.Workers(), f.m.List())
		}
	}
}

func (f *fixture) worker(id string, capacity uint32, engine workflow.Engine, types ...string) {
	go Work(f.ctx, f.conn, &pb.Register{WorkerId: id, Capacity: capacity, TaskTypes: types}, engine)
	f.until(func() bool {
		for _, w := range f.r.Workers() {
			if w.ID == id {
				return true
			}
		}
		return false
	})
}

func (f *fixture) start(tasks ...workflow.TaskDefinition) string {
	f.t.Helper()
	id, err := f.m.Start(workflow.Definition{ID: "demo", Tasks: tasks})
	if err != nil {
		f.t.Fatal(err)
	}
	return id
}

func (f *fixture) terminal(id string) workflow.Execution {
	f.t.Helper()
	var run workflow.Execution
	f.until(func() bool { run, _ = f.m.Get(id); return !run.FinishedAt.IsZero() })
	return run
}

func (f *fixture) waitSignal(ch <-chan struct{}) {
	f.t.Helper()
	select {
	case <-ch:
	case <-f.ctx.Done():
		f.t.Fatal("missing worker signal")
	}
}

func TestRemoteWaitingCancellation(t *testing.T) {
	f := setup(t, tasks.DemoEngine(), 1)
	id := f.start(workflow.TaskDefinition{ID: "pending", Type: "work"})
	f.until(func() bool { run, _ := f.m.Get(id); return run.Tasks[0].Status == workflow.TaskWaiting })
	if err := f.m.Cancel(id); err != nil {
		t.Fatal(err)
	}
	run := f.terminal(id)
	if run.Status != workflow.WorkflowCanceled || run.Tasks[0].Status != workflow.TaskSkipped || run.Tasks[0].AssignmentID != "" {
		t.Fatalf("unassigned work: %+v", run)
	}
}

func TestRemoteNoSlot(t *testing.T) {
	registry := NewRegistry(20 * time.Millisecond)
	manager := workflow.NewDistributedManager(tasks.DemoEngine(), 1, 1, registry)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	defer manager.Shutdown(ctx)
	f := fixture{t: t, ctx: ctx, r: registry, m: manager}
	run := f.terminal(f.start(workflow.TaskDefinition{ID: "a", Type: "work"}))
	task := run.Tasks[0]
	if run.Status != workflow.WorkflowFailed || task.Status != workflow.TaskFailed || !task.StartedAt.IsZero() || !strings.Contains(task.ErrorMessage, "no available worker") {
		t.Fatalf("timeout: %+v", run)
	}
}

func TestRemoteCapacityAndDependencies(t *testing.T) {
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	e := tasks.DemoEngine()
	e["hold"] = func(ctx context.Context, _ workflow.TaskDefinition) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f := setup(t, e, 2)
	f.worker("joiner", 1, e, "noop")
	id := f.start(workflow.TaskDefinition{ID: "a", Type: "hold"}, workflow.TaskDefinition{ID: "b", Type: "hold"}, workflow.TaskDefinition{ID: "join", Type: "noop", DependsOn: []string{"a", "b"}})
	f.until(func() bool {
		run, _ := f.m.Get(id)
		return run.Tasks[0].Status == workflow.TaskWaiting && run.Tasks[1].Status == workflow.TaskWaiting
	})
	f.worker("first", 1, e, "hold")
	f.waitSignal(entered)
	if len(f.r.Workers()[1].Assignments) != 1 {
		t.Fatal("worker exceeded capacity")
	}
	f.worker("second", 1, e, "hold")
	f.waitSignal(entered)
	f.until(func() bool {
		run, _ := f.m.Get(id)
		return run.Tasks[0].Status == workflow.TaskRunning && run.Tasks[1].Status == workflow.TaskRunning
	})
	run, _ := f.m.Get(id)
	if run.Tasks[0].WorkerID == run.Tasks[1].WorkerID || run.Tasks[2].Status != workflow.TaskPending {
		t.Fatalf("bad fork: %+v", run)
	}
	other := f.start(workflow.TaskDefinition{ID: "other", Type: "hold"})
	f.until(func() bool { run, _ := f.m.Get(other); return run.Tasks[0].Status == workflow.TaskWaiting })
	close(release)
	run = f.terminal(id)
	if run.Status != workflow.WorkflowSucceeded || run.Tasks[2].WorkerID != "joiner" || f.terminal(other).Status != workflow.WorkflowSucceeded {
		t.Fatalf("bad join: %+v", run)
	}
	for _, parent := range run.Tasks[:2] {
		if run.Tasks[2].AssignedAt.Before(parent.FinishedAt) {
			t.Fatal("early dependency release")
		}
	}
}

func TestRemoteFailureAndCancellation(t *testing.T) {
	e := tasks.DemoEngine()
	f := setup(t, e, 1)
	f.worker("worker", 2, e, "work", "noop", "fail")
	failure := f.terminal(f.start(workflow.TaskDefinition{ID: "bad", Type: "fail"}, workflow.TaskDefinition{ID: "end", Type: "noop", DependsOn: []string{"bad"}}))
	if failure.Status != workflow.WorkflowFailed || !strings.Contains(failure.ErrorMessage, "intentional") || failure.Tasks[1].Status != workflow.TaskSkipped {
		t.Fatalf("failure: %+v", failure)
	}
	id := f.start(workflow.TaskDefinition{ID: "wait", Type: "work"}, workflow.TaskDefinition{ID: "queued", Type: "noop"})
	f.until(func() bool { run, _ := f.m.Get(id); return run.Tasks[0].Status == workflow.TaskRunning })
	if err := f.m.Cancel(id); err != nil {
		t.Fatal(err)
	}
	run := f.terminal(id)
	if run.Status != workflow.WorkflowCanceled || run.Tasks[0].Status != workflow.TaskCanceled || run.Tasks[1].Status != workflow.TaskSkipped || len(f.r.Workers()[0].Assignments) != 0 {
		t.Fatalf("cancel: %+v", run)
	}
}

func TestRemoteDisconnect(t *testing.T) {
	for _, when := range []string{"idle", "assigned", "running"} {
		t.Run(when, func(t *testing.T) {
			e := tasks.DemoEngine()
			f := setup(t, e, 2)
			ctx, disconnect := context.WithCancel(f.ctx)
			defer disconnect()
			client := pb.NewWorkerServiceClient(f.conn)
			stream, err := client.Connect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			reg := &pb.Register{WorkerId: "single", Capacity: 2, TaskTypes: []string{"noop"}}
			if err := stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Register{Register: reg}}); err != nil {
				t.Fatal(err)
			}
			hello, err := stream.Recv()
			if err != nil {
				t.Fatal(err)
			}
			if err := Work(ctx, f.conn, reg, e); status.Code(err) != codes.AlreadyExists {
				t.Fatalf("ID conflict: %v", err)
			}
			id := ""
			if when != "idle" {
				id = f.start(workflow.TaskDefinition{ID: "a", Type: "noop"}, workflow.TaskDefinition{ID: "b", Type: "noop"})
				for range 2 {
					msg, err := stream.Recv()
					if err != nil {
						t.Fatal(err)
					}
					if when == "running" {
						if err := stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Started{Started: msg.GetAssign().Key}}); err != nil {
							t.Fatal(err)
						}
					}
				}
				want := workflow.TaskAssigned
				if when == "running" {
					want = workflow.TaskRunning
				}
				f.until(func() bool { run, _ := f.m.Get(id); return run.Tasks[0].Status == want && run.Tasks[1].Status == want })
			}
			disconnect()
			f.until(func() bool { return len(f.r.Workers()) == 0 })
			f.worker("single", 1, e, "noop")
			if hello.GetSessionId() == f.r.Workers()[0].SessionID {
				t.Fatal("reused session ID")
			}
			if id != "" {
				run := f.terminal(id)
				if run.Status != workflow.WorkflowFailed {
					t.Fatal("lost workflow did not fail")
				}
				for _, task := range run.Tasks {
					if task.Status != workflow.TaskLost || !strings.Contains(task.ErrorMessage, "uncertain") || (when == "assigned") != task.StartedAt.IsZero() {
						t.Fatalf("bad lost task: %+v", task)
					}
				}
			}
			if f.terminal(f.start(workflow.TaskDefinition{ID: "new", Type: "noop"})).Status != workflow.WorkflowSucceeded {
				t.Fatal("replacement unavailable")
			}
		})
	}
}
