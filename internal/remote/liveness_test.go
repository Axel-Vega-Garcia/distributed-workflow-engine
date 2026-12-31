package remote

import (
	"context"
	"errors"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"testing"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/tasks"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/protobuf/proto"
)

func BenchmarkHeartbeat(b *testing.B) {
	r, err := NewTimedRegistry(time.Second, time.Hour, time.Second)
	if err != nil {
		b.Fatal(err)
	}
	w, err := r.register(&pb.Register{WorkerId: "bench", TaskTypes: []string{"noop"}, Capacity: 1})
	if err != nil {
		b.Fatal(err)
	}
	defer w.watchdog.Stop()
	event := &pb.WorkerEvent{Event: &pb.WorkerEvent_HeartbeatSession{HeartbeatSession: w.id}}
	b.ResetTimer()
	for range b.N {
		if !r.accept(w, event) {
			b.Fatal("heartbeat refused")
		}
	}
}

func TestRemotePermanentFailure(t *testing.T) {
	engine := workflow.Engine{"permanent": func(context.Context, workflow.TaskDefinition) error { return workflow.ErrPermanent }}
	f := setup(t, engine, 1)
	f.worker("worker", 1, engine, "permanent")
	id := f.start(workflow.TaskDefinition{ID: "task", Type: "permanent", Retry: workflow.RetryPolicy{MaxAttempts: 3, Failures: true}})
	r := f.terminal(id)
	if r.Status != workflow.WorkflowFailed || r.Tasks[0].Number != 1 {
		t.Fatal(r)
	}
}

func TestHeartbeatExpiryAndReplacement(t *testing.T) {
	r, err := NewTimedRegistry(time.Second, 200*time.Millisecond, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	reg := &pb.Register{WorkerId: "same", TaskTypes: []string{"noop"}, Capacity: 1, HeartbeatMs: 101}
	if _, err := r.register(reg); err == nil {
		t.Fatal("accepted incompatible heartbeat")
	}
	reg.HeartbeatMs = 50
	old, err := r.register(reg)
	if err != nil {
		t.Fatal(err)
	}
	beat := &pb.WorkerEvent{Event: &pb.WorkerEvent_HeartbeatSession{HeartbeatSession: old.id}}
	if !r.accept(old, beat) {
		t.Fatal("heartbeat refused")
	}
	select {
	case <-old.done:
	case <-time.After(2 * time.Second):
		t.Fatal("silent worker still registered")
	}
	replacement, err := r.register(reg)
	if err != nil || replacement.id == old.id || r.accept(old, beat) || r.accept(replacement, beat) {
		t.Fatal("invalid replacement", err)
	}
}

func TestLeaseExpiresWithLiveWorker(t *testing.T) {
	baseline := testutil.ToFloat64(telemetry.Expired)
	r, err := NewTimedRegistry(time.Second, time.Second, 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	w, err := r.register(&pb.Register{WorkerId: "lease", TaskTypes: []string{"noop"}, Capacity: 1})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		result <- r.Dispatch(t.Context(), "id", workflow.TaskDefinition{ID: "a", Type: "noop"}, 2, func(workflow.Assignment) error { return nil })
	}()
	key := (<-w.out).GetAssign().Key
	if got := r.capacity(); got != [4]int{1, 1, 0, 1} {
		t.Fatal(got)
	}
	if !r.accept(w, &pb.WorkerEvent{Event: &pb.WorkerEvent_Started{Started: key}}) {
		t.Fatal("start refused")
	}
	stale := proto.Clone(key).(*pb.AssignmentKey)
	stale.Fence--
	renew := func(k *pb.AssignmentKey) bool {
		return r.accept(w, &pb.WorkerEvent{Event: &pb.WorkerEvent_Renew{Renew: k}})
	}
	if renew(stale) || r.accept(w, &pb.WorkerEvent{Event: &pb.WorkerEvent_Completed{Completed: &pb.Completion{Key: stale, Outcome: pb.Completion_SUCCEEDED}}}) {
		t.Fatal("accepted obsolete fence")
	}
	if !r.accept(w, &pb.WorkerEvent{Event: &pb.WorkerEvent_HeartbeatSession{HeartbeatSession: w.id}}) {
		t.Fatal("heartbeat rejected")
	}
	select {
	case err := <-result:
		if r.capacity() != [4]int{} || testutil.ToFloat64(telemetry.Expired) != baseline+1 {
			t.Fatal("lease eviction metrics")
		}
		if !errors.Is(err, workflow.ErrLost) || renew(key) {
			t.Fatal("expired claim retained", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker heartbeat kept task alive")
	}
}

func TestRemoteTimeoutRetry(t *testing.T) {
	f := setup(t, tasks.DemoEngine(), 1)
	f.worker("worker", 1, tasks.DemoEngine(), "work")
	id := f.start(workflow.TaskDefinition{ID: "task", Type: "work", DurationMS: 1000, TimeoutMS: 50, Retry: workflow.RetryPolicy{MaxAttempts: 2, InitialMS: 5, Uncertain: true}})
	r := f.terminal(id)
	if r.Status != workflow.WorkflowFailed || r.Tasks[0].Number != 2 || r.Tasks[0].Failure != workflow.ErrTimeout.Error() {
		t.Fatal(r)
	}
}

func TestRemoteRetryAfterSilentStream(t *testing.T) {
	f := setup(t, tasks.DemoEngine(), 1)
	// Keep the old RPC open while withholding heartbeats.
	f.r.mu.Lock()
	f.r.health = 300 * time.Millisecond
	f.r.lease = 500 * time.Millisecond
	f.r.mu.Unlock()
	stream, err := pb.NewWorkerServiceClient(f.conn).Connect(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Register{Register: &pb.Register{WorkerId: "silent", Capacity: 1, TaskTypes: []string{"noop"}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	id := f.start(workflow.TaskDefinition{ID: "task", Type: "noop", Retry: workflow.RetryPolicy{MaxAttempts: 2, Uncertain: true}})
	if msg, err := stream.Recv(); err != nil || msg.GetAssign() == nil {
		t.Fatal(err)
	}
	f.until(func() bool { return len(f.r.Workers()) == 0 })
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	go Work(ctx, f.conn, &pb.Register{WorkerId: "silent", Capacity: 1, TaskTypes: []string{"noop"}, HeartbeatMs: 50}, tasks.DemoEngine())
	r := f.terminal(id)
	if r.Status != workflow.WorkflowSucceeded || r.Tasks[0].Number != 2 {
		t.Fatal(r)
	}
}
