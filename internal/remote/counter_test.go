package remote

import (
	"context"
	"testing"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestCounterStartBarrierAndStaleMessages(t *testing.T) {
	r := NewRegistry(time.Second)
	r.SetCounter(func(q workflow.CounterRequest) (workflow.CounterResult, error) {
		if q.Counter != "items" {
			return workflow.CounterResult{}, workflow.ErrCounterConflict
		}
		return workflow.CounterResult{Value: 42}, nil
	})
	w, err := r.register(&pb.Register{WorkerId: "w", Capacity: 1, TaskTypes: []string{workflow.Increment}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		finished <- r.Dispatch(ctx, "run", workflow.TaskDefinition{ID: "add", Type: workflow.Increment, Name: "items"}, 2, func(a workflow.Assignment) error {
			if a.Started {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		})
	}()
	var a *pb.Assignment
	select {
	case msg := <-w.out:
		a = msg.GetAssign()
	case <-ctx.Done():
		t.Fatal("assignment missing")
	}
	if a.IdempotencyKey != workflow.CounterKey("run", "add") {
		t.Fatal(a)
	}
	q := &pb.IncrementRequest{Key: a.Key, Counter: a.Name, IdempotencyKey: a.IdempotencyKey}
	if !r.accept(w, &pb.WorkerEvent{Event: &pb.WorkerEvent_Started{Started: a.Key}}) {
		t.Fatal("start rejected")
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("owner missing")
	}
	stopped, stop := context.WithCancel(ctx)
	stop()
	if _, err := r.Increment(stopped, q); status.Code(err) != codes.Canceled {
		t.Fatal("effect crossed pending start", err)
	}
	close(release)
	success := &pb.WorkerEvent{Event: &pb.WorkerEvent_Completed{Completed: &pb.Completion{Key: a.Key, Outcome: pb.Completion_SUCCEEDED}}}
	if r.accept(w, success) {
		t.Fatal("success without a committed operation")
	}
	bad := proto.Clone(q).(*pb.IncrementRequest)
	bad.Key.Fence--
	if _, err := r.Increment(ctx, bad); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	bad = proto.Clone(q).(*pb.IncrementRequest)
	bad.Counter = "conflict"
	if _, err := r.Increment(ctx, bad); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	receipt, err := r.Increment(ctx, q)
	if err != nil || receipt.Value != 42 || !r.accept(w, success) {
		t.Fatal(err, receipt)
	}
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	if r.accept(w, success) || r.accept(w, &pb.WorkerEvent{Event: &pb.WorkerEvent_Renew{Renew: a.Key}}) {
		t.Fatal("late message accepted")
	}
	if _, err := r.Increment(ctx, q); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
}
