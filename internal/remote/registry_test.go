package remote

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestReservationRequiresCommit(t *testing.T) {
	r := NewRegistry(time.Second)
	w, err := r.register(&pb.Register{WorkerId: "one", Capacity: 1, TaskTypes: []string{"noop"}})
	if err != nil {
		t.Fatal(err)
	}
	err = r.Dispatch(t.Context(), "run", workflow.TaskDefinition{ID: "a", Type: "noop"}, 1, func(a workflow.Assignment) error {
		if a.SessionID != w.id || a.ID == "" || len(w.out) != 0 || len(r.Workers()[0].Assignments) != 0 {
			t.Fatal("published before commit")
		}
		return workflow.ErrStorage
	})
	if !errors.Is(err, workflow.ErrStorage) || len(w.out) != 0 || len(w.tasks) != 0 {
		t.Fatal("unsaved reservation was sent or retained")
	}
}

func TestRegistrationAndCorrelation(t *testing.T) {
	r := NewRegistry(time.Second)
	if _, err := r.register(nil); status.Code(err) != codes.InvalidArgument {
		t.Fatal(err)
	}
	reg := &pb.Register{WorkerId: "one", Capacity: 1, TaskTypes: []string{"noop"}}
	w, err := r.register(reg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.register(reg); status.Code(err) != codes.AlreadyExists {
		t.Fatal("duplicate ID accepted")
	}
	done := make(chan error, 1)
	go func() {
		done <- r.Dispatch(context.Background(), "run", workflow.TaskDefinition{ID: "t", Type: "noop"}, 1, func(workflow.Assignment) error { return nil })
	}()
	key := (<-w.out).GetAssign().Key
	if key.SessionId != w.id || key.ExecutionId != "run" || key.TaskId != "t" {
		t.Fatal("wrong assignment")
	}
	start := &pb.WorkerEvent{Event: &pb.WorkerEvent_Started{Started: key}}
	completion := &pb.Completion{Key: key, Outcome: pb.Completion_SUCCEEDED}
	finish := &pb.WorkerEvent{Event: &pb.WorkerEvent_Completed{Completed: completion}}
	if r.accept(w, finish) || !r.accept(w, start) || r.accept(w, start) {
		t.Fatal("invalid start sequence")
	}
	for _, change := range []func(*pb.AssignmentKey){
		func(k *pb.AssignmentKey) { k.AssignmentId = "different" },
		func(k *pb.AssignmentKey) { k.SessionId = "different" },
		func(k *pb.AssignmentKey) { k.ExecutionId = "different" },
		func(k *pb.AssignmentKey) { k.TaskId = "different" },
	} {
		completion.Key = proto.Clone(key).(*pb.AssignmentKey)
		change(completion.Key)
		if r.accept(w, finish) {
			t.Fatal("accepted mismatched result")
		}
	}
	completion.Key = key
	completion.Outcome = pb.Completion_CANCELED
	if r.accept(w, finish) {
		t.Fatal("accepted unsolicited cancellation")
	}
	completion.Outcome = pb.Completion_SUCCEEDED
	if len(r.Workers()[0].Assignments) != 1 || !r.accept(w, finish) || r.accept(w, finish) || len(r.Workers()[0].Assignments) != 0 {
		t.Fatal("incorrect capacity after duplicate")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCapacityTimeoutAndCancellation(t *testing.T) {
	r := NewRegistry(20 * time.Millisecond)
	task := workflow.TaskDefinition{ID: "t", Type: "noop"}
	err := r.Dispatch(context.Background(), "id", task, 1, func(workflow.Assignment) error { return errors.New("unexpected assignment") })
	if err == nil || !strings.Contains(err.Error(), "no available worker") {
		t.Fatalf("timeout: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Dispatch(ctx, "id", task, 1, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestUnconfirmedCancellationRetiresSession(t *testing.T) {
	r := NewRegistry(time.Second)
	w, err := r.register(&pb.Register{WorkerId: "silent", Capacity: 1, TaskTypes: []string{"work"}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- r.Dispatch(ctx, "run", workflow.TaskDefinition{ID: "a", Type: "work"}, 1, func(workflow.Assignment) error { return nil })
	}()
	timeout := time.After(5 * time.Second)
	select {
	case <-w.out:
		cancel()
	case <-timeout:
		t.Fatal("no assignment")
	}
	select {
	case msg := <-w.out:
		if msg.GetCancel() == nil {
			t.Fatal("missing cancellation request")
		}
	case <-timeout:
		t.Fatal("cancellation was not forwarded")
	}
	select {
	case err := <-result:
		if !errors.Is(err, workflow.ErrLost) || len(r.Workers()) != 0 {
			t.Fatalf("unconfirmed result: %v", err)
		}
	case <-timeout:
		t.Fatal("silent worker held slot indefinitely")
	}
}
