package remote

import (
	"context"
	"errors"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// SetCounter wires the durable coordinator before it serves any worker RPCs.
func (r *Registry) SetCounter(apply func(workflow.CounterRequest) (workflow.CounterResult, error)) {
	r.increment = apply
}

func (r *Registry) counterClaim(key *pb.AssignmentKey) (*session, *claim) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.workers {
		if w.id == key.GetSessionId() {
			c := w.tasks[key.GetAssignmentId()]
			if c != nil && c.ready != nil && c.issued && proto.Equal(c.key, key) {
				return w, c
			}
		}
	}
	return nil, nil
}

func (r *Registry) Increment(ctx context.Context, req *pb.IncrementRequest) (*pb.CounterResult, error) {
	denied := status.Error(codes.FailedPrecondition, "inactive counter assignment")
	key := req.GetKey()
	w, c := r.counterClaim(key)
	if c == nil || r.increment == nil {
		return nil, denied
	}
	select {
	case <-c.ready:
	case <-w.done:
		return nil, denied
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-time.After(3 * time.Second):
		return nil, denied
	}
	r.mu.Lock()
	now := time.Now()
	live := w.tasks[key.AssignmentId] == c && !c.canceling && now.Before(c.until) &&
		now.Before(c.timeoutAt) && now.Before(w.lastHeartbeat.Add(r.health))
	r.mu.Unlock()
	if !live {
		return nil, denied
	}

	// No registry lock or open stream send during the database transaction.
	receipt, err := r.increment(workflow.CounterRequest{
		ExecutionID: key.ExecutionId, TaskID: key.TaskId, AssignmentID: key.AssignmentId,
		SessionID: key.SessionId, WorkerID: w.reg.WorkerId, Fence: key.Fence,
		IdempotencyKey: req.IdempotencyKey, Counter: req.Counter,
	})
	switch {
	case errors.Is(err, workflow.ErrNotOwner):
		return nil, denied
	case errors.Is(err, workflow.ErrCounterConflict):
		return nil, status.Error(codes.InvalidArgument, "counter key or parameter conflict")
	case err != nil:
		return nil, status.Error(codes.Unavailable, "counter outcome unconfirmed")
	}
	r.mu.Lock()
	c.applied = true
	r.mu.Unlock()
	return &pb.CounterResult{Value: receipt.Value, Replayed: receipt.Replayed}, nil
}
