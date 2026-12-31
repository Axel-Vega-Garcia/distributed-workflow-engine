// Package remote coordinates bounded, session-scoped task assignments.
package remote

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const MaxCapacity = 256

// Loopback restricts the unauthenticated transport to numeric loopback endpoints.
func Loopback(address string) bool {
	addr, err := netip.ParseAddrPort(address)
	return err == nil && addr.Addr().IsLoopback()
}

// Registry serializes reservations, result validation and removal. No stream
// I/O or waiting for capacity happens under the lock.
type Registry struct {
	pb.UnimplementedWorkerServiceServer
	mu      sync.Mutex
	workers []*session
	next    int
	changed chan struct{}
	wait    time.Duration
}

type session struct {
	id    string
	reg   *pb.Register
	out   chan *pb.CoordinatorEvent
	done  chan struct{}
	tasks map[string]*claim
}

type claim struct {
	key                        *pb.AssignmentKey
	issued, started, canceling bool
	updates                    chan update // at most one start and one terminal result
}

type update struct {
	started bool
	err     error
}

func NewRegistry(wait time.Duration) *Registry {
	return &Registry{wait: wait, changed: make(chan struct{})}
}

func (r *Registry) notify() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *Registry) register(reg *pb.Register) (*session, error) {
	if strings.TrimSpace(reg.GetWorkerId()) == "" || strings.ContainsRune(reg.WorkerId, 0) || len(reg.WorkerId) > 128 || reg.Capacity < 1 || reg.Capacity > MaxCapacity || len(reg.TaskTypes) == 0 || len(reg.TaskTypes) > 64 {
		return nil, status.Error(codes.InvalidArgument, "expected worker ID, task types and capacity 1..256")
	}
	for _, typ := range reg.TaskTypes {
		if strings.TrimSpace(typ) == "" || len(typ) > 128 {
			return nil, status.Error(codes.InvalidArgument, "invalid task type")
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.workers {
		if w.reg.WorkerId == reg.WorkerId {
			return nil, status.Error(codes.AlreadyExists, "worker ID already connected")
		}
	}
	w := &session{id: rand.Text(), reg: reg, out: make(chan *pb.CoordinatorEvent, 2*reg.Capacity), done: make(chan struct{}), tasks: make(map[string]*claim)}
	r.workers = append(r.workers, w)
	r.notify()
	log.Printf("registered worker=%q session=%s capacity=%d", reg.WorkerId, w.id, reg.Capacity)
	return w, nil
}

func (r *Registry) removeLocked(w *session, reason string) {
	i := slices.Index(r.workers, w)
	if i < 0 {
		return
	}
	r.workers = slices.Delete(r.workers, i, i+1)
	if i < r.next {
		r.next--
	}
	close(w.done)
	for _, c := range w.tasks {
		c.updates <- update{err: fmt.Errorf("worker %q assignment %s: %s: %w", w.reg.WorkerId, c.key.AssignmentId, reason, workflow.ErrLost)}
	}
	clear(w.tasks)
	r.notify()
	log.Printf("removed worker=%q reason=%s", w.reg.WorkerId, reason)
}

// Connect has a single writer and a single reader. Returning from the RPC
// unblocks Recv on timeout, shutdown or stream failure.
func (r *Registry) Connect(stream pb.WorkerService_ConnectServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	w, err := r.register(first.GetRegister())
	if err != nil {
		return err
	}
	defer func() { r.mu.Lock(); r.removeLocked(w, "stream disconnected"); r.mu.Unlock() }()
	if err := stream.Send(&pb.CoordinatorEvent{Event: &pb.CoordinatorEvent_SessionId{SessionId: w.id}}); err != nil {
		return err
	}
	readErr := make(chan error, 1)
	go func() {
		for {
			event, err := stream.Recv()
			if err != nil {
				readErr <- err
				return
			}
			if event.GetRegister() != nil {
				readErr <- status.Error(codes.InvalidArgument, "already registered")
				return
			}
			if !r.accept(w, event) {
				log.Printf("rejected unexpected worker event from %q", w.reg.WorkerId)
			}
		}
	}()
	// A peer that stops reading can block Send in HTTP/2 flow control.
	// Keep the RPC owner free to evict it and cancel both stream operations.
	writeErr := make(chan error, 1)
	go func() {
		for {
			select {
			case <-w.done:
				return
			case <-stream.Context().Done():
				return
			case event := <-w.out:
				if err := stream.Send(event); err != nil {
					writeErr <- err
					return
				}
			}
		}
	}()
	select {
	case <-w.done:
		return status.Error(codes.Aborted, "worker session evicted")
	case err := <-readErr:
		return err
	case err := <-writeErr:
		return err
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}

// accept requires the original session, the entire key and a legal transition.
// Rejecting a duplicate never frees a second slot.
func (r *Registry) accept(w *session, event *pb.WorkerEvent) bool {
	key := event.GetStarted()
	completion := event.GetCompleted()
	if completion != nil {
		key = completion.Key
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	c := w.tasks[key.GetAssignmentId()]
	if c == nil || !c.issued || !proto.Equal(c.key, key) {
		return false
	}
	if completion == nil {
		if c.started {
			return false
		}
		c.started = true
		c.updates <- update{started: true}
		return true
	}
	if !c.started {
		return false
	}
	var err error
	switch completion.Outcome {
	case pb.Completion_SUCCEEDED:
		if completion.Error != "" {
			return false
		}
	case pb.Completion_FAILED:
		if completion.Error == "" || strings.ContainsRune(completion.Error, 0) {
			return false
		}
		err = errors.New(completion.Error)
	case pb.Completion_CANCELED:
		if !c.canceling {
			return false
		}
		err = context.Canceled
	default:
		return false
	}
	delete(w.tasks, key.AssignmentId)
	c.updates <- update{err: err}
	r.notify()
	return true
}

func (r *Registry) reserve(ctx context.Context, execution string, t workflow.TaskDefinition) (*session, *claim, error) {
	timer := time.NewTimer(r.wait)
	defer timer.Stop()
	for {
		r.mu.Lock()
		if err := ctx.Err(); err != nil {
			r.mu.Unlock()
			return nil, nil, err
		}
		for n := range r.workers {
			i := (r.next + n) % len(r.workers)
			w := r.workers[i]
			if len(w.tasks) >= int(w.reg.Capacity) || !slices.Contains(w.reg.TaskTypes, t.Type) {
				continue
			}
			key := &pb.AssignmentKey{SessionId: w.id, AssignmentId: rand.Text(), ExecutionId: execution, TaskId: t.ID}
			c := &claim{key: key, updates: make(chan update, 2)}
			w.tasks[key.AssignmentId] = c
			r.next = (i + 1) % len(r.workers)
			r.mu.Unlock()
			return w, c, nil
		}
		changed := r.changed
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-timer.C:
			return nil, nil, fmt.Errorf("no available worker for type %q within %s", t.Type, r.wait)
		case <-changed:
		}
	}
}

func (r *Registry) Dispatch(ctx context.Context, execution string, t workflow.TaskDefinition, report func(workflow.Assignment) error) error {
	w, c, err := r.reserve(ctx, execution, t)
	if err != nil {
		return err
	}
	a := workflow.Assignment{WorkerID: w.reg.WorkerId, SessionID: w.id, ID: c.key.AssignmentId}
	// Never hold the registry lock across a database transaction.
	err = report(a)
	r.mu.Lock()
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		delete(w.tasks, c.key.AssignmentId)
		r.notify()
		r.mu.Unlock()
		return err
	}
	if w.tasks[c.key.AssignmentId] == c {
		assignment := &pb.Assignment{Key: c.key, TaskType: t.Type, Name: t.Name, DurationMs: t.DurationMS}
		select {
		case w.out <- &pb.CoordinatorEvent{Event: &pb.CoordinatorEvent_Assign{Assign: assignment}}:
			c.issued = true
		default:
			r.removeLocked(w, "assignment queue full")
		}
	}
	r.mu.Unlock()
	// Built-in work is bounded to five seconds. A silent peer must not keep
	// claims indefinitely. Expiring a claim retires its entire session.
	deadline := time.NewTimer(30 * time.Second)
	defer deadline.Stop()
	done := ctx.Done()
	for {
		select {
		case u := <-c.updates:
			if !u.started {
				return u.err
			}
			a.Started = true
			if err := report(a); err != nil {
				return err
			}
		case <-done:
			done = nil
			r.mu.Lock()
			if w.tasks[c.key.AssignmentId] == c {
				c.canceling = true
				select {
				case w.out <- &pb.CoordinatorEvent{Event: &pb.CoordinatorEvent_Cancel{Cancel: c.key}}:
				default:
					r.removeLocked(w, "cancellation queue full")
				}
				deadline.Reset(2 * time.Second)
			}
			r.mu.Unlock()
		case <-deadline.C:
			r.mu.Lock()
			if w.tasks[c.key.AssignmentId] == c {
				r.removeLocked(w, "result deadline exceeded")
			}
			r.mu.Unlock()
		}
	}
}

type WorkerInfo struct {
	ID          string           `json:"id"`
	SessionID   string           `json:"session_id"`
	Types       []string         `json:"task_types"`
	Capacity    uint32           `json:"capacity"`
	Assignments []AssignmentInfo `json:"assignments"`
}

type AssignmentInfo struct {
	ID          string `json:"assignment_id"`
	ExecutionID string `json:"execution_id"`
	TaskID      string `json:"task_id"`
	Started     bool   `json:"started"`
	Canceling   bool   `json:"cancel_requested"`
}

func (r *Registry) Workers() []WorkerInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]WorkerInfo, 0, len(r.workers))
	for _, w := range r.workers {
		info := WorkerInfo{w.reg.WorkerId, w.id, slices.Clone(w.reg.TaskTypes), w.reg.Capacity, []AssignmentInfo{}}
		for _, c := range w.tasks {
			if !c.issued {
				continue
			}
			info.Assignments = append(info.Assignments, AssignmentInfo{c.key.AssignmentId, c.key.ExecutionId, c.key.TaskId, c.started, c.canceling})
		}
		out = append(out, info)
	}
	return out
}
