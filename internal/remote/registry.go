// Package remote coordinates bounded, session-scoped task assignments.
package remote

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"log/slog"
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
	mu            sync.Mutex
	workers       []*session
	next          int
	changed       chan struct{}
	wait          time.Duration
	health, lease time.Duration
	increment     func(workflow.CounterRequest) (workflow.CounterResult, error)
}

type session struct {
	lastHeartbeat, lastSeen time.Time
	watchdog                *time.Timer
	id                      string
	reg                     *pb.Register
	out                     chan *pb.CoordinatorEvent
	done                    chan struct{}
	tasks                   map[string]*claim
}

type claim struct {
	// Only increment claims have a start barrier. The unary effect RPC
	// may arrive before the stream reader sees the worker's start.
	ready                      chan struct{}
	applied                    bool
	key                        *pb.AssignmentKey
	issued, started, canceling bool
	until, timeoutAt           time.Time
	renew                      chan struct{}
	updates                    chan update // at most one start and one terminal result
}

type update struct {
	started bool
	err     error
}

func NewRegistry(wait time.Duration) *Registry {
	r, err := NewTimedRegistry(wait, 5*time.Second, 3*time.Second)
	if err != nil {
		panic(err)
	}
	return r
}

func NewTimedRegistry(wait, health, lease time.Duration) (*Registry, error) {
	if wait <= 0 || health < 100*time.Millisecond || health > time.Hour || lease < 100*time.Millisecond || lease > time.Hour || lease%time.Millisecond != 0 {
		return nil, errors.New("positive worker wait and health/lease durations from 100ms to 1h required (whole ms lease)")
	}
	return &Registry{wait: wait, health: health, lease: lease, changed: make(chan struct{})}, nil
}

func (r *Registry) watch(w *session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.workers, w) {
		return
	}
	if left := time.Until(w.lastHeartbeat.Add(r.health)); left > 0 {
		w.watchdog.Reset(left)
		return
	}
	r.removeLocked(w, "heartbeat expired")
}

func (r *Registry) notify() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *Registry) register(reg *pb.Register) (*session, error) {
	if strings.TrimSpace(reg.GetWorkerId()) == "" || strings.ContainsRune(reg.WorkerId, 0) || len(reg.WorkerId) > 128 || reg.Capacity < 1 || reg.Capacity > MaxCapacity || len(reg.TaskTypes) == 0 || len(reg.TaskTypes) > 64 {
		return nil, status.Error(codes.InvalidArgument, "expected worker ID, task types and capacity 1..256")
	}
	if reg.HeartbeatMs != 0 && (reg.HeartbeatMs < 25 || 2*time.Duration(reg.HeartbeatMs)*time.Millisecond > r.health) {
		return nil, status.Error(codes.InvalidArgument, "heartbeat interval must be 25ms to half health timeout")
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
	w.lastHeartbeat = time.Now()
	w.lastSeen = w.lastHeartbeat
	w.watchdog = time.AfterFunc(r.health, func() { r.watch(w) })
	r.workers = append(r.workers, w)
	r.notify()
	telemetry.Registrations.Inc()
	slog.Info("worker registered", "worker", reg.WorkerId, "session", w.id, "capacity", reg.Capacity)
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
	w.watchdog.Stop()
	close(w.done)
	for _, c := range w.tasks {
		c.updates <- update{err: fmt.Errorf("worker %q assignment %s: %s: %w", w.reg.WorkerId, c.key.AssignmentId, reason, workflow.ErrLost)}
	}
	clear(w.tasks)
	r.notify()
	telemetry.Disconnects.Inc()
	if reason == "heartbeat expired" {
		telemetry.Heartbeats.Inc()
	}
	if reason == "assignment lease expired" {
		telemetry.Expired.Inc()
	}
	slog.Warn("worker removed", "worker", w.reg.WorkerId, "session", w.id, "reason", reason)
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
				if event.GetCompleted() != nil {
					telemetry.Stale.Inc()
					slog.Warn("completion rejected", "worker", w.reg.WorkerId, "assignment", event.GetCompleted().GetKey().GetAssignmentId())
				}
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
	renew := event.GetRenew()
	if renew != nil {
		key = renew
	}
	completion := event.GetCompleted()
	if completion != nil {
		key = completion.Key
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case <-w.done:
		return false
	default:
	}
	now := time.Now()
	if !now.Before(w.lastHeartbeat.Add(r.health)) {
		r.removeLocked(w, "heartbeat expired")
		return false
	}
	if event.GetHeartbeatSession() == w.id {
		w.lastHeartbeat, w.lastSeen = now, now
		return true
	}
	c := w.tasks[key.GetAssignmentId()]
	if c == nil || !c.issued || !proto.Equal(c.key, key) || !now.Before(c.until) {
		return false
	}
	if renew != nil {
		if !c.started || c.canceling || !now.Before(c.timeoutAt) {
			return false
		}
		select {
		case c.renew <- struct{}{}:
		default:
		}
		w.lastSeen = now
		return true
	}
	if completion == nil {
		if c.started {
			return false
		}
		w.lastSeen = now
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
		if completion.Error != "" || (c.ready != nil && !c.applied) {
			return false
		}
	case pb.Completion_UNCERTAIN:
		if c.ready == nil {
			return false
		}
		err = workflow.ErrLost
	case pb.Completion_FAILED:
		if completion.Error == "" || strings.ContainsRune(completion.Error, 0) {
			return false
		}
		err = errors.New(completion.Error)
		if completion.Permanent {
			err = fmt.Errorf("%w: %s", workflow.ErrPermanent, completion.Error)
		}
	case pb.Completion_CANCELED:
		if !c.canceling {
			return false
		}
		err = context.Canceled
	default:
		return false
	}
	w.lastSeen = now
	if !now.Before(c.timeoutAt) {
		err = workflow.ErrTimeout
	}
	delete(w.tasks, key.AssignmentId)
	c.updates <- update{err: err}
	r.notify()
	return true
}

func (r *Registry) reserve(ctx context.Context, execution string, t workflow.TaskDefinition, fence uint32) (*session, *claim, error) {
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
			if !time.Now().Before(w.lastHeartbeat.Add(r.health)) || len(w.tasks) >= int(w.reg.Capacity) || !slices.Contains(w.reg.TaskTypes, t.Type) {
				continue
			}
			key := &pb.AssignmentKey{Fence: fence, SessionId: w.id, AssignmentId: rand.Text(), ExecutionId: execution, TaskId: t.ID}
			c := &claim{renew: make(chan struct{}, 1), key: key, updates: make(chan update, 2)}
			if t.Type == workflow.Increment {
				c.ready = make(chan struct{})
			}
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

func (r *Registry) Dispatch(ctx context.Context, execution string, t workflow.TaskDefinition, fence uint32, report func(workflow.Assignment) error) error {
	w, c, err := r.reserve(ctx, execution, t, fence)
	if err != nil {
		return err
	}
	until := time.Now().Add(r.lease)
	a := workflow.Assignment{Fence: fence, LeaseUntil: until, WorkerID: w.reg.WorkerId, SessionID: w.id, ID: c.key.AssignmentId}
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
	limit := 30 * time.Second
	if t.TimeoutMS != 0 {
		limit = time.Duration(t.TimeoutMS) * time.Millisecond
	}
	c.timeoutAt = time.Now().Add(limit)
	if w.tasks[c.key.AssignmentId] == c {
		c.until = until
		if !time.Now().Before(until) || !time.Now().Before(w.lastHeartbeat.Add(r.health)) {
			r.removeLocked(w, "expired during reservation")
			r.mu.Unlock()
			return workflow.ErrLost
		}
		assignment := &pb.Assignment{LeaseMs: uint32(r.lease / time.Millisecond), Key: c.key, TaskType: t.Type, Name: t.Name, DurationMs: t.DurationMS}
		if c.ready != nil {
			assignment.IdempotencyKey = workflow.CounterKey(execution, t.ID)
		}
		select {
		case w.out <- &pb.CoordinatorEvent{Event: &pb.CoordinatorEvent_Assign{Assign: assignment}}:
			c.issued = true
		default:
			r.removeLocked(w, "assignment queue full")
		}
	}
	r.mu.Unlock()
	// Each occupied slot has one lease timer, independent of worker health.
	lease := time.NewTimer(time.Until(until))
	defer lease.Stop()
	deadline := time.NewTimer(time.Until(c.timeoutAt))
	defer deadline.Stop()
	done := ctx.Done()
	timedOut := false
	for {
		select {
		case u := <-c.updates:
			if !u.started {
				if timedOut {
					return workflow.ErrTimeout
				}
				return u.err
			}
			a.Started = true
			if err := report(a); err != nil {
				return r.revoke(w, c, err)
			}
			if c.ready != nil {
				close(c.ready)
			}
		case <-c.renew:
			r.mu.Lock()
			allowed := w.tasks[c.key.AssignmentId] == c && !c.canceling && time.Now().Before(c.until) && time.Now().Before(w.lastHeartbeat.Add(r.health))
			r.mu.Unlock()
			if !allowed {
				continue
			}
			// Start can still be queued when the first renewal arrives.
			if !a.Started {
				continue
			}
			refresh := a
			refresh.Renewal = true
			next := time.Now().Add(r.lease)
			refresh.LeaseUntil = next
			if err := report(refresh); err != nil {
				return r.revoke(w, c, err)
			}
			r.mu.Lock()
			c.until = next
			r.mu.Unlock()
			lease.Reset(time.Until(next))
		case <-lease.C:
			r.mu.Lock()
			if w.tasks[c.key.AssignmentId] == c {
				r.removeLocked(w, "assignment lease expired")
			}
			r.mu.Unlock()
		case <-done:
			done = nil
			r.cancelClaim(w, c, deadline)
		case <-deadline.C:
			r.mu.Lock()
			pending := w.tasks[c.key.AssignmentId] == c
			canceling := c.canceling
			if pending && canceling {
				r.removeLocked(w, "cancellation deadline exceeded")
			}
			r.mu.Unlock()
			if pending && !canceling {
				timedOut = true
				done = nil
				r.cancelClaim(w, c, deadline)
			}
		}
	}
}

func (r *Registry) cancelClaim(w *session, c *claim, deadline *time.Timer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w.tasks[c.key.AssignmentId] != c {
		return
	}
	c.canceling = true
	select {
	case w.out <- &pb.CoordinatorEvent{Event: &pb.CoordinatorEvent_Cancel{Cancel: c.key}}:
	default:
		r.removeLocked(w, "cancellation queue full")
	}
	deadline.Reset(2 * time.Second)
}

func (r *Registry) revoke(w *session, c *claim, err error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if w.tasks[c.key.AssignmentId] == c {
		r.removeLocked(w, "lease update rejected")
	}
	return fmt.Errorf("%w: %v", workflow.ErrLost, err)
}

// RegisterMetrics reads session state only, never execution history.
func (r *Registry) RegisterMetrics() {
	for i, name := range []string{"workers_connected", "workers_healthy", "slots_available", "slots_occupied"} {
		telemetry.GaugeFunc(name, name, func() float64 { return float64(r.capacity()[i]) })
	}
}
func (r *Registry) capacity() [4]int {

	r.mu.Lock()
	defer r.mu.Unlock()
	counts := [4]int{len(r.workers)}
	now := time.Now()
	for _, w := range r.workers {
		counts[3] += len(w.tasks)
		if now.Before(w.lastHeartbeat.Add(r.health)) {
			counts[1]++
			counts[2] += int(w.reg.Capacity) - len(w.tasks)
		}
	}
	return counts
}

type WorkerInfo struct {
	LastHeartbeat time.Time        `json:"last_heartbeat"`
	LastSeen      time.Time        `json:"last_seen"`
	ID            string           `json:"id"`
	SessionID     string           `json:"session_id"`
	Types         []string         `json:"task_types"`
	Capacity      uint32           `json:"capacity"`
	Assignments   []AssignmentInfo `json:"assignments"`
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
		info := WorkerInfo{w.lastHeartbeat, w.lastSeen, w.reg.WorkerId, w.id, slices.Clone(w.reg.TaskTypes), w.reg.Capacity, []AssignmentInfo{}}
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
