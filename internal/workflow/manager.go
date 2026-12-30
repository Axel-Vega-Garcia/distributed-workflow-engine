package workflow

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"sync"
)

var (
	ErrCapacity = errors.New("workflow capacity exhausted")
	ErrClosed   = errors.New("manager shutting down")
	ErrNotFound = errors.New("execution not found")
	ErrInactive = errors.New("execution finished or cancellation already requested")
	ErrID       = errors.New("unable to generate execution ID")
)

// A managedRun protects just one execution, so waiting for a snapshot or
// applying a large set of dependency updates cannot block other workflows.
type managedRun struct {
	mu     sync.RWMutex
	run    *Execution
	cancel context.CancelFunc
}

func (r *managedRun) requestCancel() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cancel == nil || r.run.Status != WorkflowRunning || r.run.ErrorMessage != "" {
		return ErrInactive
	}
	r.cancel()
	r.cancel = nil
	return nil
}

// Manager.mu protects admission and registry membership. Release it before
// locking a run. Each run has a single scheduling owner and a bounded pool.
type Manager struct {
	mu             sync.RWMutex
	engine         Engine
	dispatcher     Dispatcher
	records        map[string]*managedRun
	order          []*managedRun
	active         map[string]*managedRun
	limit, workers int
	closing        bool
	drained        chan struct{}
}

func NewManager(engine Engine, limit int) *Manager {
	return NewManagerWithWorkers(engine, limit, 1)
}

// NewDistributedManager uses the handler registry as the allowed type list.
// It never runs handlers locally or falls back after a remote failure.
func NewDistributedManager(engine Engine, limit, workers int, dispatcher Dispatcher) *Manager {
	if dispatcher == nil {
		panic("missing dispatcher")
	}
	m := NewManagerWithWorkers(engine, limit, workers)
	m.dispatcher = dispatcher
	return m
}

// NewManagerWithWorkers bounds workflows and per-workflow handlers separately.
func NewManagerWithWorkers(engine Engine, limit, workers int) *Manager {
	if limit < 1 || workers < 1 {
		panic("workflow and worker limits must be positive")
	}
	return &Manager{
		engine:  maps.Clone(engine),
		limit:   limit,
		workers: workers,
		records: make(map[string]*managedRun),
		active:  make(map[string]*managedRun),
		drained: make(chan struct{}),
	}
}

// Start validates before admission. The manager owns the definition and
// cancellation context after returning, independent of the submitting request.
func (m *Manager) Start(d Definition) (string, error) {
	g, err := m.engine.validate(d)
	if err != nil {
		return "", err
	}
	d.Tasks = slices.Clone(d.Tasks)
	for i := range d.Tasks {
		// Graph construction already copied the caller's dependency slices.
		d.Tasks[i].DependsOn = g.nodes[i].dependencies
	}
	var key [16]byte
	if _, err := rand.Read(key[:]); err != nil {
		return "", ErrID
	}
	id := hex.EncodeToString(key[:])
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closing {
		return "", ErrClosed
	}
	if len(m.active) >= m.limit {
		return "", ErrCapacity
	}
	if _, exists := m.records[id]; exists {
		return "", ErrID
	}
	s := newScheduler(g, d, id)
	s.dispatcher = m.dispatcher
	ctx, cancel := context.WithCancel(context.Background())
	r := &managedRun{run: s.run, cancel: cancel}
	m.records[id] = r
	m.order = append(m.order, r)
	m.active[id] = r
	go func() {
		r.mu.Lock()
		// Handler failures and cancellation are recorded in the execution.
		m.engine.execute(ctx, d, s, m.workers, &r.mu)
		cancel()
		r.cancel = nil
		m.mu.Lock()
		delete(m.active, id)
		if m.closing && len(m.active) == 0 {
			close(m.drained)
		}
		m.mu.Unlock()
		r.mu.Unlock()
	}()
	return id, nil
}

func (m *Manager) lookup(id string) *managedRun {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.records[id]
}

func (m *Manager) Get(id string) (Execution, bool) {
	r := m.lookup(id)
	if r == nil {
		return Execution{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	snapshot := *r.run
	snapshot.Tasks = slices.Clone(snapshot.Tasks)
	return snapshot, true
}

// List returns per-run summaries in admission order without task details.
func (m *Manager) List() []Execution {
	m.mu.RLock()
	order := m.order // append-only, existing entries are never replaced
	m.mu.RUnlock()
	summaries := make([]Execution, len(order))
	for i, r := range order {
		r.mu.RLock()
		summaries[i] = *r.run
		r.mu.RUnlock()
		summaries[i].Tasks = nil
	}
	return summaries
}

func (m *Manager) Cancel(id string) error {
	r := m.lookup(id)
	if r == nil {
		return ErrNotFound
	}
	return r.requestCancel()
}

// Shutdown closes admission permanently. A caller deadline bounds waiting
// even if a handler ignores cancellation. Subsequent calls may wait again.
func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	var active []*managedRun
	if !m.closing {
		m.closing = true
		for _, r := range m.active {
			active = append(active, r)
		}
		if len(active) == 0 {
			close(m.drained)
		}
	}
	m.mu.Unlock()
	for _, r := range active {
		r.requestCancel()
	}
	select {
	case <-m.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
