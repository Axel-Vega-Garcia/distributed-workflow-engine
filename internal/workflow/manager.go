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

// Manager guards admission, execution transitions and snapshots with mu.
// Each accepted workflow owns one goroutine until its final transition.
type Manager struct {
	mu      sync.RWMutex
	engine  Engine
	records map[string]*Execution
	order   []*Execution
	active  map[string]context.CancelFunc // nil until a canceled run exits
	limit   int
	closing bool
	drained chan struct{}
}

func NewManager(engine Engine, limit int) *Manager {
	if limit < 1 {
		panic("workflow limit must be positive")
	}
	return &Manager{
		engine:  maps.Clone(engine),
		limit:   limit,
		records: make(map[string]*Execution),
		active:  make(map[string]context.CancelFunc),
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
	ctx, cancel := context.WithCancel(context.Background())
	m.records[id] = s.run
	m.order = append(m.order, s.run)
	m.active[id] = cancel
	go func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		// Handler failures and cancellation are recorded in the execution.
		m.engine.execute(ctx, d, s, &m.mu)
		cancel()
		delete(m.active, id)
		if m.closing && len(m.active) == 0 {
			close(m.drained)
		}
	}()
	return id, nil
}

func (m *Manager) Get(id string) (Execution, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.records[id]
	if !ok {
		return Execution{}, false
	}
	snapshot := *r
	snapshot.Tasks = slices.Clone(snapshot.Tasks)
	return snapshot, true
}

// List returns summaries in admission order without task details.
func (m *Manager) List() []Execution {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]Execution, len(m.order))
	for i, run := range m.order {
		result[i] = *run
		result[i].Tasks = nil
	}
	return result
}

func (m *Manager) Cancel(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.records[id]; !ok {
		return ErrNotFound
	}
	cancel := m.active[id]
	if cancel == nil {
		return ErrInactive
	}
	cancel()
	m.active[id] = nil
	return nil
}

// Shutdown closes admission permanently. A caller deadline bounds waiting
// even if a handler ignores cancellation. Subsequent calls may wait again.
func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	if !m.closing {
		m.closing = true
		for id, cancel := range m.active {
			if cancel != nil {
				cancel()
				m.active[id] = nil
			}
		}
		if len(m.active) == 0 {
			close(m.drained)
		}
	}
	m.mu.Unlock()
	select {
	case <-m.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
