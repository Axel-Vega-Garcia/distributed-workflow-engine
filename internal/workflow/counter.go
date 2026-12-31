package workflow

import (
	"encoding/base64"
	"errors"
)

const Increment = "increment"

var (
	ErrCounterConflict = errors.New("counter parameters do not match the logical operation")
	ErrNotOwner        = errors.New("not the active owner of this task")
)

// CounterKey is versioned and unambiguous even when IDs contain separators.
// The counter name is a parameter to validate, never part of the identity.
func CounterKey(execution, task string) string {
	encode := base64.RawURLEncoding.EncodeToString
	return "increment/v1/" + encode([]byte(execution)) + "/" + encode([]byte(task))
}

type CounterRequest struct {
	ExecutionID, TaskID, AssignmentID, WorkerID, SessionID string
	Fence                                                  uint32
	IdempotencyKey, Counter                                string
}

type CounterResult struct {
	Value    int64
	Replayed bool
}

type counterStore interface {
	Increment(CounterRequest) (CounterResult, error)
}

func (m *Manager) validate(d Definition) (*Graph, error) {
	_, supported := m.store.(counterStore)
	return m.engine.validate(d, m.dispatcher != nil && supported)
}

// Increment is called only after the registry authorizes the worker session.
// The database rechecks the durable claim in the effect transaction.
func (m *Manager) Increment(q CounterRequest) (CounterResult, error) {
	s, ok := m.store.(counterStore)
	if !ok || m.dispatcher == nil || m.StorageFailed() {
		return CounterResult{}, ErrStorage
	}
	result, err := s.Increment(q)
	if err != nil && !errors.Is(err, ErrCounterConflict) && !errors.Is(err, ErrNotOwner) {
		return CounterResult{}, m.fail(err)
	}
	return result, err
}
