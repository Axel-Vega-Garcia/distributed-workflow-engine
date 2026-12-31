package workflow

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Zero values preserve one attempt. Failures and ambiguous outcomes have
// separate opt-ins because a lost worker might have performed the effect.
type RetryPolicy struct {
	MaxAttempts uint32 `json:"max_attempts,omitempty"`
	InitialMS   uint32 `json:"initial_delay_ms,omitempty"`
	MaxMS       uint32 `json:"max_delay_ms,omitempty"`
	Jitter      uint32 `json:"jitter_percent,omitempty"`
	Failures    bool   `json:"retry_failures,omitempty"`
	Uncertain   bool   `json:"retry_uncertain,omitempty"`
}

var (
	ErrTimeout      = errors.New("task execution timeout")
	ErrPermanent    = errors.New("non-retryable handler failure")
	ErrLeaseExpired = errors.New("assignment lease expired")
)

func (t TaskDefinition) validatePolicy() error {
	p := t.Retry
	if t.TimeoutMS > 3600000 || p.MaxAttempts > 100 || p.Jitter > 100 || p.InitialMS > 3600000 || p.MaxMS > 3600000 || p.initial() > p.limit() ||
		(p.MaxAttempts < 2 && p != (RetryPolicy{}) && p != (RetryPolicy{MaxAttempts: 1})) ||
		(p.MaxAttempts >= 2 && !p.Failures && !p.Uncertain) {
		return fmt.Errorf("task %q: invalid timeout or retry policy", t.ID)
	}
	return nil
}
func (p RetryPolicy) initial() uint32 {
	if p.InitialMS == 0 {
		return 100
	}
	return p.InitialMS
}
func (p RetryPolicy) limit() uint32 {
	if p.MaxMS == 0 {
		return 30000
	}
	return p.MaxMS
}

func (p RetryPolicy) backoff(n uint32) time.Duration {
	ms := p.initial()
	for ; n > 1 && ms < p.limit(); n-- {
		ms = min(ms*2, p.limit())
	}
	// Downward jitter preserves the configured upper bound.
	return time.Duration(ms-rand.Uint32N(ms*p.Jitter/100+1)) * time.Millisecond
}

func (s *scheduler) delay(i int, due time.Time) {
	if s.delayed == nil {
		s.delayed = make(map[int]time.Time)
	}
	s.delayed[i] = due
}

// endAttempt records an outcome before the logical task can become runnable again.
func (s *scheduler) endAttempt(i int, status TaskStatus, err error, now time.Time) bool {
	t := &s.run.Tasks[i]
	t.Outcome, t.EndedAt = status, now
	if err == nil {
		return false
	}
	t.Failure = err.Error()
	p := s.tasks[i].Retry
	uncertain := status == TaskLost || errors.Is(err, ErrTimeout)
	eligible := !errors.Is(err, ErrPermanent) && s.cause == nil && s.run.ErrorMessage == "" && s.run.CancelRequestedAt.IsZero() &&
		((uncertain && p.Uncertain) || (!uncertain && status == TaskFailed && p.Failures))
	t.Retryable = eligible && t.Number < p.MaxAttempts
	t.Exhausted = eligible && t.Number >= p.MaxAttempts
	if !t.Retryable {
		return false
	}
	t.Status = TaskRetryWait
	t.NextAttemptAt = now.Add(p.backoff(t.Number))
	if uncertain && t.LeaseUntil.After(t.NextAttemptAt) {
		t.NextAttemptAt = t.LeaseUntil
	}
	s.delay(i, t.NextAttemptAt)
	return true
}

// One wake-up per workflow. Only tasks in backoff participate.
func (s *scheduler) wake(now time.Time) (time.Time, bool) {
	var next time.Time
	changed := false
	for i, due := range s.delayed {
		if !now.Before(due) {
			delete(s.delayed, i)
			t := &s.run.Tasks[i]
			t.NextAttemptAt = time.Time{}
			t.StartedAt = time.Time{}
			s.enqueue(i)
			changed = true
		} else if next.IsZero() || due.Before(next) {
			next = due
		}
	}
	return next, changed
}
