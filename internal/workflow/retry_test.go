package workflow

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestRetryPolicy(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 5, InitialMS: 5, MaxMS: 15, Failures: true}
	for i, want := range []int{5, 10, 15, 15} {
		if got := p.backoff(uint32(i + 1)); got != time.Duration(want)*time.Millisecond {
			t.Fatal(got)
		}
	}
	p.Jitter = 20
	for range 30 {
		if got := p.backoff(4); got < 12*time.Millisecond || got > 15*time.Millisecond {
			t.Fatal(got)
		}
	}
	for _, bad := range []RetryPolicy{{MaxAttempts: 101, Failures: true}, {MaxAttempts: 2}, {InitialMS: 100, MaxMS: 10, Failures: true, MaxAttempts: 2}, {MaxAttempts: 2, Jitter: 101, Failures: true}} {
		if (TaskDefinition{Retry: bad}).validatePolicy() == nil {
			t.Fatal(bad)
		}
	}
	if (TaskDefinition{TimeoutMS: 3600001}).validatePolicy() == nil {
		t.Fatal("unbounded timeout")
	}
}

func TestRetryOutcome(t *testing.T) {
	for _, tc := range []struct {
		name     string
		policy   RetryPolicy
		timeout  uint32
		attempts int
		success  bool
	}{
		{"default", RetryPolicy{}, 0, 1, false},
		{"non-retryable", RetryPolicy{MaxAttempts: 3, Uncertain: true}, 0, 1, false},
		{"exhausted", RetryPolicy{MaxAttempts: 3, Failures: true, InitialMS: 1}, 0, 3, false},
		{"retry", RetryPolicy{MaxAttempts: 2, Failures: true, InitialMS: 1}, 0, 2, true},
		{"timeout-unsafe", RetryPolicy{MaxAttempts: 2, Failures: true}, 5, 1, false},
		{"timeout-safe", RetryPolicy{MaxAttempts: 2, Uncertain: true, InitialMS: 1}, 5, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			e := Engine{"test": func(ctx context.Context, d TaskDefinition) error {
				calls = append(calls, d.ID)
				if d.ID == "b" || (len(calls) == 2 && tc.success) {
					return nil
				}
				if tc.timeout > 0 {
					<-ctx.Done()
					return ctx.Err()
				}
				return errors.New("transient")
			}}
			d := Definition{ID: "run", Tasks: []TaskDefinition{{ID: "a", Type: "test", Retry: tc.policy, TimeoutMS: tc.timeout}, {ID: "b", Type: "test", DependsOn: []string{"a"}}}}
			r, err := e.Run(t.Context(), "id", d)
			if (err == nil) != tc.success || r.Tasks[0].Number != uint32(tc.attempts) || (r.Status == WorkflowSucceeded) != tc.success {
				t.Fatal(calls, r, err)
			}
			if tc.success && !slices.Equal(calls, []string{"a", "a", "b"}) || !tc.success && slices.Contains(calls, "b") {
				t.Fatal(calls)
			}
		})
	}
}

func TestBackoffReleasesSlotAndCancellationStopsRetry(t *testing.T) {
	entered := make(chan struct{}, 2)
	e := Engine{"test": func(ctx context.Context, d TaskDefinition) error {
		if d.ID == "a" {
			return errors.New("transient")
		}
		entered <- struct{}{}
		return nil
	}}
	m := NewManager(e, 1)
	id, err := m.Start(Definition{ID: "run", Tasks: []TaskDefinition{{ID: "a", Type: "test", Retry: RetryPolicy{MaxAttempts: 2, Failures: true, InitialMS: 30000}}, {ID: "b", Type: "test"}}})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("backoff held the only slot")
	}
	if err := m.Cancel(id); err != nil {
		t.Fatal(err)
	}
	if err := m.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	r, _ := m.Get(id)
	if r.Status != WorkflowCanceled || r.Tasks[0].Number != 1 || r.Tasks[0].Status != TaskSkipped || !r.Tasks[0].NextAttemptAt.IsZero() {
		t.Fatal(r)
	}
}
