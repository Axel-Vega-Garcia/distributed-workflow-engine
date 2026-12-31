package telemetry

import (
	"net/http/httptest"
	"testing"
)

func TestWorkerReadiness(t *testing.T) {
	h := WorkerHandler()
	defer WorkerSessions.Store(0)
	for _, n := range []int64{0, 1, 0} {
		WorkerSessions.Store(n)
		want := 503
		if n > 0 {
			want = 200
		}
		for path, status := range map[string]int{"/readyz": want, "/metrics": 200} {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			if w.Code != status {
				t.Fatalf("%s with %d sessions: got %d, want %d", path, n, w.Code, status)
			}
		}
	}
}
