package coordinator

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/remote"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

// NewHandler builds standalone routes with the default demo manager.
func NewHandler() http.Handler {
	return Routes(workflow.NewManagerWithWorkers(DemoEngine(), DefaultLimit, DefaultWorkers))
}

// Routes binds the API to a manager owned by the server.
func Routes(m *workflow.Manager) http.Handler {
	return RoutesWithWorkers(m, nil)
}

func RoutesWithWorkers(m *workflow.Manager, registry *remote.Registry) http.Handler {
	mux := http.NewServeMux()
	if registry != nil {
		mux.HandleFunc("GET /workers", func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, 200, map[string]any{"workers": registry.Workers()})
		})
	}
	mux.HandleFunc("GET /healthz", healthz)
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !m.Ready() {
			writeError(w, 503, "not ready")
			return
		}
		healthz(w, r)
	})
	mux.HandleFunc("POST /workflows", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		var d workflow.Definition
		decoder := json.NewDecoder(bytes.NewReader(body))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&d); err != nil || decoder.Decode(new(any)) != io.EOF {
			writeError(w, 400, "expected one JSON workflow definition with known fields")
			return
		}
		id, err := m.Start(d)
		if err != nil {
			managerError(w, err)
			return
		}
		w.Header().Set("Location", "/workflows/"+id)
		writeJSON(w, 202, map[string]string{"id": id})
	})
	mux.HandleFunc("GET /workflows", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"executions": m.List()})
	})
	mux.HandleFunc("GET /workflows/{id}", func(w http.ResponseWriter, r *http.Request) {
		run, ok := m.Get(r.PathValue("id"))
		if !ok {
			managerError(w, workflow.ErrNotFound)
			return
		}
		writeJSON(w, 200, run)
	})
	mux.HandleFunc("POST /workflows/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		body, ok := readBody(w, r)
		if !ok {
			return
		}
		if len(bytes.TrimSpace(body)) != 0 {
			writeError(w, 400, "cancel requires an empty body")
			return
		}
		id := r.PathValue("id")
		if err := m.Cancel(id); err != nil {
			managerError(w, err)
			return
		}
		writeJSON(w, 202, map[string]string{"id": id})
	})
	for path, allow := range map[string]string{"/workflows": "GET, HEAD, POST", "/workflows/{id}": "GET, HEAD", "/workflows/{id}/cancel": "POST"} {
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Allow", allow)
			writeError(w, 405, "method not allowed")
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m.StorageFailed() && r.URL.Path != "/healthz" {
			managerError(w, workflow.ErrStorage)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

const maxBody = 1 << 20

func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeError(w, 413, "request body exceeds 1 MiB")
		return nil, false
	}
	if err != nil {
		writeError(w, 400, "unable to read request body")
		return nil, false
	}
	return body, true
}

func managerError(w http.ResponseWriter, err error) {
	status := http.StatusUnprocessableEntity
	switch err {
	case workflow.ErrCapacity:
		status = http.StatusTooManyRequests
	case workflow.ErrClosed, workflow.ErrStorage:
		status = http.StatusServiceUnavailable
	case workflow.ErrNotFound:
		status = http.StatusNotFound
	case workflow.ErrInactive:
		status = http.StatusConflict
	case workflow.ErrID:
		status = http.StatusInternalServerError
	}
	writeError(w, status, err.Error())
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func healthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	io.WriteString(w, "ok\n")
}
