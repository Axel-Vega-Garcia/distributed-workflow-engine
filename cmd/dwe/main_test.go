package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func invoke(t *testing.T, ctx context.Context, want int, args ...string) string {
	t.Helper()
	var out, stderr bytes.Buffer
	got := run(ctx, args, &out, &stderr)
	if got != want {
		t.Fatalf("%v exit %d, want %d, stdout=%q stderr=%q", args, got, want, out.String(), stderr.String())
	}
	if want == 0 || want == 3 {
		if stderr.Len() != 0 || out.Len() == 0 {
			t.Fatalf("unexpected output %q %q", out.String(), stderr.String())
		}
		return out.String()
	}
	if out.Len() != 0 || stderr.Len() == 0 {
		t.Fatalf("unexpected error output %q %q", out.String(), stderr.String())
	}
	return stderr.String()
}

func TestArguments(t *testing.T) {
	ctx := t.Context()
	for _, args := range [][]string{
		nil,
		{"unknown"},
		{"get"},
		{"wait", " "},
		{"list", "extra"},
		{"cancel", "a", "b"},
		{"-timeout", "0", "health"},
		{"-poll", "-1s", "list"},
		{"-url", "localhost", "ready"},
		{"submit", "missing.json"},
	} {
		invoke(t, ctx, 2, args...)
	}
	if !strings.Contains(invoke(t, ctx, 0, "help"), "-wait-timeout") {
		t.Error("missing wait help")
	}
	file := filepath.Join(t.TempDir(), "bad.json")
	for _, bad := range []string{`{"typo":1}`, "{} {}", "{"} {
		if err := os.WriteFile(file, []byte(bad), 0600); err != nil {
			t.Fatal(err)
		}
		invoke(t, ctx, 2, "submit", file)
	}
}

func TestCommands(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /workflows":
			w.WriteHeader(202)
			fmt.Fprint(w, `{"id":"run"}`)
		case "GET /workflows":
			fmt.Fprint(w, `{"executions":[{"id":"run","status":"running"}]}`)
		case "GET /workflows/run":
			fmt.Fprint(w, `{"id":"run","status":"running"}`)
		case "GET /workflows/bad":
			fmt.Fprint(w, `{"id":"bad","status":"failed","error_message":"broken"}`)
		case "GET /workflows/stopped":
			fmt.Fprint(w, `{"id":"stopped","status":"canceled"}`)
		case "POST /workflows/run/cancel":
			w.WriteHeader(202)
			fmt.Fprint(w, `{"id":"run"}`)
		case "GET /workers":
			fmt.Fprint(w, `{"workers":[{"id":"node1","capacity":2}]}`)
		case "GET /healthz", "GET /readyz":
			fmt.Fprint(w, "ok")
		default:
			http.Error(w, `{"error":"missing execution"}`, 404)
		}
	}))
	defer s.Close()
	for _, tc := range []struct {
		args string
		code int
		want string
	}{
		{"health", 0, "health ok"},
		{"ready", 0, "ready ok"},
		{"submit ../../examples/parallel.json", 0, "run"},
		{"list", 0, "running"},
		{"workers", 0, "node1"},
		{"get bad", 0, "broken"},
		{"wait bad", 3, "broken"},
		{"cancel run", 0, "run"},
		{"-json wait stopped", 3, "canceled"},
		{"-json get missing", 1, "missing execution"},
		{"-wait-timeout 50ms -poll 1h wait run", 1, "deadline exceeded"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			result := invoke(t, t.Context(), tc.code, append([]string{"-url", s.URL}, strings.Fields(tc.args)...)...)
			if !strings.Contains(result, tc.want) || strings.HasPrefix(tc.args, "-json") && !json.Valid([]byte(result)) {
				t.Fatalf("got %q", result)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	invoke(t, ctx, 130, "-url", s.URL, "wait", "run")
}
