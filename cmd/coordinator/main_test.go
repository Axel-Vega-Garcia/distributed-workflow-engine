package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

func TestServeDrainsWorkflows(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	manager := workflow.NewManager(workflow.Engine{
		"hold": func(ctx context.Context, _ workflow.TaskDefinition) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		},
	}, 1)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, listener, manager) }()
	client := http.Client{Timeout: 5 * time.Second}
	url := "http://" + listener.Addr().String() + "/workflows"
	res, err := client.Post(url, "application/json", strings.NewReader(`{"id":"w","tasks":[{"id":"a","type":"hold"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var reply struct{ ID string }
	if err := json.NewDecoder(res.Body).Decode(&reply); err != nil || res.StatusCode != 202 {
		t.Fatalf("submit: %v, %s", err, res.Status)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("server failed to shut down")
	}
	run, ok := manager.Get(reply.ID)
	if !ok || run.Status != workflow.WorkflowCanceled || run.Tasks[0].Status != workflow.TaskCanceled {
		t.Fatalf("server exited before cancellation: %+v", run)
	}
}
