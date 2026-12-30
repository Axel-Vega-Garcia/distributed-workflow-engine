package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/remote"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/tasks"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestDistributedShutdown(t *testing.T) {
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	httpListener, rpc := listen(), listen()
	engine := tasks.DemoEngine()
	started := make(chan struct{})
	engine["hold"] = func(ctx context.Context, _ workflow.TaskDefinition) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	registry := remote.NewRegistry(5 * time.Second)
	manager := workflow.NewDistributedManager(engine, 1, 2, registry)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	serverDone := make(chan error, 1)
	go func() { serverDone <- serveWithWorkers(ctx, httpListener, manager, rpc, registry) }()
	conn, err := grpc.NewClient(rpc.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	workerCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- remote.Work(workerCtx, conn, &pb.Register{WorkerId: "demo", TaskTypes: []string{"hold"}, Capacity: 1}, engine)
	}()
	base := "http://" + httpListener.Addr().String()
	client := http.Client{Timeout: 3 * time.Second}
	res, err := client.Post(base+"/workflows", "application/json", strings.NewReader(`{"id":"w","tasks":[{"id":"task","type":"hold"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var submitted struct{ ID string }
	if err := json.NewDecoder(res.Body).Decode(&submitted); err != nil || res.StatusCode != 202 {
		t.Fatalf("submit %v %s", err, res.Status)
	}
	select {
	case <-started:
	case err := <-workerDone:
		t.Fatalf("worker exited: %v", err)
	case <-workerCtx.Done():
		t.Fatal("task did not start")
	}
	res, err = client.Get(base + "/workers")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var list struct{ Workers []remote.WorkerInfo }
	if err := json.NewDecoder(res.Body).Decode(&list); err != nil || len(list.Workers) != 1 || len(list.Workers[0].Assignments) != 1 || list.Workers[0].Assignments[0].ExecutionID != submitted.ID {
		t.Fatalf("inspection: %+v %v", list, err)
	}
	stop()
	select {
	case err := <-serverDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-workerCtx.Done():
		t.Fatal("shutdown timed out")
	}
	select {
	case <-workerDone:
	case <-workerCtx.Done():
		t.Fatal("session did not close")
	}
	run, ok := manager.Get(submitted.ID)
	if !ok || run.Status != workflow.WorkflowCanceled || run.Tasks[0].Status != workflow.TaskCanceled {
		t.Fatalf("shutdown lost remote result: %+v", run)
	}
}
