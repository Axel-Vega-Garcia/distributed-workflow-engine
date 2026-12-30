package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/remote"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc"
)

func main() {
	mode := flag.String("mode", "local", "local or distributed")
	addr := flag.String("grpc-addr", "127.0.0.1:9090", "worker listener (loopback IP only)")
	wait := flag.Duration("worker-wait", 15*time.Second, "maximum wait for a compatible worker slot")
	limit := flag.Int("max-workflows", coordinator.DefaultLimit, "maximum simultaneous workflows")
	workers := flag.Int("workers", coordinator.DefaultWorkers, "maximum task handlers per workflow")
	flag.Parse()
	if *limit < 1 || *workers < 1 {
		log.Fatal("-max-workflows and -workers must be positive")
	}
	var manager *workflow.Manager
	var registry *remote.Registry
	var rpc net.Listener
	switch *mode {
	case "local":
		manager = workflow.NewManagerWithWorkers(coordinator.DemoEngine(), *limit, *workers)
	case "distributed":
		if *wait <= 0 || !remote.Loopback(*addr) {
			log.Fatal("use a loopback IP:port and a positive -worker-wait")
		}
		var err error
		rpc, err = net.Listen("tcp", *addr)
		if err != nil {
			log.Fatal(err)
		}
		registry = remote.NewRegistry(*wait)
		manager = workflow.NewDistributedManager(coordinator.DemoEngine(), *limit, *workers, registry)
	default:
		log.Fatal("-mode must be local or distributed")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", "127.0.0.1:8080")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("Starting coordinator on %s", listener.Addr())
	if err := serveWithWorkers(ctx, listener, manager, rpc, registry); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, listener net.Listener, manager *workflow.Manager) error {
	return serveWithWorkers(ctx, listener, manager, nil, nil)
}

func serveWithWorkers(ctx context.Context, listener net.Listener, manager *workflow.Manager, rpc net.Listener, registry *remote.Registry) error {
	server := &http.Server{
		Handler:           coordinator.RoutesWithWorkers(manager, registry),
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
	}

	done := make(chan error, 2)
	if registry != nil {
		g := grpc.NewServer()
		pb.RegisterWorkerServiceServer(g, registry)
		log.Printf("Worker gRPC listener on %s", rpc.Addr())
		// Keep the stream available while the manager cancels and drains.
		defer g.Stop()
		go func() { done <- g.Serve(rpc) }()
	}
	go func() { done <- server.Serve(listener) }()
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-done:
	}
	deadline, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	drained := make(chan error, 1)
	go func() { drained <- manager.Shutdown(deadline) }()
	httpErr := server.Shutdown(deadline)
	if httpErr != nil {
		server.Close()
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, httpErr, <-drained)
}
