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

	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/coordinator"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
)

func main() {
	limit := flag.Int("max-workflows", coordinator.DefaultLimit, "maximum simultaneous workflows")
	workers := flag.Int("workers", coordinator.DefaultWorkers, "maximum task handlers per workflow")
	flag.Parse()
	if *limit < 1 || *workers < 1 {
		log.Fatal("-max-workflows and -workers must be positive")
	}
	manager := workflow.NewManagerWithWorkers(coordinator.DemoEngine(), *limit, *workers)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listener, err := net.Listen("tcp", "127.0.0.1:8080")
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("Starting coordinator on %s", listener.Addr())
	if err := serve(ctx, listener, manager); err != nil {
		log.Fatal(err)
	}
}

func serve(ctx context.Context, listener net.Listener, manager *workflow.Manager) error {
	server := &http.Server{
		Handler:           coordinator.Routes(manager),
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
	}

	done := make(chan error, 1)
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
