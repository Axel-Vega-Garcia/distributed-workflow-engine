package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/remote"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	address := flag.String("grpc-addr", "127.0.0.1:9090", "coordinator endpoint (development only)")
	id := flag.String("id", "", "unique worker name")
	capacity := flag.Int("capacity", 1, "simultaneous tasks")
	types := flag.String("types", "noop,work,fail", "comma-separated supported types")
	flag.Parse()
	if !remote.Loopback(*address) {
		log.Fatal("-grpc-addr must use a loopback IP:port")
	}
	if strings.TrimSpace(*id) == "" || *capacity < 1 || *capacity > remote.MaxCapacity {
		log.Fatal("provide -id and -capacity 1..256")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	conn, err := grpc.NewClient(*address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	reg := &pb.Register{WorkerId: *id, Capacity: uint32(*capacity), TaskTypes: strings.Split(*types, ",")}
	err = remote.Work(ctx, conn, reg, tasks.DemoEngine())
	if ctx.Err() == nil && err != nil {
		log.Fatal(err)
	}
	log.Print("worker stopped")
}
