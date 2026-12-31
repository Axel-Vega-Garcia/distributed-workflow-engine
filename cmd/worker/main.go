package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/remote"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/tasks"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	telemetry.InitLogs()
	address := flag.String("grpc-addr", "127.0.0.1:9090", "coordinator endpoint (development only)")
	id := flag.String("id", "", "unique worker name")
	capacity := flag.Int("capacity", 1, "simultaneous tasks")
	reconnect := flag.Bool("reconnect", false, "re-register after coordinator disconnection")
	types := flag.String("types", "noop,work,fail", "comma-separated supported types")
	heartbeat := flag.Duration("heartbeat", time.Second, "worker heartbeat interval")
	metrics := flag.String("metrics-addr", "", "optional worker metrics listener")
	flag.Parse()
	container := os.Getenv("DWE_CONTAINER") == "1"
	if container && *id == "" {
		*id, _ = os.Hostname()
	}
	if *metrics != "" {
		if !remote.Loopback(*metrics) && !container {
			log.Fatal("metrics require loopback")
		}
		closeMetrics, err := telemetry.Listen(*metrics, telemetry.WorkerHandler())
		if err != nil {
			log.Fatal(err)
		}
		defer closeMetrics()
	}
	if *heartbeat < 25*time.Millisecond || *heartbeat > time.Hour || *heartbeat%time.Millisecond != 0 {
		log.Fatal("-heartbeat must be 25ms to 1h in whole milliseconds")
	}
	if !remote.Loopback(*address) && !container {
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
	reg := &pb.Register{HeartbeatMs: uint32(*heartbeat / time.Millisecond), WorkerId: *id, Capacity: uint32(*capacity), TaskTypes: strings.Split(*types, ",")}
	for ctx.Err() == nil {
		// Work drains its handler pool before another session can start.
		err = remote.Work(ctx, conn, reg, tasks.DemoEngine())
		if ctx.Err() != nil || err == nil {
			break
		}
		if !*reconnect {
			log.Fatal(err)
		}
		log.Printf("worker disconnected, reconnecting: %v", err)
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
	log.Print("worker stopped")
}
