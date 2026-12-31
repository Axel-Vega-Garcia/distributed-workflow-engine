package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/remote"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func workerConn(t *testing.T, options ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	options = append(options, grpc.WithTransportCredentials(insecure.NewCredentials()))
	c, err := grpc.NewClient("127.0.0.1:9090", options...)
	check(t, err)
	t.Cleanup(func() { c.Close() })
	return c
}

// A separate copy of the test executable runs the real worker loop.
// Only this subprocess intercepts Increment. No crash switches exist in
// production. The marker is written before returning control to the handler.
func TestCounterCrashRecovery(t *testing.T) {
	if marker := os.Getenv("DWE_EFFECT_BARRIER"); marker != "" {
		intercept := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if os.Getenv("DWE_EFFECT_PHASE") == "after" {
				if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
					return err
				}
				if reply.(*pb.CounterResult).Replayed {
					return fmt.Errorf("first request unexpectedly replayed")
				}
			}
			check(t, os.WriteFile(marker, []byte("paused"), 0600))
			<-ctx.Done()
			return ctx.Err()
		}
		conn := workerConn(t, grpc.WithUnaryInterceptor(intercept))
		check(t, remote.Work(t.Context(), conn, &pb.Register{WorkerId: "paused", Capacity: 1, HeartbeatMs: 100, TaskTypes: []string{workflow.Increment}}, nil))
		return
	}
	h := newHarness(t, false)
	db, err := pgx.Connect(t.Context(), h.url)
	check(t, err)
	defer db.Close(context.Background())
	start := func() *exec.Cmd { return h.start(t, "-lease", "900ms", "-worker-timeout", "600ms") }
	server := start()
	client := pb.NewWorkerServiceClient(workerConn(t))
	trials := trialCount(t)
	var detection, recovery, silent []time.Duration
	replays, attempts, stale := 0, 0, 0
	for i := range trials {
		// Withhold heartbeats while keeping the gRPC stream and client open.
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		stream, err := client.Connect(ctx)
		check(t, err)
		check(t, stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Register{Register: &pb.Register{WorkerId: "silent", TaskTypes: []string{"noop"}, HeartbeatMs: 100, Capacity: 1}}}))
		hello, err := stream.Recv()
		check(t, err)
		began := time.Now()
		check(t, stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_HeartbeatSession{HeartbeatSession: hello.GetSessionId()}}))
		if _, err = stream.Recv(); status.Code(err) != codes.Aborted {
			t.Fatalf("silent stream trial %d: %v", i, err)
		}
		silent = append(silent, time.Since(began))
		cancel()
	}
	// Extra controls are deliberately outside the timed post-commit sample.
	for i := range trials + 2 {
		phase := "after"
		if i == trials {
			phase = "before"
		}
		restart := i == trials+1
		marker := filepath.Join(t.TempDir(), "paused")
		paused := h.pausedWorker(t, marker, phase)
		h.waitWorker(t, "paused", true)
		d := workflow.Definition{ID: "counter-demo", Tasks: []workflow.TaskDefinition{{ID: "add", Type: workflow.Increment, Name: "orders", Retry: workflow.RetryPolicy{MaxAttempts: 2, Uncertain: true, InitialMS: 50}}}}
		body, err := json.Marshal(d)
		check(t, err)
		res, err := h.client.Post(base+"/workflows", "application/json", bytes.NewReader(body))
		check(t, err)
		var accepted struct{ ID string }
		err = json.NewDecoder(res.Body).Decode(&accepted)
		res.Body.Close()
		check(t, err)
		if res.StatusCode != http.StatusAccepted || accepted.ID == "" {
			t.Fatal(res.Status)
		}
		path := "/workflows/" + accepted.ID
		waitFor(t, func() bool { _, err := os.Stat(marker); return err == nil })
		var active workflow.Execution
		waitFor(t, func() bool { return h.get(path, &active) && active.Tasks[0].Status == workflow.TaskRunning })
		old := active.Tasks[0]
		if old.Number != 1 || old.WorkerID != "paused" || old.IdempotencyKey == "" {
			t.Fatal(old)
		}
		if phase == "before" {
			verifyCounter(t, db, i)
		} else {
			verifyCounter(t, db, i+1)
		}
		var replacement *exec.Cmd
		join := func() {
			replacement = h.spawn("worker", "-id", "replacement", "-types", workflow.Increment, "-heartbeat", "100ms")
			h.waitWorker(t, "replacement", true)
		}
		if !restart {
			join()
		}
		if !h.get(path, &active) || active.Tasks[0].Status != workflow.TaskRunning || active.Tasks[0].Number != 1 {
			t.Fatal("first attempt left the crash barrier")
		}
		killed := time.Now()
		if restart {
			h.crash(server)
			// Stream loss stops the worker itself. Do not race its exit
			// with a second TerminateProcess on Windows.
			paused.Wait()
			server = start()
			join()
		} else {
			h.crash(paused)
			h.waitWorker(t, "paused", false)
			if i < trials {
				detection = append(detection, time.Since(killed))
			}
		}
		var done workflow.Execution
		waitFor(t, func() bool { return h.get(path, &done) && !done.FinishedAt.IsZero() })
		elapsed := time.Since(killed)
		final := done.Tasks[0]
		if done.Status != workflow.WorkflowSucceeded || final.Number != 2 || final.WorkerID != "replacement" || final.IdempotencyKey != old.IdempotencyKey || final.AssignmentID == old.AssignmentID {
			t.Fatal(done)
		}
		verifyCounter(t, db, i+1)
		var n, value int
		var replay, correct bool
		check(t, db.QueryRow(t.Context(), `SELECT count(*),max(counter_result),
 bool_or(counter_replayed) FILTER (WHERE attempt_no=2),
 bool_and(CASE WHEN attempt_no=1 THEN status='lost'
              ELSE status='succeeded' AND counter_result=$2 END)
 FROM assignments WHERE execution_id=$1`, accepted.ID, i+1).Scan(&n, &value, &replay, &correct))
		if n != 2 || !correct || value != i+1 || replay != (phase == "after") {
			t.Fatal(n, value, replay, correct)
		}
		if i < trials {
			recovery = append(recovery, elapsed)
			attempts += n
			if replay {
				replays++
			}
			key := &pb.AssignmentKey{SessionId: old.SessionID, ExecutionId: accepted.ID, TaskId: "add", Fence: old.Number, AssignmentId: old.AssignmentID}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			_, err = client.Increment(ctx, &pb.IncrementRequest{Key: key, Counter: "orders", IdempotencyKey: old.IdempotencyKey})
			cancel()
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("late RPC: %v", err)
			}
			stale++
			verifyCounter(t, db, i+1)
			t.Logf("trial %d: attempts=%d counter=%d replay=%t recovered=%v", i+1, n, value, replay, elapsed)
		}
		h.crash(replacement)
		h.waitWorker(t, "replacement", false)
	}
	h.crash(server)
	pct := func(d []time.Duration) string {
		slices.Sort(d)
		return fmt.Sprintf("%v/%v", d[(len(d)-1)/2], d[(95*len(d)+99)/100-1])
	}
	t.Logf("post-commit kills=%d recovered=%d attempts=%d effects=%d replays=%d stale RPCs rejected=%d", trials, len(recovery), attempts, trials, replays, stale)
	t.Logf("P50/P95 killed worker detection %s, recovery %s, silent stream eviction %s", pct(detection), pct(recovery), pct(silent))
	t.Log("also verified pre-commit worker kill and post-commit coordinator restart")
}

func (h processHarness) waitWorker(t *testing.T, id string, present bool) {
	t.Helper()
	waitFor(t, func() bool {
		var view struct{ Workers []remote.WorkerInfo }
		return h.get("/workers", &view) && slices.ContainsFunc(view.Workers, func(w remote.WorkerInfo) bool { return w.ID == id }) == present
	})
}

func (h processHarness) pausedWorker(t *testing.T, marker, phase string) *exec.Cmd {
	t.Helper()
	binary, err := os.Executable()
	check(t, err)
	cmd := exec.Command(binary, "-test.run=^TestCounterCrashRecovery$")
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "DWE_") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "DWE_EFFECT_BARRIER="+marker, "DWE_EFFECT_PHASE="+phase)
	cmd.Stderr = os.Stderr
	check(t, cmd.Start())
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	return cmd
}
