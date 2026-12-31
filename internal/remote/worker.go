package remote

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	pb "github.com/Axel-Vega-Garcia/distributed-workflow-engine/api/worker/v1"
	"github.com/Axel-Vega-Garcia/distributed-workflow-engine/internal/workflow"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type job struct {
	ctx        context.Context
	assignment *pb.Assignment
}

// Work runs one worker session. The main loop owns all sends and active
// cancellation handles. Only the bounded handler pool executes tasks.
func Work(ctx context.Context, conn grpc.ClientConnInterface, reg *pb.Register, engine workflow.Engine) error {
	if reg.GetCapacity() < 1 || reg.Capacity > MaxCapacity {
		return fmt.Errorf("capacity must be 1..%d", MaxCapacity)
	}
	interval := time.Duration(reg.HeartbeatMs) * time.Millisecond
	if interval == 0 {
		interval = time.Second
	}
	if interval < 25*time.Millisecond || interval > time.Hour {
		return fmt.Errorf("invalid heartbeat interval")
	}
	handlers := workflow.Engine{}
	for _, typ := range reg.TaskTypes {
		if engine[typ] == nil {
			return fmt.Errorf("unsupported task type %q", typ)
		}
		handlers[typ] = engine[typ]
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := pb.NewWorkerServiceClient(conn).Connect(ctx)
	if err != nil {
		return err
	}
	if err = stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Register{Register: reg}}); err != nil {
		return err
	}
	hello, err := stream.Recv()
	if err != nil {
		return err
	}
	session := hello.GetSessionId()
	if session == "" {
		return fmt.Errorf("missing session ID")
	}
	log.Printf("connected worker=%q session=%s capacity=%d", reg.WorkerId, session, reg.Capacity)
	incoming := make(chan *pb.CoordinatorEvent)
	readErr := make(chan error, 1)
	go func() {
		for {
			msg, err := stream.Recv()
			if err != nil {
				readErr <- err
				return
			}
			select {
			case incoming <- msg:
			case <-ctx.Done():
				return
			}
		}
	}()
	jobs := make(chan job, reg.Capacity)
	results := make(chan *pb.Completion, reg.Capacity)
	var wg sync.WaitGroup
	wg.Add(int(reg.Capacity))
	for range reg.Capacity {
		go func() {
			defer wg.Done()
			for j := range jobs {
				results <- perform(j, handlers)
			}
		}()
	}
	defer func() { cancel(); close(jobs); wg.Wait() }()
	type activeTask struct {
		key    *pb.AssignmentKey
		cancel context.CancelFunc
	}
	active := map[string]activeTask{}
	heartbeat := time.NewTicker(interval)
	defer heartbeat.Stop()
	var renew <-chan time.Time
	var ticker *time.Ticker
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-heartbeat.C:
			if err := stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_HeartbeatSession{HeartbeatSession: session}}); err != nil {
				return err
			}
		case <-renew:
			for _, t := range active {
				if err := stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Renew{Renew: t.key}}); err != nil {
					return err
				}
			}
		case err := <-readErr:
			return err
		case msg := <-incoming:
			if key := msg.GetCancel(); key != nil {
				if t, ok := active[key.AssignmentId]; ok && proto.Equal(key, t.key) {
					t.cancel()
				}
				continue
			}
			a := msg.GetAssign()
			key := a.GetKey()
			if key.GetSessionId() != session || key.AssignmentId == "" || key.TaskId == "" || key.ExecutionId == "" || handlers[a.TaskType] == nil || a.DurationMs > 5000 || len(active) >= int(reg.Capacity) || active[key.AssignmentId].cancel != nil {
				return fmt.Errorf("invalid or excess assignment")
			}
			if key.Fence == 0 || a.LeaseMs < 100 {
				return fmt.Errorf("missing fence or lease")
			}
			if ticker == nil {
				ticker = time.NewTicker(time.Duration(a.LeaseMs) * time.Millisecond / 3)
				renew = ticker.C
			}
			if err := stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Started{Started: key}}); err != nil {
				return err
			}
			taskCtx, stop := context.WithCancel(ctx)
			active[key.AssignmentId] = activeTask{key, stop}
			log.Printf("start execution=%s task=%q assignment=%s", key.ExecutionId, key.TaskId, key.AssignmentId)
			jobs <- job{taskCtx, a}
		case result := <-results:
			id := result.Key.AssignmentId
			active[id].cancel()
			delete(active, id)
			log.Printf("finish assignment=%s outcome=%s", id, result.Outcome)
			if err := stream.Send(&pb.WorkerEvent{Event: &pb.WorkerEvent_Completed{Completed: result}}); err != nil {
				return err
			}
		}
	}
}

func perform(j job, handlers workflow.Engine) *pb.Completion {
	a := j.assignment
	t := workflow.TaskDefinition{ID: a.Key.TaskId, Name: a.Name, Type: a.TaskType, DurationMS: a.DurationMs}
	result := &pb.Completion{Key: a.Key, Outcome: pb.Completion_SUCCEEDED}
	err := j.ctx.Err()
	if err == nil {
		err = handlers[t.Type](j.ctx, t)
	}
	if err != nil {
		result.Error = err.Error()
		result.Permanent = errors.Is(err, workflow.ErrPermanent)
		result.Outcome = pb.Completion_FAILED
		if err == context.Canceled && j.ctx.Err() != nil {
			result.Outcome = pb.Completion_CANCELED
		}
	}
	return result
}
