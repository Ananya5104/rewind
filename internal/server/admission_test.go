package server_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "rewind/gen/rewindv1"
	"rewind/internal/engine"
	"rewind/internal/server"
	"rewind/internal/testutil"
)

func startServerWithAdmission(t *testing.T, maxBacklog, maxStarts int) pb.RewindClient {
	t.Helper()
	d := testutil.NewDB(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	n := server.NewNotifier(d.URL, log)
	go n.Run(ctx)
	srv := server.New(engine.New(d.Pool), n, log)
	srv.Admission = server.NewAdmission(d.Pool, log, maxBacklog, maxStarts)
	srv.Admission.RefreshInterval = 50 * time.Millisecond
	go srv.Admission.Run(ctx)
	gs := grpc.NewServer()
	pb.RegisterRewindServer(gs, srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewRewindClient(conn)
}

// Backpressure: once a queue's runnable backlog reaches the limit, new starts
// on that queue are refused with RESOURCE_EXHAUSTED; other queues are not
// affected; when the backlog drains, starts are accepted again.
func TestStartsAreRefusedWhenTheQueueBacklogIsFull(t *testing.T) {
	c := startServerWithAdmission(t, 3, 0)
	ctx := context.Background()
	start := func(q string) error {
		_, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x", TaskQueue: q})
		return err
	}
	for i := 0; i < 3; i++ {
		if err := start("a"); err != nil {
			t.Fatal(err)
		}
	}
	testutil.Eventually(t, 5*time.Second, "backlog limit enforced", func() (bool, error) {
		err := start("a")
		if err == nil {
			return false, nil // snapshot not refreshed yet; that start was admitted
		}
		if status.Code(err) != codes.ResourceExhausted {
			return false, err
		}
		return true, nil
	})
	if err := start("b"); err != nil {
		t.Fatalf("queue b must not be affected by queue a's backlog: %v", err)
	}
	// Drain queue a; starts are admitted again.
	for {
		r, err := c.PollTask(ctx, &pb.PollTaskRequest{TaskQueue: "a", WaitMs: 100})
		if err != nil {
			t.Fatal(err)
		}
		if !r.HasTask {
			break
		}
		if _, err := c.CompleteTask(ctx, &pb.CompleteTaskRequest{Token: r.Token,
			Outcome: &pb.CompleteTaskRequest_Suspend{Suspend: &pb.Suspend{Forever: true}}}); err != nil {
			t.Fatal(err)
		}
	}
	testutil.Eventually(t, 5*time.Second, "starts admitted after drain", func() (bool, error) {
		return start("a") == nil, nil
	})
}

// Task queues are isolated: a worker polling one queue never receives
// another queue's tasks.
func TestTaskQueuesAreIsolated(t *testing.T) {
	c := startServerWithAdmission(t, 0, 0)
	ctx := context.Background()
	if _, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x", TaskQueue: "gpu"}); err != nil {
		t.Fatal(err)
	}
	r, err := c.PollTask(ctx, &pb.PollTaskRequest{TaskQueue: "cpu", WaitMs: 500})
	if err != nil || r.HasTask {
		t.Fatalf("cpu worker got a gpu task: %v %v", r, err)
	}
	r, err = c.PollTask(ctx, &pb.PollTaskRequest{TaskQueue: "gpu", WaitMs: 2000})
	if err != nil || !r.HasTask || r.Run.TaskQueue != "gpu" {
		t.Fatalf("gpu worker: %v %v", r, err)
	}
}
