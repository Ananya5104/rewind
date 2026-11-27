package server_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"reflect"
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

func startServer(t *testing.T, fallback time.Duration) (pb.RewindClient, *testutil.DB) {
	c, d, _ := startServerN(t, fallback)
	return c, d
}

func startServerN(t *testing.T, fallback time.Duration) (pb.RewindClient, *testutil.DB, *server.Notifier) {
	t.Helper()
	d := testutil.NewDB(t)
	c, n := startServerOn(t, d, fallback)
	return c, d, n
}

// startServerOn starts a server (a replica) on an existing database.
func startServerOn(t *testing.T, d *testutil.DB, fallback time.Duration) (pb.RewindClient, *server.Notifier) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	n := server.NewNotifier(d.URL, log)
	go n.Run(ctx)
	srv := server.New(engine.New(d.Pool), n, log)
	srv.PollFallback = fallback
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
	time.Sleep(200 * time.Millisecond) // let the notifier LISTEN
	return pb.NewRewindClient(conn), n
}

func poll(t *testing.T, c pb.RewindClient, waitMs int32) *pb.PollTaskResponse {
	t.Helper()
	r, err := c.PollTask(context.Background(), &pb.PollTaskRequest{TaskQueue: "default", WorkerIdentity: "t", LeaseMs: 30000, WaitMs: waitMs})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func stepEvent(seq, cmd int32) *pb.Event {
	return &pb.Event{Seq: seq, Type: "StepCompleted", CommandId: cmd, Name: "s", PayloadJson: `{"output":1}`}
}

// A long poll is woken immediately when a run starts on the same server
// (in-process publish), not by the fallback timer (set to 30 s here).
func TestPollIsWokenWhenARunStarts(t *testing.T) {
	c, _ := startServer(t, 30*time.Second)
	got := make(chan *pb.PollTaskResponse, 1)
	go func() { got <- poll(t, c, 20000) }()
	time.Sleep(300 * time.Millisecond)
	t0 := time.Now()
	if _, err := c.StartWorkflow(context.Background(), &pb.StartWorkflowRequest{WorkflowType: "x"}); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-got:
		if !r.HasTask || len(r.History) != 1 || r.History[0].Type != "WorkflowStarted" {
			t.Fatalf("unexpected poll result: %v", r)
		}
		if el := time.Since(t0); el > 2*time.Second {
			t.Fatalf("poll took %v to notice the new run", el)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("long poll was not woken by the new run")
	}
}

// With two server replicas on one database, a run started on server A wakes
// a long poll waiting on server B, via the coalesced NOTIFY.
func TestPollOnAnotherServerIsWokenByNotify(t *testing.T) {
	a, d, _ := startServerN(t, 30*time.Second)
	b, nb := startServerOn(t, d, 30*time.Second)
	got := make(chan *pb.PollTaskResponse, 1)
	go func() { got <- poll(t, b, 20000) }()
	time.Sleep(300 * time.Millisecond)
	t0 := time.Now()
	if _, err := a.StartWorkflow(context.Background(), &pb.StartWorkflowRequest{WorkflowType: "x"}); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-got:
		if !r.HasTask {
			t.Fatal("no task")
		}
		if el := time.Since(t0); el > 2*time.Second {
			t.Fatalf("server B took %v to notice", el)
		}
		if nb.Received() == 0 {
			t.Fatal("server B received no NOTIFY; it was woken some other way")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("poll on server B was not woken")
	}
}

// One runnable task wakes one waiting poll, not all of them (no thundering herd).
func TestPublishWakesOnePollPerTask(t *testing.T) {
	n := server.NewNotifier("unused", slog.New(slog.NewTextHandler(io.Discard, nil)))
	var chans []<-chan struct{}
	for i := 0; i < 5; i++ {
		ch, _ := n.Wait("q")
		chans = append(chans, ch)
	}
	n.Publish("q", 2)
	woken := 0
	for _, ch := range chans {
		select {
		case <-ch:
			woken++
		default:
		}
	}
	if woken != 2 {
		t.Fatalf("%d polls woken for 2 tasks", woken)
	}
}

func TestPollTimesOutEmpty(t *testing.T) {
	c, _ := startServer(t, 100*time.Millisecond)
	t0 := time.Now()
	r := poll(t, c, 400)
	if r.HasTask || time.Since(t0) < 400*time.Millisecond {
		t.Fatalf("has_task=%v after %v", r.HasTask, time.Since(t0))
	}
}

// If RecordEvent committed but the response was lost (e.g. the server
// restarted), the worker's retry with the same token must succeed, not be
// mistaken for a conflicting writer.
func TestRecordEventRetryIsIdempotent(t *testing.T) {
	c, d := startServer(t, 100*time.Millisecond)
	ctx := context.Background()
	start, _ := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x"})
	task := poll(t, c, 5000)
	for i := 0; i < 2; i++ {
		if _, err := c.RecordEvent(ctx, &pb.RecordEventRequest{Token: task.Token, Event: stepEvent(2, 0)}); err != nil {
			t.Fatalf("attempt %d: %v", i+1, err)
		}
	}
	var n int
	_ = d.Pool.QueryRow(ctx, `SELECT count(*) FROM workflow_events WHERE run_id = $1`, start.RunId).Scan(&n)
	if n != 2 {
		t.Fatalf("%d events, want 2", n)
	}
}

func TestStaleTokenGetsLeaseLost(t *testing.T) {
	c, _ := startServer(t, 50*time.Millisecond)
	ctx := context.Background()
	if _, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x"}); err != nil {
		t.Fatal(err)
	}
	r, err := c.PollTask(ctx, &pb.PollTaskRequest{TaskQueue: "default", LeaseMs: 200, WaitMs: 5000})
	if err != nil || !r.HasTask {
		t.Fatalf("poll: %v %v", r, err)
	}
	time.Sleep(300 * time.Millisecond)
	r2 := poll(t, c, 5000) // takes over after the lease expires
	if !r2.HasTask || r2.Token.LeaseToken <= r.Token.LeaseToken {
		t.Fatalf("second poll: %+v", r2)
	}
	for name, call := range map[string]func() error{
		"RecordEvent": func() error {
			_, err := c.RecordEvent(ctx, &pb.RecordEventRequest{Token: r.Token, Event: stepEvent(2, 0)})
			return err
		},
		"Heartbeat": func() error {
			_, err := c.Heartbeat(ctx, &pb.HeartbeatRequest{Token: r.Token, LeaseMs: 1000})
			return err
		},
		"CompleteTask": func() error {
			_, err := c.CompleteTask(ctx, &pb.CompleteTaskRequest{Token: r.Token,
				Outcome: &pb.CompleteTaskRequest_Suspend{Suspend: &pb.Suspend{Forever: true}}})
			return err
		},
	} {
		if err := call(); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "lease lost" {
			t.Errorf("%s with stale token: %v", name, err)
		}
	}
}

func TestWorkersCannotRecordTerminalOrSignalEvents(t *testing.T) {
	c, _ := startServer(t, 50*time.Millisecond)
	ctx := context.Background()
	_, _ = c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x"})
	task := poll(t, c, 5000)
	for _, typ := range []string{"WorkflowCompleted", "SignalReceived", "WorkflowStarted"} {
		_, err := c.RecordEvent(ctx, &pb.RecordEventRequest{Token: task.Token,
			Event: &pb.Event{Seq: 2, Type: typ, CommandId: 0, PayloadJson: "{}"}})
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: want InvalidArgument, got %v", typ, err)
		}
	}
}

func TestClientErrorsMapToCodes(t *testing.T) {
	c, _ := startServer(t, 50*time.Millisecond)
	ctx := context.Background()
	if _, err := c.GetRun(ctx, &pb.GetRunRequest{RunId: "nope"}); status.Code(err) != codes.NotFound {
		t.Errorf("unknown run: %v", err)
	}
	_, _ = c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x", RunId: "dup"})
	if _, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x", RunId: "dup"}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate id: %v", err)
	}
	if _, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x", InputJson: "{nope"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("bad json: %v", err)
	}
}

// Regression test for bug B-6 (found by the 15-minute chaos run): if
// ConsumeSignal commits but its response is lost (server or Postgres killed),
// the worker's retry must get the same signal back, not "not found" — or the
// run parks forever waiting for a signal that is already in its history.
func TestConsumeSignalRetryIsIdempotent(t *testing.T) {
	c, _ := startServer(t, 100*time.Millisecond)
	ctx := context.Background()
	start, _ := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "x"})
	if _, err := c.SignalWorkflow(ctx, &pb.SignalWorkflowRequest{RunId: start.RunId, Name: "go", PayloadJson: `{"k":7}`}); err != nil {
		t.Fatal(err)
	}
	task := poll(t, c, 5000)
	req := &pb.ConsumeSignalRequest{Token: task.Token, Name: "go", Seq: 2, CommandId: 0}
	first, err := c.ConsumeSignal(ctx, req)
	if err != nil || !first.Found {
		t.Fatalf("first consume: %v %v", first, err)
	}
	retry, err := c.ConsumeSignal(ctx, req) // same request again: the "lost response" retry
	if err != nil {
		t.Fatal(err)
	}
	if !retry.Found || !sameJSON(retry.Event.PayloadJson, first.Event.PayloadJson) || retry.Event.Seq != 2 {
		t.Fatalf("retry after a committed consume: found=%v event=%v; want the same signal", retry.Found, retry.Event)
	}
}

func sameJSON(a, b string) bool {
	var x, y any
	if json.Unmarshal([]byte(a), &x) != nil || json.Unmarshal([]byte(b), &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}
