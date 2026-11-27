// Package e2e runs the real server binary and real TypeScript worker
// processes against Postgres, and kills them.
//
// Requirements: Go, Node 24 and `npm ci` at the repository root. The Docker
// test runner (./scripts/test-go.sh) provides all three.
package e2e

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "rewind/gen/rewindv1"
	"rewind/internal/testutil"
)

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func repoPath(t *testing.T, rel string) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", rel))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// Server is a running rewind-server process that can be killed and restarted
// on the same ports.
type Server struct {
	t                    *testing.T
	bin, dbURL           string
	grpcPort, httpPort   int
	proc                 *testutil.Proc
}

func StartServer(t *testing.T, dbURL string) *Server {
	s := &Server{t: t, bin: testutil.BuildBinary(t, "cmd/rewind-server"), dbURL: dbURL,
		grpcPort: freePort(t), httpPort: freePort(t)}
	s.Start()
	return s
}

func (s *Server) Addr() string { return fmt.Sprintf("127.0.0.1:%d", s.grpcPort) }

func (s *Server) Start() {
	s.t.Helper()
	s.proc = testutil.StartProcess(s.t, s.bin, map[string]string{
		"DATABASE_URL": s.dbURL,
		"GRPC_ADDR":    fmt.Sprintf("127.0.0.1:%d", s.grpcPort),
		"HTTP_ADDR":    fmt.Sprintf("127.0.0.1:%d", s.httpPort),
	})
	testutil.Eventually(s.t, 30*time.Second, "server healthy", func() (bool, error) {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", s.httpPort))
		if err != nil {
			return false, nil
		}
		resp.Body.Close()
		return resp.StatusCode == 200, nil
	})
}

// Kill9 kills the server process without any chance to clean up.
func (s *Server) Kill9() { s.proc.Kill() }

func requireNodeModules(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Fatal("node is not installed; run these tests with ./scripts/test-go.sh")
	}
	if _, err := os.Stat(repoPath(t, "node_modules/@grpc/grpc-js")); err != nil {
		t.Fatal("JavaScript dependencies missing: run `npm ci` at the repository root")
	}
}

func StartTSWorker(t *testing.T, addr, name string, env map[string]string) *testutil.Proc {
	t.Helper()
	e := map[string]string{"REWIND_ADDRESS": addr, "WORKER_NAME": name}
	for k, v := range env {
		e[k] = v
	}
	p := testutil.StartProcess(t, "node", e, repoPath(t, "sdk/ts/test/fixtures/e2e-worker.ts"))
	p.WaitLine(t, "READY", 30*time.Second)
	return p
}

func Client(t *testing.T, addr string) pb.RewindClient {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return pb.NewRewindClient(conn)
}

func WaitRun(t *testing.T, c pb.RewindClient, id string, timeout time.Duration) *pb.Run {
	t.Helper()
	var run *pb.Run
	testutil.Eventually(t, timeout, "run "+id+" finishes", func() (bool, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		r, err := c.GetRun(ctx, &pb.GetRunRequest{RunId: id})
		if err != nil {
			return false, nil // server may be restarting
		}
		run = r.Run
		return run.Status != "running", nil
	})
	return run
}

// countExecs counts "EXEC <run> <step> <attempt>" lines per step.
func countExecs(procs ...*testutil.Proc) map[string]int {
	n := map[string]int{}
	for _, p := range procs {
		for _, l := range p.Lines() {
			if f := strings.Fields(l); len(f) == 4 && f[0] == "EXEC" {
				n[f[2]]++
			}
		}
	}
	return n
}

// Done-when check for step 3: a workflow written in TypeScript survives a
// worker crash (SIGKILL between steps) and two server restarts (SIGKILL; one
// with no worker running, one while a worker is in the middle of a step and
// must retry its write until the server is back). Every step runs exactly once.
func TestTypeScriptWorkflowSurvivesWorkerCrashAndServerRestart(t *testing.T) {
	requireNodeModules(t)
	d := testutil.NewDB(t)
	srv := StartServer(t, d.URL)
	c := Client(t, srv.Addr())

	ctx := context.Background()
	start, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "ts-five", InputJson: `{"prefix":"ts"}`})
	if err != nil {
		t.Fatal(err)
	}
	id := start.RunId

	// 1. Worker 1 runs steps 1-2, then is SIGKILLed at the boundary.
	w1 := StartTSWorker(t, srv.Addr(), "w1", map[string]string{"PAUSE_AT": "2", "LEASE_MS": "2000"})
	w1.WaitLine(t, "PAUSED 2", 30*time.Second)
	w1.Kill()

	// 2. The server is SIGKILLed and restarted while no worker is running.
	srv.Kill9()
	srv.Start()

	// 3. Worker 2 takes over after w1's lease expires, and is held inside
	//    step 4 while the server is SIGKILLed and restarted again.
	w2 := StartTSWorker(t, srv.Addr(), "w2", map[string]string{"HOLD_AT": "mid:4", "HOLD_MS": "3000", "LEASE_MS": "6000"})
	w2.WaitLine(t, "AT mid:4", 30*time.Second)
	srv.Kill9()
	time.Sleep(500 * time.Millisecond)
	srv.Start()

	run := WaitRun(t, c, id, 60*time.Second)
	if run.Status != "completed" || run.ResultJson != `"ts>1>2>3>4>5"` {
		t.Fatalf("run ended %s with result %s (error %q)", run.Status, run.ResultJson, run.Error)
	}
	execs := countExecs(w1, w2)
	for step := 1; step <= 5; step++ {
		if execs[fmt.Sprint(step)] != 1 {
			t.Errorf("step %d executed %d times, want 1 (execs=%v)", step, execs[fmt.Sprint(step)], execs)
		}
	}
	h, err := c.GetHistory(ctx, &pb.GetHistoryRequest{RunId: id})
	if err != nil {
		t.Fatal(err)
	}
	if len(h.Events) != 7 {
		t.Fatalf("history has %d events, want 7", len(h.Events))
	}
	if h.Events[2].LeaseToken == h.Events[3].LeaseToken {
		t.Fatal("steps 2 and 3 have the same writer; worker 1 was not really replaced")
	}
}

// Signals and cancellation through the server and the TypeScript SDK are
// covered by the SDK unit tests and the Go engine tests; this checks that a
// TypeScript run can be cancelled through the gRPC API while it waits.
func TestTypeScriptRunCanBeCancelledWhileWaiting(t *testing.T) {
	requireNodeModules(t)
	d := testutil.NewDB(t)
	srv := StartServer(t, d.URL)
	c := Client(t, srv.Addr())
	ctx := context.Background()

	start, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "ts-five", InputJson: `{"prefix":"x"}`})
	if err != nil {
		t.Fatal(err)
	}
	w := StartTSWorker(t, srv.Addr(), "w", map[string]string{"HOLD_AT": "mid:2", "HOLD_MS": "60000", "LEASE_MS": "1500"})
	w.WaitLine(t, "AT mid:2", 30*time.Second)
	if _, err := c.CancelWorkflow(ctx, &pb.CancelWorkflowRequest{RunId: start.RunId, Reason: "test"}); err != nil {
		t.Fatal(err)
	}
	run := WaitRun(t, c, start.RunId, 20*time.Second)
	if run.Status != "cancelled" || run.Error != "cancelled: test" {
		t.Fatalf("status=%s error=%q", run.Status, run.Error)
	}
}
