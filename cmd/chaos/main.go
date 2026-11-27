// Command chaos runs workflows against a real stack while randomly killing
// and freezing its parts, then checks the engine's guarantees from recorded
// data (see internal/check).
//
//	go run ./cmd/chaos -duration 15m
//
// It brings up docker-compose.chaos.yml (Postgres, server, 3 TypeScript
// workers), starts "chaos" workflows at a steady rate, sends each one a
// signal, and meanwhile injects faults:
//
//	kill-worker    SIGKILL a worker container, start it again 0-3 s later
//	pause-worker   freeze a worker (cgroup freezer, like SIGSTOP) for 1.5x its
//	               lease, then thaw it: a zombie whose writes must be fenced
//	kill-server    SIGKILL the server, start it again 0-2 s later
//	kill-postgres  SIGKILL Postgres (crash recovery from WAL), start it 0-2 s later
//
// When the chaos period ends, faults stop, everything is restarted, and the
// harness waits for all runs to finish before checking. Results go to
// chaos-results/<timestamp>/.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "rewind/gen/rewindv1"
	"rewind/internal/check"
)

var (
	duration   = flag.Duration("duration", 15*time.Minute, "how long to inject faults")
	rate       = flag.Float64("rate", 4, "workflows started per second")
	seed       = flag.Uint64("seed", uint64(time.Now().UnixNano()), "random seed (printed; rerun with it to repeat the fault schedule)")
	faultMin   = flag.Duration("fault-min", 2*time.Second, "minimum gap between faults")
	faultMax   = flag.Duration("fault-max", 8*time.Second, "maximum gap between faults")
	settle     = flag.Duration("settle", 5*time.Minute, "max time to wait for runs to finish after chaos")
	outDir     = flag.String("out", "chaos-results", "results directory")
	keepStack  = flag.Bool("keep", false, "leave the stack running afterwards")
	skipBuild  = flag.Bool("no-build", false, "do not rebuild images")
	composeF   = "docker-compose.chaos.yml"
	project    = "rewind-chaos"
	grpcAddr   = "localhost:37233"
	pgURL      = "postgres://rewind:rewind@localhost:35433/rewind?sslmode=disable"
	ledgerAddr = ":38080"
	workers    = []string{"rewind-chaos-worker-1", "rewind-chaos-worker-2", "rewind-chaos-worker-3"}
	serverC    = "rewind-chaos-server-1"
	postgresC  = "rewind-chaos-postgres-1"
	leaseMs    = 5000
)

func main() {
	flag.Parse()
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

type harness struct {
	rng       *rand.Rand
	rngMu     sync.Mutex
	out       string
	faultLog  *os.File
	faultMu   sync.Mutex
	busy      sync.Map // container name -> struct{} while a fault is in progress on it
	faults    map[string]int
	ledgerMu  sync.Mutex
	ledger    []check.Execution
	ledgerF   *os.File
	expMu     sync.Mutex
	expected  []check.Expectation
	started   atomic.Int64
	signalled atomic.Int64
}

func (h *harness) intn(n int) int {
	h.rngMu.Lock()
	defer h.rngMu.Unlock()
	return h.rng.IntN(n)
}

func (h *harness) between(a, b time.Duration) time.Duration {
	return a + time.Duration(h.intn(int(b-a)+1))
}

func compose(args ...string) error {
	cmd := exec.Command("docker", append([]string{"compose", "-f", composeF, "-p", project}, args...)...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

func docker(args ...string) error {
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

func run() error {
	stamp := time.Now().Format("20060102-150405")
	h := &harness{rng: rand.New(rand.NewPCG(*seed, *seed^0x9e3779b97f4a7c15)), faults: map[string]int{},
		out: filepath.Join(*outDir, stamp)}
	if err := os.MkdirAll(h.out, 0o755); err != nil {
		return err
	}
	var err error
	if h.faultLog, err = os.Create(filepath.Join(h.out, "faults.jsonl")); err != nil {
		return err
	}
	if h.ledgerF, err = os.Create(filepath.Join(h.out, "ledger.jsonl")); err != nil {
		return err
	}
	log.Printf("chaos run %s: duration=%s rate=%.1f/s seed=%d", stamp, *duration, *rate, *seed)

	// Fresh stack.
	_ = compose("down", "-v", "--remove-orphans")
	up := []string{"up", "-d", "--wait"}
	if !*skipBuild {
		up = append(up, "--build")
	}
	if err := compose(append(up, "postgres", "server")...); err != nil {
		return err
	}
	if !*keepStack {
		defer func() { _ = compose("down", "-v", "--remove-orphans") }()
	}

	// Ledger: step functions report every execution here.
	srv := &http.Server{Addr: ledgerAddr, Handler: http.HandlerFunc(h.ledgerHandler), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("ledger: %v", err)
		}
	}()
	defer srv.Close()
	if err := compose("up", "-d", "worker"); err != nil {
		return err
	}

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewRewindClient(conn)

	ctx, stopChaos := context.WithTimeout(context.Background(), *duration)
	defer stopChaos()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); h.load(ctx, client) }()
	go func() { defer wg.Done(); h.injectFaults(ctx) }()
	go h.progress(ctx)
	wg.Wait()

	log.Printf("chaos period over: %d runs started, %d signalled; faults: %v", h.started.Load(), h.signalled.Load(), h.faults)
	log.Printf("restarting everything and waiting up to %s for runs to finish", *settle)
	for _, c := range append([]string{postgresC, serverC}, workers...) {
		_ = docker("unpause", c)
		_ = docker("start", c)
	}

	pool, err := pgxpool.New(context.Background(), pgURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	settleStart := time.Now()
	for {
		var running int
		err := pool.QueryRow(context.Background(), `SELECT count(*) FROM workflow_runs WHERE status = 'running'`).Scan(&running)
		if err == nil && running == 0 {
			break
		}
		if time.Since(settleStart) > *settle {
			log.Printf("settle timeout with %d runs still running", running)
			break
		}
		time.Sleep(2 * time.Second)
	}
	settled := time.Since(settleStart)

	h.ledgerMu.Lock()
	execs := append([]check.Execution(nil), h.ledger...)
	h.ledgerMu.Unlock()
	rep, err := check.Check(context.Background(), pool, h.expected, execs)
	if err != nil {
		return err
	}
	// The stack is torn down afterwards; keep the evidence for any run that
	// did not finish (its run row, history and pending signals).
	for _, l := range rep.Lost {
		id := strings.SplitN(l, ":", 2)[0]
		var dump json.RawMessage
		if err := pool.QueryRow(context.Background(), `
			SELECT json_build_object(
			  'run', (SELECT row_to_json(r) FROM workflow_runs r WHERE r.id = $1),
			  'task', (SELECT row_to_json(j) FROM jobs j WHERE j.key = 'run:' || $1),
			  'events', (SELECT json_agg(e ORDER BY e.seq) FROM workflow_events e WHERE e.run_id = $1),
			  'signals', (SELECT json_agg(s ORDER BY s.id) FROM workflow_signals s WHERE s.run_id = $1))`, id).Scan(&dump); err == nil {
			_ = os.WriteFile(filepath.Join(h.out, "unfinished-"+id+".json"), dump, 0o644)
		}
	}
	return h.writeReport(stamp, rep, settled)
}

func (h *harness) ledgerHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/exec" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	var e check.Execution
	if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	h.ledgerMu.Lock()
	h.ledger = append(h.ledger, e)
	b, _ := json.Marshal(e)
	_, _ = h.ledgerF.Write(append(b, '\n'))
	h.ledgerMu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

// retry calls fn until it succeeds, fn reports a permanent outcome, or the
// deadline passes. The server or Postgres may be down at any moment.
func retry(timeout time.Duration, fn func(ctx context.Context) (done bool, err error)) error {
	deadline := time.Now().Add(timeout)
	delay := 100 * time.Millisecond
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done, err := fn(ctx)
		cancel()
		if done {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("gave up after %s: %w", timeout, err)
		}
		time.Sleep(delay)
		delay = min(delay*2, 2*time.Second)
	}
}

func (h *harness) load(ctx context.Context, c pb.RewindClient) {
	interval := time.Duration(float64(time.Second) / *rate)
	tick := time.NewTicker(interval)
	defer tick.Stop()
	var wg sync.WaitGroup
	defer wg.Wait()
	for n := 1; ; n++ {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		id := fmt.Sprintf("chaos-%06d", n)
		sleepMs := 100 + h.intn(1900)
		signalDelay := h.between(0, 3*time.Second)
		k := n
		wg.Add(1)
		go func() {
			defer wg.Done()
			input, _ := json.Marshal(map[string]any{"id": id, "sleepMs": sleepMs})
			// Client-chosen ids make Start safe to retry: an ambiguous failure
			// followed by ALREADY_EXISTS means the first attempt succeeded.
			err := retry(3*time.Minute, func(ctx context.Context) (bool, error) {
				_, err := c.StartWorkflow(ctx, &pb.StartWorkflowRequest{WorkflowType: "chaos", RunId: id, InputJson: string(input)})
				if err == nil || status.Code(err) == codes.AlreadyExists {
					return true, nil
				}
				return false, err
			})
			if err != nil {
				log.Printf("start %s: %v", id, err)
				return
			}
			h.started.Add(1)
			want, _ := json.Marshal(fmt.Sprintf("%s|1|2|g%d|3|4|5", id, k))
			h.expMu.Lock()
			h.expected = append(h.expected, check.Expectation{RunID: id, Result: want,
				Steps: []string{"s1", "s2", "s3", "s4", "s5"}, Signals: 1})
			h.expMu.Unlock()

			time.Sleep(signalDelay)
			payload, _ := json.Marshal(map[string]int{"k": k})
			err = retry(3*time.Minute, func(ctx context.Context) (bool, error) {
				_, err := c.SignalWorkflow(ctx, &pb.SignalWorkflowRequest{RunId: id, Name: "go", PayloadJson: string(payload)})
				return err == nil, err
			})
			if err != nil {
				log.Printf("signal %s: %v", id, err)
				return
			}
			h.signalled.Add(1)
		}()
	}
}

func (h *harness) logFault(kind, target string, detail map[string]any) {
	h.faultMu.Lock()
	defer h.faultMu.Unlock()
	h.faults[kind]++
	rec := map[string]any{"t": time.Now().Format(time.RFC3339Nano), "fault": kind, "target": target}
	for k, v := range detail {
		rec[k] = v
	}
	b, _ := json.Marshal(rec)
	_, _ = h.faultLog.Write(append(b, '\n'))
}

// withContainer runs fn unless another fault is already acting on container.
func (h *harness) withContainer(name string, fn func()) {
	if _, busy := h.busy.LoadOrStore(name, struct{}{}); busy {
		return
	}
	go func() {
		defer h.busy.Delete(name)
		fn()
	}()
}

func (h *harness) injectFaults(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(h.between(*faultMin, *faultMax)):
		}
		roll := h.intn(100)
		switch {
		case roll < 45: // kill a worker
			w := workers[h.intn(len(workers))]
			down := h.between(0, 3*time.Second)
			h.withContainer(w, func() {
				if err := docker("kill", "-s", "KILL", w); err != nil {
					log.Print(err)
					return
				}
				h.logFault("kill-worker", w, map[string]any{"down_ms": down.Milliseconds()})
				time.Sleep(down)
				if err := docker("start", w); err != nil {
					log.Print(err)
				}
			})
		case roll < 60: // freeze a worker past its lease
			w := workers[h.intn(len(workers))]
			frozen := time.Duration(leaseMs) * time.Millisecond * 3 / 2
			h.withContainer(w, func() {
				if err := docker("pause", w); err != nil {
					log.Print(err)
					return
				}
				h.logFault("pause-worker", w, map[string]any{"frozen_ms": frozen.Milliseconds()})
				time.Sleep(frozen)
				if err := docker("unpause", w); err != nil {
					log.Print(err)
				}
			})
		case roll < 85: // kill the server
			down := h.between(0, 2*time.Second)
			h.withContainer(serverC, func() {
				if err := docker("kill", "-s", "KILL", serverC); err != nil {
					log.Print(err)
					return
				}
				h.logFault("kill-server", serverC, map[string]any{"down_ms": down.Milliseconds()})
				time.Sleep(down)
				if err := docker("start", serverC); err != nil {
					log.Print(err)
				}
			})
		default: // kill Postgres
			down := h.between(0, 2*time.Second)
			h.withContainer(postgresC, func() {
				if err := docker("kill", "-s", "KILL", postgresC); err != nil {
					log.Print(err)
					return
				}
				h.logFault("kill-postgres", postgresC, map[string]any{"down_ms": down.Milliseconds()})
				time.Sleep(down)
				if err := docker("start", postgresC); err != nil {
					log.Print(err)
				}
			})
		}
	}
}

func (h *harness) progress(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.faultMu.Lock()
			f := fmt.Sprint(h.faults)
			h.faultMu.Unlock()
			h.ledgerMu.Lock()
			n := len(h.ledger)
			h.ledgerMu.Unlock()
			log.Printf("progress: started=%d signalled=%d executions=%d faults=%s", h.started.Load(), h.signalled.Load(), n, f)
		}
	}
}

func (h *harness) writeReport(stamp string, rep check.Report, settled time.Duration) error {
	type out struct {
		Run       string         `json:"run"`
		Seed      uint64         `json:"seed"`
		Duration  string         `json:"chaos_duration"`
		Rate      float64        `json:"rate_per_sec"`
		SettledIn string         `json:"settled_in"`
		Faults    map[string]int `json:"faults"`
		Pass      bool           `json:"pass"`
		Report    check.Report   `json:"report"`
	}
	o := out{Run: stamp, Seed: *seed, Duration: duration.String(), Rate: *rate, SettledIn: settled.Round(time.Second).String(),
		Faults: h.faults, Pass: rep.OK(), Report: rep}
	b, _ := json.MarshalIndent(o, "", "  ")
	if err := os.WriteFile(filepath.Join(h.out, "report.json"), b, 0o644); err != nil {
		return err
	}

	var sb strings.Builder
	verdict := "PASS"
	if !rep.OK() {
		verdict = "FAIL"
	}
	fmt.Fprintf(&sb, "# Chaos run %s — %s\n\n", stamp, verdict)
	fmt.Fprintf(&sb, "- chaos duration: %s, load: %.1f workflows/s, seed: %d\n", *duration, *rate, *seed)
	keys := make([]string, 0, len(h.faults))
	total := 0
	for k, v := range h.faults {
		keys = append(keys, k)
		total += v
	}
	sort.Strings(keys)
	fmt.Fprintf(&sb, "- faults injected: %d (", total)
	for i, k := range keys {
		if i > 0 {
			sb.WriteString(", ")
		}
		fmt.Fprintf(&sb, "%s %d", k, h.faults[k])
	}
	fmt.Fprintf(&sb, ")\n- all runs finished %s after the chaos period ended\n\n", settled.Round(time.Second))
	fmt.Fprintf(&sb, "| check | result |\n|---|---|\n")
	fmt.Fprintf(&sb, "| runs started / completed with the expected result | %d / %d |\n", rep.RunsExpected, rep.RunsCompleted-len(rep.WrongResult))
	fmt.Fprintf(&sb, "| lost or unfinished runs | %d |\n", len(rep.Lost))
	fmt.Fprintf(&sb, "| wrong results | %d |\n", len(rep.WrongResult))
	fmt.Fprintf(&sb, "| history violations (%d events checked) | %d |\n", rep.EventsChecked, len(rep.HistoryViolations))
	fmt.Fprintf(&sb, "| finished steps re-run (%d steps, %d executions) | %d |\n", rep.StepsChecked, rep.Executions, len(rep.FinishedStepReRun))
	fmt.Fprintf(&sb, "| signal violations | %d |\n", len(rep.SignalViolations))
	fmt.Fprintf(&sb, "| dead-lettered tasks | %d |\n", rep.DeadTasks)
	fmt.Fprintf(&sb, "| re-executions in the at-least-once window (allowed) | %d |\n", rep.AllowedReExecs)
	for _, list := range [][]string{rep.Lost, rep.WrongResult, rep.HistoryViolations, rep.FinishedStepReRun, rep.SignalViolations} {
		for i, v := range list {
			if i == 20 {
				fmt.Fprintf(&sb, "- … %d more\n", len(list)-20)
				break
			}
			fmt.Fprintf(&sb, "- %s\n", v)
		}
	}
	if err := os.WriteFile(filepath.Join(h.out, "report.md"), []byte(sb.String()), 0o644); err != nil {
		return err
	}
	fmt.Println(sb.String())
	fmt.Println("results in", h.out)
	if !rep.OK() {
		return errors.New("chaos check FAILED")
	}
	return nil
}

