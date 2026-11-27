// Command loadgen is the benchmark load generator. It is open-loop: for each
// target rate it schedules workflow starts at fixed intended times
// (t_i = start + i/rate) and starts each one at its time regardless of how
// earlier requests are doing. Latency is measured from the INTENDED start time
// to the run's completion as recorded by the database, so a slow server
// cannot hide its own backlog (avoids coordinated omission).
//
// It must run on the same clock as Postgres (in Docker, any container on the
// same host shares the kernel clock): scripts/bench.sh runs it in the bench
// compose stack.
//
//	loadgen -rates 50,100,200 -duration 60s -warmup 10s -out /results
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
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
)

var (
	addr     = flag.String("addr", envOr("REWIND_ADDRESS", "server:7233"), "server gRPC address")
	dbURL    = flag.String("db", envOr("DATABASE_URL", "postgres://rewind:rewind@postgres:5432/rewind?sslmode=disable"), "database (for reading completion times)")
	ratesF   = flag.String("rates", "25,50,100,200", "comma-separated target rates (workflows/s)")
	duration = flag.Duration("duration", 60*time.Second, "load duration per rate (including warmup)")
	warmup   = flag.Duration("warmup", 10*time.Second, "initial part of each phase excluded from statistics")
	drain    = flag.Duration("drain", 60*time.Second, "max wait for a phase's runs to finish")
	workflow = flag.String("workflow", "bench", "workflow type to start")
	queue    = flag.String("queue", "default", "task queue (comma-separated: starts are spread round-robin)")
	outDir   = flag.String("out", "/results", "directory for results files")
	label    = flag.String("label", "", "free-form label stored with the results")
	conns    = flag.Int("conns", 8, "gRPC connections used to send starts")
)

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

// Phase is the result for one target rate.
type Phase struct {
	TargetRate     float64 `json:"target_rate"`
	Started        int     `json:"started"`
	StartErrors    int     `json:"start_errors"`
	Rejected       int     `json:"rejected"` // RESOURCE_EXHAUSTED: refused by backpressure
	Measured       int     `json:"measured"` // runs scheduled after warmup
	Unfinished     int     `json:"unfinished"`
	Throughput     float64 `json:"throughput_per_sec"` // completions/s during the measured window
	P50ms          float64 `json:"p50_ms"`
	P90ms          float64 `json:"p90_ms"`
	P99ms          float64 `json:"p99_ms"`
	P999ms         float64 `json:"p999_ms"`
	MaxMs          float64 `json:"max_ms"`
	StartRPCp99ms  float64 `json:"start_rpc_p99_ms"`
	Sustained      bool    `json:"sustained"`
	SustainedNotes string  `json:"notes,omitempty"`
}

// Results is the file written for a benchmark run.
type Results struct {
	Label       string            `json:"label,omitempty"`
	When        string            `json:"when"`
	Commit      string            `json:"commit,omitempty"`
	Workflow    string            `json:"workflow"`
	Duration    string            `json:"duration_per_rate"`
	Warmup      string            `json:"warmup"`
	Environment map[string]string `json:"environment"`
	Phases      []Phase           `json:"phases"`
}

func main() {
	flag.Parse()
	var rates []float64
	for _, s := range strings.Split(*ratesF, ",") {
		r, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil || r <= 0 {
			log.Fatalf("bad rate %q", s)
		}
		rates = append(rates, r)
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, *dbURL)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	var clients []pb.RewindClient
	for i := 0; i < *conns; i++ {
		// Separate connections: one HTTP/2 connection would serialise frames.
		c, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatal(err)
		}
		defer c.Close()
		clients = append(clients, pb.NewRewindClient(c))
	}
	queues := strings.Split(*queue, ",")

	res := Results{Label: *label, When: time.Now().UTC().Format(time.RFC3339), Commit: os.Getenv("GIT_COMMIT"),
		Workflow: *workflow, Duration: duration.String(), Warmup: warmup.String(), Environment: environment()}
	for i, r := range rates {
		p := runPhase(ctx, clients, pool, queues, fmt.Sprintf("p%d-%d", i, time.Now().Unix()), r)
		log.Printf("rate %6.1f/s: throughput %6.1f/s  p50 %7.1fms  p99 %7.1fms  max %7.1fms  unfinished %d  rejected %d  errors %d  sustained=%v %s",
			r, p.Throughput, p.P50ms, p.P99ms, p.MaxMs, p.Unfinished, p.Rejected, p.StartErrors, p.Sustained, p.SustainedNotes)
		res.Phases = append(res.Phases, p)
	}
	if err := write(res); err != nil {
		log.Fatal(err)
	}
}

func runPhase(ctx context.Context, clients []pb.RewindClient, pool *pgxpool.Pool, queues []string, prefix string, rate float64) Phase {
	n := int(rate * duration.Seconds())
	interval := time.Duration(float64(time.Second) / rate)
	start := time.Now().Add(200 * time.Millisecond)
	var wg sync.WaitGroup
	var errs, rejected atomic.Int64
	rpc := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		intended := start.Add(time.Duration(i) * interval)
		wg.Add(1)
		go func(i int, intended time.Time) {
			defer wg.Done()
			time.Sleep(time.Until(intended))
			input := fmt.Sprintf(`{"n":%d,"t0":%d}`, i, intended.UnixNano())
			cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			_, err := clients[i%len(clients)].StartWorkflow(cctx, &pb.StartWorkflowRequest{
				WorkflowType: *workflow, RunId: fmt.Sprintf("%s-%07d", prefix, i), InputJson: input,
				TaskQueue: queues[i%len(queues)],
			})
			rpc[i] = time.Since(intended) // from the intended time, like the workflow latency
			if status.Code(err) == codes.ResourceExhausted {
				rejected.Add(1)
			} else if err != nil {
				if n := errs.Add(1); n <= 3 {
					log.Printf("start error (%d shown of first 3): %v", n, err)
				}
			}
		}(i, intended)
	}
	wg.Wait()
	end := start.Add(time.Duration(n) * interval)

	// Wait for the phase's runs to finish (bounded).
	deadline := time.Now().Add(*drain)
	for time.Now().Before(deadline) {
		var running int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM workflow_runs WHERE id LIKE $1 AND status = 'running'`, prefix+"-%").Scan(&running)
		if running == 0 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	measuredFrom := start.Add(*warmup)
	rows, err := pool.Query(ctx, `
		SELECT (input->>'t0')::bigint, status, completed_at FROM workflow_runs WHERE id LIKE $1`, prefix+"-%")
	if err != nil {
		log.Fatal(err)
	}
	var lat []float64
	p := Phase{TargetRate: rate, Started: n - int(errs.Load()) - int(rejected.Load()),
		StartErrors: int(errs.Load()), Rejected: int(rejected.Load())}
	completedInWindow := 0
	for rows.Next() {
		var t0 int64
		var status string
		var done *time.Time
		if err := rows.Scan(&t0, &status, &done); err != nil {
			log.Fatal(err)
		}
		intended := time.Unix(0, t0)
		if done != nil && !done.Before(measuredFrom) && !done.After(end) {
			completedInWindow++
		}
		if intended.Before(measuredFrom) {
			continue
		}
		p.Measured++
		if status != "completed" || done == nil {
			p.Unfinished++
			continue
		}
		lat = append(lat, float64(done.Sub(intended).Microseconds())/1000)
	}
	rows.Close()
	sort.Float64s(lat)
	p.P50ms, p.P90ms, p.P99ms, p.P999ms = pct(lat, 50), pct(lat, 90), pct(lat, 99), pct(lat, 99.9)
	if len(lat) > 0 {
		p.MaxMs = lat[len(lat)-1]
	}
	p.Throughput = float64(completedInWindow) / end.Sub(measuredFrom).Seconds()
	rpcs := make([]float64, 0, len(rpc))
	for _, d := range rpc {
		rpcs = append(rpcs, float64(d.Microseconds())/1000)
	}
	sort.Float64s(rpcs)
	p.StartRPCp99ms = pct(rpcs, 99)

	var notes []string
	if p.Unfinished > 0 {
		notes = append(notes, fmt.Sprintf("%d runs unfinished after %s drain", p.Unfinished, *drain))
	}
	if p.Rejected > 0 {
		notes = append(notes, fmt.Sprintf("%d starts rejected by backpressure", p.Rejected))
	}
	if p.StartErrors > 0 {
		notes = append(notes, fmt.Sprintf("%d start errors", p.StartErrors))
	}
	if p.Throughput < 0.95*rate {
		notes = append(notes, fmt.Sprintf("throughput below 95%% of target"))
	}
	p.Sustained = len(notes) == 0
	p.SustainedNotes = strings.Join(notes, "; ")
	return p
}

// pct is the nearest-rank percentile of sorted values.
func pct(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(q/100*float64(len(sorted)))) - 1
	rank = max(0, min(rank, len(sorted)-1))
	return math.Round(sorted[rank]*10) / 10
}

func environment() map[string]string {
	env := map[string]string{
		"go_runtime_cpus":    strconv.Itoa(runtime.NumCPU()),
		"workers":            os.Getenv("BENCH_WORKERS"),
		"worker_concurrency": os.Getenv("BENCH_WORKER_CONCURRENCY"),
	}
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(l, "model name") {
				env["cpu"] = strings.TrimSpace(strings.SplitN(l, ":", 2)[1])
				break
			}
		}
	}
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(l, "MemTotal") {
				env["memory"] = strings.Join(strings.Fields(l)[1:], " ")
				break
			}
		}
	}
	if b, err := os.ReadFile("/proc/version"); err == nil {
		env["kernel"] = strings.TrimSpace(string(b))
	}
	return env
}

func write(r Results) error {
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		return err
	}
	stamp := time.Now().UTC().Format("20060102-150405")
	name := "bench-" + stamp
	if r.Label != "" {
		name += "-" + r.Label
	}
	b, _ := json.MarshalIndent(r, "", "  ")
	if err := os.WriteFile(filepath.Join(*outDir, name+".json"), b, 0o644); err != nil {
		return err
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "# Benchmark %s %s\n\n", stamp, r.Label)
	fmt.Fprintf(&sb, "Workflow `%s` (3 trivial steps), %s per rate (first %s excluded), open-loop arrivals; "+
		"latency = completion (DB clock) minus intended start time.\n\n", r.Workflow, r.Duration, r.Warmup)
	fmt.Fprintf(&sb, "Environment: %s, %s CPUs visible, %s RAM, %s workers x %s concurrency. Commit %s.\n\n",
		r.Environment["cpu"], r.Environment["go_runtime_cpus"], r.Environment["memory"],
		r.Environment["workers"], r.Environment["worker_concurrency"], r.Commit)
	fmt.Fprintf(&sb, "| target/s | throughput/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | unfinished | rejected | sustained |\n")
	fmt.Fprintf(&sb, "|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--|\n")
	for _, p := range r.Phases {
		s := "yes"
		if !p.Sustained {
			s = "no — " + p.SustainedNotes
		}
		fmt.Fprintf(&sb, "| %.0f | %.1f | %.1f | %.1f | %.1f | %.1f | %.1f | %d | %d | %s |\n",
			p.TargetRate, p.Throughput, p.P50ms, p.P90ms, p.P99ms, p.P999ms, p.MaxMs, p.Unfinished, p.Rejected, s)
	}
	if err := os.WriteFile(filepath.Join(*outDir, name+".md"), []byte(sb.String()), 0o644); err != nil {
		return err
	}
	fmt.Print(sb.String())
	return nil
}
