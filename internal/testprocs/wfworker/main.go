// Command wfworker is a test helper: a workflow worker run as a separate OS
// process so tests can kill (SIGKILL) or freeze (SIGSTOP) it. Not part of the
// product.
//
// It registers the "five" workflow: five steps, each of which
//   - counts its own execution in step_executions (deliberately NOT idempotent,
//     so tests can see re-executions), and
//   - performs a "side effect" into side_effects keyed by the step's
//     idempotency key (idempotent, so duplicates collapse).
//
// PAUSE_AT controls where the process stops and waits to be killed:
//
//	"k"      after step k's result is saved, before step k+1 starts (k = 0..5)
//	"mid:k"  inside step k, after its side effect, before its result is saved
//
// When it pauses it prints "PAUSED <where>" on stdout.
//
// HOLD_AT / HOLD_MS: at the same kind of point, print "AT <where>" and sleep
// HOLD_MS, then continue normally. Used by the SIGSTOP test to freeze a worker
// in the middle of a step, and to keep a second worker busy inside a step.
//
// Log lines (slog text format) also go to stdout so tests can wait for them.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"rewind/internal/db"
	"rewind/internal/engine"
)

var (
	pauseAt = os.Getenv("PAUSE_AT")
	holdAt  = os.Getenv("HOLD_AT")
)

func pause(where string) {
	if pauseAt == where {
		fmt.Printf("PAUSED %s\n", where)
		select {}
	}
	if holdAt == where {
		ms, _ := strconv.Atoi(os.Getenv("HOLD_MS"))
		fmt.Printf("AT %s\n", where)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func five(pool *pgxpool.Pool) engine.WorkflowFunc {
	return func(ctx *engine.Context, input json.RawMessage) (any, error) {
		var in struct {
			Prefix string `json:"prefix"`
		}
		if err := json.Unmarshal(input, &in); err != nil {
			return nil, err
		}
		acc := in.Prefix
		for i := 1; i <= 5; i++ {
			pause(strconv.Itoa(i - 1))
			prev := acc
			out, err := engine.Step(ctx, fmt.Sprintf("step-%d", i), func(c context.Context, info engine.StepInfo) (string, error) {
				if _, err := pool.Exec(c, `
					INSERT INTO step_executions (run_id, step, n) VALUES ($1, $2, 1)
					ON CONFLICT (run_id, step) DO UPDATE SET n = step_executions.n + 1`, info.RunID, i); err != nil {
					return "", err
				}
				if _, err := pool.Exec(c, `
					INSERT INTO side_effects (idempotency_key, run_id, step) VALUES ($1, $2, $3)
					ON CONFLICT (idempotency_key) DO NOTHING`, info.IdempotencyKey(), info.RunID, i); err != nil {
					return "", err
				}
				pause(fmt.Sprintf("mid:%d", i))
				return fmt.Sprintf("%s>%d", prev, i), nil
			})
			if err != nil {
				return nil, err
			}
			acc = out
		}
		pause("5")
		return acc, nil
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	pool, err := db.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	leaseMs, _ := strconv.Atoi(os.Getenv("LEASE_MS"))
	if leaseMs == 0 {
		leaseMs = 1000
	}
	w := &engine.Worker{
		Engine:    engine.New(pool),
		TaskQueue: "default",
		Name:      os.Getenv("WORKER_NAME"),
		Workflows: map[string]engine.WorkflowFunc{"five": five(pool)},
		Lease:     time.Duration(leaseMs) * time.Millisecond,
		Poll:      20 * time.Millisecond,
		Logger:    slog.New(slog.NewTextHandler(os.Stdout, nil)),
	}
	fmt.Println("READY")
	if err := w.Run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
