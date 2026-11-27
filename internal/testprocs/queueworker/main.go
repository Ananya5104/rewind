// Command queueworker is a test helper: a queue worker run as a separate OS
// process so the tests can kill it with real signals. Not part of the product.
//
// Modes (first argument):
//
//	hang   claim one job, print "CLAIMED <id> <token>", then block forever
//	work   process jobs until SIGTERM, writing every claim to claim_audit
//
// Configuration comes from environment variables: DATABASE_URL, QUEUE,
// LEASE_MS, WORKER_NAME, CONCURRENCY, SLOW_EVERY (every Nth job id sleeps
// longer than its lease on its first attempt), SLOW_MS.
package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"rewind/internal/db"
	"rewind/internal/queue"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	pool, err := db.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		fatal(err)
	}
	q := queue.New(pool, queue.Backoff{Base: 50 * time.Millisecond, Max: time.Second})
	lease := time.Duration(envInt("LEASE_MS", 2000)) * time.Millisecond
	name := os.Getenv("WORKER_NAME")
	queueName := os.Getenv("QUEUE")

	switch os.Args[1] {
	case "hang":
		for {
			jobs, err := q.Claim(ctx, queueName, name, lease, 1)
			if err != nil {
				fatal(err)
			}
			if len(jobs) == 1 {
				fmt.Printf("CLAIMED %d %d\n", jobs[0].ID, jobs[0].LeaseToken)
				select {} // hang until killed
			}
			time.Sleep(20 * time.Millisecond)
		}

	case "work":
		slowEvery := int64(envInt("SLOW_EVERY", 0))
		slow := time.Duration(envInt("SLOW_MS", 0)) * time.Millisecond
		w := &queue.Worker{
			Queue:        q,
			QueueName:    queueName,
			Name:         name,
			Lease:        lease,
			Concurrency:  envInt("CONCURRENCY", 4),
			PollInterval: 10 * time.Millisecond,
			Handler: func(ctx context.Context, job queue.Job) error {
				if _, err := pool.Exec(ctx, `
					INSERT INTO claim_audit (job_id, token, worker, claimed_at, lease_expires_at)
					VALUES ($1, $2, $3, $4, $5)`,
					job.ID, job.LeaseToken, name, job.ClaimedAt, job.LeaseExpiresAt); err != nil {
					return err
				}
				if slowEvery > 0 && job.ID%slowEvery == 0 && job.Attempts == 1 {
					time.Sleep(slow) // overrun the lease on purpose
				} else {
					time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond)
				}
				return nil
			},
		}
		fmt.Println("READY")
		if err := w.Run(ctx); err != nil {
			fatal(err)
		}
	default:
		fatal(fmt.Errorf("unknown mode %q", os.Args[1]))
	}
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			fatal(err)
		}
		return n
	}
	return def
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "queueworker:", err)
	os.Exit(1)
}
