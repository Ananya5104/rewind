package queue_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"rewind/internal/queue"
	"rewind/internal/testutil"
)

var noJitter = queue.Backoff{Base: 200 * time.Millisecond, Max: 10 * time.Second}

func TestEnqueueClaimComplete(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	q := queue.New(d.Pool, noJitter)

	id, err := q.Enqueue(ctx, "emails", map[string]string{"to": "a@example.com"}, queue.EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := q.Claim(ctx, "emails", "w1", time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].ID != id || jobs[0].Attempts != 1 {
		t.Fatalf("unexpected claim: %+v", jobs)
	}
	if string(jobs[0].Payload) != `{"to": "a@example.com"}` {
		t.Fatalf("payload = %s", jobs[0].Payload)
	}
	// Claimed: invisible to others while the lease is active.
	if again, _ := q.Claim(ctx, "emails", "w2", time.Minute, 10); len(again) != 0 {
		t.Fatalf("job claimed twice: %+v", again)
	}
	// Other queues are separate.
	if other, _ := q.Claim(ctx, "sms", "w2", time.Minute, 10); len(other) != 0 {
		t.Fatalf("claimed from the wrong queue: %+v", other)
	}
	if err := q.Complete(ctx, jobs[0]); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := d.Pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, id).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "done" {
		t.Fatalf("status = %s", status)
	}
	// Completing twice is rejected: the lease is gone.
	if err := q.Complete(ctx, jobs[0]); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("second complete: %v", err)
	}
}

func TestDelayedJobNotClaimedEarly(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	q := queue.New(d.Pool, noJitter)
	if _, err := q.Enqueue(ctx, "q", nil, queue.EnqueueOptions{Delay: 400 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if jobs, _ := q.Claim(ctx, "q", "w", time.Minute, 1); len(jobs) != 0 {
		t.Fatal("delayed job claimed before its run_at")
	}
	testutil.Eventually(t, 3*time.Second, "delayed job becomes claimable", func() (bool, error) {
		jobs, err := q.Claim(ctx, "q", "w", time.Minute, 1)
		return len(jobs) == 1, err
	})
}

// A worker whose lease expired must not be able to complete the job after
// another worker has claimed it: its token is stale.
func TestStaleLeaseCannotComplete(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	q := queue.New(d.Pool, noJitter)
	if _, err := q.Enqueue(ctx, "q", nil, queue.EnqueueOptions{}); err != nil {
		t.Fatal(err)
	}
	a, err := q.Claim(ctx, "q", "A", 200*time.Millisecond, 1)
	if err != nil || len(a) != 1 {
		t.Fatalf("claim A: %v %v", a, err)
	}
	var b []queue.Job
	testutil.Eventually(t, 3*time.Second, "B reclaims after A's lease expires", func() (bool, error) {
		var err error
		b, err = q.Claim(ctx, "q", "B", time.Minute, 1)
		return len(b) == 1, err
	})
	if b[0].LeaseToken <= a[0].LeaseToken {
		t.Fatalf("token did not increase: A=%d B=%d", a[0].LeaseToken, b[0].LeaseToken)
	}
	if b[0].Attempts != 2 {
		t.Fatalf("reclaim should count as attempt 2, got %d", b[0].Attempts)
	}
	if b[0].ClaimedAt.Before(a[0].LeaseExpiresAt) {
		t.Fatalf("B claimed at %v, before A's lease expired at %v", b[0].ClaimedAt, a[0].LeaseExpiresAt)
	}
	if err := q.Complete(ctx, a[0]); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale complete: want ErrLeaseLost, got %v", err)
	}
	if _, err := q.Fail(ctx, a[0], errors.New("x")); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale fail: want ErrLeaseLost, got %v", err)
	}
	if err := q.Complete(ctx, b[0]); err != nil {
		t.Fatal(err)
	}
}

func TestRetryWithBackoffThenDeadLetter(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	q := queue.New(d.Pool, noJitter)
	id, err := q.Enqueue(ctx, "q", map[string]int{"n": 1}, queue.EnqueueOptions{MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}

	for attempt := 1; attempt <= 3; attempt++ {
		var job queue.Job
		testutil.Eventually(t, 5*time.Second, fmt.Sprintf("attempt %d claimable", attempt), func() (bool, error) {
			jobs, err := q.Claim(ctx, "q", "w", time.Minute, 1)
			if len(jobs) == 1 {
				job = jobs[0]
			}
			return len(jobs) == 1, err
		})
		if job.Attempts != attempt {
			t.Fatalf("attempts = %d, want %d", job.Attempts, attempt)
		}
		dead, err := q.Fail(ctx, job, fmt.Errorf("boom %d", attempt))
		if err != nil {
			t.Fatal(err)
		}
		if attempt < 3 {
			if dead {
				t.Fatalf("dead-lettered early at attempt %d", attempt)
			}
			// The delay doubles: 200ms after attempt 1, 400ms after attempt 2.
			var delayMs float64
			if err := d.Pool.QueryRow(ctx,
				`SELECT extract(epoch FROM run_at - updated_at) * 1000 FROM jobs WHERE id = $1`, id).Scan(&delayMs); err != nil {
				t.Fatal(err)
			}
			want := float64(200 * (int(1) << (attempt - 1)))
			if delayMs < want-1 || delayMs > want+1 {
				t.Fatalf("attempt %d: retry delay = %.1fms, want %.0fms", attempt, delayMs, want)
			}
			if jobs, _ := q.Claim(ctx, "q", "w", time.Minute, 1); len(jobs) != 0 {
				t.Fatal("retry claimed before its backoff elapsed")
			}
		} else if !dead {
			t.Fatal("expected dead-letter after the final attempt")
		}
	}

	var n int
	_ = d.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE id = $1`, id).Scan(&n)
	if n != 0 {
		t.Fatal("dead job still in jobs table")
	}
	var lastErr string
	var attempts int
	if err := d.Pool.QueryRow(ctx, `SELECT last_error, attempts FROM dead_jobs WHERE id = $1`, id).Scan(&lastErr, &attempts); err != nil {
		t.Fatal(err)
	}
	if lastErr != "boom 3" || attempts != 3 {
		t.Fatalf("dead_jobs row: %q attempts=%d", lastErr, attempts)
	}
}

// A job whose worker keeps dying (lease expires) must not loop forever.
func TestExpiredLeaseOnFinalAttemptIsDeadLettered(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	q := queue.New(d.Pool, noJitter)
	id, _ := q.Enqueue(ctx, "q", nil, queue.EnqueueOptions{MaxAttempts: 2})
	for i := 0; i < 2; i++ {
		testutil.Eventually(t, 3*time.Second, "claim", func() (bool, error) {
			jobs, err := q.Claim(ctx, "q", "w", 100*time.Millisecond, 1)
			return len(jobs) == 1, err
		})
		// ...and never finish it, as if the worker crashed.
	}
	time.Sleep(150 * time.Millisecond)
	jobs, err := q.Claim(ctx, "q", "w", time.Minute, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 0 {
		t.Fatalf("exhausted job handed out again: %+v", jobs)
	}
	var reason string
	if err := d.Pool.QueryRow(ctx, `SELECT last_error FROM dead_jobs WHERE id = $1`, id).Scan(&reason); err != nil {
		t.Fatalf("job not in dead_jobs: %v", err)
	}
}

func TestBackoffDelay(t *testing.T) {
	b := queue.Backoff{Base: 100 * time.Millisecond, Max: time.Second}
	zero := func() float64 { return 0 }
	for n, want := range map[int]time.Duration{1: 100, 2: 200, 3: 400, 4: 800, 5: 1000, 60: 1000, 5000: 1000} {
		if got := b.Delay(n, zero); got != want*time.Millisecond {
			t.Errorf("Delay(%d) = %v, want %v", n, got, want*time.Millisecond)
		}
	}
	b.Jitter = true
	if got := b.Delay(3, zero); got != 200*time.Millisecond {
		t.Errorf("jittered lower bound = %v, want 200ms", got)
	}
	if got := b.Delay(3, func() float64 { return 0.999999 }); got < 399*time.Millisecond || got > 400*time.Millisecond {
		t.Errorf("jittered upper bound = %v, want ~400ms", got)
	}
}

// Many goroutines, each with their own connections, race to claim the same
// jobs. With leases long enough that none expire, every job must be claimed
// exactly once.
func TestConcurrentClaimersNeverShareAJob(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	q := queue.New(d.Pool, noJitter)
	const total = 2000
	if _, err := d.Pool.Exec(ctx, `INSERT INTO jobs (queue) SELECT 'q' FROM generate_series(1, $1)`, total); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	claimedBy := map[int64]string{}
	var dup []string
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			for {
				jobs, err := q.Claim(ctx, "q", name, time.Hour, 7)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					if prev, ok := claimedBy[j.ID]; ok {
						dup = append(dup, fmt.Sprintf("job %d: %s and %s", j.ID, prev, name))
					}
					claimedBy[j.ID] = name
				}
				mu.Unlock()
			}
		}(fmt.Sprintf("w%d", w))
	}
	wg.Wait()
	if len(dup) > 0 {
		t.Fatalf("%d jobs claimed twice, e.g. %s", len(dup), dup[0])
	}
	if len(claimedBy) != total {
		t.Fatalf("claimed %d jobs, want %d", len(claimedBy), total)
	}
}
