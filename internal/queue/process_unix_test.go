//go:build unix

// These tests run workers as real OS processes and kill them with signals.
// They need a Unix system; ./scripts/test-go.sh runs them in a Linux container.

package queue_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"rewind/internal/queue"
	"rewind/internal/testutil"
)

func startWorker(t *testing.T, bin, url string, env map[string]string, args ...string) (*exec.Cmd, *bufio.Scanner) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), "DATABASE_URL="+url)
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	cmd.Stderr = os.Stderr
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return cmd, bufio.NewScanner(out)
}

func readLine(t *testing.T, sc *bufio.Scanner, timeout time.Duration) string {
	t.Helper()
	ch := make(chan string, 1)
	go func() {
		if sc.Scan() {
			ch <- sc.Text()
		} else {
			ch <- ""
		}
	}()
	select {
	case l := <-ch:
		return l
	case <-time.After(timeout):
		t.Fatalf("no output from worker within %s", timeout)
		return ""
	}
}

// Done-when check for step 0: a job held by a worker killed with kill -9 is
// not handed to anyone while the dead worker's lease is active, and is picked
// up once the lease expires.
func TestKilledWorkerJobIsReclaimedAfterLeaseExpiry(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	bin := testutil.BuildBinary(t, "internal/testprocs/queueworker")
	q := queue.New(d.Pool, noJitter)
	id, err := q.Enqueue(ctx, "q", nil, queue.EnqueueOptions{})
	if err != nil {
		t.Fatal(err)
	}

	const lease = 2 * time.Second
	cmd, out := startWorker(t, bin, d.URL, map[string]string{
		"QUEUE": "q", "LEASE_MS": fmt.Sprint(lease.Milliseconds()), "WORKER_NAME": "victim",
	}, "hang")
	line := readLine(t, out, 30*time.Second)
	var gotID, token int64
	if _, err := fmt.Sscanf(line, "CLAIMED %d %d", &gotID, &token); err != nil || gotID != id {
		t.Fatalf("unexpected worker output %q (%v)", line, err)
	}
	var expiresAt time.Time
	if err := d.Pool.QueryRow(ctx, `SELECT lease_expires_at FROM jobs WHERE id = $1`, id).Scan(&expiresAt); err != nil {
		t.Fatal(err)
	}

	// kill -9: no deferred code, no cleanup, no chance to release the lease.
	if err := syscall.Kill(cmd.Process.Pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()

	// While the lease is active, nobody may claim the job. Keep trying until
	// shortly before the expiry.
	for {
		var dbNow time.Time
		_ = d.Pool.QueryRow(ctx, `SELECT now()`).Scan(&dbNow)
		if dbNow.After(expiresAt.Add(-200 * time.Millisecond)) {
			break
		}
		jobs, err := q.Claim(ctx, "q", "rescuer", time.Minute, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(jobs) != 0 {
			t.Fatalf("job reclaimed at %v while dead worker's lease was active until %v", jobs[0].ClaimedAt, expiresAt)
		}
		time.Sleep(50 * time.Millisecond)
	}

	var rescued queue.Job
	testutil.Eventually(t, 10*time.Second, "job reclaimed after lease expiry", func() (bool, error) {
		jobs, err := q.Claim(ctx, "q", "rescuer", time.Minute, 1)
		if len(jobs) == 1 {
			rescued = jobs[0]
		}
		return len(jobs) == 1, err
	})
	if rescued.ID != id || rescued.Attempts != 2 || rescued.LeaseToken <= token {
		t.Fatalf("unexpected rescue claim: %+v (victim token %d)", rescued, token)
	}
	if rescued.ClaimedAt.Before(expiresAt) {
		t.Fatalf("reclaimed at %v, before lease expiry %v", rescued.ClaimedAt, expiresAt)
	}
	if err := q.Complete(ctx, rescued); err != nil {
		t.Fatal(err)
	}
}

// Done-when check for step 0: several worker processes run at once over the
// same queue. Some jobs deliberately overrun their lease, so they really are
// claimed more than once; the audit log proves that no claim ever started
// while a previous claim's lease on the same job was still active, and every
// job ends up done exactly once.
func TestWorkerProcessesNeverOverlapLeases(t *testing.T) {
	ctx := context.Background()
	d := testutil.NewDB(t)
	bin := testutil.BuildBinary(t, "internal/testprocs/queueworker")
	if _, err := d.Pool.Exec(ctx, `CREATE TABLE claim_audit (
		job_id bigint, token bigint, worker text, claimed_at timestamptz, lease_expires_at timestamptz)`); err != nil {
		t.Fatal(err)
	}
	const total = 1500
	if _, err := d.Pool.Exec(ctx, `INSERT INTO jobs (queue) SELECT 'q' FROM generate_series(1, $1)`, total); err != nil {
		t.Fatal(err)
	}

	const workers = 6
	var cmds []*exec.Cmd
	for i := 0; i < workers; i++ {
		cmd, out := startWorker(t, bin, d.URL, map[string]string{
			"QUEUE": "q", "LEASE_MS": "300", "WORKER_NAME": fmt.Sprintf("p%d", i), "CONCURRENCY": "8",
			// Every 50th job sleeps past its lease on its first attempt.
			"SLOW_EVERY": "50", "SLOW_MS": "600",
		}, "work")
		if l := readLine(t, out, 30*time.Second); l != "READY" {
			t.Fatalf("worker %d said %q", i, l)
		}
		cmds = append(cmds, cmd)
	}

	testutil.Eventually(t, 60*time.Second, "all jobs done", func() (bool, error) {
		var n int
		err := d.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status = 'done'`).Scan(&n)
		return n == total, err
	})
	for _, c := range cmds {
		_ = c.Process.Signal(syscall.SIGTERM)
	}

	// Every job was claimed at least once and finished exactly once.
	var dead, claimedJobs, multi, workersSeen int
	_ = d.Pool.QueryRow(ctx, `SELECT count(*) FROM dead_jobs`).Scan(&dead)
	_ = d.Pool.QueryRow(ctx, `SELECT count(DISTINCT job_id), count(DISTINCT worker) FROM claim_audit`).Scan(&claimedJobs, &workersSeen)
	_ = d.Pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT job_id FROM claim_audit GROUP BY job_id HAVING count(*) > 1) s`).Scan(&multi)
	if dead != 0 || claimedJobs != total {
		t.Fatalf("dead=%d claimedJobs=%d", dead, claimedJobs)
	}
	if workersSeen != workers {
		t.Fatalf("only %d of %d workers claimed anything", workersSeen, workers)
	}
	if multi == 0 {
		t.Fatal("no job was ever re-claimed; the test did not exercise lease expiry")
	}

	// The core property: for each job, consecutive claims (ordered by token)
	// never overlap. A later claim starts at or after the earlier lease ends.
	rows, err := d.Pool.Query(ctx, `
		SELECT job_id, token, claimed_at, prev_expires FROM (
			SELECT job_id, token, claimed_at,
			       lag(lease_expires_at) OVER (PARTITION BY job_id ORDER BY token) AS prev_expires
			FROM claim_audit) s
		WHERE prev_expires IS NOT NULL AND claimed_at < prev_expires`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var job, tok int64
		var at, prev time.Time
		_ = rows.Scan(&job, &tok, &at, &prev)
		t.Errorf("job %d claimed (token %d) at %v while previous lease ran until %v", job, tok, at, prev)
	}
	t.Logf("%d jobs, %d workers, %d jobs re-claimed after lease expiry, 0 overlaps", total, workers, multi)
}
