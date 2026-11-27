// Package testutil gives each test its own freshly migrated Postgres database.
package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"rewind/internal/db"
)

// DefaultAdminURL points at the postgres-test service from docker-compose.test.yml
// as seen from the host.
const DefaultAdminURL = "postgres://rewind:rewind@localhost:15432/postgres?sslmode=disable"

// AdminURL returns the URL of a database the tests may use to CREATE/DROP
// throwaway databases.
func AdminURL() string {
	if u := os.Getenv("REWIND_TEST_DATABASE_URL"); u != "" {
		return u
	}
	return DefaultAdminURL
}

// DB is an isolated, migrated database that is dropped when the test ends.
type DB struct {
	Pool *pgxpool.Pool
	URL  string
}

// NewDB creates a new database with a random name, applies all migrations and
// registers cleanup. It fails the test if Postgres is not reachable: these are
// integration tests, and silently skipping them would hide that nothing ran.
func NewDB(t testing.TB) *DB {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	admin, err := pgx.Connect(ctx, AdminURL())
	if err != nil {
		t.Fatalf("connect to test postgres at %s: %v (start it with ./scripts/test-go.sh or "+
			"docker compose -f docker-compose.test.yml up -d postgres-test)", AdminURL(), err)
	}
	defer admin.Close(ctx)

	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "t_" + hex.EncodeToString(b[:])
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}

	u, err := url.Parse(AdminURL())
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	q := u.Query()
	q.Set("pool_max_conns", "40")
	u.RawQuery = q.Encode()
	dbURL := u.String()

	pool, err := db.Connect(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		admin, err := pgx.Connect(ctx, AdminURL())
		if err != nil {
			return
		}
		defer admin.Close(ctx)
		_, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	return &DB{Pool: pool, URL: dbURL}
}

// BuildBinary compiles the Go package at pkg (an import path inside this
// module, e.g. "internal/testprocs/queueworker") into a temp dir and returns
// the binary path. Crash tests run workers as separate OS processes so that
// they can be killed with real signals.
func BuildBinary(t testing.TB, pkg string) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), filepath.Base(pkg))
	if runtime.GOOS == "windows" {
		out += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", out, "rewind/"+pkg)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", pkg, err, b)
	}
	return out
}

// Eventually polls cond until it returns true or the timeout passes.
func Eventually(t testing.TB, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, err := cond()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for: %s", timeout, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
