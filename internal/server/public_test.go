package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIPLimiterRefillsAndIsPerKey(t *testing.T) {
	now := time.Unix(0, 0)
	l := newIPLimiter(1, 3, func() time.Time { return now }) // 1 token/s, burst 3
	for i := range 3 {
		if !l.allow("a") {
			t.Fatalf("request %d within burst was refused", i)
		}
	}
	if l.allow("a") {
		t.Fatal("request over burst was allowed")
	}
	if !l.allow("b") {
		t.Fatal("another client was limited by a's bucket")
	}
	now = now.Add(1500 * time.Millisecond)
	if !l.allow("a") {
		t.Fatal("bucket did not refill")
	}
	if l.allow("a") {
		t.Fatal("refilled more than elapsed time allows")
	}
	now = now.Add(time.Hour)
	l.allow("c") // triggers the sweep
	if _, ok := l.buckets["a"]; ok {
		t.Fatal("idle bucket was not swept")
	}
}

func TestPublicGuard(t *testing.T) {
	var reached []string
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		reached = append(reached, r.Method+" "+r.URL.Path+" "+string(b))
		w.WriteHeader(http.StatusOK)
	})
	g := newPublicGuard(PublicConfig{
		Enabled: true, Workflows: []string{"agent"}, MaxBodyBytes: 64, RatePerMinute: 60, Burst: 4,
	})
	h := g.wrap(next)
	do := func(method, path, body, ip string) int {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.RemoteAddr = ip + ":1234"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}

	cases := []struct {
		name, method, path, body, ip string
		want                         int
	}{
		{"allowed workflow", "POST", "/api/runs", `{"workflow_type":"agent","input":{}}`, "1.1.1.1", 200},
		{"other workflow", "POST", "/api/runs", `{"workflow_type":"evil"}`, "1.1.1.2", 403},
		{"other queue", "POST", "/api/runs", `{"workflow_type":"agent","task_queue":"x"}`, "1.1.1.3", 403},
		{"archive disabled", "POST", "/api/archive", `{}`, "1.1.1.4", 403},
		{"body too large", "POST", "/api/runs/x/fork", `{"command_id":1,"output":"` + strings.Repeat("x", 100) + `"}`, "1.1.1.5", 413},
		{"fork passes, body intact", "POST", "/api/runs/x/fork", `{"command_id":1}`, "1.1.1.6", 200},
		{"reads not limited", "GET", "/api/runs", ``, "1.1.1.7", 200},
	}
	for _, c := range cases {
		if got := do(c.method, c.path, c.body, c.ip); got != c.want {
			t.Errorf("%s: got %d, want %d", c.name, got, c.want)
		}
	}
	if len(reached) != 3 || reached[1] != `POST /api/runs/x/fork {"command_id":1}` {
		t.Fatalf("unexpected requests reached the API: %q", reached)
	}

	for i := range 4 {
		if code := do("POST", "/api/runs/x/cancel", `{}`, "9.9.9.9"); code != 200 {
			t.Fatalf("request %d within burst: %d", i, code)
		}
	}
	if code := do("POST", "/api/runs/x/cancel", `{}`, "9.9.9.9"); code != http.StatusTooManyRequests {
		t.Fatalf("request over burst: got %d, want 429", code)
	}
	for range 50 {
		if code := do("GET", "/api/runs", ``, "9.9.9.9"); code != 200 {
			t.Fatal("reads were rate limited")
		}
	}
}

func TestClientIPTrustProxy(t *testing.T) {
	r := httptest.NewRequest("POST", "/api/runs", nil)
	r.RemoteAddr = "10.0.0.1:5555"
	r.Header.Set("X-Forwarded-For", "203.0.113.7, 10.0.0.1")
	if ip := (&publicGuard{cfg: PublicConfig{}}).clientIP(r); ip != "10.0.0.1" {
		t.Errorf("without TrustProxy: got %s", ip)
	}
	if ip := (&publicGuard{cfg: PublicConfig{TrustProxy: true}}).clientIP(r); ip != "203.0.113.7" {
		t.Errorf("with TrustProxy: got %s", ip)
	}
}
