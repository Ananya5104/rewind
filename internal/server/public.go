package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PublicConfig turns the HTTP API into something safe to put on the open
// internet as a demo: anyone can start the allowed workflows and fork runs,
// but writes are rate limited per client, bodies are capped, starting other
// workflow types is refused, and bulk operations (archive) are disabled.
//
// It does not authenticate anyone. It is meant for a demo stack whose worker
// runs the mock LLM, so the worst a visitor can do is use their share of CPU.
type PublicConfig struct {
	Enabled bool
	// Workflows that visitors may start. Forks, signals and cancels are
	// allowed on any run (a fork re-runs the source's workflow type).
	Workflows []string
	// MaxBodyBytes caps every request body.
	MaxBodyBytes int64
	// RatePerMinute and Burst bound write requests (POST) per client IP.
	RatePerMinute float64
	Burst         float64
	// TrustProxy uses the first X-Forwarded-For address as the client IP.
	// Set it only behind a proxy that overwrites that header.
	TrustProxy bool
}

// PublicConfigFromEnv reads REWIND_PUBLIC_MODE and friends (see README).
func PublicConfigFromEnv() PublicConfig {
	c := PublicConfig{
		Enabled:       envBool("REWIND_PUBLIC_MODE"),
		Workflows:     []string{"agent", "greet"},
		MaxBodyBytes:  16 << 10,
		RatePerMinute: 20,
		Burst:         10,
		TrustProxy:    envBool("REWIND_TRUST_PROXY"),
	}
	if v := os.Getenv("REWIND_PUBLIC_WORKFLOWS"); v != "" {
		c.Workflows = nil
		for w := range strings.SplitSeq(v, ",") {
			if w = strings.TrimSpace(w); w != "" {
				c.Workflows = append(c.Workflows, w)
			}
		}
	}
	if f, err := strconv.ParseFloat(os.Getenv("REWIND_PUBLIC_RATE_PER_MIN"), 64); err == nil && f > 0 {
		c.RatePerMinute = f
	}
	if f, err := strconv.ParseFloat(os.Getenv("REWIND_PUBLIC_BURST"), 64); err == nil && f >= 1 {
		c.Burst = f
	}
	return c
}

func envBool(k string) bool {
	b, _ := strconv.ParseBool(os.Getenv(k))
	return b
}

// publicGuard enforces PublicConfig in front of the HTTP API.
type publicGuard struct {
	cfg     PublicConfig
	limiter *ipLimiter
}

func newPublicGuard(cfg PublicConfig) *publicGuard {
	return &publicGuard{cfg: cfg, limiter: newIPLimiter(cfg.RatePerMinute/60, cfg.Burst, time.Now)}
}

func (g *publicGuard) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet || r.Method == http.MethodHead || !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/api/archive" {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "archiving is disabled in the public demo"})
			return
		}
		if !g.limiter.allow(g.clientIP(r)) {
			w.Header().Set("Retry-After", "10")
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "too many requests from your address; try again in a few seconds"})
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, g.cfg.MaxBodyBytes))
		if err != nil {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/api/runs" {
			var b struct {
				WorkflowType string `json:"workflow_type"`
				TaskQueue    string `json:"task_queue"`
			}
			_ = json.Unmarshal(body, &b)
			if !slices.Contains(g.cfg.Workflows, b.WorkflowType) {
				writeJSON(w, http.StatusForbidden, map[string]string{
					"error": "the public demo can only start: " + strings.Join(g.cfg.Workflows, ", ")})
				return
			}
			if b.TaskQueue != "" && b.TaskQueue != "default" {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "the public demo only uses the default task queue"})
				return
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		next.ServeHTTP(w, r)
	})
}

func (g *publicGuard) clientIP(r *http.Request) string {
	if g.cfg.TrustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			first, _, _ := strings.Cut(xff, ",")
			if ip := strings.TrimSpace(first); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// ipLimiter is a token bucket per client address. Idle buckets are dropped
// so the map cannot grow without bound.
type ipLimiter struct {
	mu      sync.Mutex
	rate    float64 // tokens per second
	burst   float64
	now     func() time.Time
	buckets map[string]*bucket
	swept   time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func newIPLimiter(rate, burst float64, now func() time.Time) *ipLimiter {
	return &ipLimiter{rate: rate, burst: burst, now: now, buckets: map[string]*bucket{}, swept: now()}
}

func (l *ipLimiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if now.Sub(l.swept) > time.Minute {
		full := time.Duration(l.burst / l.rate * float64(time.Second))
		for k, b := range l.buckets {
			if now.Sub(b.last) > full {
				delete(l.buckets, k)
			}
		}
		l.swept = now
	}
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	b.tokens = min(l.burst, b.tokens+now.Sub(b.last).Seconds()*l.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}
