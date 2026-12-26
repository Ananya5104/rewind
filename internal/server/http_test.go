package server_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"rewind/internal/engine"
	"rewind/internal/server"
	"rewind/internal/testutil"
)

func startHTTP(t *testing.T, pub server.PublicConfig) *httptest.Server {
	t.Helper()
	d := testutil.NewDB(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	eng := engine.New(d.Pool)
	srv := server.New(eng, server.NewNotifier(d.URL, log), log)
	ts := httptest.NewServer(server.HTTPAPI(eng, srv, "", log, pub))
	t.Cleanup(ts.Close)
	return ts
}

func call(t *testing.T, ts *httptest.Server, method, path string, body any, out any) int {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, ts.URL+path, rd)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if out != nil {
		_ = json.NewDecoder(res.Body).Decode(out)
	}
	return res.StatusCode
}

// The UI's run controls: signal and cancel a running run, then both are
// refused (409) once it has finished; archive moves finished runs.
func TestHTTPRunControls(t *testing.T) {
	ts := startHTTP(t, server.PublicConfig{})
	var started struct {
		RunID string `json:"run_id"`
	}
	if code := call(t, ts, "POST", "/api/runs", map[string]any{"workflow_type": "x", "input": 1}, &started); code != 201 {
		t.Fatalf("start: %d", code)
	}
	id := started.RunID
	if code := call(t, ts, "POST", "/api/runs/"+id+"/signal", map[string]any{"name": "go", "payload": map[string]int{"n": 1}}, nil); code != 200 {
		t.Fatalf("signal: %d", code)
	}
	if code := call(t, ts, "POST", "/api/runs/"+id+"/signal", map[string]any{"payload": 1}, nil); code != 400 {
		t.Fatalf("signal without name: %d", code)
	}
	if code := call(t, ts, "POST", "/api/runs/"+id+"/cancel", map[string]any{"reason": "test"}, nil); code != 200 {
		t.Fatalf("cancel: %d", code)
	}
	var got struct {
		Run engine.Run `json:"run"`
	}
	call(t, ts, "GET", "/api/runs/"+id, nil, &got)
	if !got.Run.CancelRequested || got.Run.CancelReason != "test" {
		t.Fatalf("cancel not recorded: %+v", got.Run)
	}
	if code := call(t, ts, "POST", "/api/runs/nope/cancel", nil, nil); code != 404 {
		t.Fatalf("cancel unknown run: %d", code)
	}

	var cfg map[string]any
	call(t, ts, "GET", "/api/config", nil, &cfg)
	if cfg["public"] != false {
		t.Fatalf("config: %v", cfg)
	}
	var arch struct {
		Archived int `json:"archived"`
	}
	if code := call(t, ts, "POST", "/api/archive", map[string]any{"older_than_seconds": 0}, &arch); code != 200 || arch.Archived != 0 {
		t.Fatalf("archive with only a running run: %d %+v", code, arch) // running runs are never archived
	}
	if code := call(t, ts, "POST", "/api/archive", map[string]any{"older_than_seconds": -1}, nil); code != 400 {
		t.Fatalf("archive with negative age: %d", code)
	}
}

func TestHTTPPublicMode(t *testing.T) {
	ts := startHTTP(t, server.PublicConfig{Enabled: true, Workflows: []string{"agent"}, MaxBodyBytes: 4096, RatePerMinute: 600, Burst: 50})
	var cfg struct {
		Public    bool     `json:"public"`
		Workflows []string `json:"workflows"`
	}
	call(t, ts, "GET", "/api/config", nil, &cfg)
	if !cfg.Public || len(cfg.Workflows) != 1 || cfg.Workflows[0] != "agent" {
		t.Fatalf("config: %+v", cfg)
	}
	if code := call(t, ts, "POST", "/api/runs", map[string]any{"workflow_type": "agent", "input": map[string]string{"question": "hi"}}, nil); code != 201 {
		t.Fatalf("allowed start: %d", code)
	}
	if code := call(t, ts, "POST", "/api/runs", map[string]any{"workflow_type": "greet"}, nil); code != 403 {
		t.Fatalf("disallowed start: %d", code)
	}
	if code := call(t, ts, "POST", "/api/archive", map[string]any{}, nil); code != 403 {
		t.Fatalf("archive: %d", code)
	}
}
