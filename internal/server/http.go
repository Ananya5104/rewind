package server

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"rewind/internal/engine"
)

// HTTPAPI is the small JSON API the debugger UI uses (browsers can't speak
// gRPC directly). It exposes the same engine operations as the gRPC API.
//
//	GET  /api/runs?status=&type=&limit=   list runs
//	GET  /api/runs/{id}                   run + full history
//	POST /api/runs                        {"workflow_type", "input", "task_queue"} -> {"run_id"}
//	POST /api/runs/{id}/fork              {"command_id": n, "output": <json>?} -> {"run_id"}
//	                                      ("output" present = edit that step's result)
//	POST /api/runs/{id}/signal            {"name", "payload"}
//	POST /api/runs/{id}/cancel            {"reason"}
//	POST /api/archive                     {"older_than_seconds"} -> {"archived"}
//	GET  /api/config                      what the UI should offer (public demo mode)
//
// With pub.Enabled, the write endpoints are guarded for use as a public demo
// (see PublicConfig). If uiDir is set, every other GET path serves the built UI (single-page app:
// unknown paths fall back to index.html).
func HTTPAPI(eng *engine.Engine, srv *Server, uiDir string, log *slog.Logger, pub PublicConfig) http.Handler {
	h := &httpAPI{eng: eng, store: eng.Store(), log: log, srv: srv, pub: pub}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/config", h.config)
	mux.HandleFunc("GET /api/runs", h.listRuns)
	mux.HandleFunc("POST /api/runs", h.startRun)
	mux.HandleFunc("GET /api/runs/{id}", h.getRun)
	mux.HandleFunc("POST /api/runs/{id}/fork", h.fork)
	mux.HandleFunc("POST /api/runs/{id}/signal", h.signal)
	mux.HandleFunc("POST /api/runs/{id}/cancel", h.cancel)
	mux.HandleFunc("POST /api/archive", h.archive)
	if uiDir != "" {
		mux.Handle("GET /", spa(uiDir))
	}
	if pub.Enabled {
		return newPublicGuard(pub).wrap(mux)
	}
	return mux
}

type httpAPI struct {
	eng   *engine.Engine
	store *engine.Store
	log   *slog.Logger
	srv   *Server // admission control and wake-ups
	pub   PublicConfig
}

func (h *httpAPI) config(w http.ResponseWriter, _ *http.Request) {
	cfg := map[string]any{"public": h.pub.Enabled}
	if h.pub.Enabled {
		cfg["workflows"] = h.pub.Workflows
	}
	writeJSON(w, http.StatusOK, cfg)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (h *httpAPI) fail(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, engine.ErrRunNotFound):
		code = http.StatusNotFound
	case errors.Is(err, engine.ErrInvalidFork), errors.Is(err, errBadRequest):
		code = http.StatusBadRequest
	case errors.Is(err, engine.ErrRunExists), errors.Is(err, engine.ErrRunFinished):
		code = http.StatusConflict
	case errors.Is(err, ErrOverloaded):
		code = http.StatusTooManyRequests
	default:
		h.log.Error("http api", "err", err)
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

var errBadRequest = errors.New("bad request")

func (h *httpAPI) listRuns(w http.ResponseWriter, r *http.Request) {
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	runs, err := h.store.ListRuns(r.Context(), r.URL.Query().Get("status"), r.URL.Query().Get("type"), limit)
	if err != nil {
		h.fail(w, err)
		return
	}
	if runs == nil {
		runs = []engine.Run{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}

func (h *httpAPI) getRun(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	run, err := h.store.GetRun(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	evs, err := h.store.History(r.Context(), id)
	if err != nil {
		h.fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": run, "events": evs})
}

func (h *httpAPI) startRun(w http.ResponseWriter, r *http.Request) {
	var body struct {
		WorkflowType string          `json:"workflow_type"`
		Input        json.RawMessage `json:"input"`
		TaskQueue    string          `json:"task_queue"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.WorkflowType == "" {
		h.fail(w, errors.Join(errBadRequest, errors.New("body must be {\"workflow_type\": ..., \"input\": ...}")))
		return
	}
	if len(body.Input) == 0 {
		body.Input = json.RawMessage("null")
	}
	release, err := h.srv.AdmitQueue(r.Context(), body.TaskQueue)
	if err != nil {
		h.fail(w, err)
		return
	}
	id, err := h.eng.Start(r.Context(), body.WorkflowType, body.Input, engine.StartOptions{TaskQueue: body.TaskQueue})
	release()
	if err != nil {
		h.fail(w, err)
		return
	}
	h.srv.Publish(r.Context(), id)
	writeJSON(w, http.StatusCreated, map[string]string{"run_id": id})
}

func (h *httpAPI) fork(w http.ResponseWriter, r *http.Request) {
	// Decode into a map so that "output": null (edit to null) is distinguishable
	// from no "output" key (re-run the step).
	var body map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		h.fail(w, errors.Join(errBadRequest, err))
		return
	}
	var cmd int
	if err := json.Unmarshal(body["command_id"], &cmd); err != nil {
		h.fail(w, errors.Join(errBadRequest, errors.New("command_id (integer) is required")))
		return
	}
	o := engine.ForkOptions{SourceRunID: r.PathValue("id"), AtCommand: cmd}
	if out, ok := body["output"]; ok {
		o.Output = out
	}
	release, err := h.srv.AdmitRun(r.Context(), o.SourceRunID)
	if err != nil {
		h.fail(w, err)
		return
	}
	id, err := h.store.ForkRun(r.Context(), o)
	release()
	if err != nil {
		h.fail(w, err)
		return
	}
	h.srv.Publish(r.Context(), id)
	writeJSON(w, http.StatusCreated, map[string]string{"run_id": id})
}

func (h *httpAPI) signal(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name    string          `json:"name"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Name == "" {
		h.fail(w, errors.Join(errBadRequest, errors.New("body must be {\"name\": ..., \"payload\": ...}")))
		return
	}
	id := r.PathValue("id")
	if err := h.store.SendSignal(r.Context(), id, body.Name, body.Payload); err != nil {
		h.fail(w, err)
		return
	}
	h.srv.Publish(r.Context(), id)
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (h *httpAPI) cancel(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Reason string `json:"reason"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		h.fail(w, errors.Join(errBadRequest, err))
		return
	}
	if body.Reason == "" {
		body.Reason = "cancelled from the UI"
	}
	id := r.PathValue("id")
	if err := h.eng.Cancel(r.Context(), id, body.Reason); err != nil {
		h.fail(w, err)
		return
	}
	h.srv.Publish(r.Context(), id)
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (h *httpAPI) archive(w http.ResponseWriter, r *http.Request) {
	var body struct {
		OlderThanSeconds int64 `json:"older_than_seconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		h.fail(w, errors.Join(errBadRequest, err))
		return
	}
	if body.OlderThanSeconds < 0 {
		h.fail(w, errors.Join(errBadRequest, errors.New("older_than_seconds must be >= 0")))
		return
	}
	total := 0
	for {
		n, err := h.store.ArchiveRuns(r.Context(), time.Duration(body.OlderThanSeconds)*time.Second, 1000)
		total += n
		if err != nil {
			h.fail(w, err)
			return
		}
		if n == 0 {
			break
		}
	}
	writeJSON(w, http.StatusOK, map[string]int{"archived": total})
}

// spa serves static files from dir, falling back to index.html for client-side routes.
func spa(dir string) http.Handler {
	fs := http.FileServer(http.Dir(dir))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := filepath.Join(dir, filepath.FromSlash(strings.TrimPrefix(r.URL.Path, "/")))
		if st, err := os.Stat(p); err != nil || st.IsDir() {
			if r.URL.Path != "/" {
				http.ServeFile(w, r, filepath.Join(dir, "index.html"))
				return
			}
		}
		fs.ServeHTTP(w, r)
	})
}
