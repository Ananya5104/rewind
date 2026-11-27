// Package server exposes the engine over gRPC. It owns the database: workers
// and clients only ever talk to the server. Workers run the replay logic in
// their SDK; every write they ask for is fenced by the server.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "rewind/gen/rewindv1"
	"rewind/internal/engine"
	"rewind/internal/queue"
)

// Server implements the Rewind gRPC service.
type Server struct {
	pb.UnimplementedRewindServer
	eng      *engine.Engine
	store    *engine.Store
	q        *queue.Queue
	notifier *Notifier
	log      *slog.Logger

	// Admission is optional backpressure for starts and forks (nil = none).
	Admission *Admission

	// PollFallback is how often a waiting PollTask re-checks the queue when no
	// notification arrives (needed for timers and retries coming due).
	PollFallback time.Duration
}

// New returns a Server.
func New(eng *engine.Engine, notifier *Notifier, log *slog.Logger) *Server {
	return &Server{
		eng: eng, store: eng.Store(), notifier: notifier, log: log,
		q:            queue.New(eng.Store().Pool(), queue.Backoff{Base: 500 * time.Millisecond, Max: time.Minute, Jitter: true}),
		PollFallback: 500 * time.Millisecond,
	}
}

const rfc3339 = time.RFC3339Nano

func fmtTime(t time.Time) string { return t.UTC().Format(rfc3339) }

func runToPB(r engine.Run) *pb.Run {
	out := &pb.Run{
		Id: r.ID, WorkflowType: r.WorkflowType, TaskQueue: r.TaskQueue, InputJson: string(r.Input),
		Status: r.Status, ResultJson: string(r.Result), Error: r.Error,
		CancelRequested: r.CancelRequested, CancelReason: r.CancelReason,
		CreatedAt: fmtTime(r.CreatedAt), UpdatedAt: fmtTime(r.UpdatedAt),
	}
	if r.CompletedAt != nil {
		out.CompletedAt = fmtTime(*r.CompletedAt)
	}
	out.Archived = r.Archived
	out.ForkedFrom = r.ForkedFrom
	out.ForkedAtCommand = -1
	if r.ForkedAtCommand != nil {
		out.ForkedAtCommand = int32(*r.ForkedAtCommand)
	}
	return out
}

func eventToPB(e engine.Event) *pb.Event {
	out := &pb.Event{Seq: int32(e.Seq), Type: string(e.Type), CommandId: -1, Name: e.Name,
		PayloadJson: string(e.Payload), CreatedAt: fmtTime(e.CreatedAt)}
	if e.CommandID != nil {
		out.CommandId = int32(*e.CommandID)
	}
	if e.LeaseToken != nil {
		out.LeaseToken = *e.LeaseToken
	}
	if e.SourceRunID != nil {
		out.SourceRunId = *e.SourceRunID
	}
	if e.SourceSeq != nil {
		out.SourceSeq = int32(*e.SourceSeq)
	}
	out.Edited = e.Edited
	return out
}

// toStatus maps engine errors to gRPC status codes that SDKs act on:
// FAILED_PRECONDITION "lease lost" means drop the task; UNAVAILABLE/INTERNAL
// mean retry.
func (s *Server) toStatus(op string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, queue.ErrLeaseLost):
		return status.Error(codes.FailedPrecondition, "lease lost")
	case errors.Is(err, engine.ErrHistoryConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, engine.ErrRunNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, engine.ErrRunExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, ErrOverloaded):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, engine.ErrInvalidFork):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, engine.ErrRunFinished):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	s.log.Error(op+" failed", "err", err)
	return status.Error(codes.Unavailable, op+": "+err.Error())
}

func validJSON(s, what string) (json.RawMessage, error) {
	if s == "" {
		s = "null"
	}
	if !json.Valid([]byte(s)) {
		return nil, status.Errorf(codes.InvalidArgument, "%s is not valid JSON", what)
	}
	return json.RawMessage(s), nil
}

// --- client API ---

func (s *Server) StartWorkflow(ctx context.Context, req *pb.StartWorkflowRequest) (*pb.StartWorkflowResponse, error) {
	if req.WorkflowType == "" {
		return nil, status.Error(codes.InvalidArgument, "workflow_type is required")
	}
	input, err := validJSON(req.InputJson, "input_json")
	if err != nil {
		return nil, err
	}
	release, err := s.Admission.Admit(ctx, queueOr(req.TaskQueue))
	if err != nil {
		return nil, s.toStatus("start", err)
	}
	id, err := s.eng.Start(ctx, req.WorkflowType, input, engine.StartOptions{ID: req.RunId, TaskQueue: req.TaskQueue})
	release()
	if err != nil {
		return nil, s.toStatus("start", err)
	}
	s.notifier.Publish(queueOr(req.TaskQueue), 1)
	return &pb.StartWorkflowResponse{RunId: id}, nil
}

func (s *Server) SignalWorkflow(ctx context.Context, req *pb.SignalWorkflowRequest) (*pb.SignalWorkflowResponse, error) {
	payload, err := validJSON(req.PayloadJson, "payload_json")
	if err != nil {
		return nil, err
	}
	if err := s.store.SendSignal(ctx, req.RunId, req.Name, payload); err != nil {
		return nil, s.toStatus("signal", err)
	}
	s.publishRun(ctx, req.RunId)
	return &pb.SignalWorkflowResponse{}, nil
}

func (s *Server) CancelWorkflow(ctx context.Context, req *pb.CancelWorkflowRequest) (*pb.CancelWorkflowResponse, error) {
	if err := s.eng.Cancel(ctx, req.RunId, req.Reason); err != nil {
		return nil, s.toStatus("cancel", err)
	}
	s.publishRun(ctx, req.RunId)
	return &pb.CancelWorkflowResponse{}, nil
}

func (s *Server) GetRun(ctx context.Context, req *pb.GetRunRequest) (*pb.GetRunResponse, error) {
	r, err := s.store.GetRun(ctx, req.RunId)
	if err != nil {
		return nil, s.toStatus("get run", err)
	}
	return &pb.GetRunResponse{Run: runToPB(r)}, nil
}

func (s *Server) ListRuns(ctx context.Context, req *pb.ListRunsRequest) (*pb.ListRunsResponse, error) {
	runs, err := s.store.ListRuns(ctx, req.Status, req.WorkflowType, int(req.Limit))
	if err != nil {
		return nil, s.toStatus("list runs", err)
	}
	out := &pb.ListRunsResponse{}
	for _, r := range runs {
		out.Runs = append(out.Runs, runToPB(r))
	}
	return out, nil
}

func (s *Server) GetHistory(ctx context.Context, req *pb.GetHistoryRequest) (*pb.GetHistoryResponse, error) {
	if _, err := s.store.GetRun(ctx, req.RunId); err != nil {
		return nil, s.toStatus("get history", err)
	}
	evs, err := s.store.History(ctx, req.RunId)
	if err != nil {
		return nil, s.toStatus("get history", err)
	}
	out := &pb.GetHistoryResponse{}
	for _, e := range evs {
		out.Events = append(out.Events, eventToPB(e))
	}
	return out, nil
}

func (s *Server) ForkRun(ctx context.Context, req *pb.ForkRunRequest) (*pb.ForkRunResponse, error) {
	o := engine.ForkOptions{SourceRunID: req.SourceRunId, AtCommand: int(req.CommandId), NewRunID: req.RunId}
	if req.Edit {
		out, err := validJSON(req.OutputJson, "output_json")
		if err != nil {
			return nil, err
		}
		o.Output = out
	}
	release, err := s.AdmitRun(ctx, req.SourceRunId)
	if err != nil {
		return nil, s.toStatus("fork", err)
	}
	id, err := s.store.ForkRun(ctx, o)
	release()
	if err != nil {
		return nil, s.toStatus("fork", err)
	}
	s.publishRun(ctx, id)
	return &pb.ForkRunResponse{RunId: id}, nil
}

func (s *Server) ArchiveRuns(ctx context.Context, req *pb.ArchiveRunsRequest) (*pb.ArchiveRunsResponse, error) {
	if req.OlderThanSeconds < 0 {
		return nil, status.Error(codes.InvalidArgument, "older_than_seconds must be >= 0")
	}
	n, err := s.store.ArchiveRuns(ctx, time.Duration(req.OlderThanSeconds)*time.Second, int(req.BatchSize))
	if err != nil {
		return nil, s.toStatus("archive", err)
	}
	return &pb.ArchiveRunsResponse{Archived: int32(n)}, nil
}

// --- worker API ---

func ms(v int32, def time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return time.Duration(v) * time.Millisecond
}

// PollTask long-polls for a runnable task. It claims at most one task (with a
// lease), and returns the run and its full history for the SDK to replay.
func (s *Server) PollTask(ctx context.Context, req *pb.PollTaskRequest) (*pb.PollTaskResponse, error) {
	if req.TaskQueue == "" {
		req.TaskQueue = "default"
	}
	lease := ms(req.LeaseMs, 30*time.Second)
	deadline := time.Now().Add(ms(req.WaitMs, 20*time.Second))
	for {
		woken, stopWaiting := s.notifier.Wait(req.TaskQueue) // before checking, so no wake-up is missed
		jobs, err := s.q.Claim(ctx, req.TaskQueue, req.WorkerIdentity, lease, 1)
		if err != nil || len(jobs) == 1 {
			stopWaiting()
			// If we were woken but found work anyway, pass the wake-up on to
			// another waiting poll so it is not lost.
			select {
			case <-woken:
				s.notifier.Publish(req.TaskQueue, 1)
			default:
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				return &pb.PollTaskResponse{}, nil
			}
			return nil, s.toStatus("poll", err)
		}
		if len(jobs) == 1 {
			resp, ok, err := s.buildTask(ctx, jobs[0])
			if err != nil {
				return nil, s.toStatus("poll", err)
			}
			if !ok {
				continue // stale task for a finished run; look again
			}
			if ctx.Err() != nil {
				// The worker went away while we claimed for it: give the task
				// back now instead of waiting for the lease to expire.
				_ = queue.RescheduleWith(context.Background(), s.store.Pool(), jobs[0], time.Time{})
				s.notifier.Publish(req.TaskQueue, 1)
				return &pb.PollTaskResponse{}, nil
			}
			return resp, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			stopWaiting()
			return &pb.PollTaskResponse{}, nil
		}
		select {
		case <-woken:
		case <-time.After(min(s.PollFallback, remaining)):
		case <-ctx.Done():
			stopWaiting()
			return &pb.PollTaskResponse{}, nil
		}
		stopWaiting()
	}
}

func queueOr(q string) string {
	if q == "" {
		return "default"
	}
	return q
}

// publishRun wakes a poll on the task queue of run id (after a signal,
// cancel or fork made it runnable).
func (s *Server) publishRun(ctx context.Context, id string) {
	if r, err := s.store.GetRun(ctx, id); err == nil {
		s.notifier.Publish(r.TaskQueue, 1)
	}
}

// AdmitRun applies admission control for new work on the queue of run id
// (used for forks, which inherit the source run's queue).
func (s *Server) AdmitRun(ctx context.Context, runID string) (func(), error) {
	q := "default"
	if r, err := s.store.GetRun(ctx, runID); err == nil {
		q = r.TaskQueue
	}
	return s.Admission.Admit(ctx, q)
}

// AdmitQueue applies admission control for a new run on queue.
func (s *Server) AdmitQueue(ctx context.Context, queue string) (func(), error) {
	return s.Admission.Admit(ctx, queueOr(queue))
}

// Publish is used by the HTTP API after it makes a run runnable.
func (s *Server) Publish(ctx context.Context, runID string) { s.publishRun(ctx, runID) }

type taskPayload struct {
	RunID string `json:"run_id"`
}

func (s *Server) buildTask(ctx context.Context, job queue.Job) (*pb.PollTaskResponse, bool, error) {
	var p taskPayload
	if err := json.Unmarshal(job.Payload, &p); err != nil {
		return nil, false, fmt.Errorf("bad task payload: %w", err)
	}
	run, err := s.store.GetRun(ctx, p.RunID)
	if err != nil {
		return nil, false, err
	}
	if run.Status != engine.StatusRunning {
		return nil, false, queue.CompleteWith(ctx, s.store.Pool(), job)
	}
	evs, err := s.store.History(ctx, p.RunID)
	if err != nil {
		return nil, false, err
	}
	resp := &pb.PollTaskResponse{
		HasTask: true,
		Token:   &pb.TaskToken{RunId: p.RunID, JobId: job.ID, LeaseToken: job.LeaseToken},
		Run:     runToPB(run),
		DbNow:   fmtTime(job.ClaimedAt),
		Attempt: int32(job.Attempts),
	}
	for _, e := range evs {
		resp.History = append(resp.History, eventToPB(e))
	}
	return resp, true, nil
}

func tokenJob(t *pb.TaskToken) (string, queue.Job, error) {
	if t == nil || t.RunId == "" || t.JobId == 0 || t.LeaseToken == 0 {
		return "", queue.Job{}, status.Error(codes.InvalidArgument, "task token is required")
	}
	return t.RunId, queue.Job{ID: t.JobId, LeaseToken: t.LeaseToken}, nil
}

// Event types a worker may record directly. Signals go through ConsumeSignal
// and terminal events through CompleteTask.
var workerEventTypes = map[engine.EventType]bool{
	engine.EventStepCompleted: true, engine.EventStepFailed: true,
	engine.EventTimerStarted: true, engine.EventTimerFired: true,
}

func eventFromPB(e *pb.Event) (*engine.Event, error) {
	if e == nil || e.Seq < 2 {
		return nil, status.Error(codes.InvalidArgument, "event with seq >= 2 is required")
	}
	payload, err := validJSON(e.PayloadJson, "payload_json")
	if err != nil {
		return nil, err
	}
	ev := &engine.Event{Seq: int(e.Seq), Type: engine.EventType(e.Type), Name: e.Name, Payload: payload}
	if e.CommandId >= 0 {
		c := int(e.CommandId)
		ev.CommandID = &c
	}
	return ev, nil
}

func (s *Server) RecordEvent(ctx context.Context, req *pb.RecordEventRequest) (*pb.RecordEventResponse, error) {
	runID, job, err := tokenJob(req.Token)
	if err != nil {
		return nil, err
	}
	ev, err := eventFromPB(req.Event)
	if err != nil {
		return nil, err
	}
	if !workerEventTypes[ev.Type] || ev.CommandID == nil {
		return nil, status.Errorf(codes.InvalidArgument, "workers may not record %q events this way", ev.Type)
	}
	if err := s.store.Append(ctx, runID, job, ev); err != nil {
		return nil, s.toStatus("record event", err)
	}
	return &pb.RecordEventResponse{CreatedAt: fmtTime(ev.CreatedAt)}, nil
}

func (s *Server) ConsumeSignal(ctx context.Context, req *pb.ConsumeSignalRequest) (*pb.ConsumeSignalResponse, error) {
	runID, job, err := tokenJob(req.Token)
	if err != nil {
		return nil, err
	}
	cmd := int(req.CommandId)
	ev := &engine.Event{Seq: int(req.Seq), Type: engine.EventSignalReceived, CommandID: &cmd, Name: req.Name}
	found, err := s.store.ConsumeSignal(ctx, runID, job, req.Name, ev)
	if err != nil {
		return nil, s.toStatus("consume signal", err)
	}
	if !found {
		return &pb.ConsumeSignalResponse{}, nil
	}
	return &pb.ConsumeSignalResponse{Found: true, Event: eventToPB(*ev)}, nil
}

func (s *Server) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	runID, job, err := tokenJob(req.Token)
	if err != nil {
		return nil, err
	}
	cancel, err := s.store.Heartbeat(ctx, runID, job, ms(req.LeaseMs, 30*time.Second))
	if err != nil {
		return nil, s.toStatus("heartbeat", err)
	}
	return &pb.HeartbeatResponse{CancelRequested: cancel}, nil
}

var finishTypes = map[string]engine.EventType{
	engine.StatusCompleted: engine.EventWorkflowCompleted,
	engine.StatusFailed:    engine.EventWorkflowFailed,
	engine.StatusCancelled: engine.EventWorkflowCancelled,
}

func (s *Server) CompleteTask(ctx context.Context, req *pb.CompleteTaskRequest) (*pb.CompleteTaskResponse, error) {
	runID, job, err := tokenJob(req.Token)
	if err != nil {
		return nil, err
	}
	switch o := req.Outcome.(type) {
	case *pb.CompleteTaskRequest_Suspend:
		wake := engine.NeverWake()
		if !o.Suspend.Forever {
			if wake, err = time.Parse(time.RFC3339Nano, o.Suspend.WakeAt); err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "wake_at: %v", err)
			}
		}
		err = s.store.Suspend(ctx, runID, job, wake)

	case *pb.CompleteTaskRequest_Finish:
		f := o.Finish
		want, ok := finishTypes[f.Status]
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "unknown status %q", f.Status)
		}
		ev, perr := eventFromPB(f.Event)
		if perr != nil {
			return nil, perr
		}
		if ev.Type != want {
			return nil, status.Errorf(codes.InvalidArgument, "status %q needs a %s event, got %s", f.Status, want, ev.Type)
		}
		var result json.RawMessage
		if f.Status == engine.StatusCompleted {
			if result, err = validJSON(f.ResultJson, "result_json"); err != nil {
				return nil, err
			}
		}
		if f.Status == engine.StatusCancelled {
			run, gerr := s.store.GetRun(ctx, runID)
			if gerr != nil {
				return nil, s.toStatus("complete task", gerr)
			}
			ev.Payload, _ = json.Marshal(engine.WorkflowCancelledPayload{Reason: run.CancelReason})
			f.Error = "cancelled: " + run.CancelReason
		}
		err = s.store.FinishRun(ctx, runID, job, ev, f.Status, result, f.Error)
	default:
		return nil, status.Error(codes.InvalidArgument, "outcome is required")
	}
	if err != nil {
		return nil, s.toStatus("complete task", err)
	}
	return &pb.CompleteTaskResponse{}, nil
}

func (s *Server) FailTask(ctx context.Context, req *pb.FailTaskRequest) (*pb.FailTaskResponse, error) {
	runID, job, err := tokenJob(req.Token)
	if err != nil {
		return nil, err
	}
	if _, err := s.q.Fail(ctx, job, errors.New(req.Error)); err != nil {
		return nil, s.toStatus("fail task", err)
	}
	_ = s.store.RecordTaskError(ctx, runID, req.Error)
	return &pb.FailTaskResponse{}, nil
}
