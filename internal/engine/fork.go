package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"rewind/internal/queue"
)

// ForkOptions describes a fork ("rewind to command N, optionally change its
// result, and replay from there").
type ForkOptions struct {
	SourceRunID string
	// AtCommand is the position of the workflow call to rewind to. Every
	// event of the commands before it is copied; nothing from it onwards.
	AtCommand int
	// Output, if non-nil, becomes the recorded result of command AtCommand
	// (which must be a step). The step is then not executed in the fork:
	// replay returns this value, as if the step had produced it. If nil, the
	// step runs again live.
	Output json.RawMessage
	// NewRunID is optional; one is generated if empty.
	NewRunID string
}

// ErrInvalidFork is returned for a fork request that cannot be honoured.
var ErrInvalidFork = errors.New("engine: invalid fork")

// ForkRun creates a new run of the same workflow type, input and task queue
// whose history is a prefix of the source run's history, and schedules it.
// In one transaction, so a fork either exists completely or not at all.
//
// Why replay works: the workflow code is deterministic, so given the same
// input and the same recorded results for commands 0..N-1 it reaches command
// N in the same state as the source run did. Every copied result — including
// LLM calls — is returned from history without re-executing.
func (s *Store) ForkRun(ctx context.Context, o ForkOptions) (string, error) {
	src, err := s.GetRun(ctx, o.SourceRunID)
	if err != nil {
		return "", err
	}
	evs, err := s.History(ctx, o.SourceRunID)
	if err != nil {
		return "", err
	}
	var atEvents []Event
	for _, e := range evs {
		if e.CommandID != nil && *e.CommandID == o.AtCommand {
			atEvents = append(atEvents, e)
		}
	}
	if len(atEvents) == 0 {
		return "", fmt.Errorf("%w: run %s has no recorded command %d", ErrInvalidFork, o.SourceRunID, o.AtCommand)
	}
	if o.Output != nil {
		if kindOf(atEvents[0].Type) != kindStep {
			return "", fmt.Errorf("%w: command %d is a %s, only step results can be edited",
				ErrInvalidFork, o.AtCommand, kindOf(atEvents[0].Type))
		}
		if !json.Valid(o.Output) {
			return "", fmt.Errorf("%w: edited output is not valid JSON", ErrInvalidFork)
		}
	}
	if o.NewRunID == "" {
		o.NewRunID = NewID()
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	tag, err := tx.Exec(ctx, `
		INSERT INTO workflow_runs (id, workflow_type, task_queue, input, forked_from, forked_at_command)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (id) DO NOTHING`,
		o.NewRunID, src.WorkflowType, src.TaskQueue, src.Input, src.ID, o.AtCommand)
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return "", ErrRunExists
	}

	seq := 0
	insert := func(e Event, sourceSeq *int, edited bool) error {
		seq++
		var srcRun *string
		if sourceSeq != nil {
			srcRun = &src.ID
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO workflow_events (run_id, seq, type, command_id, name, payload, source_run_id, source_seq, edited)
			VALUES ($1, $2, $3, $4, nullif($5, ''), $6, $7, $8, $9)`,
			o.NewRunID, seq, e.Type, e.CommandID, e.Name, e.Payload, srcRun, sourceSeq, edited)
		return err
	}
	for _, e := range evs {
		copyIt := e.Type == EventWorkflowStarted || (e.CommandID != nil && *e.CommandID < o.AtCommand)
		if !copyIt {
			continue
		}
		srcSeq := e.Seq
		if err := insert(e, &srcSeq, false); err != nil {
			return "", err
		}
	}
	if o.Output != nil {
		cmd := o.AtCommand
		ev := Event{Type: EventStepCompleted, CommandID: &cmd, Name: atEvents[0].Name,
			Payload: mustJSON(StepCompletedPayload{Output: o.Output})}
		if err := insert(ev, nil, true); err != nil {
			return "", err
		}
	}
	if _, err := queue.EnqueueKeyed(ctx, tx, src.TaskQueue, taskKey(o.NewRunID), map[string]string{"run_id": o.NewRunID},
		queue.EnqueueOptions{MaxAttempts: taskMaxAttempts}); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	return o.NewRunID, nil
}
