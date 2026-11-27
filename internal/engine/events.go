package engine

import (
	"encoding/json"
	"time"
)

// EventType names an entry in a run's history.
type EventType string

// The event types. A run's history always starts with WorkflowStarted and, if
// the run has finished, ends with one of the terminal events.
const (
	EventWorkflowStarted   EventType = "WorkflowStarted"
	EventStepCompleted     EventType = "StepCompleted"
	EventStepFailed        EventType = "StepFailed" // one failed attempt; Final=true means no more retries
	EventTimerStarted      EventType = "TimerStarted"
	EventTimerFired        EventType = "TimerFired"
	EventSignalReceived    EventType = "SignalReceived"
	EventWorkflowCompleted EventType = "WorkflowCompleted"
	EventWorkflowFailed    EventType = "WorkflowFailed"
	EventWorkflowCancelled EventType = "WorkflowCancelled"
)

// commandKind is what kind of workflow call produced an event. Replay checks
// that the code makes the same kind of call, with the same name, at each
// position as the history says it did.
type commandKind string

const (
	kindStep   commandKind = "step"
	kindTimer  commandKind = "sleep"
	kindSignal commandKind = "signal wait"
)

func kindOf(t EventType) commandKind {
	switch t {
	case EventStepCompleted, EventStepFailed:
		return kindStep
	case EventTimerStarted, EventTimerFired:
		return kindTimer
	case EventSignalReceived:
		return kindSignal
	}
	return ""
}

// Event is one row of workflow_events.
type Event struct {
	Seq        int             `json:"seq"`
	Type       EventType       `json:"type"`
	CommandID  *int            `json:"command_id,omitempty"`
	Name       string          `json:"name,omitempty"`
	Payload    json.RawMessage `json:"payload"`
	LeaseToken *int64          `json:"lease_token,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	// Provenance for forked runs: the event this one was copied from, and
	// whether its result was edited by a person rather than produced by code.
	SourceRunID *string `json:"source_run_id,omitempty"`
	SourceSeq   *int    `json:"source_seq,omitempty"`
	Edited      bool    `json:"edited,omitempty"`
}

// Payloads for each event type.
type (
	WorkflowStartedPayload struct {
		Input json.RawMessage `json:"input"`
	}
	StepCompletedPayload struct {
		Output json.RawMessage `json:"output"`
	}
	StepFailedPayload struct {
		Attempt     int        `json:"attempt"`
		Error       string     `json:"error"`
		Final       bool       `json:"final"`
		NextRetryAt *time.Time `json:"next_retry_at,omitempty"`
	}
	TimerStartedPayload struct {
		FireAt     time.Time `json:"fire_at"`
		DurationMs int64     `json:"duration_ms"`
	}
	WorkflowCompletedPayload struct {
		Result json.RawMessage `json:"result"`
	}
	WorkflowFailedPayload struct {
		Error string `json:"error"`
	}
	SignalReceivedPayload struct {
		SignalID int64           `json:"signal_id"`
		Value    json.RawMessage `json:"value"`
	}
	WorkflowCancelledPayload struct {
		Reason string `json:"reason"`
	}
)

// history is a run's events indexed for replay.
type history struct {
	events    []Event
	byCommand map[int][]Event
}

func newHistory(events []Event) *history {
	h := &history{byCommand: map[int][]Event{}}
	for _, e := range events {
		h.add(e)
	}
	return h
}

func (h *history) add(e Event) {
	h.events = append(h.events, e)
	if e.CommandID != nil {
		h.byCommand[*e.CommandID] = append(h.byCommand[*e.CommandID], e)
	}
}

func (h *history) nextSeq() int { return len(h.events) + 1 }

// commandCount is the number of distinct commands recorded in history.
func (h *history) commandCount() int { return len(h.byCommand) }

// find returns the last event of type t recorded for command id, if any.
func (h *history) find(cmd int, t EventType) (Event, bool) {
	evs := h.byCommand[cmd]
	for i := len(evs) - 1; i >= 0; i-- {
		if evs[i].Type == t {
			return evs[i], true
		}
	}
	return Event{}, false
}

func (h *history) count(cmd int, t EventType) int {
	n := 0
	for _, e := range h.byCommand[cmd] {
		if e.Type == t {
			n++
		}
	}
	return n
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func intPtr(i int) *int { return &i }
