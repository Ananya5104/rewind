// Package check verifies the engine's guarantees after a chaos run, from
// recorded data only: the database (runs and histories) and an execution
// ledger written by the step functions themselves.
//
// Guarantees checked:
//
//  1. No lost workflows: every run the harness started exists, completed, and
//     has the result its input determines.
//  2. History integrity: sequence numbers are 1..n without gaps, the history
//     starts with WorkflowStarted and ends with exactly one terminal event,
//     and no command has more than one completion.
//  3. No finished step re-run: if a step's StepCompleted was committed by the
//     task holding lease token T, no execution of that step happened under a
//     token greater than T, and only one under T itself. (Fencing guarantees
//     that any later token was claimed after that commit, so its worker saw
//     the completed step in history.) Executions under smaller tokens are the
//     documented at-least-once gap (crash after the side effect, before the
//     save) and are counted, not flagged.
//  4. Signals: each run consumed exactly the expected number of signals.
package check

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Execution is one ledger entry: a step function started running.
type Execution struct {
	RunID      string `json:"run_id"`
	Step       string `json:"step"`
	Attempt    int    `json:"attempt"`
	LeaseToken int64  `json:"lease_token"`
}

// Expectation describes a run the harness started.
type Expectation struct {
	RunID   string
	Result  json.RawMessage // expected result JSON
	Steps   []string        // step names that must each complete exactly once
	Signals int             // SignalReceived events expected
}

// Report is the checker's verdict.
type Report struct {
	RunsExpected   int `json:"runs_expected"`
	RunsCompleted  int `json:"runs_completed"`
	EventsChecked  int `json:"events_checked"`
	StepsChecked   int `json:"steps_checked"`
	Executions     int `json:"executions"`
	DeadTasks      int `json:"dead_tasks"`
	AllowedReExecs int `json:"allowed_reexecutions"` // at-least-once gap, not a violation

	Lost              []string `json:"lost"`
	WrongResult       []string `json:"wrong_result"`
	HistoryViolations []string `json:"history_violations"`
	FinishedStepReRun []string `json:"finished_step_rerun"`
	SignalViolations  []string `json:"signal_violations"`
}

// OK reports whether no guarantee was violated.
func (r Report) OK() bool {
	return len(r.Lost)+len(r.WrongResult)+len(r.HistoryViolations)+len(r.FinishedStepReRun)+len(r.SignalViolations) == 0 &&
		r.DeadTasks == 0
}

type event struct {
	seq   int
	typ   string
	cmd   *int
	name  string
	token *int64
}

var terminal = map[string]bool{"WorkflowCompleted": true, "WorkflowFailed": true, "WorkflowCancelled": true}

// Check runs all checks.
func Check(ctx context.Context, pool *pgxpool.Pool, expected []Expectation, execs []Execution) (Report, error) {
	r := Report{RunsExpected: len(expected), Executions: len(execs)}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dead_jobs`).Scan(&r.DeadTasks); err != nil {
		return r, err
	}

	byRunStep := map[string]map[string][]Execution{}
	for _, e := range execs {
		if byRunStep[e.RunID] == nil {
			byRunStep[e.RunID] = map[string][]Execution{}
		}
		byRunStep[e.RunID][e.Step] = append(byRunStep[e.RunID][e.Step], e)
	}

	for _, exp := range expected {
		var status string
		var result json.RawMessage
		err := pool.QueryRow(ctx, `SELECT status, result FROM workflow_runs WHERE id = $1`, exp.RunID).Scan(&status, &result)
		if err != nil {
			r.Lost = append(r.Lost, fmt.Sprintf("%s: not found (%v)", exp.RunID, err))
			continue
		}
		if status != "completed" {
			r.Lost = append(r.Lost, fmt.Sprintf("%s: status %s", exp.RunID, status))
		} else {
			r.RunsCompleted++
			if !jsonEqual(result, exp.Result) {
				r.WrongResult = append(r.WrongResult, fmt.Sprintf("%s: got %s, want %s", exp.RunID, result, exp.Result))
			}
		}

		evs, err := loadEvents(ctx, pool, exp.RunID)
		if err != nil {
			return r, err
		}
		r.EventsChecked += len(evs)
		r.HistoryViolations = append(r.HistoryViolations, historyViolations(exp.RunID, evs, status)...)

		// Per-step completion and re-execution rules.
		completed := map[string][]event{}
		signals := 0
		for _, e := range evs {
			switch e.typ {
			case "StepCompleted":
				completed[e.name] = append(completed[e.name], e)
			case "SignalReceived":
				signals++
			}
		}
		if signals != exp.Signals {
			r.SignalViolations = append(r.SignalViolations, fmt.Sprintf("%s: %d signals received, want %d", exp.RunID, signals, exp.Signals))
		}
		for _, step := range exp.Steps {
			r.StepsChecked++
			done := completed[step]
			if len(done) != 1 {
				if status == "completed" || len(done) > 1 {
					r.HistoryViolations = append(r.HistoryViolations, fmt.Sprintf("%s: step %s completed %d times", exp.RunID, step, len(done)))
				}
				continue
			}
			if done[0].token == nil {
				r.HistoryViolations = append(r.HistoryViolations, fmt.Sprintf("%s: step %s completion has no lease token", exp.RunID, step))
				continue
			}
			t := *done[0].token
			same := 0
			for _, x := range byRunStep[exp.RunID][step] {
				switch {
				case x.LeaseToken > t:
					r.FinishedStepReRun = append(r.FinishedStepReRun, fmt.Sprintf(
						"%s: step %s executed under token %d after it was completed under token %d", exp.RunID, step, x.LeaseToken, t))
				case x.LeaseToken == t:
					same++
				default:
					r.AllowedReExecs++
				}
			}
			if same != 1 {
				r.FinishedStepReRun = append(r.FinishedStepReRun, fmt.Sprintf(
					"%s: step %s executed %d times under its completing token %d (want 1)", exp.RunID, step, same, t))
			}
		}
	}
	return r, nil
}

func loadEvents(ctx context.Context, pool *pgxpool.Pool, runID string) ([]event, error) {
	rows, err := pool.Query(ctx, `SELECT seq, type, command_id, coalesce(name, ''), lease_token
		FROM workflow_events WHERE run_id = $1 ORDER BY seq`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []event
	for rows.Next() {
		var e event
		if err := rows.Scan(&e.seq, &e.typ, &e.cmd, &e.name, &e.token); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func historyViolations(runID string, evs []event, status string) []string {
	var v []string
	bad := func(f string, a ...any) { v = append(v, runID+": "+fmt.Sprintf(f, a...)) }
	if len(evs) == 0 {
		bad("empty history")
		return v
	}
	for i, e := range evs {
		if e.seq != i+1 {
			bad("sequence gap: event %d has seq %d", i+1, e.seq)
			break
		}
	}
	if evs[0].typ != "WorkflowStarted" {
		bad("first event is %s", evs[0].typ)
	}
	terms := 0
	for i, e := range evs {
		if terminal[e.typ] {
			terms++
			if i != len(evs)-1 {
				bad("terminal event %s at seq %d is not last", e.typ, e.seq)
			}
		}
	}
	if status != "running" && terms != 1 {
		bad("%d terminal events for a %s run", terms, status)
	}
	// At most one completion-type event per command.
	type key struct {
		cmd int
		typ string
	}
	seen := map[key]int{}
	for _, e := range evs {
		if e.cmd == nil {
			continue
		}
		switch e.typ {
		case "StepCompleted", "TimerStarted", "TimerFired", "SignalReceived":
			seen[key{*e.cmd, e.typ}]++
		}
	}
	keys := make([]key, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].cmd < keys[j].cmd })
	for _, k := range keys {
		if seen[k] > 1 {
			bad("command %d has %d %s events", k.cmd, seen[k], k.typ)
		}
	}
	return v
}

func jsonEqual(a, b json.RawMessage) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	return reflect.DeepEqual(x, y)
}
