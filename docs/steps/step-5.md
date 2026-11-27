# Step 5 — Time-travel debugger for AI agents

**Goal:** a sample AI agent whose LLM and tool calls are durable steps;
forking a new run from step N with an edited output, reusing the saved history
before it; and a React timeline with rewind, edit, replay and side-by-side
comparison.

**Done when:** a scripted scenario breaks an agent, fixes it by forking from
the timeline, and reports from recorded data how many LLM calls the replay
reused. ✅ (2 reused, 1 live — see below)

---

## 1. Concepts

**An agent is a loop.** Call the LLM with the conversation and a list of tools;
if it asks for tools, run them and append the results; repeat until it answers.
Each iteration costs money and time, and its output is non-deterministic.

**Making the loop durable.** Wrap every LLM call and every tool call in
`ctx.step`. Now each response is recorded the moment it arrives. A crash
mid-run never repeats (or re-pays for) a finished LLM call, and the run's
history *is* a complete trace of what the agent saw, decided and did.

**Why replay enables time travel.** The workflow code around the steps is
deterministic: given the same recorded step results, it builds the same
conversation and makes the same calls. So if you take the first N recorded
results and start a new run with them, the code reaches step N in *exactly*
the state the original was in — without calling the LLM. That is a rewind.
If you also supply a different result for step N, you get "what would the
agent have done if this tool had returned X?" — and only the steps after N
actually run.

**Fork, don't mutate.** The original run is evidence; its history is
append-only. Time travel always creates a new run (`forked_from`,
`forked_at_command`), and every copied event remembers which event it came
from. Comparing the two runs side by side shows what changed.

## 2. Design

```
 source run (history)            fork at #3 with edited output
 #0 llm-1          ─copy──►      #0 llm-1            reused (no LLM call)
 #1 tool get_weather ─copy─►     #1 tool get_weather  reused
 #2 llm-2          ─copy──►      #2 llm-2            reused (no LLM call)
 #3 tool convert = 108.70        #3 tool convert = 92.00   EDITED
 #4 llm-3 "…108.70 EUR"          #4 llm-3 "…92.00 EUR"     live (the only LLM call)
```

- `Store.ForkRun` (Go): one transaction — new run row (same type, input, queue;
  lineage columns), copy `WorkflowStarted` + all events of commands `< N`
  (renumbered, `source_run_id/source_seq` set), optional edited
  `StepCompleted` for command N (`edited = true`), enqueue the task.
- Exposed as gRPC `ForkRun`, HTTP `POST /api/runs/{id}/fork`, and
  `rewind fork <run> --at N [--output JSON]`.
- The UI: runs list; a run's timeline (one card per command: kind, name,
  status, attempts, origin badge — *reused / edited / executed* — and output;
  LLM steps render the assistant text and tool calls); a **rewind** slider
  that dims everything after the selected command; on the selected step,
  **Replay from here** (fork, re-run that step) and **Edit output & replay**
  (JSON editor → fork with that output); **compare** view aligning two runs by
  command with identical / edited / different markers and the reuse summary.

## 3. Files to read, in order

1. `internal/db/migrations/0005_fork.sql` — lineage and provenance columns.
2. `internal/engine/fork.go` — `ForkRun`: validation (recorded command; only
   steps can be edited; valid JSON), what is copied, the edited event.
   Then `internal/engine/fork_test.go`.
3. `examples/worker/src/agent/agent.ts` — the agent loop as durable steps.
4. `examples/worker/src/agent/llm.ts` — `ClaudeLLM` (official SDK, key from
   env, refusal fallback) and `MockLLM` (deterministic policy).
   `examples/worker/src/agent/tools.ts` — tools and the documented `FX_BUG`.
5. `internal/server/http.go` — the JSON API and static UI serving.
6. `ui/src/model.ts` (+ `model.test.ts`) — events → commands, `forkStats`,
   `align`. Then `ui/src/RunView.tsx` (timeline, scrubber, edit dialog),
   `ui/src/Compare.tsx`, `ui/src/components.tsx`.
7. `examples/worker/src/scenario.ts` — the scripted scenario, and
   `internal/e2e/agent_test.go`, which runs it against real processes.

## 4. Failure cases handled

| Case | Behaviour |
|---|---|
| Fork at a command the source never reached | 400 / `ErrInvalidFork` |
| Edit a timer or signal instead of a step | rejected: only step results can be edited |
| Edited output is not JSON | rejected (UI also validates before sending) |
| Fork of a run that is still running | allowed: copies whatever prefix exists now |
| Workflow code changed since the source run | the fork's replay hits nondeterminism detection (Step 2) — clear error, nothing corrupted |
| Worker crashes during the fork's live part | same durability as any run (it *is* a normal run) |
| LLM provider error | the LLM step retries with backoff (5 attempts); the recorded history never contains a half-finished call |
| Model refusal | `stop_reason: "refusal"` ends the agent loop with whatever text was returned; server-side fallback is enabled first |

## 5. How the tests prove the guarantees

- **`TestDebuggerScenarioBreaksAgentAndFixesItByForking` — done-when check**
  (`./scripts/test-go.sh ./internal/e2e/ -run Debugger -v`). Real server binary,
  real TypeScript worker with the mock LLM, and `scenario.ts`:
  1. the agent answers "100 USD is **108.70** EUR" (broken);
  2. the script finds the `convert_currency` step in the timeline, computes the
     correct value, and forks from that command with the corrected output via
     `POST /api/runs/{id}/fork` (the UI's "Edit output & replay" call);
  3. the fork answers "100 USD is **92.00** EUR";
  4. from the fork's recorded events: **3 LLM calls in the fork — 2 reused
     from the source run, 1 executed live**; 1 tool call reused; 1 step edited.
  The Go test asserts those numbers and both answers.
  The same script also passes inside the Docker stack:
  `docker compose exec worker sh -c 'REWIND_HTTP=http://server:7280 node examples/worker/src/scenario.ts'`.
- `internal/engine/fork_test.go`: edited fork executes only the steps after the
  fork point (execution counters), history origins are exactly
  `copied… edited live…`, source untouched; un-edited fork re-runs the step;
  invalid forks rejected.
- `examples/worker/test/agent.test.ts`: the agent's tool/LLM sequence; replay
  with an edited tool result records only `llm-3` (the earlier LLM calls are
  not executed); tool determinism.
- `ui/src/model.test.ts`: grouping, origins, reuse stats, alignment.
- The UI was exercised in a browser (Playwright) against the compose stack:
  rewind to #3 → Edit output & replay → the new run shows "Replay reused 2 LLM
  calls…" and the corrected answer; the compare view aligns both runs.
  This is a manual check, not an automated UI test (Known limits).

## 6. Interview questions

**Q: How can you replay an agent if LLMs are non-deterministic?**
You don't re-ask the LLM. Its recorded responses are step results; replay
returns them. Only the *orchestration code* has to be deterministic, and it is
ordinary code that builds messages from recorded results.

**Q: What exactly does "rewind to step N" do?**
Creates a new run whose history is the source's events for commands 0..N-1,
optionally plus an edited result for N, and schedules it. The worker replays:
everything copied comes from history, so no LLM or tool calls happen until
command N (or N+1 if N was edited).

**Q: Why fork instead of editing the original run?**
History is append-only by design; the original is the evidence you're
debugging. Forks let you try several what-ifs from the same point and compare
them side by side.

**Q: How do you know how many LLM calls were reused?**
Recorded provenance: each copied event stores the source run and seq. The
count is `StepCompleted` events named `llm-*` with a `source_run_id`. The
scenario's report and the UI's banner are computed from that, not estimated.

**Q: What if someone changed the agent code between the original run and the fork?**
The fork's replay compares each recorded command's kind and name with what
the code calls; a mismatch stops the run with a nondeterminism error instead
of mixing old results into new code.

**Q: Why store the whole assistant `content` for an LLM step?**
To continue the conversation exactly, including tool-use ids and thinking
blocks, which must be passed back unchanged on later turns.

**Q: Why not use the SDK's tool runner?**
It runs the whole loop internally; durable execution needs each LLM call and
each tool call to be a separate recorded step.

**Q: What would you add next?**
Content-addressed reuse of identical LLM requests after the fork point;
editing signals; replaying with a different model or prompt version on the
same history; automated UI tests.
