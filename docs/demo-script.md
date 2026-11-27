# 2-minute demo video — script

Goal: show, in two minutes, (1) a worker killed mid-run and the run
recovering without repeating work, and (2) rewinding an AI agent, editing a
step, replaying, and comparing — with the reuse of LLM calls visible.

## Setup (before recording)

```bash
docker compose down -v && docker compose up -d --build
```

Screen layout: a terminal on the left (large font), a browser on the right at
`http://localhost:7280`. Clear the terminal. Everything uses the mock LLM (no
key needed); say so once.

---

## 0:00 – 0:15 · What this is

> "Rewind is a durable execution engine on Postgres. You write workflows as
> normal code; every step's result goes into an append-only history, so runs
> survive crashes — and you can time-travel through them."

Show the browser: empty runs list.

## 0:15 – 0:50 · Kill a worker, watch it recover

```bash
id=$(docker compose exec -T server rewind start greet '{"name":"Ada"}')
docker compose exec server rewind show $id          # step 1 done, timer started
docker compose kill -s SIGKILL worker               # kill -9 the only worker
docker compose exec server rewind show $id          # status: running — nothing is lost
docker compose up -d worker                         # bring a worker back
sleep 4; docker compose exec server rewind show $id # completed: "HELLO, ADA!"
```

Narrate while it runs:

> "The worker died with kill -9 in the middle of a three-second durable timer.
> The run's history is in Postgres; the fire time of the timer is recorded. A
> new worker replays the workflow: the first step's result comes from history —
> it is *not* executed again — the timer fires, and the run completes."

Point at the `show` output: one `StepCompleted compose-greeting`, the
`TimerStarted`/`TimerFired`, and two different lease tokens (two workers).
Optionally: `docker compose logs worker | grep composing` → printed once.

## 0:50 – 1:40 · Break an agent, rewind, edit, replay

```bash
docker compose exec -T worker sh -c 'REWIND_HTTP=http://server:7280 node examples/worker/src/scenario.ts' | head -12
```

(or start it from the UI with **New agent run**). In the browser, open the
first `agent` run:

> "Here's an AI agent: every LLM call and every tool call is a durable step.
> It answered that 100 dollars is 108.70 euros — wrong. The timeline shows
> why: the model asked the right question, but step #3, the currency tool,
> returned a bad number."

1. Drag the **rewind** slider back to `#3 tool-2.0-convert_currency`
   (later steps dim).
2. Click **Edit output & replay**, change `"converted": 108.7` to `92`,
   **Fork & replay**.
3. The new run opens and completes: "100 USD is 92.00 EUR".

> "That created a new run from step 3. Everything before it was reused from
> history — note the *reused* badges — so the first two LLM calls weren't made
> again. Only the final LLM call ran."

Point at the banner: **"Replay reused 2 LLM calls … executed 1 LLM call live"**.

## 1:40 – 1:55 · Compare

Click **compare with source**: the two runs side by side, aligned by step —
identical, identical, identical, *edited*, *different* — and both answers on top.

## 1:55 – 2:00 · Close

> "Crash-proof by construction, and debuggable by rewinding the history. It's
> tested with a chaos harness that kills workers, the server and Postgres —
> the results and the bugs it found are in the repo."

---

## Checklist

- [ ] Mock LLM is on (default). Never show an API key on screen.
- [ ] `docker compose down -v` before recording so the runs list is clean.
- [ ] Font size ≥ 16 pt in the terminal; browser zoom 110–125%.
- [ ] If the worker restarts before the timer fires, wait 4 s before the last `show`.
