// Unit tests for the SDK's replay engine, with a fake TaskIO (no server).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { defineWorkflow, LeaseLostError, NonRetryableError, WorkflowError } from '../src/index.ts';
import { runWorkflow, TaskState, type TaskIO } from '../src/workflow.ts';
import type { PbEvent } from '../src/types.ts';

const NOW = new Date('2026-01-01T00:00:00.000Z');

function ev(seq: number, type: string, cmd: number, name: string, payload: unknown): PbEvent {
  return { seq, type, command_id: cmd, name, payload_json: JSON.stringify(payload), lease_token: 1, created_at: '' };
}
const started = ev(1, 'WorkflowStarted', -1, '', { input: null });

function fakeIO(opts: { signals?: Record<string, unknown[]>; failRecord?: Error } = {}) {
  const recorded: PbEvent[] = [];
  const io: TaskIO = {
    async record(e) {
      if (opts.failRecord) throw opts.failRecord;
      recorded.push(e);
    },
    async consumeSignal(name, seq, cmd) {
      const q = opts.signals?.[name];
      if (!q?.length) return null;
      return ev(seq, 'SignalReceived', cmd, name, { signal_id: 1, value: q.shift() });
    },
  };
  return { io, recorded };
}

test('recorded steps are replayed without executing', async () => {
  let calls = 0;
  const wf = defineWorkflow('w', async (ctx) => {
    const a = await ctx.step('a', () => { calls++; return 1; });
    const b = await ctx.step('b', () => { calls++; return a + 1; });
    return b * 10;
  });
  const { io, recorded } = fakeIO();
  const s = new TaskState('r', [started, ev(2, 'StepCompleted', 0, 'a', { output: 41 })], NOW, io);
  const out = await runWorkflow(wf, s, null);
  assert.deepEqual(out, { kind: 'completed', result: 420 });
  assert.equal(calls, 1, 'only step b should run');
  assert.equal(recorded.length, 1);
  assert.equal(recorded[0].seq, 3);
  assert.equal(recorded[0].type, 'StepCompleted');
  assert.equal(recorded[0].command_id, 1);
  assert.deepEqual(JSON.parse(recorded[0].payload_json), { output: 42 });
});

test('a failed attempt is recorded and the run suspends until the retry time', async () => {
  const wf = defineWorkflow('w', async (ctx) =>
    ctx.step('flaky', () => { throw new Error('boom'); }, { retry: { maxAttempts: 3, initialIntervalMs: 500 } }));
  const { io, recorded } = fakeIO();
  const out = await runWorkflow(wf, new TaskState('r', [started], NOW, io), null);
  assert.equal(out.kind, 'suspend');
  const p = JSON.parse(recorded[0].payload_json);
  assert.equal(p.attempt, 1);
  assert.equal(p.final, false);
  assert.equal(p.error, 'boom');
  const wake = (out as any).wakeAt as Date;
  assert.equal(new Date(p.next_retry_at).getTime(), wake.getTime());
  assert.ok(wake.getTime() - NOW.getTime() >= 500);
});

test('the last attempt fails the step; StepError fails the run', async () => {
  const wf = defineWorkflow('w', async (ctx) =>
    ctx.step('charge', () => { throw new Error('declined'); }, { retry: { maxAttempts: 2 } }));
  const { io, recorded } = fakeIO();
  const history = [started, ev(2, 'StepFailed', 0, 'charge', { attempt: 1, error: 'declined', final: false, next_retry_at: '2025-01-01T00:00:00Z' })];
  const out = await runWorkflow(wf, new TaskState('r', history, NOW, io), null);
  assert.deepEqual(out, { kind: 'failed', error: 'step "charge" failed after 2 attempt(s): declined' });
  assert.equal(JSON.parse(recorded[0].payload_json).final, true);
});

test('NonRetryableError fails the step on the first attempt', async () => {
  const wf = defineWorkflow('w', async (ctx) =>
    ctx.step('v', () => { throw new NonRetryableError('bad input'); }, { retry: { maxAttempts: 10 } }));
  const { io } = fakeIO();
  const out = await runWorkflow(wf, new TaskState('r', [started], NOW, io), null);
  assert.equal(out.kind, 'failed');
});

test('a step whose retry is not yet due suspends without executing', async () => {
  let calls = 0;
  const wf = defineWorkflow('w', async (ctx) => ctx.step('s', () => { calls++; return 1; }));
  const history = [started, ev(2, 'StepFailed', 0, 's', { attempt: 1, error: 'x', final: false, next_retry_at: '2026-01-01T00:01:00Z' })];
  const out = await runWorkflow(wf, new TaskState('r', history, NOW, fakeIO().io), null);
  assert.equal(out.kind, 'suspend');
  assert.equal(calls, 0);
});

test('sleep records its fire time once and fires on a later task', async () => {
  const wf = defineWorkflow('w', async (ctx) => { await ctx.sleep('nap', 60_000); return 'woke'; });
  const first = fakeIO();
  const out1 = await runWorkflow(wf, new TaskState('r', [started], NOW, first.io), null);
  assert.equal(out1.kind, 'suspend');
  const fireAt = JSON.parse(first.recorded[0].payload_json).fire_at;
  assert.equal(fireAt, '2026-01-01T00:01:00.000Z');

  // Later task, after the fire time: TimerFired is recorded and the code continues.
  const second = fakeIO();
  const later = new Date('2026-01-01T00:01:00.500Z');
  const out2 = await runWorkflow(wf, new TaskState('r', [started, { ...first.recorded[0], seq: 2 }], later, second.io), null);
  assert.deepEqual(out2, { kind: 'completed', result: 'woke' });
  assert.equal(second.recorded[0].type, 'TimerFired');
});

test('Go-written timestamps (nanoseconds) are understood', async () => {
  const wf = defineWorkflow('w', async (ctx) => { await ctx.sleep('nap', 1000); return 1; });
  const history = [started, ev(2, 'TimerStarted', 0, 'nap', { fire_at: '2026-01-01T00:00:00.123456789Z', duration_ms: 1000 })];
  const out = await runWorkflow(wf, new TaskState('r', history, NOW, fakeIO().io), null);
  assert.equal(out.kind, 'suspend');
  assert.equal((out as any).wakeAt.toISOString(), '2026-01-01T00:00:00.123Z');
});

test('waitForSignal suspends forever when no signal is waiting, and returns it when one is', async () => {
  const wf = defineWorkflow('w', async (ctx) => (await ctx.waitForSignal<{ by: string }>('approve')).by);
  const none = await runWorkflow(wf, new TaskState('r', [started], NOW, fakeIO().io), null);
  assert.deepEqual(none, { kind: 'suspend', wakeAt: null });
  const some = await runWorkflow(wf, new TaskState('r', [started], NOW, fakeIO({ signals: { approve: [{ by: 'bob' }] } }).io), null);
  assert.deepEqual(some, { kind: 'completed', result: 'bob' });
});

test('try/catch in workflow code cannot swallow a suspension', async () => {
  let afterCatch = false;
  const wf = defineWorkflow('w', async (ctx) => {
    try {
      await ctx.sleep('nap', 1000);
    } catch {
      afterCatch = true;
    }
    return 'should not get here';
  });
  const out = await runWorkflow(wf, new TaskState('r', [started], NOW, fakeIO().io), null);
  assert.equal(out.kind, 'suspend');
  assert.equal(afterCatch, false);
});

test('a renamed step is reported as nondeterminism and nothing is written', async () => {
  let ran = false;
  const wf = defineWorkflow('w', async (ctx) => {
    await ctx.step('a', () => 1);
    try {
      await ctx.step('b-renamed', () => { ran = true; return 2; });
    } catch { /* cannot catch it */ }
    return 'done';
  });
  const { io, recorded } = fakeIO();
  const history = [started, ev(2, 'StepCompleted', 0, 'a', { output: 1 }), ev(3, 'StepCompleted', 1, 'b', { output: 2 })];
  const out = await runWorkflow(wf, new TaskState('run-1', history, NOW, io), null);
  assert.equal(out.kind, 'nondeterminism');
  assert.match((out as any).error.message, /at command 1: history has step "b" but the workflow code now calls step "b-renamed"/);
  assert.equal(ran, false);
  assert.equal(recorded.length, 0);
});

test('removing steps is detected when the workflow returns', async () => {
  const wf = defineWorkflow('w', async (ctx) => ctx.step('a', () => 1));
  const history = [started, ev(2, 'StepCompleted', 0, 'a', { output: 1 }), ev(3, 'StepCompleted', 1, 'b', { output: 2 })];
  const out = await runWorkflow(wf, new TaskState('r', history, NOW, fakeIO().io), null);
  assert.equal(out.kind, 'nondeterminism');
});

test('an unexpected exception is a task error (retried), WorkflowError fails the run', async () => {
  const bug = defineWorkflow('w', async () => { throw new TypeError('x is undefined'); });
  assert.equal((await runWorkflow(bug, new TaskState('r', [started], NOW, fakeIO().io), null)).kind, 'task-error');
  const deliberate = defineWorkflow('w', async () => { throw new WorkflowError('order rejected'); });
  assert.deepEqual(await runWorkflow(deliberate, new TaskState('r', [started], NOW, fakeIO().io), null),
    { kind: 'failed', error: 'order rejected' });
});

test('a refused write (lease lost) halts the task', async () => {
  const wf = defineWorkflow('w', async (ctx) => ctx.step('a', () => 1));
  const out = await runWorkflow(wf, new TaskState('r', [started], NOW, fakeIO({ failRecord: new LeaseLostError() }).io), null);
  assert.equal(out.kind, 'lease-lost');
});

test('step info carries a stable idempotency key and attempt number', async () => {
  let info: any;
  const wf = defineWorkflow('w', async (ctx) => ctx.step('pay', (i) => { info = i; return 1; }));
  const history = [started, ev(2, 'StepFailed', 0, 'pay', { attempt: 1, error: 'x', final: false, next_retry_at: '2025-01-01T00:00:00Z' })];
  await runWorkflow(wf, new TaskState('run-9', history, NOW, fakeIO().io), null);
  assert.equal(info.idempotencyKey, 'run-9/0/pay');
  assert.equal(info.attempt, 2);
});
