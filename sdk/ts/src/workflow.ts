// The replay engine of the TypeScript SDK. Same model as the Go engine
// (internal/engine/context.go): each ctx.step/sleep/waitForSignal call is a
// command with a position; recorded results are returned from history without
// re-executing; the first unrecorded command runs live and is recorded.

import { LeaseLostError, NondeterminismError, NonRetryableError, StepError, WorkflowError } from './errors.ts';
import type {
  PbEvent, SignalReceivedPayload, StepCompletedPayload, StepFailedPayload, TimerStartedPayload,
} from './types.ts';

export interface RetryPolicy {
  /** Total attempts including the first. Default 3. */
  maxAttempts?: number;
  /** Delay before the first retry, ms. Default 1000. */
  initialIntervalMs?: number;
  /** Multiplier per retry. Default 2. */
  backoffCoefficient?: number;
  /** Cap on the delay, ms. Default 60000. */
  maxIntervalMs?: number;
}

export interface StepOptions {
  retry?: RetryPolicy;
}

export interface StepInfo {
  runId: string;
  name: string;
  commandId: number;
  attempt: number;
  /**
   * Stable across all attempts and re-executions of this step in this run.
   * Pass it to external systems so they can drop duplicates (the step may run
   * again if the worker crashes after the side effect but before the result
   * is saved).
   */
  idempotencyKey: string;
  /** Aborted when the worker loses its lease or the run is cancelled. */
  signal: AbortSignal;
  /**
   * Fencing token of the task executing this step. Strictly increases each
   * time the run changes hands; downstream systems can use it to reject
   * writes from a worker that has since been replaced.
   */
  leaseToken: number;
}

export type WorkflowFn<I = any, O = any> = (ctx: WorkflowContext, input: I) => Promise<O>;

export interface WorkflowDefinition<I = any, O = any> {
  name: string;
  fn: WorkflowFn<I, O>;
}

/** Defines a workflow type. The function must be deterministic. */
export function defineWorkflow<I = any, O = any>(name: string, fn: WorkflowFn<I, O>): WorkflowDefinition<I, O> {
  return { name, fn };
}

/** What a task needs from the outside world (the server, or a test fake). */
export interface TaskIO {
  /** Durably record an event (fenced). Throws LeaseLostError if the lease is gone. */
  record(ev: PbEvent): Promise<void>;
  /** Move the oldest pending signal `name` into history as event `seq`. */
  consumeSignal(name: string, seq: number, commandId: number): Promise<PbEvent | null>;
}

/** Why the workflow stopped running in this task, other than returning or throwing. */
export type Halt =
  | { kind: 'suspend'; wakeAt: Date | null } // null = only a signal can wake it
  | { kind: 'nondeterminism'; error: NondeterminismError }
  | { kind: 'cancelled' }
  | { kind: 'lease-lost'; error: Error }
  | { kind: 'infra'; error: Error };

type Kind = 'step' | 'sleep' | 'signal wait';

function kindOf(type: string): Kind | '' {
  switch (type) {
    case 'StepCompleted': case 'StepFailed': return 'step';
    case 'TimerStarted': case 'TimerFired': return 'sleep';
    case 'SignalReceived': return 'signal wait';
    default: return '';
  }
}

const NEVER = new Promise<never>(() => {});

/** A promise that never settles: how a workflow is "paused" mid-function. */
function hang<T>(): Promise<T> {
  return NEVER as Promise<T>;
}

/**
 * Per-task state. One instance per task execution.
 */
export class TaskState {
  readonly runId: string;
  readonly events: PbEvent[];
  private readonly byCommand = new Map<number, PbEvent[]>();
  next = 0;
  halt: Halt | null = null;
  private haltResolve!: (h: Halt) => void;
  readonly halted: Promise<Halt>;
  readonly abort = new AbortController();
  cancelRequested = false;
  private writeChain: Promise<unknown> = Promise.resolve();
  private readonly clockBase: number;
  private readonly clockStart = performance.now();

  readonly io: TaskIO;
  readonly leaseToken: number;

  constructor(runId: string, history: PbEvent[], dbNow: Date, io: TaskIO, leaseToken = 0) {
    this.io = io;
    this.leaseToken = leaseToken;
    this.runId = runId;
    this.events = [];
    for (const e of history) this.add(e);
    this.clockBase = dbNow.getTime();
    this.halted = new Promise((r) => (this.haltResolve = r));
  }

  add(e: PbEvent): void {
    this.events.push(e);
    if (e.command_id >= 0) {
      const list = this.byCommand.get(e.command_id) ?? [];
      list.push(e);
      this.byCommand.set(e.command_id, list);
    }
  }

  commandEvents(cmd: number): PbEvent[] {
    return this.byCommand.get(cmd) ?? [];
  }

  commandCount(): number {
    return this.byCommand.size;
  }

  find(cmd: number, type: string): PbEvent | undefined {
    const evs = this.commandEvents(cmd);
    for (let i = evs.length - 1; i >= 0; i--) if (evs[i].type === type) return evs[i];
    return undefined;
  }

  count(cmd: number, type: string): number {
    return this.commandEvents(cmd).filter((e) => e.type === type).length;
  }

  nextSeq(): number {
    return this.events.length + 1;
  }

  /** Estimate of the database clock: claim time + local elapsed time. */
  now(): Date {
    return new Date(this.clockBase + (performance.now() - this.clockStart));
  }

  /** Stop the workflow in this task. The first halt wins, except that an earlier wake time wins among suspensions. */
  stop(h: Halt): void {
    if (this.halt) {
      if (this.halt.kind === 'suspend' && h.kind === 'suspend') {
        const a = this.halt.wakeAt, b = h.wakeAt;
        if (b && (!a || b < a)) this.halt = h;
      }
      return;
    }
    this.halt = h;
    this.haltResolve(h);
  }

  /** Serialized, fenced write. Halts the task if the write is refused. */
  async record(ev: Omit<PbEvent, 'seq' | 'lease_token' | 'created_at'>): Promise<boolean> {
    const run = async () => {
      if (this.halt && this.halt.kind !== 'suspend') return false;
      const full: PbEvent = { ...ev, seq: this.nextSeq(), lease_token: 0, created_at: '' };
      try {
        await this.io.record(full);
      } catch (err: any) {
        if (err instanceof LeaseLostError) this.stop({ kind: 'lease-lost', error: err });
        else this.stop({ kind: 'infra', error: err });
        return false;
      }
      this.add(full);
      return true;
    };
    const p = this.writeChain.then(run, run);
    this.writeChain = p;
    return p;
  }
}

function retryDelay(p: Required<RetryPolicy>, failedAttempt: number): number {
  const coef = Math.max(1, p.backoffCoefficient);
  return Math.min(p.initialIntervalMs * Math.pow(coef, failedAttempt - 1), p.maxIntervalMs);
}

const DEFAULT_RETRY: Required<RetryPolicy> = {
  maxAttempts: 3, initialIntervalMs: 1000, backoffCoefficient: 2, maxIntervalMs: 60_000,
};

/** Round-trip through JSON so live and replayed values are identical. */
function viaJSON<T>(v: T): T {
  return v === undefined ? (null as T) : JSON.parse(JSON.stringify(v));
}

export class WorkflowContext {
  private readonly s: TaskState;

  constructor(s: TaskState) {
    this.s = s;
  }

  get runId(): string {
    return this.s.runId;
  }

  /**
   * Allocates the next command position and checks it against history.
   * Returns -1 if the workflow must not continue (it is halted, cancelled, or
   * the code no longer matches history).
   */
  private begin(kind: Kind, name: string): number {
    const s = this.s;
    if (s.halt) return -1;
    if (s.cancelRequested) {
      s.stop({ kind: 'cancelled' });
      return -1;
    }
    const cmd = s.next++;
    const evs = s.commandEvents(cmd);
    if (evs.length > 0) {
      const recKind = kindOf(evs[0].type);
      if (recKind !== kind || evs[0].name !== name) {
        s.stop({
          kind: 'nondeterminism',
          error: new NondeterminismError(s.runId, cmd, `${recKind} "${evs[0].name}"`, `${kind} "${name}"`),
        });
        return -1;
      }
    }
    return cmd;
  }

  /**
   * Runs fn at most once successfully per run. On replay the recorded result
   * is returned and fn is not called.
   */
  async step<T>(name: string, fn: (info: StepInfo) => Promise<T> | T, opts: StepOptions = {}): Promise<T> {
    const s = this.s;
    const cmd = this.begin('step', name);
    if (cmd < 0) return hang();
    const retry = { ...DEFAULT_RETRY, ...opts.retry };
    if (retry.maxAttempts < 1) retry.maxAttempts = 1;

    const done = s.find(cmd, 'StepCompleted');
    if (done) return (JSON.parse(done.payload_json) as StepCompletedPayload).output as T;

    const lastFailEv = s.find(cmd, 'StepFailed');
    if (lastFailEv) {
      const lf = JSON.parse(lastFailEv.payload_json) as StepFailedPayload;
      if (lf.final) throw new StepError(name, lf.attempt, lf.error);
      if (lf.next_retry_at && s.now() < new Date(lf.next_retry_at)) {
        s.stop({ kind: 'suspend', wakeAt: new Date(lf.next_retry_at) });
        return hang();
      }
    }

    const attempt = s.count(cmd, 'StepFailed') + 1;
    const info: StepInfo = {
      runId: s.runId, name, commandId: cmd, attempt,
      idempotencyKey: `${s.runId}/${cmd}/${name}`, signal: s.abort.signal, leaseToken: s.leaseToken,
    };
    let out: T;
    try {
      out = viaJSON(await fn(info));
    } catch (err: any) {
      if (s.abort.signal.aborted) {
        // Interrupted by lease loss or cancellation: not the step's failure.
        if (s.cancelRequested) s.stop({ kind: 'cancelled' });
        else s.stop({ kind: 'lease-lost', error: new LeaseLostError('lease lost during step') });
        return hang();
      }
      const message = err instanceof Error ? err.message : String(err);
      const final = attempt >= retry.maxAttempts || err instanceof NonRetryableError;
      const payload: StepFailedPayload = { attempt, error: message, final };
      if (!final) payload.next_retry_at = new Date(s.now().getTime() + retryDelay(retry, attempt)).toISOString();
      if (!(await s.record({ type: 'StepFailed', command_id: cmd, name, payload_json: JSON.stringify(payload) }))) {
        return hang();
      }
      if (final) throw new StepError(name, attempt, message);
      s.stop({ kind: 'suspend', wakeAt: new Date(payload.next_retry_at!) });
      return hang();
    }
    const payload: StepCompletedPayload = { output: out };
    if (!(await s.record({ type: 'StepCompleted', command_id: cmd, name, payload_json: JSON.stringify(payload) }))) {
      return hang();
    }
    return out;
  }

  /** Durable timer: the fire time is recorded once; no worker is held while waiting. */
  async sleep(name: string, ms: number): Promise<void> {
    const s = this.s;
    const cmd = this.begin('sleep', name);
    if (cmd < 0) return hang();
    if (s.find(cmd, 'TimerFired')) return;
    let fireAt: Date;
    const started = s.find(cmd, 'TimerStarted');
    if (started) {
      fireAt = new Date((JSON.parse(started.payload_json) as TimerStartedPayload).fire_at);
    } else {
      fireAt = new Date(s.now().getTime() + ms);
      const payload: TimerStartedPayload = { fire_at: fireAt.toISOString(), duration_ms: ms };
      if (!(await s.record({ type: 'TimerStarted', command_id: cmd, name, payload_json: JSON.stringify(payload) }))) {
        return hang();
      }
    }
    if (s.now() < fireAt) {
      s.stop({ kind: 'suspend', wakeAt: fireAt });
      return hang();
    }
    if (!(await s.record({ type: 'TimerFired', command_id: cmd, name, payload_json: '{}' }))) return hang();
  }

  /** Waits until a signal called `name` is sent to this run, and returns its payload. */
  async waitForSignal<T = unknown>(name: string): Promise<T> {
    const s = this.s;
    const cmd = this.begin('signal wait', name);
    if (cmd < 0) return hang();
    const got = s.find(cmd, 'SignalReceived');
    if (got) return (JSON.parse(got.payload_json) as SignalReceivedPayload).value as T;
    let ev: PbEvent | null;
    try {
      ev = await s.io.consumeSignal(name, s.nextSeq(), cmd);
    } catch (err: any) {
      s.stop(err instanceof LeaseLostError ? { kind: 'lease-lost', error: err } : { kind: 'infra', error: err });
      return hang();
    }
    if (!ev) {
      s.stop({ kind: 'suspend', wakeAt: null });
      return hang();
    }
    s.add(ev);
    return (JSON.parse(ev.payload_json) as SignalReceivedPayload).value as T;
  }
}

/** The result of running workflow code for one task. */
export type TaskOutcome =
  | { kind: 'completed'; result: unknown }
  | { kind: 'failed'; error: string }
  | { kind: 'task-error'; error: Error } // bug in workflow code: retry the task
  | Halt;

/**
 * Runs the workflow function against the task state until it returns, throws,
 * or halts.
 */
export async function runWorkflow(def: WorkflowDefinition, s: TaskState, input: unknown): Promise<TaskOutcome> {
  const ctx = new WorkflowContext(s);
  type Settled = { t: 'ok'; v: unknown } | { t: 'err'; e: unknown };
  const wf: Promise<Settled> = Promise.resolve()
    .then(() => def.fn(ctx, input))
    .then((v): Settled => ({ t: 'ok', v }), (e): Settled => ({ t: 'err', e }));
  const first = await Promise.race([wf, s.halted.then((h) => ({ t: 'halt' as const, h }))]);

  // A halt recorded synchronously wins even if the code then returned.
  if (s.halt) return s.halt;
  if (first.t === 'halt') return first.h;
  if (first.t === 'ok') {
    if (s.commandCount() > s.next) {
      const evs = s.commandEvents(s.next);
      return {
        kind: 'nondeterminism',
        error: new NondeterminismError(s.runId, s.next, `${kindOf(evs[0].type)} "${evs[0].name}"`,
          'return (the workflow finished without making this call)'),
      };
    }
    return { kind: 'completed', result: viaJSON(first.v) };
  }
  const e = first.e;
  if (s.cancelRequested) return { kind: 'cancelled' };
  if (e instanceof StepError || e instanceof WorkflowError) return { kind: 'failed', error: e.message };
  return { kind: 'task-error', error: e instanceof Error ? e : new Error(String(e)) };
}
