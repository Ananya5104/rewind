import os from 'node:os';
import { LeaseLostError } from './errors.ts';
import { Transport, type PollResponse } from './transport.ts';
import type { PbEvent, TaskToken } from './types.ts';
import { runWorkflow, TaskState, type TaskIO, type TaskOutcome, type WorkflowDefinition } from './workflow.ts';

export interface WorkerOptions {
  /** Server address, e.g. "localhost:7233". Default $REWIND_ADDRESS or localhost:7233. */
  address?: string;
  taskQueue?: string;
  workflows: WorkflowDefinition[];
  /** Tasks executed at the same time. Default 4. */
  concurrency?: number;
  /** Task lease; renewed by heartbeats every leaseMs/3. Default 30000. */
  leaseMs?: number;
  identity?: string;
  logger?: Pick<Console, 'info' | 'warn' | 'error'>;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * Long-polls the server for workflow tasks and executes them. Safe to run many
 * copies; the server hands each task to one worker at a time (leases), and
 * rejects writes from a worker whose lease was taken over (fencing).
 */
export class Worker {
  private readonly t: Transport;
  private readonly opts: Required<Omit<WorkerOptions, 'address' | 'workflows'>>;
  private readonly workflows = new Map<string, WorkflowDefinition>();
  private stopping = false;

  constructor(options: WorkerOptions) {
    this.t = new Transport(options.address ?? process.env.REWIND_ADDRESS ?? 'localhost:7233');
    this.opts = {
      taskQueue: options.taskQueue ?? 'default',
      concurrency: options.concurrency ?? 4,
      leaseMs: options.leaseMs ?? 30_000,
      identity: options.identity ?? `${os.hostname()}-${process.pid}`,
      logger: options.logger ?? console,
    };
    for (const w of options.workflows) this.workflows.set(w.name, w);
  }

  /** Runs until shutdown() is called. */
  async run(): Promise<void> {
    this.opts.logger.info(`worker ${this.opts.identity} polling queue "${this.opts.taskQueue}" ` +
      `(${[...this.workflows.keys()].join(', ')})`);
    await Promise.all(Array.from({ length: this.opts.concurrency }, () => this.pollLoop()));
    this.t.close();
  }

  /** Stops polling; tasks in progress are finished first. */
  shutdown(): void {
    this.stopping = true;
  }

  private async pollLoop(): Promise<void> {
    let backoff = 100;
    while (!this.stopping) {
      let task: PollResponse;
      try {
        task = await this.t.call<PollResponse>('PollTask', {
          task_queue: this.opts.taskQueue, worker_identity: this.opts.identity,
          lease_ms: this.opts.leaseMs, wait_ms: 10_000,
        }, 20_000);
        backoff = 100;
      } catch (err: any) {
        // Server restarting or unreachable: back off and try again.
        if (!this.stopping) this.opts.logger.warn(`poll failed (${err?.code ?? ''} ${err?.details ?? err}); retrying`);
        await sleep(backoff);
        backoff = Math.min(backoff * 2, 2_000);
        continue;
      }
      if (!task.has_task) continue;
      try {
        await this.execute(task);
      } catch (err) {
        this.opts.logger.error(`task for run ${task.token.run_id} crashed:`, err);
      }
    }
  }

  private async execute(task: PollResponse): Promise<void> {
    const { token, run } = task;
    const log = this.opts.logger;
    let abandoned = false;
    const retry = { budgetMs: this.opts.leaseMs, stop: () => abandoned };

    const io: TaskIO = {
      record: async (ev: PbEvent) => {
        await this.t.callRetry('RecordEvent', { token, event: ev }, retry);
      },
      consumeSignal: async (name, seq, commandId) => {
        const res = await this.t.callRetry<{ found: boolean; event: PbEvent }>('ConsumeSignal',
          { token, name, seq, command_id: commandId }, retry);
        return res.found ? res.event : null;
      },
    };
    const state = new TaskState(run.id, task.history, new Date(task.db_now), io, token.lease_token);

    if (run.cancel_requested) {
      await this.finish(token, state, { kind: 'cancelled' }, retry);
      return;
    }
    const def = this.workflows.get(run.workflow_type);
    if (!def) {
      await this.fail(token, `no workflow registered for type "${run.workflow_type}" on this worker`, retry);
      return;
    }

    // Heartbeat: renew the lease; react to lease loss and cancellation.
    const hb = setInterval(async () => {
      try {
        const res = await this.t.call<{ cancel_requested: boolean }>('Heartbeat', { token, lease_ms: this.opts.leaseMs },
          this.opts.leaseMs / 3);
        if (res.cancel_requested && !state.cancelRequested) {
          state.cancelRequested = true;
          state.abort.abort(new Error('run cancelled'));
          // Don't wait for a step that ignores its abort signal: its result
          // would be discarded anyway. (It keeps running in the background;
          // JavaScript cannot kill it.)
          state.stop({ kind: 'cancelled' });
        }
      } catch (err: any) {
        if (err?.code === 9 /* FAILED_PRECONDITION */ && /lease lost/.test(err.details ?? '')) {
          log.warn(`heartbeat: lease lost for run ${run.id}`);
          state.abort.abort(new LeaseLostError());
          state.stop({ kind: 'lease-lost', error: new LeaseLostError() });
        } // other errors: transient; the next heartbeat retries
      }
    }, this.opts.leaseMs / 3);

    let outcome: TaskOutcome;
    try {
      outcome = await runWorkflow(def, state, JSON.parse(run.input_json || 'null'));
    } finally {
      clearInterval(hb);
    }
    if (outcome.kind === 'lease-lost') {
      abandoned = true;
      log.warn(`lost ownership of run ${run.id}; abandoning task (${outcome.error.message})`);
      return;
    }
    await this.finish(token, state, outcome, retry);
  }

  private async finish(token: TaskToken, s: TaskState, o: TaskOutcome, retry: { budgetMs: number; stop: () => boolean }) {
    const log = this.opts.logger;
    const terminal = (status: string, type: string, payload: object, extra: object = {}) => ({
      token,
      finish: {
        status,
        event: { seq: s.nextSeq(), type, command_id: -1, name: '', payload_json: JSON.stringify(payload), lease_token: 0, created_at: '' },
        ...extra,
      },
    });
    try {
      switch (o.kind) {
        case 'suspend':
          await this.t.callRetry('CompleteTask', {
            token, suspend: o.wakeAt ? { wake_at: o.wakeAt.toISOString(), forever: false } : { wake_at: '', forever: true },
          }, retry);
          return;
        case 'completed': {
          const result = JSON.stringify(o.result ?? null);
          await this.t.callRetry('CompleteTask',
            terminal('completed', 'WorkflowCompleted', { result: o.result ?? null }, { result_json: result }), retry);
          return;
        }
        case 'failed':
          await this.t.callRetry('CompleteTask', terminal('failed', 'WorkflowFailed', { error: o.error }, { error: o.error }), retry);
          return;
        case 'cancelled':
          await this.t.callRetry('CompleteTask', terminal('cancelled', 'WorkflowCancelled', {}), retry);
          return;
        case 'nondeterminism':
          log.error(o.error.message);
          await this.fail(token, o.error.message, retry);
          return;
        case 'task-error':
        case 'infra':
          log.error(`workflow task for run ${token.run_id} failed; will retry: ${o.error.message}`);
          await this.fail(token, o.error.message, retry);
          return;
      }
    } catch (err) {
      if (err instanceof LeaseLostError) {
        log.warn(`lost ownership of run ${token.run_id} while finishing task; abandoning`);
        return;
      }
      throw err;
    }
  }

  private async fail(token: TaskToken, error: string, retry: { budgetMs: number }) {
    try {
      await this.t.callRetry('FailTask', { token, error }, retry);
    } catch (err) {
      if (!(err instanceof LeaseLostError)) throw err;
    }
  }
}
