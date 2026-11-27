import { Transport } from './transport.ts';
import type { PbEvent, PbRun } from './types.ts';

export interface StartOptions {
  taskQueue?: string;
  runId?: string;
}

/** Client for starting, signalling, cancelling and inspecting runs. */
export class Client {
  private readonly t: Transport;

  constructor(address = process.env.REWIND_ADDRESS ?? 'localhost:7233') {
    this.t = new Transport(address);
  }

  close(): void {
    this.t.close();
  }

  async start(workflowType: string, input: unknown = null, opts: StartOptions = {}): Promise<string> {
    const res = await this.t.call<{ run_id: string }>('StartWorkflow', {
      workflow_type: workflowType, input_json: JSON.stringify(input ?? null),
      task_queue: opts.taskQueue ?? '', run_id: opts.runId ?? '',
    });
    return res.run_id;
  }

  async signal(runId: string, name: string, payload: unknown = null): Promise<void> {
    await this.t.call('SignalWorkflow', { run_id: runId, name, payload_json: JSON.stringify(payload ?? null) });
  }

  async cancel(runId: string, reason = ''): Promise<void> {
    await this.t.call('CancelWorkflow', { run_id: runId, reason });
  }

  async getRun(runId: string): Promise<PbRun> {
    return (await this.t.call<{ run: PbRun }>('GetRun', { run_id: runId })).run;
  }

  async history(runId: string): Promise<PbEvent[]> {
    return (await this.t.call<{ events: PbEvent[] }>('GetHistory', { run_id: runId })).events ?? [];
  }

  /** Polls until the run is no longer running. */
  async waitForRun(runId: string, timeoutMs = 60_000): Promise<PbRun> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const run = await this.getRun(runId).catch(() => null);
      if (run && run.status !== 'running') return run;
      if (Date.now() > deadline) throw new Error(`run ${runId} still running after ${timeoutMs}ms`);
      await new Promise((r) => setTimeout(r, 100));
    }
  }
}
