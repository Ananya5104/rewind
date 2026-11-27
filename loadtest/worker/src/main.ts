// Worker for the chaos harness (cmd/chaos) and the benchmarks (cmd/loadgen).
//
// chaos: five steps, a signal wait and a durable timer. Every step execution
//        is reported to the harness's ledger (LEDGER_URL) with its lease
//        token BEFORE the step returns, so the checker can prove that no
//        completed step was executed again.
// bench: three trivial steps; measures engine overhead, not step work.
import { defineWorkflow, Worker, type StepInfo } from '@rewind/sdk';

const LEDGER_URL = process.env.LEDGER_URL ?? '';

async function ledger(info: StepInfo): Promise<void> {
  if (!LEDGER_URL) return;
  const res = await fetch(`${LEDGER_URL}/exec`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ run_id: info.runId, step: info.name, attempt: info.attempt, lease_token: info.leaseToken }),
    signal: AbortSignal.timeout(5_000),
  });
  if (!res.ok) throw new Error(`ledger answered ${res.status}`);
}

const patient = { retry: { maxAttempts: 30, initialIntervalMs: 200, maxIntervalMs: 2_000 } };

/** Result: "<id>|1|2|g<k>|3|4|5" where k is the value of the "go" signal. */
export const chaos = defineWorkflow('chaos', async (ctx, input: { id: string; sleepMs: number }) => {
  let acc = input.id;
  const step = (i: number) =>
    ctx.step(`s${i}`, async (info) => {
      await ledger(info);
      return `${acc}|${i}`;
    }, patient);
  acc = await step(1);
  acc = await step(2);
  const go = await ctx.waitForSignal<{ k: number }>('go');
  acc = `${acc}|g${go.k}`;
  acc = await step(3);
  await ctx.sleep('nap', input.sleepMs);
  acc = await step(4);
  acc = await step(5);
  return acc;
});

export const bench = defineWorkflow('bench', async (ctx, input: { n: number }) => {
  const a = await ctx.step('a', async () => input.n + 1);
  const b = await ctx.step('b', async () => a * 2);
  return ctx.step('c', async () => b - 1);
});

const worker = new Worker({
  address: process.env.REWIND_ADDRESS ?? 'localhost:7233',
  taskQueue: process.env.TASK_QUEUE ?? 'default',
  concurrency: Number(process.env.CONCURRENCY ?? 16),
  leaseMs: Number(process.env.LEASE_MS ?? 5_000),
  workflows: [chaos, bench],
  logger: {
    info: (...a) => console.log(...a),
    warn: (...a) => console.log('WARN', ...a),
    error: (...a) => console.log('ERROR', ...a),
  },
});
process.on('SIGTERM', () => worker.shutdown());
await worker.run();
