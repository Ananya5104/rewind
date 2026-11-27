// Test fixture for the Go end-to-end tests (internal/e2e): a TypeScript worker
// with a five-step workflow whose steps print "EXEC <run> <step> <attempt>"
// to stdout, so the test can count real executions across processes.
//
// PAUSE_AT=k     after step k is saved, print "PAUSED k" and hang (to be SIGKILLed)
// HOLD_AT=mid:k  inside step k, print "AT mid:k" and wait HOLD_MS, then continue
// LEASE_MS       task lease
import { defineWorkflow, Worker } from '../../src/index.ts';

const pauseAt = process.env.PAUSE_AT ?? '';
const holdAt = process.env.HOLD_AT ?? '';
const holdMs = Number(process.env.HOLD_MS ?? 0);

const hangForever = () => new Promise<never>(() => {});

function boundary(k: number): Promise<void> | void {
  if (pauseAt === String(k)) {
    console.log(`PAUSED ${k}`);
    return hangForever();
  }
}

const tsFive = defineWorkflow('ts-five', async (ctx, input: { prefix: string }) => {
  let acc = input.prefix;
  for (let i = 1; i <= 5; i++) {
    await boundary(i - 1);
    const prev = acc;
    acc = await ctx.step(`step-${i}`, async (info) => {
      console.log(`EXEC ${info.runId} ${i} ${info.attempt}`);
      if (holdAt === `mid:${i}`) {
        console.log(`AT mid:${i}`);
        await new Promise((r) => setTimeout(r, holdMs));
      }
      return `${prev}>${i}`;
    });
  }
  await boundary(5);
  return acc;
});

const worker = new Worker({
  workflows: [tsFive],
  concurrency: 2,
  leaseMs: Number(process.env.LEASE_MS ?? 3000),
  identity: process.env.WORKER_NAME,
  logger: { info: (...a) => console.log(...a), warn: (...a) => console.log('WARN', ...a), error: (...a) => console.log('ERROR', ...a) },
});
process.on('SIGTERM', () => worker.shutdown());
console.log('READY');
await worker.run();
