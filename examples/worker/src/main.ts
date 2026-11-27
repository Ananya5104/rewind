// Example worker process: registers the sample workflows and polls the server.
//
//   REWIND_ADDRESS=localhost:7233 node src/main.ts
import { Worker } from '@rewind/sdk';
import { agent } from './agent/agent.ts';
import { greet } from './workflows/greet.ts';

const worker = new Worker({
  address: process.env.REWIND_ADDRESS ?? 'localhost:7233',
  taskQueue: process.env.TASK_QUEUE ?? 'default',
  concurrency: Number(process.env.CONCURRENCY ?? 8),
  workflows: [greet, agent],
});

for (const sig of ['SIGTERM', 'SIGINT'] as const) {
  process.on(sig, () => {
    console.log(`${sig} received; finishing in-flight tasks`);
    worker.shutdown();
  });
}

await worker.run();
