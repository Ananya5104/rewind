// gRPC transport: loads the service definition from proto/ at runtime, wraps
// the callback API in promises, and retries transient failures.

import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { fileURLToPath } from 'node:url';
import { LeaseLostError } from './errors.ts';
import type { PbEvent, PbRun, TaskToken } from './types.ts';

const PROTO_PATH = fileURLToPath(new URL('../../../proto/rewind/v1/rewind.proto', import.meta.url));

let serviceCtor: grpc.ServiceClientConstructor | undefined;

function service(): grpc.ServiceClientConstructor {
  if (!serviceCtor) {
    const def = protoLoader.loadSync(PROTO_PATH, {
      keepCase: true, longs: Number, enums: String, defaults: true, oneofs: true,
    });
    const pkg = grpc.loadPackageDefinition(def) as any;
    serviceCtor = pkg.rewind.v1.Rewind as grpc.ServiceClientConstructor;
  }
  return serviceCtor;
}

/** gRPC status codes worth retrying: the server or database is briefly away. */
const RETRYABLE = new Set([
  grpc.status.UNAVAILABLE, grpc.status.DEADLINE_EXCEEDED, grpc.status.INTERNAL,
  grpc.status.UNKNOWN, grpc.status.RESOURCE_EXHAUSTED,
]);

export function isRetryable(err: unknown): boolean {
  return typeof (err as any)?.code === 'number' && RETRYABLE.has((err as any).code);
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export interface RetryOptions {
  /** Give up after this many milliseconds of retrying. */
  budgetMs: number;
  /** Stop retrying early when this returns true (e.g. the task was abandoned). */
  stop?: () => boolean;
}

export class Transport {
  private client: grpc.Client;

  constructor(address: string) {
    const Ctor = service();
    this.client = new Ctor(address, grpc.credentials.createInsecure(), {
      'grpc.keepalive_time_ms': 15_000,
      'grpc.keepalive_timeout_ms': 5_000,
      'grpc.keepalive_permit_without_calls': 1,
      // Reconnect quickly after a server restart.
      'grpc.initial_reconnect_backoff_ms': 200,
      'grpc.max_reconnect_backoff_ms': 2_000,
    });
  }

  close(): void {
    this.client.close();
  }

  /** One unary call with a deadline, no retries. */
  call<Res>(method: string, req: object, timeoutMs = 10_000): Promise<Res> {
    return new Promise((resolve, reject) => {
      (this.client as any)[method](req, { deadline: Date.now() + timeoutMs }, (err: grpc.ServiceError | null, res: Res) => {
        if (err) reject(err);
        else resolve(res);
      });
    });
  }

  /**
   * A unary call retried on transient errors with capped exponential backoff.
   * "lease lost" and history conflicts become LeaseLostError: the task belongs
   * to someone else now and the caller must drop it.
   */
  async callRetry<Res>(method: string, req: object, opts: RetryOptions): Promise<Res> {
    const deadline = Date.now() + opts.budgetMs;
    let delay = 100;
    for (;;) {
      try {
        return await this.call<Res>(method, req);
      } catch (err: any) {
        if (err?.code === grpc.status.FAILED_PRECONDITION && /lease lost/.test(err.details ?? '')) {
          throw new LeaseLostError();
        }
        if (err?.code === grpc.status.ABORTED) {
          throw new LeaseLostError('history conflict: another worker wrote this event');
        }
        if (!isRetryable(err) || Date.now() + delay > deadline || opts.stop?.()) throw err;
        await sleep(delay);
        delay = Math.min(delay * 2, 2_000);
      }
    }
  }
}

/** Typed wrappers for the worker-side RPCs. */
export interface PollResponse {
  has_task: boolean;
  token: TaskToken;
  run: PbRun;
  history: PbEvent[];
  db_now: string;
  attempt: number;
}
