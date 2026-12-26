import type { EventInfo, RunInfo } from './model.ts';

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, { ...init, headers: { 'content-type': 'application/json', ...init?.headers } });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error ?? `${res.status} ${res.statusText}`);
  return body as T;
}

const post = <T>(path: string, body: unknown) => req<T>(path, { method: 'POST', body: JSON.stringify(body) });
const runPath = (id: string) => `/api/runs/${encodeURIComponent(id)}`;

export interface ServerConfig {
  /** Public demo mode: limited workflows, no archiving, rate-limited writes. */
  public: boolean;
  /** In public mode, the workflow types visitors may start. */
  workflows?: string[];
}

export interface RunFilter {
  status?: string;
  type?: string;
  limit?: number;
}

export const api = {
  config: () => req<ServerConfig>('/api/config'),
  listRuns: (f: RunFilter = {}) => {
    const q = new URLSearchParams({ limit: String(f.limit ?? 100) });
    if (f.status) q.set('status', f.status);
    if (f.type) q.set('type', f.type);
    return req<{ runs: RunInfo[] }>(`/api/runs?${q}`).then((r) => r.runs);
  },
  getRun: (id: string) => req<{ run: RunInfo; events: EventInfo[] }>(runPath(id)),
  start: (workflowType: string, input: unknown) =>
    post<{ run_id: string }>('/api/runs', { workflow_type: workflowType, input }).then((r) => r.run_id),
  /** Fork from a command. With `output`, that step's result is replaced; without, the step re-runs. */
  fork: (runId: string, commandId: number, output?: { value: unknown }) =>
    post<{ run_id: string }>(`${runPath(runId)}/fork`,
      output ? { command_id: commandId, output: output.value } : { command_id: commandId }).then((r) => r.run_id),
  signal: (runId: string, name: string, payload: unknown) =>
    post<object>(`${runPath(runId)}/signal`, { name, payload }),
  cancel: (runId: string, reason: string) => post<object>(`${runPath(runId)}/cancel`, { reason }),
  /** Moves finished runs older than the given age out of the hot tables. */
  archive: (olderThanSeconds: number) =>
    post<{ archived: number }>('/api/archive', { older_than_seconds: olderThanSeconds }).then((r) => r.archived),
};
