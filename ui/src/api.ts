import type { EventInfo, RunInfo } from './model.ts';

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(path, { ...init, headers: { 'content-type': 'application/json', ...init?.headers } });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error ?? `${res.status} ${res.statusText}`);
  return body as T;
}

export const api = {
  listRuns: (limit = 100) => req<{ runs: RunInfo[] }>(`/api/runs?limit=${limit}`).then((r) => r.runs),
  getRun: (id: string) => req<{ run: RunInfo; events: EventInfo[] }>(`/api/runs/${encodeURIComponent(id)}`),
  start: (workflowType: string, input: unknown) =>
    req<{ run_id: string }>('/api/runs', { method: 'POST', body: JSON.stringify({ workflow_type: workflowType, input }) })
      .then((r) => r.run_id),
  /** Fork from a command. With `output`, that step's result is replaced; without, the step re-runs. */
  fork: (runId: string, commandId: number, output?: { value: unknown }) =>
    req<{ run_id: string }>(`/api/runs/${encodeURIComponent(runId)}/fork`, {
      method: 'POST',
      body: JSON.stringify(output ? { command_id: commandId, output: output.value } : { command_id: commandId }),
    }).then((r) => r.run_id),
};
