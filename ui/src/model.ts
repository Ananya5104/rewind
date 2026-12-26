// Pure functions that turn a run's event history into the debugger's view
// model: commands (one per ctx.step/sleep/waitForSignal call), alignment of
// two runs for side-by-side comparison, and reuse statistics for forks.
// No React here, so it is unit-tested directly (model.test.ts).

export interface RunInfo {
  id: string;
  workflow_type: string;
  task_queue: string;
  input: unknown;
  status: 'running' | 'completed' | 'failed' | 'cancelled';
  result?: unknown;
  error?: string;
  created_at: string;
  completed_at?: string;
  forked_from?: string;
  forked_at_command?: number;
  cancel_requested?: boolean;
  cancel_reason?: string;
  archived?: boolean;
}

export interface EventInfo {
  seq: number;
  type: string;
  command_id?: number;
  name?: string;
  payload: any;
  lease_token?: number;
  created_at: string;
  source_run_id?: string;
  source_seq?: number;
  edited?: boolean;
}

export type CommandKind = 'step' | 'sleep' | 'signal';
export type Origin = 'reused' | 'edited' | 'live';
export type CommandStatus = 'completed' | 'failed' | 'retrying' | 'waiting' | 'fired' | 'received';

export interface Command {
  id: number;
  kind: CommandKind;
  name: string;
  status: CommandStatus;
  /** Step output, signal value, or timer info. */
  output: unknown;
  attempts: number;
  errors: string[];
  origin: Origin;
  /** Time the command's last event was recorded. */
  at: string;
  events: EventInfo[];
  /** "llm" for steps named llm-*, "tool" for tool-*, else "other". */
  role: 'llm' | 'tool' | 'other';
}

function kindOf(type: string): CommandKind | null {
  if (type === 'StepCompleted' || type === 'StepFailed') return 'step';
  if (type === 'TimerStarted' || type === 'TimerFired') return 'sleep';
  if (type === 'SignalReceived') return 'signal';
  return null;
}

export function roleOf(name: string): Command['role'] {
  if (name.startsWith('llm-')) return 'llm';
  if (name.startsWith('tool-')) return 'tool';
  return 'other';
}

/** Groups events by command, in command order. */
export function commands(events: EventInfo[]): Command[] {
  const byId = new Map<number, EventInfo[]>();
  for (const e of events) {
    if (e.command_id === undefined || e.command_id === null || e.command_id < 0) continue;
    const list = byId.get(e.command_id) ?? [];
    list.push(e);
    byId.set(e.command_id, list);
  }
  return [...byId.entries()].sort((a, b) => a[0] - b[0]).map(([id, evs]) => {
    const kind = kindOf(evs[0].type) ?? 'step';
    const name = evs[0].name ?? '';
    const failures = evs.filter((e) => e.type === 'StepFailed');
    const done = evs.find((e) => e.type === 'StepCompleted');
    const last = evs[evs.length - 1];
    let status: CommandStatus;
    let output: unknown = null;
    if (kind === 'step') {
      if (done) {
        status = 'completed';
        output = done.payload?.output;
      } else if (failures.some((f) => f.payload?.final)) {
        status = 'failed';
      } else {
        status = 'retrying';
      }
    } else if (kind === 'sleep') {
      const fired = evs.some((e) => e.type === 'TimerFired');
      status = fired ? 'fired' : 'waiting';
      output = evs.find((e) => e.type === 'TimerStarted')?.payload;
    } else {
      status = 'received';
      output = evs.find((e) => e.type === 'SignalReceived')?.payload?.value;
    }
    const origin: Origin = evs.some((e) => e.edited) ? 'edited' : evs.every((e) => e.source_run_id) ? 'reused' : 'live';
    return {
      id, kind, name, status, output, origin, events: evs, at: last.created_at,
      attempts: failures.length + (done ? 1 : 0),
      errors: failures.map((f) => String(f.payload?.error ?? '')),
      role: roleOf(name),
    };
  });
}

export interface ForkStats {
  llmReused: number;
  llmLive: number;
  llmEdited: number;
  toolsReused: number;
  toolsLive: number;
  toolsEdited: number;
}

/** How much of a (forked) run was reused from its source vs executed live. */
export function forkStats(cmds: Command[]): ForkStats {
  const s: ForkStats = { llmReused: 0, llmLive: 0, llmEdited: 0, toolsReused: 0, toolsLive: 0, toolsEdited: 0 };
  for (const c of cmds) {
    if (c.kind !== 'step' || c.status !== 'completed') continue;
    if (c.role === 'llm') {
      if (c.origin === 'reused') s.llmReused++;
      else if (c.origin === 'edited') s.llmEdited++;
      else s.llmLive++;
    } else if (c.role === 'tool') {
      if (c.origin === 'reused') s.toolsReused++;
      else if (c.origin === 'edited') s.toolsEdited++;
      else s.toolsLive++;
    }
  }
  return s;
}

export type RowDiff = 'same' | 'edited' | 'changed' | 'only-left' | 'only-right';

export interface CompareRow {
  id: number;
  left?: Command;
  right?: Command;
  diff: RowDiff;
}

/** Stable JSON text (sorted keys) for equality and diff display. */
export function canonical(v: unknown): string {
  return JSON.stringify(v, (_k, val) =>
    val && typeof val === 'object' && !Array.isArray(val)
      ? Object.fromEntries(Object.entries(val).sort(([a], [b]) => a.localeCompare(b)))
      : val, 2);
}

/** Aligns two runs' commands by position for side-by-side comparison. */
export function align(left: Command[], right: Command[]): CompareRow[] {
  const ids = new Set([...left.map((c) => c.id), ...right.map((c) => c.id)]);
  const l = new Map(left.map((c) => [c.id, c]));
  const r = new Map(right.map((c) => [c.id, c]));
  return [...ids].sort((a, b) => a - b).map((id) => {
    const a = l.get(id);
    const b = r.get(id);
    let diff: RowDiff;
    if (!a) diff = 'only-right';
    else if (!b) diff = 'only-left';
    else if (b.origin === 'edited' || a.origin === 'edited') diff = 'edited';
    else if (a.name === b.name && a.status === b.status && canonical(a.output) === canonical(b.output)) diff = 'same';
    else diff = 'changed';
    return { id, left: a, right: b, diff };
  });
}

/** Short, human summary of an LLM step's output (assistant text and tool calls). */
export function llmSummary(output: any): { text: string; toolCalls: { name: string; input: unknown }[]; stop?: string; model?: string } {
  const content: any[] = Array.isArray(output?.content) ? output.content : [];
  return {
    text: content.filter((b) => b.type === 'text').map((b) => b.text).join(''),
    toolCalls: content.filter((b) => b.type === 'tool_use').map((b) => ({ name: b.name, input: b.input })),
    stop: output?.stop_reason ?? undefined,
    model: output?.model ?? undefined,
  };
}

export function shortId(id: string): string {
  return id.length > 13 ? id.slice(0, 8) : id;
}

export function durationMs(from?: string, to?: string): number | null {
  if (!from || !to) return null;
  return new Date(to).getTime() - new Date(from).getTime();
}

/** Starting points for the "New run" dialog: the example worker's workflows. */
export const WORKFLOW_TEMPLATES: { type: string; description: string; input: unknown }[] = [
  {
    type: 'agent',
    description: 'Tool-using AI agent: every LLM call and tool call is a durable step.',
    input: { question: "What's the weather in Paris, and how much is 100 USD in EUR?" },
  },
  {
    type: 'greet',
    description: 'Two steps around a 3-second durable timer.',
    input: { name: 'Ada' },
  },
];

/** Counts runs by status. */
export function statusCounts(runs: RunInfo[]): Record<RunInfo['status'], number> {
  const out = { running: 0, completed: 0, failed: 0, cancelled: 0 };
  for (const r of runs) out[r.status]++;
  return out;
}

/**
 * For a convert_currency tool step, the output with the conversion done
 * correctly (amount x rate), or null if the step is not a conversion or is
 * already right. The sample worker's converter divides by the rate (a planted
 * bug, FX_BUG) so the playground can offer a one-click fix.
 */
export function correctedConversion(cmd: Command): Record<string, unknown> | null {
  if (cmd.kind !== 'step' || !cmd.name.endsWith('-convert_currency')) return null;
  const o = cmd.output as { amount?: number; rate?: number; converted?: number } | null;
  if (!o || typeof o.amount !== 'number' || typeof o.rate !== 'number' || typeof o.converted !== 'number') return null;
  const right = Number((o.amount * o.rate).toFixed(2));
  if (Math.abs(right - o.converted) < 0.005) return null;
  return { ...o, converted: right };
}
