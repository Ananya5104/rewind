import { describe, expect, it } from 'vitest';
import { align, commands, correctedConversion, forkStats, llmSummary, statusCounts, type EventInfo, type RunInfo } from './model.ts';

const t = '2026-01-01T00:00:00Z';
const ev = (seq: number, type: string, cmd: number, name: string, payload: unknown, extra: Partial<EventInfo> = {}): EventInfo =>
  ({ seq, type, command_id: cmd, name, payload, created_at: t, ...extra });

const llm = (turn: number, text: string, tool?: string) => ({
  provider: 'mock', model: 'mock-llm', stop_reason: tool ? 'tool_use' : 'end_turn',
  content: [{ type: 'text', text }, ...(tool ? [{ type: 'tool_use', id: `t${turn}`, name: tool, input: { x: 1 } }] : [])],
});

const source: EventInfo[] = [
  { seq: 1, type: 'WorkflowStarted', payload: {}, created_at: t },
  ev(2, 'StepCompleted', 0, 'llm-1', { output: llm(1, 'weather first', 'get_weather') }),
  ev(3, 'StepCompleted', 1, 'tool-1.0-get_weather', { output: { temp_c: 18 } }),
  ev(4, 'StepFailed', 2, 'llm-2', { attempt: 1, error: 'overloaded', final: false }),
  ev(5, 'StepCompleted', 2, 'llm-2', { output: llm(2, 'now fx', 'convert_currency') }),
  ev(6, 'StepCompleted', 3, 'tool-2.0-convert_currency', { output: { converted: 108.7 } }),
  ev(7, 'StepCompleted', 4, 'llm-3', { output: llm(3, '100 USD is 108.70 EUR') }),
  { seq: 8, type: 'WorkflowCompleted', payload: {}, created_at: t },
];

const copied = (e: EventInfo, n: number): EventInfo => ({ ...e, seq: n, source_run_id: 'src', source_seq: e.seq });
const fork: EventInfo[] = [
  copied(source[0], 1), copied(source[1], 2), copied(source[2], 3), copied(source[3], 4), copied(source[4], 5),
  ev(6, 'StepCompleted', 3, 'tool-2.0-convert_currency', { output: { converted: 92 } }, { edited: true }),
  ev(7, 'StepCompleted', 4, 'llm-3', { output: llm(3, '100 USD is 92.00 EUR') }),
  { seq: 8, type: 'WorkflowCompleted', payload: {}, created_at: t },
];

describe('commands', () => {
  it('groups events per command with status, attempts and errors', () => {
    const cmds = commands(source);
    expect(cmds.map((c) => c.name)).toEqual(['llm-1', 'tool-1.0-get_weather', 'llm-2', 'tool-2.0-convert_currency', 'llm-3']);
    expect(cmds[2]).toMatchObject({ status: 'completed', attempts: 2, errors: ['overloaded'], role: 'llm', origin: 'live' });
    expect(cmds[1].output).toEqual({ temp_c: 18 });
  });

  it('marks copied commands as reused and edited ones as edited', () => {
    const cmds = commands(fork);
    expect(cmds.map((c) => c.origin)).toEqual(['reused', 'reused', 'reused', 'edited', 'live']);
  });

  it('handles timers and signals', () => {
    const cmds = commands([
      ev(2, 'TimerStarted', 0, 'nap', { fire_at: t, duration_ms: 5 }),
      ev(3, 'SignalReceived', 1, 'approve', { signal_id: 1, value: { ok: true } }),
    ]);
    expect(cmds[0]).toMatchObject({ kind: 'sleep', status: 'waiting' });
    expect(cmds[1]).toMatchObject({ kind: 'signal', status: 'received', output: { ok: true } });
  });
});

describe('forkStats', () => {
  it('counts reused and live LLM and tool calls', () => {
    expect(forkStats(commands(fork))).toEqual({
      llmReused: 2, llmLive: 1, llmEdited: 0, toolsReused: 1, toolsLive: 0, toolsEdited: 1,
    });
  });
});

describe('align', () => {
  it('lines up two runs by command and classifies each row', () => {
    const rows = align(commands(source), commands(fork));
    expect(rows.map((r) => r.diff)).toEqual(['same', 'same', 'same', 'edited', 'changed']);
  });

  it('reports commands present on one side only', () => {
    const rows = align(commands(source).slice(0, 2), commands(source).slice(0, 3));
    expect(rows[2].diff).toBe('only-right');
  });
});

describe('llmSummary', () => {
  it('extracts text and tool calls', () => {
    expect(llmSummary(llm(1, 'hi', 'get_weather'))).toMatchObject({
      text: 'hi', toolCalls: [{ name: 'get_weather', input: { x: 1 } }], stop: 'tool_use', model: 'mock-llm',
    });
  });
});

describe('correctedConversion', () => {
  const step = (name: string, output: unknown) => commands([
    { seq: 1, type: 'StepCompleted', command_id: 3, name, payload: { output }, created_at: '' },
  ])[0];

  it('fixes a conversion that divided by the rate', () => {
    const c = step('tool-2.0-convert_currency', { amount: 100, from: 'USD', to: 'EUR', rate: 0.92, converted: 108.7 });
    expect(correctedConversion(c)).toEqual({ amount: 100, from: 'USD', to: 'EUR', rate: 0.92, converted: 92 });
  });
  it('leaves a correct conversion and other tools alone', () => {
    expect(correctedConversion(step('tool-2.0-convert_currency', { amount: 100, rate: 0.92, converted: 92 }))).toBeNull();
    expect(correctedConversion(step('tool-1.0-get_weather', { amount: 1, rate: 2, converted: 3 }))).toBeNull();
    expect(correctedConversion(step('tool-2.0-convert_currency', { error: 'unsupported currency pair' }))).toBeNull();
  });
});

describe('statusCounts', () => {
  it('counts each status', () => {
    const r = (status: RunInfo['status']) => ({ status }) as RunInfo;
    expect(statusCounts([r('failed'), r('running'), r('failed')])).toEqual({ running: 1, completed: 0, failed: 2, cancelled: 0 });
  });
});
