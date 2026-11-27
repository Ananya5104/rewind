// Runs the sample agent through the SDK's replay engine with a fake transport
// and the deterministic mock LLM (no server, no API key).
import { test } from 'node:test';
import assert from 'node:assert/strict';

process.env.LLM_PROVIDER = 'mock';
process.env.MOCK_LLM_DELAY_MS = '0';
const { agent } = await import('../src/agent/agent.ts');
const { runTool } = await import('../src/agent/tools.ts');
const { runWorkflow, TaskState } = await import('../../../sdk/ts/src/workflow.ts');

const QUESTION = "What's the weather in Paris, and how much is 100 USD in EUR?";

function run(history: any[]) {
  const recorded: any[] = [];
  const io = { record: async (e: any) => { recorded.push(e); }, consumeSignal: async () => null };
  const started = { seq: 1, type: 'WorkflowStarted', command_id: -1, name: '', payload_json: '{}', lease_token: 1, created_at: '' };
  const s = new TaskState('run-1', [started, ...history], new Date(), io as any, 1);
  return runWorkflow(agent, s, { question: QUESTION }).then((out) => ({ out, recorded }));
}

test('the agent calls both tools, then answers (with the demo FX bug)', async () => {
  const { out, recorded } = await run([]);
  assert.equal(out.kind, 'completed');
  assert.deepEqual(recorded.map((e) => e.name),
    ['llm-1', 'tool-1.0-get_weather', 'llm-2', 'tool-2.0-convert_currency', 'llm-3']);
  const answer = (out as any).result.answer as string;
  assert.match(answer, /18°C with light rain in Paris/);
  assert.match(answer, /100 USD is 108\.70 EUR/, 'the buggy converter divides by the rate');
});

test('replaying with an edited tool result reuses earlier LLM calls and fixes the answer', async () => {
  const first = await run([]);
  // Keep llm-1, tool-1, llm-2 (commands 0..2); replace command 3's output.
  const prefix = first.recorded.slice(0, 3).map((e, i) => ({ ...e, seq: i + 2 }));
  const fixed = { amount: 100, from: 'USD', to: 'EUR', rate: 0.92, converted: 92 };
  const edited = { seq: 5, type: 'StepCompleted', command_id: 3, name: 'tool-2.0-convert_currency',
    payload_json: JSON.stringify({ output: fixed }), lease_token: 0, created_at: '' };
  const { out, recorded } = await run([...prefix, edited]);
  assert.equal(out.kind, 'completed');
  assert.deepEqual(recorded.map((e) => e.name), ['llm-3'], 'only the final LLM call runs live');
  assert.match((out as any).result.answer, /100 USD is 92\.00 EUR/);
});

test('tools are deterministic; FX_BUG=0 semantics', () => {
  assert.deepEqual(runTool('get_weather', { city: 'Tokyo' }), { city: 'Tokyo', temp_c: 22, conditions: 'clear skies' });
  assert.deepEqual(runTool('get_weather', { city: 'Atlantis' }), { error: 'no weather data for Atlantis' });
  const r = runTool('convert_currency', { amount: 100, from: 'USD', to: 'EUR' }) as any;
  assert.equal(r.rate, 0.92);
});
