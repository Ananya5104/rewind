// Scripted time-travel debugging scenario (Step 5's done-when check).
//
//   1. Run the sample agent. Its currency tool has a bug, so the answer is wrong.
//   2. Inspect the run's timeline, find the tool step that returned the wrong
//      conversion, and fork the run from that step with a corrected output —
//      the same HTTP call the UI's "Edit output & replay" button makes.
//   3. The fork replays: earlier LLM and tool calls are reused from history,
//      the edited step returns the corrected value, the rest runs live.
//   4. Report, from the recorded events only, how many LLM calls were reused.
//
//   REWIND_HTTP=http://localhost:7280 node examples/worker/src/scenario.ts
//
// Exits non-zero if any expectation fails.

const BASE = process.env.REWIND_HTTP ?? 'http://localhost:7280';
const QUESTION = "What's the weather in Paris, and how much is 100 USD in EUR?";

interface Ev {
  seq: number; type: string; command_id?: number; name?: string; payload: any;
  source_run_id?: string; edited?: boolean;
}
interface Run { id: string; status: string; result?: any; error?: string; forked_from?: string; forked_at_command?: number }

async function http<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(BASE + path, { ...init, headers: { 'content-type': 'application/json' } });
  const body = await res.json();
  if (!res.ok) throw new Error(`${init?.method ?? 'GET'} ${path}: ${res.status} ${JSON.stringify(body)}`);
  return body as T;
}

async function waitDone(id: string): Promise<{ run: Run; events: Ev[] }> {
  const deadline = Date.now() + 120_000;
  for (;;) {
    const r = await http<{ run: Run; events: Ev[] }>(`/api/runs/${id}`);
    if (r.run.status !== 'running') return r;
    if (Date.now() > deadline) throw new Error(`run ${id} did not finish`);
    await new Promise((res) => setTimeout(res, 250));
  }
}

function fail(msg: string): never {
  console.error(`\nSCENARIO FAILED: ${msg}`);
  process.exit(1);
}

const completedSteps = (events: Ev[]) => events.filter((e) => e.type === 'StepCompleted');
const llmSteps = (events: Ev[]) => completedSteps(events).filter((e) => e.name?.startsWith('llm-'));

function printTimeline(events: Ev[]) {
  for (const e of completedSteps(events)) {
    const origin = e.edited ? 'EDITED ' : e.source_run_id ? 'reused ' : 'live   ';
    let detail = '';
    if (e.name?.startsWith('llm-')) {
      const c = e.payload.output.content as any[];
      detail = c.map((b) => (b.type === 'text' ? `"${b.text}"` : `-> ${b.name}(${JSON.stringify(b.input)})`)).join(' ');
    } else {
      detail = JSON.stringify(e.payload.output);
    }
    console.log(`  #${e.command_id} ${origin} ${e.name!.padEnd(28)} ${detail}`);
  }
}

// 1. Break the agent.
console.log(`1. Running the agent: "${QUESTION}"`);
const { run_id: srcId } = await http<{ run_id: string }>('/api/runs', {
  method: 'POST', body: JSON.stringify({ workflow_type: 'agent', input: { question: QUESTION } }),
});
const src = await waitDone(srcId);
if (src.run.status !== 'completed') fail(`agent run ended ${src.run.status}: ${src.run.error}`);
console.log(`   run ${srcId} answered: ${src.run.result.answer}`);
printTimeline(src.events);
if (!/108\.70 EUR/.test(src.run.result.answer)) {
  fail('expected the buggy answer "100 USD is 108.70 EUR" (is FX_BUG=0 set on the worker?)');
}
console.log('   BROKEN: 100 USD at 0.92 EUR/USD should be 92.00 EUR.\n');

// 2. Find the bad step in the timeline and fork from it with a corrected output.
const fx = completedSteps(src.events).find((e) => e.name?.endsWith('-convert_currency'));
if (!fx) fail('no convert_currency step in the timeline');
const bad = fx.payload.output;
const fixed = { ...bad, converted: Number((bad.amount * bad.rate).toFixed(2)) };
console.log(`2. Step #${fx.command_id} ${fx.name} returned converted=${bad.converted}; amount*rate = ${fixed.converted}.`);
console.log(`   Forking from #${fx.command_id} with the corrected output ${JSON.stringify(fixed)}`);
const { run_id: forkId } = await http<{ run_id: string }>(`/api/runs/${srcId}/fork`, {
  method: 'POST', body: JSON.stringify({ command_id: fx.command_id, output: fixed }),
});

// 3. The replay.
const fork = await waitDone(forkId);
if (fork.run.status !== 'completed') fail(`fork ended ${fork.run.status}: ${fork.run.error}`);
console.log(`\n3. Fork ${forkId} answered: ${fork.run.result.answer}`);
printTimeline(fork.events);
if (!/100 USD is 92\.00 EUR/.test(fork.run.result.answer)) fail('the fork did not produce the corrected answer');
console.log('   FIXED.\n');

// 4. Report from recorded data.
const srcLLM = llmSteps(src.events).length;
const forkLLM = llmSteps(fork.events);
const reused = forkLLM.filter((e) => e.source_run_id && !e.edited).length;
const live = forkLLM.filter((e) => !e.source_run_id && !e.edited).length;
const toolsReused = completedSteps(fork.events).filter((e) => e.name?.startsWith('tool-') && e.source_run_id).length;
const report = {
  source_run: srcId, fork_run: forkId, forked_at_command: fork.run.forked_at_command,
  source_llm_calls: srcLLM, fork_llm_calls: forkLLM.length, llm_calls_reused: reused, llm_calls_live: live,
  tool_calls_reused: toolsReused, edited_steps: completedSteps(fork.events).filter((e) => e.edited).length,
  answer_before: src.run.result.answer, answer_after: fork.run.result.answer,
};
console.log('4. Report (computed from the fork\'s event history):');
console.log(`   LLM calls in the fork: ${forkLLM.length} — reused from the source run: ${reused}, executed live: ${live}`);
console.log(`   Tool calls reused: ${toolsReused}; steps edited: ${report.edited_steps}`);
console.log(`REPORT ${JSON.stringify(report)}`);
if (reused !== 2 || live !== 1) fail(`expected 2 reused and 1 live LLM call, got ${reused} and ${live}`);
console.log('\nSCENARIO PASSED');
