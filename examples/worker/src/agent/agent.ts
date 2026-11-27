// A small tool-using AI agent written as a durable workflow. Every LLM call and
// every tool call is a step, so:
//   - a crash mid-run never repeats (or re-pays for) an LLM call that finished;
//   - the run's history is a complete, inspectable timeline of the agent's
//     reasoning and actions, which the debugger can rewind, edit and replay.
import type Anthropic from '@anthropic-ai/sdk';
import { defineWorkflow, WorkflowError } from '@rewind/sdk';
import { llmFromEnv, type LLMResponse } from './llm.ts';
import { runTool, tools } from './tools.ts';

const SYSTEM = 'You are a concise travel assistant. Use the tools for weather and currency facts; ' +
  'never guess numbers. Answer in one or two sentences.';

const llm = llmFromEnv();

export interface AgentInput {
  question: string;
  maxTurns?: number;
}

export interface AgentResult {
  answer: string;
  turns: number;
  stop_reason: string | null;
}

const llmRetry = { retry: { maxAttempts: 5, initialIntervalMs: 2_000, maxIntervalMs: 30_000 } };

export const agent = defineWorkflow('agent', async (ctx, input: AgentInput): Promise<AgentResult> => {
  const messages: Anthropic.MessageParam[] = [{ role: 'user', content: input.question }];
  const maxTurns = input.maxTurns ?? 8;

  for (let turn = 1; turn <= maxTurns; turn++) {
    // Durable LLM call: on replay the recorded response is returned and the
    // model is not called again.
    const res: LLMResponse = await ctx.step(`llm-${turn}`, () =>
      llm.complete({ system: SYSTEM, tools, messages }), llmRetry);
    messages.push({ role: 'assistant', content: res.content as Anthropic.ContentBlockParam[] });

    if (res.stop_reason !== 'tool_use') {
      const answer = res.content.filter((b) => b.type === 'text').map((b) => (b as Anthropic.TextBlock).text).join('');
      return { answer, turns: turn, stop_reason: res.stop_reason };
    }

    // Durable tool calls; all results go back in a single user message.
    const results: Anthropic.ToolResultBlockParam[] = [];
    const uses = res.content.filter((b): b is Anthropic.ToolUseBlock => b.type === 'tool_use');
    for (const [i, use] of uses.entries()) {
      const out = await ctx.step(`tool-${turn}.${i}-${use.name}`, async () => runTool(use.name, use.input));
      results.push({ type: 'tool_result', tool_use_id: use.id, content: JSON.stringify(out) });
    }
    messages.push({ role: 'user', content: results });
  }
  throw new WorkflowError(`agent did not finish within ${maxTurns} turns`);
});
