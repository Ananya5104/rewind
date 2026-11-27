// LLM backends for the sample agent: Claude (real API) and a deterministic
// mock (no key, no cost; used by every test and the demo).
import Anthropic from '@anthropic-ai/sdk';

export interface LLMRequest {
  system: string;
  tools: Anthropic.Tool[];
  messages: Anthropic.MessageParam[];
}

/** What an LLM step records in history: everything needed to continue the loop. */
export interface LLMResponse {
  provider: 'claude' | 'mock';
  model: string;
  /** Assistant content blocks, stored whole (including thinking blocks, which must be sent back unchanged). */
  content: Anthropic.ContentBlock[];
  stop_reason: string | null;
  usage: { input_tokens: number; output_tokens: number };
}

export interface LLM {
  complete(req: LLMRequest): Promise<LLMResponse>;
}

/**
 * Claude via the official SDK. The API key is read from ANTHROPIC_API_KEY by
 * the SDK (never hard-coded). Server-side refusal fallback is enabled: if the
 * model declines, the API re-runs the request on a fallback model in the same
 * call.
 */
export class ClaudeLLM implements LLM {
  private readonly client = new Anthropic();
  private readonly model: string;

  constructor(model = process.env.CLAUDE_MODEL ?? 'claude-opus-5-5') {
    this.model = model;
  }

  async complete(req: LLMRequest): Promise<LLMResponse> {
    const res = await this.client.beta.messages.create({
      model: this.model,
      max_tokens: 16000,
      system: req.system,
      tools: req.tools as Anthropic.Beta.BetaTool[],
      messages: req.messages as Anthropic.Beta.BetaMessageParam[],
      betas: ['server-side-fallback-2026-07-01'],
      fallbacks: 'default',
    } as Anthropic.Beta.MessageCreateParamsNonStreaming);
    return {
      provider: 'claude',
      model: res.model,
      content: res.content as unknown as Anthropic.ContentBlock[],
      stop_reason: res.stop_reason,
      usage: { input_tokens: res.usage.input_tokens, output_tokens: res.usage.output_tokens },
    };
  }
}

/**
 * A deterministic stand-in for an LLM. It reads the conversation and decides
 * like a simple agent would: if the question asks for the weather and there
 * is no weather result yet, call get_weather; likewise for a currency
 * conversion; once it has what it needs, answer from the tool results.
 * The same messages always produce the same response.
 */
export class MockLLM implements LLM {
  private readonly delayMs: number;

  constructor(delayMs = Number(process.env.MOCK_LLM_DELAY_MS ?? 300)) {
    this.delayMs = delayMs;
  }

  async complete(req: LLMRequest): Promise<LLMResponse> {
    if (this.delayMs > 0) await new Promise((r) => setTimeout(r, this.delayMs));
    const question = textOf(req.messages[0]?.content);
    const results = toolResults(req.messages);
    const turn = req.messages.filter((m) => m.role === 'assistant').length + 1;

    const weatherCity = /weather in ([A-Z][a-zA-Z ]*?)(?:[,.?]| and|$)/.exec(question)?.[1];
    const fx = /(\d+(?:\.\d+)?)\s*([A-Z]{3})\b.*?\b(?:in|to|into)\s+([A-Z]{3})\b/.exec(question);

    let content: Anthropic.ContentBlock[];
    let stop: string;
    if (weatherCity && !results.get_weather) {
      content = [text(`I'll check the weather in ${weatherCity} first.`),
        toolUse(`toolu_mock_${turn}_0`, 'get_weather', { city: weatherCity })];
      stop = 'tool_use';
    } else if (fx && !results.convert_currency) {
      content = [text(`Now I'll convert ${fx[1]} ${fx[2]} to ${fx[3]}.`),
        toolUse(`toolu_mock_${turn}_0`, 'convert_currency', { amount: Number(fx[1]), from: fx[2], to: fx[3] })];
      stop = 'tool_use';
    } else {
      const parts: string[] = [];
      const w = results.get_weather as any;
      if (w) parts.push(w.error ? `I couldn't get the weather (${w.error}).` : `It's ${w.temp_c}°C with ${w.conditions} in ${w.city}.`);
      const c = results.convert_currency as any;
      if (c) parts.push(c.error ? `I couldn't convert the money (${c.error}).` : `${c.amount} ${c.from} is ${Number(c.converted).toFixed(2)} ${c.to}.`);
      if (parts.length === 0) parts.push("I'm a mock model; I can only answer weather and currency questions.");
      content = [text(parts.join(' '))];
      stop = 'end_turn';
    }
    const inChars = JSON.stringify(req.messages).length + req.system.length;
    const outChars = JSON.stringify(content).length;
    return {
      provider: 'mock', model: 'mock-llm', content, stop_reason: stop,
      usage: { input_tokens: Math.ceil(inChars / 4), output_tokens: Math.ceil(outChars / 4) },
    };
  }
}

function text(t: string): Anthropic.ContentBlock {
  return { type: 'text', text: t, citations: null } as Anthropic.ContentBlock;
}

function toolUse(id: string, name: string, input: unknown): Anthropic.ContentBlock {
  return { type: 'tool_use', id, name, input } as Anthropic.ContentBlock;
}

function textOf(content: Anthropic.MessageParam['content'] | undefined): string {
  if (!content) return '';
  if (typeof content === 'string') return content;
  return content.map((b) => (b.type === 'text' ? b.text : '')).join(' ');
}

/** Latest tool result per tool name, found by matching tool_use ids. */
function toolResults(messages: Anthropic.MessageParam[]): Record<string, unknown> {
  const nameById = new Map<string, string>();
  const out: Record<string, unknown> = {};
  for (const m of messages) {
    if (typeof m.content === 'string') continue;
    for (const b of m.content) {
      if (b.type === 'tool_use') nameById.set(b.id, b.name);
      if (b.type === 'tool_result') {
        const name = nameById.get(b.tool_use_id);
        const raw = typeof b.content === 'string' ? b.content : '';
        if (name) {
          try { out[name] = JSON.parse(raw); } catch { out[name] = raw; }
        }
      }
    }
  }
  return out;
}

export function llmFromEnv(): LLM {
  const choice = process.env.LLM_PROVIDER ?? (process.env.ANTHROPIC_API_KEY ? 'claude' : 'mock');
  return choice === 'claude' ? new ClaudeLLM() : new MockLLM();
}
