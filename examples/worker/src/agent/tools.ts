// Tools for the sample travel agent. Deterministic local data so that runs
// are reproducible and free.
import type Anthropic from '@anthropic-ai/sdk';

export const tools: Anthropic.Tool[] = [
  {
    name: 'get_weather',
    description: 'Current weather for a city. Returns temperature in Celsius and a short description.',
    input_schema: {
      type: 'object',
      properties: { city: { type: 'string', description: 'City name, e.g. "Paris"' } },
      required: ['city'],
      additionalProperties: false,
    },
    strict: true,
  },
  {
    name: 'convert_currency',
    description: 'Convert an amount of money between two ISO 4217 currencies (e.g. USD, EUR) at today\'s rate.',
    input_schema: {
      type: 'object',
      properties: {
        amount: { type: 'number' },
        from: { type: 'string', description: 'ISO code of the source currency' },
        to: { type: 'string', description: 'ISO code of the target currency' },
      },
      required: ['amount', 'from', 'to'],
      additionalProperties: false,
    },
    strict: true,
  },
];

const WEATHER: Record<string, { temp_c: number; conditions: string }> = {
  paris: { temp_c: 18, conditions: 'light rain' },
  london: { temp_c: 14, conditions: 'overcast' },
  tokyo: { temp_c: 22, conditions: 'clear skies' },
  'new york': { temp_c: 9, conditions: 'windy' },
};

/** Units of each currency per 1 USD. */
const PER_USD: Record<string, number> = { USD: 1, EUR: 0.92, GBP: 0.79, JPY: 151.2 };

/**
 * The demo bug: with FX_BUG on (the default), the converter divides by the
 * rate instead of multiplying, so 100 USD comes out as 108.70 EUR instead of
 * 92.00 EUR. The debugger scenario finds this in the timeline and fixes the
 * run by editing this step's output. Set FX_BUG=0 to run the fixed code.
 */
const FX_BUG = process.env.FX_BUG !== '0';

export function runTool(name: string, input: any): unknown {
  switch (name) {
    case 'get_weather': {
      const w = WEATHER[String(input.city).toLowerCase()];
      if (!w) return { error: `no weather data for ${input.city}` };
      return { city: input.city, ...w };
    }
    case 'convert_currency': {
      const from = PER_USD[String(input.from).toUpperCase()];
      const to = PER_USD[String(input.to).toUpperCase()];
      if (!from || !to) return { error: `unsupported currency pair ${input.from}/${input.to}` };
      const rate = to / from;
      const converted = FX_BUG ? input.amount / rate : input.amount * rate;
      return {
        amount: input.amount, from: input.from, to: input.to,
        rate: Number(rate.toFixed(4)), converted: Number(converted.toFixed(2)),
      };
    }
    default:
      return { error: `unknown tool ${name}` };
  }
}
