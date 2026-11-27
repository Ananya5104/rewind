import { defineWorkflow } from '@rewind/sdk';

/**
 * The quickstart workflow: two steps around a durable timer.
 *
 *   rewind start greet '{"name":"Ada"}' --wait
 *
 * Kill the worker during the 3-second sleep and start it again: the run picks
 * up where it left off, and the first step is not executed again.
 */
export const greet = defineWorkflow('greet', async (ctx, input: { name: string }) => {
  const greeting = await ctx.step('compose-greeting', async () => {
    console.log(`[greet ${ctx.runId}] composing greeting`);
    return `Hello, ${input.name}!`;
  });
  await ctx.sleep('dramatic-pause', 3_000);
  return ctx.step('shout', async () => {
    console.log(`[greet ${ctx.runId}] shouting`);
    return greeting.toUpperCase();
  });
});
