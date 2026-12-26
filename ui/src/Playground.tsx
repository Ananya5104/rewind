import { useState } from 'react';
import { api } from './api.ts';
import { EditDialog, go, usePoll } from './components.tsx';
import {
  commands, correctedConversion, forkStats, llmSummary, shortId,
  type Command, type EventInfo, type RunInfo,
} from './model.ts';

const SAMPLES = [
  "What's the weather in Paris, and how much is 100 USD in EUR?",
  "What's the weather in Tokyo, and how much is 250 USD in JPY?",
  'How much is 80 GBP in USD?',
  "What's the weather in London?",
];

/**
 * The public "try the agent" page: ask the sample agent a question, watch its
 * steps arrive, then change any step's result and replay from there.
 * Routes: #/try (ask) and #/try/<run id> (a run as a conversation).
 */
export function Playground({ runId }: { runId?: string }) {
  return runId ? <Conversation id={runId} key={runId} /> : <Ask />;
}

function Ask() {
  const [question, setQuestion] = useState(SAMPLES[0]);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState('');
  const submit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!question.trim()) return;
    setBusy(true);
    setErr('');
    try {
      go('try', await api.start('agent', { question: question.trim() }));
    } catch (e: any) {
      setErr(e.message ?? String(e));
      setBusy(false);
    }
  };
  return (
    <div className="playground">
      <section className="hero">
        <h2>Rewind an AI agent, change one step, replay the rest.</h2>
        <p className="muted">
          Rewind runs programs as a series of recorded steps, so a crash never repeats finished work. Because every step is
          recorded, you can go back to any point in an AI agent's run, change what happened there, and replay from that
          point. The steps before it are reused from the recording, so those LLM calls aren't made (or paid for) again.
        </p>
        <ol className="how">
          <li><b>Ask</b> the travel agent a question. It uses a weather tool and a currency tool.</li>
          <li><b>Watch</b> each LLM call and tool call get recorded as a step.</li>
          <li><b>Change</b> any step's result and replay. Only the steps after it run again.</li>
        </ol>
      </section>
      <form className="ask" onSubmit={submit}>
        <input value={question} onChange={(e) => setQuestion(e.target.value)} maxLength={300}
          aria-label="question for the agent" placeholder="Ask about weather or currency…" />
        <button className="primary big" disabled={busy || !question.trim()}>{busy ? 'Starting…' : 'Ask the agent'}</button>
      </form>
      <div className="samples">
        {SAMPLES.map((s) => <button key={s} type="button" className="chip" onClick={() => setQuestion(s)}>{s}</button>)}
      </div>
      {err && <div className="error-box">{err}</div>}
      <p className="muted small">
        The demo agent uses a deterministic stand-in for the LLM, so it knows Paris, London, Tokyo and New York, plus
        USD, EUR, GBP and JPY. Its currency tool has a planted bug for you to find.
      </p>
    </div>
  );
}

function Conversation({ id }: { id: string }) {
  const [data, setData] = useState<{ run: RunInfo; events: EventInfo[] } | null>(null);
  const [err, setErr] = useState('');
  const [editing, setEditing] = useState<{ cmd: Command; initial?: unknown } | null>(null);
  const running = data?.run.status === 'running';
  usePoll(() => {
    api.getRun(id).then(setData, (e) => setErr(String(e.message ?? e)));
  }, 700, running || !data, [id]);

  if (err) return <div className="playground"><div className="error-box">{err}</div><a href="#/try">← ask something else</a></div>;
  if (!data) return <div className="playground muted">loading…</div>;
  const { run, events } = data;
  if (run.workflow_type !== 'agent') {
    return <div className="playground">This run isn't an agent run. <a href={`#/runs/${run.id}`}>Open it in the debugger</a>.</div>;
  }
  const cmds = commands(events);
  const stats = forkStats(cmds);
  const question = (run.input as { question?: string })?.question ?? '';
  const answer = (run.result as { answer?: string } | undefined)?.answer;
  const bug = cmds.map((c) => ({ c, fix: correctedConversion(c) })).find((x) => x.fix);

  const fork = async (cmd: Command, output?: { value: unknown }) => {
    const newId = await api.fork(run.id, cmd.id, output);
    setEditing(null);
    go('try', newId);
  };
  const forkNow = (cmd: Command, output?: { value: unknown }) =>
    fork(cmd, output).catch((e) => setErr(`Replay failed: ${e.message}`));

  return (
    <div className="playground">
      <div className="conv-top">
        <a href="#/try">← ask something else</a>
        <span className="spacer" />
        <a href={`#/runs/${run.id}`}>open in the full debugger</a>
      </div>

      {run.forked_from && (
        <div className="stats">
          <b>This is a replay</b> of <a href={`#/try/${run.forked_from}`}>run {shortId(run.forked_from)}</a> from step #{run.forked_at_command}.
          {' '}Reused <b>{stats.llmReused}</b> LLM call{stats.llmReused === 1 ? '' : 's'} and {stats.toolsReused} tool
          call{stats.toolsReused === 1 ? '' : 's'} from the recording; ran <b>{stats.llmLive}</b> LLM call{stats.llmLive === 1 ? '' : 's'} live.
          {' '}<a href={`#/compare/${run.forked_from}/${run.id}`}>Compare side by side</a>
        </div>
      )}

      <div className="conv">
        <Bubble who="you">{question}</Bubble>
        {cmds.map((c) => <Step key={c.id} cmd={c} finished={!running}
          onEdit={() => setEditing({ cmd: c })} onRerun={() => forkNow(c)} />)}
        {running && <Bubble who="agent" pending>thinking…</Bubble>}
        {!running && answer && <Bubble who="agent" final>{answer}</Bubble>}
        {!running && !answer && run.status !== 'completed' && (
          <Bubble who="agent" final>The run ended as <b>{run.status}</b>{run.error ? `: ${run.error}` : ''}.</Bubble>
        )}
      </div>

      {!running && bug && (
        <div className="hint">
          <div>
            <b>Spot the bug?</b> The currency tool returned <b>{String((bug.c.output as any).converted)}</b>, but{' '}
            {String((bug.c.output as any).amount)} × rate {String((bug.c.output as any).rate)} ={' '}
            <b>{String(bug.fix!.converted)}</b>. The code divides by the rate instead of multiplying.
          </div>
          <div className="hint-actions">
            <button className="primary" onClick={() => forkNow(bug.c, { value: bug.fix })}>Fix it and replay from step #{bug.c.id}</button>
            <button onClick={() => setEditing({ cmd: bug.c, initial: bug.fix })}>Edit the result myself</button>
          </div>
          <div className="muted small">The LLM calls before that step will be reused, not made again.</div>
        </div>
      )}
      {!running && !bug && !run.forked_from && cmds.length > 0 && (
        <div className="hint muted">
          Try changing a step: click <b>change result</b> on a tool call (say, make Paris 35°C and sunny) and the agent
          replays from there with your version of events.
        </div>
      )}

      {editing && <EditDialog cmd={editing.cmd} initial={editing.initial}
        onCancel={() => setEditing(null)} onSave={(v) => fork(editing.cmd, { value: v })} />}
    </div>
  );
}

function Bubble(props: { who: 'you' | 'agent'; pending?: boolean; final?: boolean; children: React.ReactNode }) {
  return (
    <div className={`bubble bubble-${props.who} ${props.pending ? 'pending' : ''} ${props.final ? 'final' : ''}`}>
      <div className="who">{props.who === 'you' ? 'You' : 'Agent'}</div>
      <div>{props.children}</div>
    </div>
  );
}

function Step(props: { cmd: Command; finished: boolean; onEdit: () => void; onRerun: () => void }) {
  const { cmd } = props;
  const badge = cmd.origin !== 'live' && <span className={`badge badge-${cmd.origin}`}>{cmd.origin === 'reused' ? 'reused' : 'edited by you'}</span>;
  const actions = props.finished && cmd.kind === 'step' && cmd.status === 'completed' && (
    <span className="step-actions">
      <button className="link" onClick={props.onEdit}>change result</button>
      <button className="link" onClick={props.onRerun} title="Fork from here and run this step again">re-run from here</button>
    </span>
  );
  if (cmd.role === 'llm') {
    const s = llmSummary(cmd.output);
    if (s.toolCalls.length === 0) return null; // the final answer is shown as its own bubble
    return (
      <div className="step step-llm">
        <span className="step-n">#{cmd.id}</span> 🧠 <i>{s.text || 'decides to use a tool'}</i> {badge}{actions}
      </div>
    );
  }
  if (cmd.role === 'tool') {
    const tool = cmd.name.replace(/^tool-[\d.]+-/, '');
    return (
      <div className="step step-tool">
        <div><span className="step-n">#{cmd.id}</span> 🔧 <b>{tool}</b> returned {badge}{actions}</div>
        <code className="tool-out">{cmd.status === 'completed' ? JSON.stringify(cmd.output) : cmd.status}</code>
      </div>
    );
  }
  return <div className="step"><span className="step-n">#{cmd.id}</span> {cmd.name} · {cmd.status} {actions}</div>;
}
