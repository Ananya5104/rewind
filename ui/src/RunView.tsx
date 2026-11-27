import { useState } from 'react';
import { api } from './api.ts';
import { CommandCard, go, JsonView, StatusPill, usePoll } from './components.tsx';
import { commands, durationMs, forkStats, shortId, type Command, type EventInfo, type RunInfo } from './model.ts';

/**
 * One run's timeline with time travel: a scrubber rewinds the view to any
 * command; from the selected command you can replay (fork and re-run it) or
 * edit its output and replay from there.
 */
export function RunView({ id }: { id: string }) {
  const [data, setData] = useState<{ run: RunInfo; events: EventInfo[] } | null>(null);
  const [err, setErr] = useState('');
  const [cursor, setCursor] = useState<number | null>(null);
  const [editing, setEditing] = useState<Command | null>(null);

  const running = data?.run.status === 'running';
  usePoll(() => {
    api.getRun(id).then(setData, (e) => setErr(String(e.message ?? e)));
  }, 1000, running || !data, [id]);

  if (err) return <div className="error-box">{err}</div>;
  if (!data) return <div className="muted pad">loading…</div>;
  const { run, events } = data;
  const cmds = commands(events);
  const maxId = cmds.length ? cmds[cmds.length - 1].id : 0;
  const pos = cursor ?? maxId;
  const stats = forkStats(cmds);
  const result = run.result as { answer?: string } | undefined;

  const replay = async (cmd: Command, output?: { value: unknown }) => {
    try {
      const newId = await api.fork(run.id, cmd.id, output);
      setEditing(null);
      go('runs', newId);
    } catch (e: any) {
      alert(`Fork failed: ${e.message}`);
    }
  };

  return (
    <div className="run-view">
      <div className="run-header">
        <div>
          <h2>{run.workflow_type} <span className="mono muted">{run.id}</span></h2>
          <div className="meta">
            <StatusPill status={run.status} />
            <span className="muted">started {new Date(run.created_at).toLocaleTimeString()}</span>
            {run.completed_at && <span className="muted">took {durationMs(run.created_at, run.completed_at)} ms</span>}
            {run.forked_from && (
              <span>
                fork of <a href={`#/runs/${run.forked_from}`}>{shortId(run.forked_from)}</a> at #{run.forked_at_command}
                {' · '}<a href={`#/compare/${run.forked_from}/${run.id}`}>compare with source</a>
              </span>
            )}
          </div>
        </div>
      </div>

      <div className="io">
        <div><div className="label">input</div><JsonView value={run.input} maxHeight={120} /></div>
        <div>
          <div className="label">{run.status === 'completed' ? 'result' : run.status === 'running' ? 'result (pending)' : 'error'}</div>
          {result?.answer ? <div className="answer">{result.answer}</div> : <JsonView value={run.result ?? run.error ?? null} maxHeight={120} />}
        </div>
      </div>

      {run.forked_from && (
        <div className="stats">
          Replay reused <b>{stats.llmReused}</b> LLM call{stats.llmReused === 1 ? '' : 's'} and {stats.toolsReused} tool call(s) from the
          source run; executed <b>{stats.llmLive}</b> LLM call(s) and {stats.toolsLive} tool call(s) live; {stats.llmEdited + stats.toolsEdited} edited.
        </div>
      )}

      {cmds.length > 0 && (
        <div className="scrubber">
          <span className="label">rewind</span>
          <input type="range" min={0} max={maxId} value={pos} aria-label="rewind to command"
            onChange={(e) => setCursor(Number(e.target.value))} />
          <span className="mono">#{pos} {cmds.find((c) => c.id === pos)?.name}</span>
          {cursor !== null && <button className="link" onClick={() => setCursor(null)}>back to latest</button>}
        </div>
      )}

      <div className="timeline">
        {cmds.map((c) => (
          <CommandCard
            key={c.id}
            cmd={c}
            dimmed={c.id > pos}
            selected={c.id === pos && cursor !== null}
            onSelect={() => setCursor(c.id)}
            actions={c.id === pos && cursor !== null && c.kind === 'step' ? (
              <>
                <span className="muted">Time-travel from #{c.id}:</span>
                <button onClick={() => replay(c)} title="Fork: reuse #0..#{c.id - 1}, run this step again">Replay from here</button>
                <button className="primary" onClick={() => setEditing(c)}>Edit output &amp; replay</button>
              </>
            ) : undefined}
          />
        ))}
        {cmds.length === 0 && <div className="muted pad">no steps recorded yet</div>}
      </div>

      {editing && <EditDialog cmd={editing} onCancel={() => setEditing(null)} onSave={(v) => replay(editing, { value: v })} />}
    </div>
  );
}

function EditDialog(props: { cmd: Command; onCancel: () => void; onSave: (v: unknown) => void }) {
  const [text, setText] = useState(JSON.stringify(props.cmd.output, null, 2));
  let parsed: unknown;
  let error = '';
  try {
    parsed = JSON.parse(text);
  } catch (e: any) {
    error = e.message;
  }
  return (
    <div className="modal-bg" onClick={props.onCancel}>
      <div className="modal" onClick={(e) => e.stopPropagation()}>
        <h3>Edit output of #{props.cmd.id} <span className="mono">{props.cmd.name}</span></h3>
        <p className="muted">
          A new run will be forked: commands #0–#{props.cmd.id - 1} are reused from this run (no LLM or tool calls are repeated),
          this step returns the value below, and everything after it runs live.
        </p>
        <textarea value={text} onChange={(e) => setText(e.target.value)} spellCheck={false} aria-label="edited output JSON" />
        {error && <div className="error-box">invalid JSON: {error}</div>}
        <div className="modal-actions">
          <button onClick={props.onCancel}>Cancel</button>
          <button className="primary" disabled={!!error} onClick={() => props.onSave(parsed)}>Fork &amp; replay</button>
        </div>
      </div>
    </div>
  );
}
