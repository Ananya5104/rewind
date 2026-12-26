import { useState } from 'react';
import { api } from './api.ts';
import { CommandCard, EditDialog, go, JsonView, Modal, parseJSON, StatusPill, usePoll } from './components.tsx';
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
  const [dialog, setDialog] = useState<'signal' | 'cancel' | null>(null);
  const [tick, setTick] = useState(0); // bumped after an action to refetch now

  const running = data?.run.status === 'running';
  usePoll(() => {
    api.getRun(id).then(setData, (e) => setErr(String(e.message ?? e)));
  }, 1000, running || !data, [id, tick]);

  if (err) return <div className="error-box">{err}</div>;
  if (!data) return <div className="muted pad">loading…</div>;
  const { run, events } = data;
  const cmds = commands(events);
  const maxId = cmds.length ? cmds[cmds.length - 1].id : 0;
  const pos = cursor ?? maxId;
  const stats = forkStats(cmds);
  const result = run.result as { answer?: string } | undefined;

  const replay = async (cmd: Command, output?: { value: unknown }) => {
    const newId = await api.fork(run.id, cmd.id, output);
    setEditing(null);
    go('runs', newId);
  };
  const replayNow = (cmd: Command) => replay(cmd).catch((e) => alert(`Fork failed: ${e.message}`));
  const done = () => { setDialog(null); setTick((t) => t + 1); };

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
          {run.cancel_requested && running && (
            <div className="notice">Cancellation requested{run.cancel_reason ? `: ${run.cancel_reason}` : ''}. The run stops at its next step boundary.</div>
          )}
          {run.archived && <div className="notice">Archived: this run is read-only.</div>}
        </div>
        <div className="run-actions">
          {running && !run.archived && <>
            <button onClick={() => setDialog('signal')}>Send signal</button>
            <button className="danger" disabled={run.cancel_requested} onClick={() => setDialog('cancel')}>Cancel run</button>
          </>}
          {run.workflow_type === 'agent' && <a className="button" href={`#/try/${run.id}`}>Open in playground</a>}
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
                <button onClick={() => replayNow(c)} title="Fork: reuse #0..#{c.id - 1}, run this step again">Replay from here</button>
                <button className="primary" onClick={() => setEditing(c)}>Edit output &amp; replay</button>
              </>
            ) : undefined}
          />
        ))}
        {cmds.length === 0 && <div className="muted pad">no steps recorded yet</div>}
      </div>

      {editing && <EditDialog cmd={editing} onCancel={() => setEditing(null)} onSave={(v) => replay(editing, { value: v })} />}
      {dialog === 'signal' && <SignalDialog runId={run.id} onClose={() => setDialog(null)} onDone={done} />}
      {dialog === 'cancel' && <CancelDialog runId={run.id} onClose={() => setDialog(null)} onDone={done} />}
    </div>
  );
}

function SignalDialog(props: { runId: string; onClose: () => void; onDone: () => void }) {
  const [name, setName] = useState('');
  const [text, setText] = useState('null');
  const [err, setErr] = useState('');
  const parsed = parseJSON(text);
  const send = () => api.signal(props.runId, name.trim(), parsed.value).then(props.onDone, (e) => setErr(e.message));
  return (
    <Modal title="Send signal" onClose={props.onClose}>
      <p className="muted">
        The signal goes into the run's inbox. It enters history when the workflow next calls
        <code> waitForSignal(name)</code> with this name.
      </p>
      <label className="field">Name<input value={name} onChange={(e) => setName(e.target.value)} placeholder="approve" autoFocus /></label>
      <label className="field">Payload (JSON)
        <textarea className="short" value={text} onChange={(e) => setText(e.target.value)} spellCheck={false} />
      </label>
      {parsed.error && <div className="error-box">invalid JSON: {parsed.error}</div>}
      {err && <div className="error-box">{err}</div>}
      <div className="modal-actions">
        <button onClick={props.onClose}>Close</button>
        <button className="primary" disabled={!name.trim() || !!parsed.error} onClick={send}>Send</button>
      </div>
    </Modal>
  );
}

function CancelDialog(props: { runId: string; onClose: () => void; onDone: () => void }) {
  const [reason, setReason] = useState('');
  const [err, setErr] = useState('');
  const cancel = () => api.cancel(props.runId, reason.trim()).then(props.onDone, (e) => setErr(e.message));
  return (
    <Modal title="Cancel this run?" onClose={props.onClose}>
      <p className="muted">
        The run stops at its next step boundary and ends as <b>cancelled</b>. Steps that already finished stay in history,
        so you can still fork from them later.
      </p>
      <label className="field">Reason (optional)<input value={reason} onChange={(e) => setReason(e.target.value)} autoFocus /></label>
      {err && <div className="error-box">{err}</div>}
      <div className="modal-actions">
        <button onClick={props.onClose}>Keep running</button>
        <button className="danger" onClick={cancel}>Cancel run</button>
      </div>
    </Modal>
  );
}
