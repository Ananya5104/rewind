import { useEffect, useState } from 'react';
import { llmSummary, type Command, type RunInfo } from './model.ts';

export function useHashRoute(): string[] {
  const parse = () => window.location.hash.replace(/^#\/?/, '').split('/').filter(Boolean).map(decodeURIComponent);
  const [route, setRoute] = useState(parse);
  useEffect(() => {
    const on = () => setRoute(parse());
    window.addEventListener('hashchange', on);
    return () => window.removeEventListener('hashchange', on);
  }, []);
  return route;
}

export const go = (...parts: string[]) => {
  window.location.hash = '#/' + parts.map(encodeURIComponent).join('/');
};

/** Calls fn now and every `ms` while `active`. */
export function usePoll(fn: () => void, ms: number, active: boolean, deps: unknown[]) {
  useEffect(() => {
    fn();
    if (!active) return;
    const t = setInterval(fn, ms);
    return () => clearInterval(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [active, ...deps]);
}

export function StatusPill({ status }: { status: RunInfo['status'] | Command['status'] }) {
  return <span className={`pill pill-${status}`}>{status}</span>;
}

export function OriginBadge({ origin }: { origin: Command['origin'] }) {
  const label = { reused: 'reused from source', edited: 'edited', live: 'executed' }[origin];
  return <span className={`badge badge-${origin}`} title={label}>{origin}</span>;
}

export function JsonView({ value, maxHeight = 260 }: { value: unknown; maxHeight?: number }) {
  return <pre className="json" style={{ maxHeight }}>{JSON.stringify(value, null, 2)}</pre>;
}

const kindIcon: Record<Command['kind'], string> = { step: '▸', sleep: '⏱', signal: '✉' };

/** Renders one command of a run's timeline. */
export function CommandCard(props: {
  cmd: Command;
  dimmed?: boolean;
  selected?: boolean;
  onSelect?: () => void;
  actions?: React.ReactNode;
}) {
  const { cmd } = props;
  const [raw, setRaw] = useState(false);
  return (
    <div className={`card ${props.dimmed ? 'dimmed' : ''} ${props.selected ? 'selected' : ''}`} onClick={props.onSelect}>
      <div className="card-head">
        <span className="cmd-id">#{cmd.id}</span>
        <span className="kind">{kindIcon[cmd.kind]}</span>
        <span className={`name role-${cmd.role}`}>{cmd.name}</span>
        <StatusPill status={cmd.status} />
        <OriginBadge origin={cmd.origin} />
        {cmd.attempts > 1 && <span className="muted">{cmd.attempts} attempts</span>}
        <span className="spacer" />
        <button className="link" onClick={(e) => { e.stopPropagation(); setRaw(!raw); }}>{raw ? 'hide events' : 'events'}</button>
      </div>
      {cmd.errors.length > 0 && <div className="errors">{cmd.errors.map((e, i) => <div key={i}>attempt {i + 1}: {e}</div>)}</div>}
      <CommandBody cmd={cmd} />
      {raw && <JsonView value={cmd.events} />}
      {props.actions && <div className="card-actions" onClick={(e) => e.stopPropagation()}>{props.actions}</div>}
    </div>
  );
}

export function CommandBody({ cmd }: { cmd: Command }) {
  if (cmd.kind === 'step' && cmd.role === 'llm' && cmd.output) {
    const s = llmSummary(cmd.output);
    return (
      <div className="llm">
        {s.text && <div className="llm-text">“{s.text}”</div>}
        {s.toolCalls.map((tc, i) => (
          <div key={i} className="tool-call">→ calls <b>{tc.name}</b> <code>{JSON.stringify(tc.input)}</code></div>
        ))}
        <div className="muted small">model {s.model} · stop_reason {s.stop}</div>
      </div>
    );
  }
  if (cmd.kind === 'sleep') {
    const p = cmd.output as { fire_at?: string; duration_ms?: number } | null;
    return <div className="muted">sleep {p?.duration_ms} ms, fires at {p?.fire_at}</div>;
  }
  if (cmd.output === null || cmd.output === undefined) return null;
  return <JsonView value={cmd.output} maxHeight={160} />;
}
