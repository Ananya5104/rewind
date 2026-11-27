import { useState } from 'react';
import { api } from './api.ts';
import { CommandCard, StatusPill, usePoll } from './components.tsx';
import { align, commands, forkStats, shortId, type EventInfo, type RunInfo } from './model.ts';

/** Side-by-side comparison of two runs, aligned by command position. */
export function Compare({ leftId, rightId }: { leftId: string; rightId: string }) {
  const [l, setL] = useState<{ run: RunInfo; events: EventInfo[] } | null>(null);
  const [r, setR] = useState<{ run: RunInfo; events: EventInfo[] } | null>(null);
  const active = !l || !r || l.run.status === 'running' || r.run.status === 'running';
  usePoll(() => {
    api.getRun(leftId).then(setL);
    api.getRun(rightId).then(setR);
  }, 1000, active, [leftId, rightId]);
  if (!l || !r) return <div className="muted pad">loading…</div>;

  const rows = align(commands(l.events), commands(r.events));
  const stats = forkStats(commands(r.events));
  const answer = (x: { run: RunInfo }) => (x.run.result as any)?.answer ?? JSON.stringify(x.run.result ?? x.run.error ?? null);
  const label: Record<string, string> = {
    same: 'identical', edited: 'edited', changed: 'different', 'only-left': 'left only', 'only-right': 'right only',
  };

  return (
    <div className="compare">
      <h2>Compare</h2>
      {r.run.forked_from === l.run.id && (
        <div className="stats">
          The right run is a fork of the left at #{r.run.forked_at_command}. It reused <b>{stats.llmReused}</b> LLM call(s)
          and {stats.toolsReused} tool call(s), and executed <b>{stats.llmLive}</b> LLM call(s) live.
        </div>
      )}
      <div className="compare-grid header">
        {[l, r].map((x) => (
          <div key={x.run.id} className="compare-head">
            <a href={`#/runs/${x.run.id}`} className="mono">{shortId(x.run.id)}</a> <StatusPill status={x.run.status} />
            <div className="answer">{answer(x)}</div>
          </div>
        ))}
      </div>
      {rows.map((row) => (
        <div key={row.id} className={`compare-row diff-${row.diff}`}>
          <div className="diff-label">#{row.id} · {label[row.diff]}</div>
          <div className="compare-grid">
            <div>{row.left ? <CommandCard cmd={row.left} /> : <div className="empty-cell">—</div>}</div>
            <div>{row.right ? <CommandCard cmd={row.right} /> : <div className="empty-cell">—</div>}</div>
          </div>
        </div>
      ))}
    </div>
  );
}
