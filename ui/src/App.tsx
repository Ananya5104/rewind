import { useState } from 'react';
import { api } from './api.ts';
import { Compare } from './Compare.tsx';
import { go, StatusPill, useHashRoute, usePoll } from './components.tsx';
import { shortId, type RunInfo } from './model.ts';
import { RunView } from './RunView.tsx';

const SAMPLE_QUESTION = "What's the weather in Paris, and how much is 100 USD in EUR?";

export function App() {
  const route = useHashRoute();
  const [runs, setRuns] = useState<RunInfo[]>([]);
  const [error, setError] = useState('');
  usePoll(() => {
    api.listRuns().then((r) => { setRuns(r); setError(''); }, (e) => setError(String(e.message ?? e)));
  }, 2000, true, []);

  const selected = route[0] === 'runs' ? route[1] : undefined;
  const startAgent = async () => {
    const q = prompt('Question for the sample agent:', SAMPLE_QUESTION);
    if (q) go('runs', await api.start('agent', { question: q }));
  };

  return (
    <div className="app">
      <header>
        <h1>⟲ Rewind</h1>
        <span className="muted">time-travel debugger for durable workflows and AI agents</span>
        <span className="spacer" />
        <button className="primary" onClick={startAgent}>New agent run</button>
      </header>
      <div className="body">
        <nav>
          {error && <div className="error-box">{error}</div>}
          {runs.map((r) => (
            <a key={r.id} href={`#/runs/${r.id}`} className={`run-item ${r.id === selected ? 'active' : ''}`}>
              <div><span className="mono">{shortId(r.id)}</span> <StatusPill status={r.status} /></div>
              <div className="muted small">
                {r.workflow_type}{r.forked_from && <> · fork of {shortId(r.forked_from)} @#{r.forked_at_command}</>}
              </div>
            </a>
          ))}
          {runs.length === 0 && !error && <div className="muted pad">No runs yet. Start one with “New agent run”.</div>}
        </nav>
        <main>
          {route[0] === 'runs' && route[1] && <RunView id={route[1]} key={route[1]} />}
          {route[0] === 'compare' && route[1] && route[2] && <Compare leftId={route[1]} rightId={route[2]} />}
          {!route[0] && <div className="pad muted">Select a run on the left.</div>}
        </main>
      </div>
    </div>
  );
}
