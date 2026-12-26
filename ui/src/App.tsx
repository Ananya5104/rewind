import { useEffect, useState } from 'react';
import { api, type ServerConfig } from './api.ts';
import { Compare } from './Compare.tsx';
import { go, Modal, parseJSON, StatusPill, useHashRoute, usePoll } from './components.tsx';
import { shortId, statusCounts, WORKFLOW_TEMPLATES, type RunInfo } from './model.ts';
import { Playground } from './Playground.tsx';
import { RunView } from './RunView.tsx';

const STATUSES = ['running', 'completed', 'failed', 'cancelled'] as const;

export function App() {
  const route = useHashRoute();
  const [cfg, setCfg] = useState<ServerConfig | null>(null);
  const [dialog, setDialog] = useState<'start' | 'archive' | null>(null);
  useEffect(() => { api.config().then(setCfg, () => setCfg({ public: false })); }, []);
  if (!cfg) return null;

  // In the public demo, the landing page is the playground.
  const page = route[0] ?? (cfg.public ? 'try' : '');
  return (
    <div className="app">
      <header>
        <h1><a href="#/" className="logo">⟲ Rewind</a></h1>
        <nav className="tabs">
          <a href="#/try" className={page === 'try' ? 'active' : ''}>Try the agent</a>
          <a href="#/runs" className={page !== 'try' ? 'active' : ''}>Runs</a>
        </nav>
        <span className="spacer" />
        {cfg.public && <span className="muted small">public demo · runs are visible to everyone</span>}
        {!cfg.public && <button onClick={() => setDialog('archive')}>Archive…</button>}
        <button className="primary" onClick={() => setDialog('start')}>New run</button>
      </header>
      {page === 'try'
        ? <main className="full"><Playground runId={route[1]} /></main>
        : <Dashboard route={route} />}
      {dialog === 'start' && <StartDialog cfg={cfg} onClose={() => setDialog(null)} />}
      {dialog === 'archive' && <ArchiveDialog onClose={() => setDialog(null)} />}
    </div>
  );
}

function Dashboard({ route }: { route: string[] }) {
  const [status, setStatus] = useState('');
  const [type, setType] = useState('');
  const [search, setSearch] = useState('');
  const [runs, setRuns] = useState<RunInfo[]>([]);
  const [types, setTypes] = useState<string[]>([]);
  const [error, setError] = useState('');
  usePoll(() => {
    api.listRuns({ status, type, limit: 200 }).then((r) => {
      setRuns(r);
      setError('');
      setTypes((prev) => [...new Set([...prev, ...r.map((x) => x.workflow_type)])].sort());
    }, (e) => setError(String(e.message ?? e)));
  }, 2000, true, [status, type]);

  const selected = route[0] === 'runs' ? route[1] : undefined;
  const q = search.trim().toLowerCase();
  const shown = q ? runs.filter((r) => r.id.toLowerCase().includes(q) || r.workflow_type.toLowerCase().includes(q)) : runs;

  return (
    <div className="body">
      <aside>
        <div className="filters">
          <input type="search" placeholder="Search id or type" value={search} onChange={(e) => setSearch(e.target.value)} aria-label="search runs" />
          <div className="filter-row">
            <select value={status} onChange={(e) => setStatus(e.target.value)} aria-label="filter by status">
              <option value="">all statuses</option>
              {STATUSES.map((s) => <option key={s} value={s}>{s}</option>)}
            </select>
            <select value={type} onChange={(e) => setType(e.target.value)} aria-label="filter by workflow type">
              <option value="">all workflows</option>
              {types.map((t) => <option key={t} value={t}>{t}</option>)}
            </select>
          </div>
        </div>
        {error && <div className="error-box">{error}</div>}
        {shown.map((r) => (
          <a key={r.id} href={`#/runs/${r.id}`} className={`run-item ${r.id === selected ? 'active' : ''}`}>
            <div><span className="mono">{shortId(r.id)}</span> <StatusPill status={r.status} /></div>
            <div className="muted small">
              {r.workflow_type} · {new Date(r.created_at).toLocaleTimeString()}
              {r.forked_from && <> · fork of {shortId(r.forked_from)} @#{r.forked_at_command}</>}
            </div>
          </a>
        ))}
        {shown.length === 0 && !error && <div className="muted pad">No matching runs. Start one with “New run”.</div>}
      </aside>
      <main>
        {route[0] === 'runs' && route[1] && <RunView id={route[1]} key={route[1]} />}
        {route[0] === 'compare' && route[1] && route[2] && <Compare leftId={route[1]} rightId={route[2]} />}
        {!(route[0] === 'runs' && route[1]) && route[0] !== 'compare' && <Overview runs={runs} filtered={!!(status || type)} />}
      </main>
    </div>
  );
}

function Overview({ runs, filtered }: { runs: RunInfo[]; filtered: boolean }) {
  const counts = statusCounts(runs);
  const failed = runs.filter((r) => r.status === 'failed').slice(0, 8);
  return (
    <div className="overview">
      <h2>Overview</h2>
      <p className="muted small">The {runs.length} most recent runs{filtered ? ' matching the filters' : ''}; refreshes every 2 s.</p>
      <div className="tiles">
        {STATUSES.map((s) => (
          <div key={s} className={`tile tile-${s}`}>
            <div className="tile-n">{counts[s]}</div>
            <div className="tile-label">{s}</div>
          </div>
        ))}
      </div>
      <h3>Recent failures</h3>
      {failed.length === 0 && <p className="muted">None.</p>}
      {failed.map((r) => (
        <a key={r.id} href={`#/runs/${r.id}`} className="fail-row">
          <span className="mono">{shortId(r.id)}</span> <b>{r.workflow_type}</b>
          <span className="muted">{r.error}</span>
        </a>
      ))}
      <p className="muted">Select a run on the left to see its timeline, rewind it, and fork from any step.</p>
    </div>
  );
}

function StartDialog({ cfg, onClose }: { cfg: ServerConfig; onClose: () => void }) {
  const templates = cfg.public ? WORKFLOW_TEMPLATES.filter((t) => cfg.workflows?.includes(t.type)) : WORKFLOW_TEMPLATES;
  const [type, setType] = useState(templates[0]?.type ?? '');
  const [custom, setCustom] = useState('');
  const [text, setText] = useState(JSON.stringify(templates[0]?.input ?? {}, null, 2));
  const [err, setErr] = useState('');
  const [busy, setBusy] = useState(false);
  const parsed = parseJSON(text);
  const workflow = type === '__custom' ? custom.trim() : type;

  const pick = (t: string) => {
    setType(t);
    const tpl = templates.find((x) => x.type === t);
    if (tpl) setText(JSON.stringify(tpl.input, null, 2));
  };
  const start = async () => {
    setBusy(true);
    setErr('');
    try {
      const id = await api.start(workflow, parsed.value);
      onClose();
      go('runs', id);
    } catch (e: any) {
      setErr(e.message ?? String(e));
      setBusy(false);
    }
  };

  return (
    <Modal title="Start a run" onClose={onClose}>
      <div className="template-list">
        {templates.map((t) => (
          <label key={t.type} className={`template ${type === t.type ? 'active' : ''}`}>
            <input type="radio" name="wf" checked={type === t.type} onChange={() => pick(t.type)} />
            <span><b className="mono">{t.type}</b><br /><span className="muted small">{t.description}</span></span>
          </label>
        ))}
        {!cfg.public && (
          <label className={`template ${type === '__custom' ? 'active' : ''}`}>
            <input type="radio" name="wf" checked={type === '__custom'} onChange={() => pick('__custom')} />
            <span><b>Other workflow</b><br />
              <input className="mono" placeholder="workflow type registered by your worker" value={custom}
                onChange={(e) => { setCustom(e.target.value); setType('__custom'); }} />
            </span>
          </label>
        )}
      </div>
      <label className="field">Input (JSON)
        <textarea className="short" value={text} onChange={(e) => setText(e.target.value)} spellCheck={false} aria-label="input JSON" />
      </label>
      {parsed.error && <div className="error-box">invalid JSON: {parsed.error}</div>}
      {err && <div className="error-box">{err}</div>}
      <p className="muted small">A worker that has registered this workflow type picks the run up from the default task queue.</p>
      <div className="modal-actions">
        <button onClick={onClose}>Cancel</button>
        <button className="primary" disabled={!workflow || !!parsed.error || busy} onClick={start}>{busy ? 'Starting…' : 'Start'}</button>
      </div>
    </Modal>
  );
}

function ArchiveDialog({ onClose }: { onClose: () => void }) {
  const [hours, setHours] = useState('24');
  const [result, setResult] = useState<string>('');
  const [busy, setBusy] = useState(false);
  const h = Number(hours);
  const valid = hours.trim() !== '' && Number.isFinite(h) && h >= 0;
  const run = async () => {
    setBusy(true);
    try {
      const n = await api.archive(Math.round(h * 3600));
      setResult(`Archived ${n} run${n === 1 ? '' : 's'}.`);
    } catch (e: any) {
      setResult(`Failed: ${e.message}`);
    }
    setBusy(false);
  };
  return (
    <Modal title="Archive finished runs" onClose={onClose}>
      <p className="muted">
        Moves completed, failed and cancelled runs (and their histories) out of the hot tables into the archive. Archived
        runs can still be opened by id, read-only. Running runs are never touched.
      </p>
      <label className="field">Finished more than … hours ago
        <input type="number" min={0} step="any" value={hours} onChange={(e) => setHours(e.target.value)} />
      </label>
      {result && <div className="notice">{result}</div>}
      <div className="modal-actions">
        <button onClick={onClose}>Close</button>
        <button className="primary" disabled={!valid || busy} onClick={run}>{busy ? 'Archiving…' : 'Archive'}</button>
      </div>
    </Modal>
  );
}
