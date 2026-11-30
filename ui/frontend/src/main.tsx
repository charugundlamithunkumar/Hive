import { useCallback, useEffect, useMemo, useState, type CSSProperties, type FormEvent } from 'react';
import { createRoot } from 'react-dom/client';
import { Activity, AlertCircle, BarChart3, Check, Clock3, Database,
  Download, Layers3, Orbit, Play, Radio, RefreshCw, Table2, Terminal } from 'lucide-react';
import { Chart, compareChart, queryChart, rowKey } from './charts';
import { api, count, datasetLabel, method, methods, seconds, stages, statusLabel,
  type DataRow, type Dataset, type Health, type Job, type Method, type Query, type Run } from './data';
import '@fontsource-variable/inter';
import '@fontsource-variable/space-grotesk';
import '@fontsource/ibm-plex-mono/latin-400.css';
import './styles.css';

const ACTIVE = new Set(['queued', 'running']);
const tabs: { id: Query; title: string }[] = [
  { id: 'q1', title: 'Daily traffic' }, { id: 'q2', title: 'Top resources' },
  { id: 'q3', title: 'Hourly errors' }, { id: 'batches', title: 'Batches' },
];
const columns: Record<Query, [string, string][]> = {
  q1: [['log_date', 'Date'], ['status_code', 'Status'], ['request_count', 'Requests'], ['total_bytes', 'Bytes']],
  q2: [['rank_no', 'Rank'], ['resource_path', 'Resource'], ['request_count', 'Requests'], ['total_bytes', 'Bytes'],
       ['distinct_host_count', 'Distinct hosts']],
  q3: [['log_date', 'Date'], ['log_hour', 'Hour'], ['error_request_count', 'Errors'], ['total_request_count', 'Requests'],
       ['error_rate', 'Error rate'], ['distinct_error_hosts', 'Distinct error hosts']],
  batches: [['batch_id', 'Batch ID'], ['record_count', 'Records'], ['malformed_count', 'Malformed']],
};
const friendlyStage = (key: string | null | undefined) => stages.find(stage => stage.key === key)?.label ?? 'Setup';
const err = (e: unknown) => e instanceof Error ? e.message : 'The request could not be completed.';

function Badge({ children, tone = 'neutral' }: { children: React.ReactNode; tone?: string }) {
  return <span className={`badge ${tone}`}><span aria-hidden="true" />{children}</span>;
}

function Engine({ id }: { id: Method }) {
  const selected = method(id);
  return <span className="engine" style={{ '--engine': selected.color } as CSSProperties}>{selected.label}</span>;
}

function Timeline({ job, run }: { job?: Job | null; run?: Run | null }) {
  const metrics = run?.stages ?? [];
  return <ol className="timeline" aria-label="Pipeline stages">
    {stages.map((stage, index) => {
      const event = job?.events.find(e => e.type === 'stage_finished' && e.stage === stage.key);
      const metric = metrics.find(m => m.stage_name === stage.key);
      const complete = !!event || !!metric;
      const current = job?.stage === stage.key && ACTIVE.has(job.status) && !complete;
      const failed = job?.stage === stage.key && job.status === 'failed';
      return <li key={stage.key} className={failed ? 'step failed' : complete ? 'step complete' : current ? 'step current' : 'step'}
        aria-current={current ? 'step' : undefined}>
        <span className="step-node">{failed ? <AlertCircle size={14} /> : complete ? <Check size={14} /> : current ? <Activity size={14} /> : index + 1}</span>
        <span className="step-label">{stage.label}</span>
        <span className="step-value">{seconds(metric?.runtime_seconds ?? event?.seconds)}</span>
      </li>;
    })}
  </ol>;
}

function Metrics({ run }: { run: Run }) {
  const cells = [['Records', count(run.total_records)], ['Malformed', count(run.malformed_records)],
    ['Batches', count(run.total_batches)], ['Avg. batch', count(run.avg_batch_size, 1)], ['Runtime', seconds(run.runtime_seconds)]];
  return <dl className="metrics">{cells.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value}</dd></div>)}</dl>;
}

function DatasetForm({ health, datasets, mysql, job, onStart, refresh }: {
  health: Health[]; datasets: Dataset[]; mysql: string; job: Job | null;
  onStart: (id: string) => void; refresh: () => void;
}) {
  const [chosen, setSelected] = useState<Method | null>(null);
  const [profile, setProfile] = useState('nasa');
  const [size, setSize] = useState('50000');
  const [message, setMessage] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const readyMethods = health.filter(item => item.state === 'ready');
  const selected = chosen ?? readyMethods.find(item => item.id === 'hive')?.id ?? readyMethods[0]?.id ?? 'hive';
  const dataset = datasets.find(item => item.id === profile);
  const engine = health.find(item => item.id === selected);
  const batch = Number(size);
  const valid = Number.isInteger(batch) && batch >= 1 && batch <= 2_147_483_647;
  const batchCount = dataset && valid ? Math.ceil(dataset.expected / batch) : 0;
  const last = dataset && batchCount ? dataset.expected - (batchCount - 1) * batch : 0;
  const locked = submitting || !!job && ACTIVE.has(job.status);
  const allowed = valid && !locked && mysql === 'ready' && !!dataset?.available && engine?.state === 'ready';
  const presets = profile === 'fixture' ? [[10, '10'], [50, '50'], [106, 'All records']] as const
    : [[10000, '10K'], [50000, '50K'], [100000, '100K'], [3461613, 'All records']] as const;

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (!allowed) return;
    setSubmitting(true);
    setMessage('');
    try {
      const next = await api<{ id: string }>('/jobs', { method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ pipeline: selected, dataset: profile, batch_size: batch }) });
      onStart(next.id);
    } catch (e) { setMessage(err(e)); }
    finally { setSubmitting(false); }
  }

  return <form className="panel config" onSubmit={submit}>
    <div className="panel-head"><div className="heading"><Layers3 size={19} /><h2>Run configuration</h2></div>
      <button type="button" className="icon-button" onClick={refresh} title="Check services again" aria-label="Check services again"><RefreshCw size={16} /></button></div>
    <fieldset disabled={locked}>
      <legend>Execution method</legend>
      <div className="method-grid">
        {methods.map(item => {
          const state = health.find(status => status.id === item.id)?.state;
          return <button type="button" className={`method ${selected === item.id ? 'selected' : ''}`}
            style={{ '--engine': item.color } as CSSProperties} key={item.id} onClick={() => { setSelected(item.id); setMessage(''); }}
            aria-pressed={selected === item.id}>
            <span className="method-name"><span aria-hidden="true" />{item.label}</span>
            <span className="method-meta">{state === 'ready' ? item.engine : state ? statusLabel(state) : 'Checking service'}</span>
          </button>;
        })}
      </div>
      {engine && engine.state !== 'ready' && <p className="inline-warning"><AlertCircle size={16} />{engine.message}</p>}
      <label className="field-label" htmlFor="dataset">Input dataset</label>
      <select id="dataset" value={profile} onChange={e => {
        const next = e.target.value;
        setProfile(next);
        setSize(String(datasets.find(item => item.id === next)?.batch_size ?? (next === 'fixture' ? 10 : 50000)));
      }}>
        <option value="nasa">NASA July + August</option><option value="fixture">Quick test fixture</option>
      </select>
      <p className="dataset-files">{dataset?.filenames.join(' · ') || 'Checking input files'}</p>
      {dataset && !dataset.available && <p className="inline-warning"><AlertCircle size={16} />Input files are missing.</p>}
      <label className="field-label" htmlFor="batch-size">Records per batch</label>
      <input id="batch-size" type="number" inputMode="numeric" min="1" max="2147483647" step="1"
        value={size} onChange={e => setSize(e.target.value)} />
      <div className="presets">{presets.map(([value, label]) =>
        <button type="button" key={value} onClick={() => setSize(String(value))} aria-pressed={batch === value}>{label}</button>)}</div>
    </fieldset>
    <dl className="estimate">
      <div><dt>Expected batches</dt><dd>{batchCount ? count(batchCount) : '—'}</dd></div>
      <div><dt>Final batch</dt><dd>{batchCount ? count(last) : '—'}</dd></div>
      <div><dt>Average size</dt><dd>{dataset && batchCount ? count(dataset.expected / batchCount, 1) : '—'}</dd></div>
    </dl>
    {mysql === 'unavailable' && <p className="inline-warning"><AlertCircle size={16} />Start MySQL to run and save results.</p>}
    {message && <p className="inline-warning" role="alert"><AlertCircle size={16} />{message}</p>}
    <button className="primary launch" type="submit" disabled={!allowed}><Play size={17} />{locked ? 'Run in progress' : 'Run pipeline'}</button>
  </form>;
}

function RunMonitor({ job, latest }: { job: Job | null; latest: Run | null }) {
  const [eventsOpen, setEventsOpen] = useState(false);
  const [clock, setClock] = useState(Date.now());
  const active = !!job && ACTIVE.has(job.status);
  useEffect(() => {
    if (!active) return;
    const timer = setInterval(() => setClock(Date.now()), 450);
    return () => clearInterval(timer);
  }, [active]);
  const run = (!job || (job.status === 'success' && latest?.run_id === job.run_id)) ? latest : null;
  const id = job?.status === 'success' ? job.run_id : run?.run_id;
  const visibleStage = friendlyStage(job?.stage);
  const elapsed = seconds(Math.max(0, clock / 1000 - (job?.created_at ?? clock / 1000)));
  return <section className="panel monitor" aria-label="Pipeline monitoring">
    <div className="panel-head"><div className="heading"><Activity size={19} /><h2>{job ? 'Current run' : run ? 'Latest run' : 'Execution timeline'}</h2></div>
      <Badge tone={active ? 'running' : (job?.status ?? run?.status) === 'failed' ? 'failed'
        : (job?.status ?? run?.status) === 'success' ? 'ready' : 'neutral'}>
        {job || run ? statusLabel(job?.status ?? run!.status) : 'Idle'}</Badge></div>
    <div className="monitor-summary">
      {job || run ? <><Engine id={job?.pipeline ?? run!.pipeline_name} /><span>{datasetLabel(job?.dataset ?? run?.dataset ?? null)}</span>
        {id && <a className="text-link" href={`#/runs/${id}`}>Run #{id}</a>}</>
        : <span>Stage timings appear when a run starts.</span>}
      {active && <span className="elapsed"><Clock3 size={15} />{elapsed} since submitted</span>}
    </div>
    <Timeline job={job} run={run} />
    {job?.error && <p className="inline-warning" role="alert"><AlertCircle size={17} />{job.error}</p>}
    {active && <p aria-live="polite" className="active-note"><Radio size={16} />{visibleStage} in progress</p>}
    {run && <Metrics run={run} />}
    {job && <div className="events">
      <button type="button" className="quiet-button" onClick={() => setEventsOpen(!eventsOpen)} aria-expanded={eventsOpen}>
        <Terminal size={16} />{eventsOpen ? 'Hide events' : 'View events'}</button>
      {eventsOpen && <ol className="event-list">{job.events.map((event, index) => <li key={index}>
        <time>{new Date(event.at * 1000).toLocaleTimeString()}</time>
        <span>{event.type === 'results_committed' ? 'MySQL results committed' :
          `${friendlyStage(event.stage)} ${event.type === 'stage_started' ? 'started' : `finished · ${seconds(event.seconds)}`}`}</span>
      </li>)}</ol>}
    </div>}
  </section>;
}

function DataReport({ run }: { run: Run }) {
  const [query, setQuery] = useState<Query>('q3');
  const [bytes, setBytes] = useState(false);
  const [rows, setRows] = useState<DataRow[]>([]);
  const [selected, setSelected] = useState('');
  const [loading, setLoading] = useState(false);
  const [message, setMessage] = useState('');
  const [page, setPage] = useState(1);
  const [batchWindow, setBatchWindow] = useState(0);
  const pageSize = 10;
  const windowSize = 400;
  useEffect(() => {
    let alive = true;
    setLoading(true);
    setMessage('');
    setRows([]);
    const path = query === 'batches' ? `batches?limit=${windowSize}&offset=${batchWindow * windowSize}` : `results/${query}`;
    api<DataRow[]>(`/runs/${run.run_id}/${path}`).then(data => { if (alive) setRows(data); })
      .catch(e => { if (alive) setMessage(err(e)); }).finally(() => { if (alive) setLoading(false); });
    return () => { alive = false; };
  }, [run.run_id, query, batchWindow]);
  const option = useMemo(() => queryChart(query, rows, bytes), [query, rows, bytes]);
  const inspect = useCallback((key: string) => {
    const index = rows.findIndex(row => rowKey(query, row) === key);
    if (index >= 0) setPage(Math.floor(index / pageSize) + 1);
    setSelected(key);
  }, [rows, query]);
  const lastPage = Math.max(1, Math.ceil(rows.length / pageSize));
  const label = tabs.find(tab => tab.id === query)!.title;
  return <section className="panel data-report">
    <div className="panel-head"><div className="heading"><BarChart3 size={19} /><h2>Query results</h2>
      <a href={`#/runs/${run.run_id}`} className="text-link">#{run.run_id}</a></div>
      {query !== 'batches' && <a className="text-link" href={`/api/runs/${run.run_id}/results/${query}/csv`}><Download size={16} />CSV</a>}</div>
    <div className="query-tabs" aria-label="Choose query report">{tabs.map(tab => <button type="button"
      key={tab.id} aria-pressed={query === tab.id} onClick={() => { setQuery(tab.id); setBatchWindow(0); setPage(1); setSelected(''); }}>{tab.title}</button>)}</div>
    <div className="chart-head"><div><h3>{label}</h3>{query === 'q3' && <p>Hour in the original log · blank cells have no observations</p>}</div>
      {query === 'q1' && <button type="button" className="quiet-button" onClick={() => setBytes(!bytes)}>{bytes ? 'Show requests' : 'Show bytes'}</button>}
      {query === 'batches' && run.total_batches > windowSize && <div className="pager">
        <button type="button" disabled={batchWindow === 0} onClick={() => { setBatchWindow(batchWindow - 1); setPage(1); }}>Earlier batches</button>
        <button type="button" disabled={(batchWindow + 1) * windowSize >= run.total_batches}
          onClick={() => { setBatchWindow(batchWindow + 1); setPage(1); }}>Later batches</button>
      </div>}
    </div>
    {loading ? <div className="empty">Loading MySQL results…</div> : message ? <div className="empty error" role="alert">{message}</div>
      : !rows.length ? <div className="empty">This run has no rows for this report.</div> : <>
        <Chart label={`${label} chart. Exact values are in the table below.`} option={option} onSelect={inspect} />
        <div className="table-scroll"><table><thead><tr>{columns[query].map(([key, title]) => <th key={key} scope="col">{title}</th>)}</tr></thead>
          <tbody>{rows.slice((page - 1) * pageSize, page * pageSize).map(row => <tr key={rowKey(query, row)}
            className={selected === rowKey(query, row) ? 'focused-row' : undefined}>
            {columns[query].map(([key]) => <td key={key}><span title={String(row[key])}>{key === 'error_rate'
              ? `${count(Number(row[key]) * 100, 4)}%` : key === 'log_hour' ? `${String(row[key]).padStart(2, '0')}:00`
              : key === 'resource_path' ? String(row[key]) : count(row[key])}</span></td>)}
          </tr>)}</tbody></table></div>
        <div className="pager"><span>{count(rows.length)} rows{query === 'batches' && run.total_batches > windowSize ? ' in this range' : ''}</span>
          <button type="button" disabled={page <= 1} onClick={() => setPage(page - 1)}>Previous</button>
          <span>{page} / {lastPage}</span>
          <button type="button" disabled={page >= lastPage} onClick={() => setPage(page + 1)}>Next</button></div>
      </>}
  </section>;
}

function RunDetails({ id }: { id: string }) {
  const [run, setRun] = useState<Run | null>(null);
  const [error, setError] = useState('');
  useEffect(() => {
    let current = true;
    api<Run>(`/runs/${id}`).then(data => { if (current) setRun(data); })
      .catch(e => { if (current) setError(err(e)); });
    return () => { current = false; };
  }, [id]);
  if (error || !run) return <section className="panel empty" role="status">{error || 'Loading stored run…'}</section>;
  return <>
    <PageTitle title={`Run #${run.run_id}`} description={`${method(run.pipeline_name).label} · ${datasetLabel(run.dataset)} · ${count(run.batch_size)} records per batch`} />
    <RunMonitor job={null} latest={run} />
    {run.status === 'success' && <DataReport key={run.run_id} run={run} />}
  </>;
}

function History({ runs, error }: { runs: Run[]; error: string }) {
  const [filter, setFilter] = useState('');
  const [status, setStatus] = useState('');
  const [dataset, setDataset] = useState('');
  const [batch, setBatch] = useState('');
  const selected = runs.filter(run => (!filter || run.pipeline_name === filter) && (!status || run.status === status)
    && (!dataset || (run.dataset ?? 'unknown') === dataset) && (!batch || run.batch_size === Number(batch)));
  return <><PageTitle title="Run history" description="Explore the pipeline runs saved in MySQL." />
    <section className="panel">
      <div className="filters">
        <label>Method<select value={filter} onChange={e => setFilter(e.target.value)}><option value="">All methods</option>
          {methods.map(item => <option key={item.id} value={item.id}>{item.label}</option>)}</select></label>
        <label>Status<select value={status} onChange={e => setStatus(e.target.value)}><option value="">All statuses</option>
          <option value="success">Complete</option><option value="failed">Failed</option><option value="running">Running</option></select></label>
        <label>Dataset<select value={dataset} onChange={e => setDataset(e.target.value)}><option value="">All inputs</option>
          <option value="nasa">NASA archives</option><option value="fixture">Quick test fixture</option><option value="unknown">Unknown</option></select></label>
        <label>Batch size<input type="number" min="1" placeholder="Any" value={batch} onChange={e => setBatch(e.target.value)} /></label>
      </div>
      {error ? <div className="empty error">{error}</div> : !selected.length ? <div className="empty">No stored runs match these filters.</div> :
        <div className="table-scroll"><table><thead><tr>{['Run', 'Method', 'Dataset', 'Batch size', 'Runtime', 'Status'].map(t =>
          <th key={t} scope="col">{t}</th>)}</tr></thead><tbody>{selected.map(run => <tr key={run.run_id}>
          <td><a className="text-link" href={`#/runs/${run.run_id}`}>#{run.run_id}</a></td><td><Engine id={run.pipeline_name} /></td>
          <td>{datasetLabel(run.dataset)}</td><td>{count(run.batch_size)}</td><td>{seconds(run.runtime_seconds)}</td>
          <td><Badge tone={run.status === 'success' ? 'ready' : run.status === 'failed' ? 'failed' : 'neutral'}>{statusLabel(run.status)}</Badge></td>
        </tr>)}</tbody></table></div>}
    </section></>;
}

function Compare({ runs, error }: { runs: Run[]; error: string }) {
  const [chosen, setChosen] = useState<Partial<Record<Method, string>>>({});
  const [items, setItems] = useState<Run[]>([]);
  const [breakdown, setBreakdown] = useState(false);
  const [message, setMessage] = useState('');
  const [loading, setLoading] = useState(false);
  const ids = methods.map(m => chosen[m.id]).filter(Boolean);
  const sameHash = items.length > 1 && !!items[0].result_hash && items.every(item => item.result_hash === items[0].result_hash);
  const sameSetup = items.length > 1 && items[0].dataset && items.every(item =>
    item.dataset === items[0].dataset && item.batch_size === items[0].batch_size);
  async function compare(event: FormEvent) {
    event.preventDefault();
    setLoading(true);
    setMessage('');
    try { setItems(await api<Run[]>(`/compare?${ids.map(id => `run_ids=${id}`).join('&')}`)); }
    catch (e) { setMessage(err(e)); }
    finally { setLoading(false); }
  }
  return <><PageTitle title="Compare methods" description="Compare stored outputs and measured runtimes across engines." />
    <form className="panel compare-form" onSubmit={compare}>
      <div className="filters">{methods.map(item => <label key={item.id}>{item.label}<select aria-label={item.label} value={chosen[item.id] ?? ''}
        onChange={e => setChosen({ ...chosen, [item.id]: e.target.value })}>
        <option value="">Select a run</option>{runs.filter(run => run.pipeline_name === item.id && run.status === 'success').map(run =>
          <option value={run.run_id} key={run.run_id}>#{run.run_id} · {count(run.total_records)} records · B {count(run.batch_size)}</option>)}
      </select></label>)}</div>
      <button className="primary" disabled={ids.length < 2 || loading}><BarChart3 size={16} />{loading ? 'Loading…' : 'Compare runs'}</button>
      {(error || message) && <p className="inline-warning" role="alert">{error || message}</p>}
    </form>
    {items.length > 0 && <section className="panel">
      <div className="panel-head"><div className="heading"><BarChart3 size={18} /><h2>Runtime comparison</h2></div>
        <button type="button" className="quiet-button" onClick={() => setBreakdown(!breakdown)}>{breakdown ? 'Overall runtime' : 'Stage breakdown'}</button></div>
      <div className="compare-note"><Badge tone={sameHash ? 'ready' : 'neutral'}>{sameHash ? 'Matching result hashes' : 'Inspect result hashes'}</Badge>
        <span>{sameSetup ? 'Matching recorded dataset and batch size' : 'Review dataset and batch sizes before comparing performance.'}</span></div>
      <Chart label="Runtime comparison. Exact runtimes are available in the table." option={compareChart(items, breakdown)} />
      <div className="table-scroll"><table><thead><tr>{['Method', 'Run', 'Dataset', 'Batch size', 'Records', 'Malformed', 'Batches', 'Runtime', 'Result hash']
        .map(t => <th key={t} scope="col">{t}</th>)}</tr></thead><tbody>{items.map(run => <tr key={run.run_id}><td><Engine id={run.pipeline_name} /></td>
        <td><a className="text-link" href={`#/runs/${run.run_id}`}>#{run.run_id}</a></td><td>{datasetLabel(run.dataset)}</td>
        <td>{count(run.batch_size)}</td><td>{count(run.total_records)}</td><td>{count(run.malformed_records)}</td>
        <td>{count(run.total_batches)}</td><td>{seconds(run.runtime_seconds)}</td><td>{run.result_hash ?? '—'}</td></tr>)}</tbody></table></div>
    </section>}
  </>;
}

function PageTitle({ title, description }: { title: string; description: string }) {
  return <div className="page-title"><h1>{title}</h1><p>{description}</p></div>;
}

function App() {
  const [route, setRoute] = useState(location.hash || '#/');
  const [health, setHealth] = useState<Health[]>([]);
  const [datasets, setDatasets] = useState<Dataset[]>([]);
  const [mysql, setMysql] = useState('checking');
  const [runs, setRuns] = useState<Run[]>([]);
  const [historyError, setHistoryError] = useState('');
  const [job, setJob] = useState<Job | null>(null);
  const [jobId, setJobId] = useState<string | null>(localStorage.getItem('nasa-active-job'));
  const [previous, setPrevious] = useState<Run | null>(null);
  const nav = route.startsWith('#/compare') ? 'compare' : route.startsWith('#/runs') ? 'runs' : '';
  const selectedRun = /^#\/runs\/(\d+)$/.exec(route)?.[1];
  const latest = runs.find(item => item.status === 'success');
  const recentId = job?.status === 'success' ? job.run_id : latest?.run_id;
  const refresh = useCallback(() => {
    api<Health[]>('/pipelines').then(setHealth).catch(() => setHealth([]));
    api<Dataset[]>('/datasets').then(setDatasets).catch(() => setDatasets([]));
    api<{ mysql: string }>('/health').then(data => setMysql(data.mysql)).catch(() => setMysql('unavailable'));
  }, []);
  const refreshRuns = useCallback(() => api<Run[]>('/runs').then(data => { setHistoryError(''); setRuns(data); })
    .catch(e => setHistoryError(err(e))), []);
  const follow = useCallback((id: string) => { localStorage.setItem('nasa-active-job', id); setJobId(id); }, []);
  useEffect(() => {
    const navigate = () => setRoute(location.hash || '#/');
    window.addEventListener('hashchange', navigate);
    refresh();
    void refreshRuns();
    if (!localStorage.getItem('nasa-active-job')) api<Job | null>('/jobs/active').then(current => {
      if (current) { setJob(current); follow(current.id); }
    }).catch(() => {});
    return () => window.removeEventListener('hashchange', navigate);
  }, [refresh, refreshRuns, follow]);
  useEffect(() => {
    if (!jobId) return;
    let alive = true;
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      try {
        const status = await api<Job>(`/jobs/${jobId}`);
        if (!alive) return;
        setJob(status);
        if (ACTIVE.has(status.status)) timer = setTimeout(poll, 1100);
        else void refreshRuns();
      } catch (e) {
        if (!alive) return;
        if (err(e) === 'This job was not found.') { localStorage.removeItem('nasa-active-job'); setJobId(null); }
        else timer = setTimeout(poll, 2000);
      }
    }
    void poll();
    return () => { alive = false; clearTimeout(timer); };
  }, [jobId, refreshRuns]);
  useEffect(() => {
    if (!recentId) return;
    let alive = true;
    api<Run>(`/runs/${recentId}`).then(run => { if (alive) setPrevious(run); }).catch(() => {});
    return () => { alive = false; };
  }, [recentId]);

  return <>
    <header className="topbar"><div className="nav-inner">
      <a className="brand" href="#/"><span className="logo"><Orbit size={24} /></span><span>NASA <strong>Log Analytics</strong></span></a>
      <nav aria-label="Main navigation">
        <a href="#/" aria-current={nav === '' ? 'page' : undefined}><Play size={15} />Run</a>
        <a href="#/runs" aria-current={nav === 'runs' ? 'page' : undefined}><Table2 size={15} />History</a>
        <a href="#/compare" aria-current={nav === 'compare' ? 'page' : undefined}><BarChart3 size={15} />Compare</a>
      </nav>
      <div className="db-status"><Database size={16} /><Badge tone={mysql === 'ready' ? 'ready' : 'neutral'}>
        {mysql === 'ready' ? 'MySQL connected' : mysql === 'checking' ? 'Checking MySQL' : 'MySQL offline'}</Badge></div>
    </div></header>
    <main>
      {nav === 'runs' ? selectedRun ? <RunDetails key={selectedRun} id={selectedRun} /> : <History runs={runs} error={historyError} />
        : nav === 'compare' ? <Compare runs={runs} error={historyError} /> : <>
          <section className="hero"><div>
            <div className="archive-label"><span /> JUL–AUG 1995 HTTP ARCHIVE</div>
            <h1>Run a pipeline</h1>
            <p>Run a method, inspect its stages, and explore the results saved to MySQL.</p>
          </div><div className="archive-count"><small>NASA source records</small><strong>3,461,613</strong><span>July and August combined</span></div></section>
          <div className="workspace"><DatasetForm health={health} datasets={datasets} mysql={mysql} job={job} onStart={follow} refresh={refresh} />
            <div className="workspace-results"><RunMonitor job={job} latest={previous} />
              {previous?.status === 'success' && <DataReport key={previous.run_id} run={previous} />}
              {!previous && !job && <section className="panel empty results-empty"><BarChart3 size={24} />
                <h2>Stored results</h2><p>Run a pipeline to view traffic, top resources, hourly errors, and batch counts.</p>
                <a href="#/runs" className="text-link">Open run history</a></section>}
            </div></div>
        </>}
    </main>
  </>;
}

createRoot(document.getElementById('root')!).render(<App />);
