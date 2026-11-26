import React, { Fragment, StrictMode, useEffect, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import {
  Activity,
  ArrowRight,
  ArrowUpFromLine,
  Check,
  Clipboard,
  Cloud,
  Download,
  File,
  Gauge,
  HardDrive,
  Info,
  Layers,
  Link,
  Network,
  Radio,
  RefreshCw,
  Server,
  ShieldCheck,
  Sparkles,
  Square,
  Timer,
  Users,
  Wifi,
  X,
} from 'lucide-react';
import './styles.css';

const API_BASE = import.meta.env.VITE_API_URL || 'http://127.0.0.1:8000/api';

const routes = {
  star: { title: 'Send from one source', description: 'Every receiver opens its own TCP stream to the sender and gets the full file directly.', icon: Radio },
  p2p: { title: 'Split chunks across a peer swarm', description: 'The sender divides chunks across all receivers (1× upload), then peers share chunks with each other to complete the file.', icon: Network },
};

const STATUS_LABEL = {
  starting: 'Starting', hashing: 'Hashing file', connecting: 'Connecting', waiting: 'Waiting for peers',
  transferring: 'Transferring', verifying: 'Verifying', complete: 'Complete', error: 'Failed', cancelled: 'Stopped',
};

function usePersistentState(key, initial) {
  const [value, setValue] = useState(() => {
    try {
      const stored = localStorage.getItem(key);
      return stored === null ? initial : JSON.parse(stored);
    } catch {
      return initial;
    }
  });
  useEffect(() => { localStorage.setItem(key, JSON.stringify(value)); }, [key, value]);
  return [value, setValue];
}

function App() {
  const [activeView, setActiveView] = usePersistentState('ds.view', 'send');
  const [file, setFile] = useState(null);
  const [receivers, setReceivers] = usePersistentState('ds.receivers', 2);
  const [serverIp, setServerIp] = usePersistentState('ds.serverIp', '192.168.1.20');
  const [serverPort, setServerPort] = usePersistentState('ds.serverPort', '5000');
  const [senderPort, setSenderPort] = usePersistentState('ds.senderPort', '6000');
  const [receiverPort, setReceiverPort] = usePersistentState('ds.receiverPort', '6001');
  const [ackEvery, setAckEvery] = usePersistentState('ds.ackEvery', 1);
  const [outputFolder, setOutputFolder] = usePersistentState('ds.output', 'received');
  const [transferMode, setTransferMode] = usePersistentState('ds.mode', 'star');
  const [jobId, setJobId] = usePersistentState('ds.jobId', '');
  const [receiverCode, setReceiverCode] = useState('');
  const [job, setJob] = useState(null);
  const [notice, setNotice] = useState('');
  const [uploading, setUploading] = useState(false);
  const [apiOnline, setApiOnline] = useState(false);
  const [copied, setCopied] = useState(false);
  const [dragging, setDragging] = useState(false);

  const running = uploading || (job && !job.finished);
  const useJobRoute = (running || (activeView === 'receive' && job?.role === 'receiver')) && routes[job?.mode];
  const routeMode = useJobRoute ? job.mode : transferMode;
  const routeCount = (useJobRoute && job?.hosts?.filter((host) => host.role === 'receiver').length) || receivers;
  const route = routes[routeMode];
  const ModeIcon = route.icon;
  const connectionText = routeMode === 'p2p' ? `swarm of ${routeCount} peer${routeCount > 1 ? 's' : ''}` : `${routeCount} direct link${routeCount > 1 ? 's' : ''}`;
  const serverHost = job?.hosts?.find((host) => host.role === 'server');

  useEffect(() => {
    let alive = true;
    const check = () => fetch(`${API_BASE}/health`, { cache: 'no-store' })
      .then((response) => alive && setApiOnline(response.ok))
      .catch(() => alive && setApiOnline(false));
    check();
    const timer = setInterval(check, 3000);
    return () => { alive = false; clearInterval(timer); };
  }, []);

  useEffect(() => {
    if (!jobId) { setJob(null); return undefined; }
    let stopped = false;
    let timer;
    const tick = async () => {
      try {
        const response = await fetch(`${API_BASE}/status?id=${jobId}`, { cache: 'no-store' });
        if (stopped) return;
        if (response.status === 404) { setJobId(''); setJob(null); return; }
        const next = await response.json();
        if (stopped) return;
        setJob(next);
        setNotice('');
        if (!next.finished) timer = setTimeout(tick, 400);
      } catch {
        if (stopped) return;
        setNotice('Cannot reach the Python bridge - is "python api.py" running?');
        timer = setTimeout(tick, 1500);
      }
    };
    tick();
    return () => { stopped = true; clearTimeout(timer); };
  }, [jobId]);

  async function startSend() {
    if (!file) { setNotice('Choose a file first'); return; }
    if (!serverIp.trim()) { setNotice('Enter the rendezvous server IP'); return; }
    setNotice('Handing the file to the local bridge... 0%');
    setUploading(true);
    setJob(null);
    const params = new URLSearchParams({
      name: file.name, server: serverIp.trim(), port: String(serverPort), receivers: String(receivers),
      ack_every: String(ackEvery), listen_port: String(senderPort), mode: transferMode,
    });
    try {
      const result = await uploadFile(`${API_BASE}/send?${params}`, file, (percent) => setNotice(`Handing the file to the local bridge... ${percent}%`));
      setNotice('');
      setJobId(result.job_id);
    } catch (error) {
      setNotice(error.message);
    } finally {
      setUploading(false);
    }
  }

  async function startReceive() {
    if (!receiverCode.trim()) { setNotice('Enter a share code first'); return; }
    if (!serverIp.trim()) { setNotice('Enter the rendezvous server IP'); return; }
    setNotice('Joining session...');
    setJob(null);
    try {
      const response = await fetch(`${API_BASE}/receive`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ server: serverIp.trim(), port: Number(serverPort), code: receiverCode.trim(), output: outputFolder, listen_port: Number(receiverPort) }),
      });
      const result = await response.json();
      if (!response.ok) throw new Error(result.error || 'Could not start receiver');
      setNotice('');
      setJobId(result.job_id);
    } catch (error) {
      setNotice(error.message === 'Failed to fetch' ? 'Cannot reach the Python bridge - is "python api.py" running?' : error.message);
    }
  }

  async function stopJob() {
    if (!jobId) return;
    try {
      await fetch(`${API_BASE}/cancel`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ id: jobId }) });
    } catch {
      setNotice('Cannot reach the Python bridge to stop the job');
    }
  }

  function copyCode() {
    if (!job?.code) return;
    navigator.clipboard?.writeText(job.code);
    setCopied(true);
    setTimeout(() => setCopied(false), 1600);
  }

  function reset() {
    setJobId('');
    setJob(null);
    setNotice('');
    setFile(null);
    setReceiverCode('');
  }

  useEffect(() => {
    const query = new URLSearchParams(window.location.search);
    if (query.get('job')) setJobId(query.get('job'));
    if (['send', 'receive'].includes(query.get('view'))) setActiveView(query.get('view'));
  }, []);

  const statusText = notice || job?.error || job?.message || 'Ready to share';
  const loopback = /^(127\.|localhost$)/.test(serverIp.trim());
  const senderJob = job?.role === 'sender' ? job : null;

  return (
    <main className="app-shell">
      <aside className="sidebar">
        <div className="brand"><span className="brand-mark"><Cloud size={19} /></span><span>DropShare<span className="brand-accent">Now</span></span></div>
        <div className="sidebar-rule" />
        <p className="eyebrow">Workspace</p>
        <nav className="nav-list" aria-label="Main navigation">
          <button className={`nav-item ${activeView === 'send' ? 'active' : ''}`} onClick={() => setActiveView('send')}><ArrowUpFromLine size={17} /> Send a file</button>
          <button className={`nav-item ${activeView === 'receive' ? 'active' : ''}`} onClick={() => setActiveView('receive')}><Download size={17} /> Receive a file</button>
        </nav>
        <div className="sidebar-bottom">
          <div className="server-status"><span className={`status-dot ${['Connected', 'Done'].includes(serverHost?.state) ? '' : 'idle'}`} /> <span><strong>Rendezvous</strong><small>{serverIp}:{serverPort} · {serverHost?.state || 'idle'}</small></span></div>
          {job?.local?.ip && <div className="server-status"><span className="status-dot" /> <span><strong>This laptop</strong><small>{job.local.ip}:{job.local.port}</small></span></div>}
          <div className="mini-note"><Info size={15} /><span>Files travel directly between peers. The server only coordinates the handoff.</span></div>
        </div>
      </aside>

      <section className="content">
        <header className="topbar">
          <div><p className="kicker">PRIVATE FILE DISTRIBUTION</p><h1>{activeView === 'send' ? 'Share without the upload bottleneck.' : 'Join a live file share.'}</h1></div>
          <div className="topbar-chip"><span className={`live-dot ${apiOnline ? '' : 'offline'}`} /> {apiOnline ? 'Bridge connected' : 'Bridge offline - run python api.py'}</div>
        </header>

        <div className="workspace-grid">
          <section className="main-panel">
            {activeView === 'send' ? (
              <>
                <div className="panel-heading"><div><p className="section-label">01 / SOURCE</p><h2>Choose what to send</h2><p className="muted">The file is streamed in 64 KiB DATA chunks. It is never stored by the rendezvous server.</p></div><div className="number-badge">01</div></div>
                <label
                  className={`drop-zone ${file ? 'has-file' : ''} ${dragging ? 'dragging' : ''}`}
                  onDragOver={(event) => { event.preventDefault(); if (!running) setDragging(true); }}
                  onDragLeave={() => setDragging(false)}
                  onDrop={(event) => {
                    event.preventDefault();
                    setDragging(false);
                    if (!running && event.dataTransfer?.files?.[0]) setFile(event.dataTransfer.files[0]);
                  }}
                >
                  <input type="file" disabled={running} onChange={(event) => setFile(event.target.files?.[0] ?? null)} />
                  <span className="drop-icon">{file ? <Check size={24} /> : <File size={24} />}</span>
                  <span className="drop-title">{file ? file.name : 'Drop a file here or browse'}</span>
                  <span className="drop-subtitle">{file ? `${formatBytes(file.size)} · ${Math.ceil(file.size / 65536)} chunks` : 'Any file type · up to your available disk space'}</span>
                </label>

                <div className="panel-heading route-heading"><div><p className="section-label">02 / ROUTE</p><h2>{transferMode === 'p2p' ? 'Peer-to-peer chunk swarm' : 'Direct distribution'}</h2><p className="muted">{route.description}</p></div><div className="number-badge">02</div></div>
                <div className="mode-grid" role="radiogroup" aria-label="Transfer mode">
                  <ModeCard active={transferMode === 'star'} disabled={running} onClick={() => setTransferMode('star')} icon={Radio} title="Client/Server (star)" text="Every receiver downloads the full file from sender." />
                  <ModeCard active={transferMode === 'p2p'} disabled={running} onClick={() => setTransferMode('p2p')} icon={Network} title="Peer-to-peer (swarm)" text="Sender splits chunks; peers exchange to complete." />
                </div>
                {transferMode === 'p2p' && file && (
                  <div className="division-preview">
                    <Network size={14} />
                    <span>{formatDivisionPreview(Math.ceil(file.size / 65536), receivers)}</span>
                  </div>
                )}
                <div className="form-grid">
                  <Field label="Receivers" hint="Total peers that will join"><input type="number" min="1" max="50" value={receivers} disabled={running} onChange={(event) => setReceivers(clamp(event.target.value, 1, 50))} /></Field>
                  <Field label="Rendezvous server" hint="Server IP : port"><ServerInput ip={serverIp} port={serverPort} setIp={setServerIp} setPort={setServerPort} disabled={running} /></Field>
                  <Field label="Sender data port" hint="Receivers connect here"><input type="number" min="0" max="65535" value={senderPort} disabled={running} onChange={(event) => setSenderPort(event.target.value)} /></Field>
                  <Field label="ACK window" hint="Chunks per ACK (1-64)"><input type="number" min="1" max="64" value={ackEvery} disabled={running} onChange={(event) => setAckEvery(clamp(event.target.value, 1, 64))} /></Field>
                </div>
                <div className="action-row">
                  <button className="primary-button" onClick={startSend} disabled={running || !apiOnline}>{uploading ? <RefreshCw size={17} className="spin" /> : <Sparkles size={17} />} {uploading ? 'Uploading...' : 'Generate share code'}</button>
                  {job && !job.finished && <button className="stop-button" onClick={stopJob}><Square size={14} /> Stop</button>}
                  {job?.finished && <button className="quiet-button" onClick={reset}><X size={16} /> New transfer</button>}
                </div>
                {senderJob?.code && (
                  <div className="code-result">
                    <div><span className="section-label">YOUR SHARE CODE</span><strong>{senderJob.code}</strong><small>{senderJob.mode === 'p2p' ? 'P2P swarm' : 'Star'} · {formatBytes(senderJob.file?.size || 0)} · {senderJob.file?.total || 0} chunks</small></div>
                    <button className="copy-button" onClick={copyCode}>{copied ? <Check size={17} /> : <Clipboard size={17} />} {copied ? 'Copied' : 'Copy code'}</button>
                  </div>
                )}
              </>
            ) : (
              <>
                <div className="panel-heading"><div><p className="section-label">RECEIVER</p><h2>Enter the code you received</h2><p className="muted">DropShareNow fetches your transfer plan from the server, downloads directly (or exchanges chunks P2P), and verifies SHA-256 locally.</p></div><div className="number-badge"><Download size={18} /></div></div>
                <div className="receive-code-field"><Link size={20} /><input autoFocus value={receiverCode} disabled={running} onChange={(event) => setReceiverCode(event.target.value.toUpperCase())} onKeyDown={(event) => { if (event.key === 'Enter' && !running && apiOnline) startReceive(); }} placeholder="e.g. DS7K2P" maxLength="10" /></div>
                <div className="form-grid">
                  <Field label="Rendezvous server" hint="Server IP : port"><ServerInput ip={serverIp} port={serverPort} setIp={setServerIp} setPort={setServerPort} disabled={running} /></Field>
                  <Field label="Listen port" hint="Other peers connect here to fetch your chunks (P2P)"><input type="number" min="0" max="65535" value={receiverPort} disabled={running} onChange={(event) => setReceiverPort(event.target.value)} /></Field>
                  <Field label="Save to folder" hint="Inside the project folder"><input value={outputFolder} disabled={running} onChange={(event) => setOutputFolder(event.target.value)} /></Field>
                </div>
                <div className="receive-preview"><div className="preview-icon"><File size={22} /></div><div><span className="section-label">{job?.role === 'receiver' && job.file?.name ? 'FILE DISCOVERED' : 'READY TO DISCOVER'}</span><strong>{job?.role === 'receiver' && job.file?.name ? `${job.file.name} · ${formatBytes(Number(job.file.size || 0))} · ${job.file.total} chunks` : 'File details appear after joining'}</strong><small>{job?.role === 'receiver' && job.mode ? `Mode: ${job.mode === 'p2p' ? 'peer-to-peer chunk swarm' : 'star (direct from sender)'}` : 'Checksum verification happens before the file is finalized.'}</small></div></div>
                <div className="action-row">
                  <button className="primary-button" onClick={startReceive} disabled={running || !apiOnline}><Download size={17} /> Get the file</button>
                  {job && !job.finished && <button className="stop-button" onClick={stopJob}><Square size={14} /> Stop</button>}
                  {job?.finished && <button className="quiet-button" onClick={reset}><X size={16} /> New transfer</button>}
                </div>
              </>
            )}
            <div className={`status-banner ${running ? 'active' : ''} ${job?.status === 'error' ? 'failed' : ''} ${job?.status === 'complete' ? 'done' : ''}`}><span className="status-dot" /><span><strong>{statusText}</strong><small>{job ? `${job.role === 'sender' ? 'Sender' : 'Receiver'} job ${job.id} · ${STATUS_LABEL[job.status] || job.status}` : 'Your next transfer will appear here.'}</small>{job?.hint && <em className="hint-text">What to do: {job.hint}</em>}</span></div>
            {loopback && !running && <div className="inline-warning"><Info size={14} /> 127.0.0.1 only reaches this laptop. On other laptops type the server laptop&apos;s IPv4 address from <code>ipconfig</code> (for example 192.168.43.20).</div>}
          </section>

          <aside className="insight-column">
            <div className="insight-card warm">
              <div className="insight-top"><span className="insight-icon"><ModeIcon size={18} /></span><span className="tiny-label">CURRENT ROUTE</span></div>
              <h3>{route.title}</h3><p>{route.description}</p>
              <div className={`route-visual ${routeMode}`}>
                <span className="node source"><HardDrive size={14} /></span>
                {Array.from({ length: Math.min(routeCount, 4) }, (_, index) => <Fragment key={index}><span className="route-line" /><span className="node receiver-node"><Users size={13} /></span></Fragment>)}
              </div>
              <div className="route-caption"><span>Source</span><span>{connectionText}</span></div>
            </div>
            <div className="insight-card">
              <div className="insight-top"><span className="tiny-label">WHY IT WORKS</span><ShieldCheck size={17} /></div>
              <h3>Simple by design.</h3>
              <p>DSNP keeps coordination separate from the file path, so it is easy to inspect in Wireshark and compare in the benchmark.</p>
              <div className="fact-list">
                <div className="fact"><Network size={16} /><span>Protocol</span><strong>DSNP v1</strong></div>
                <div className="fact"><Wifi size={16} /><span>Transport</span><strong>Raw TCP</strong></div>
                <div className="fact"><ShieldCheck size={16} /><span>Integrity</span><strong>SHA-256</strong></div>
                <div className="fact"><Layers size={16} /><span>Chunk</span><strong>64 KiB</strong></div>
              </div>
            </div>
          </aside>
        </div>

        {job && <Monitor job={job} />}

        <footer><span>DropShareNow · CS-327 Computer Communication Networks</span><span>Raw sockets · No file storage · Built for three hosts</span></footer>
      </section>
    </main>
  );
}

function Monitor({ job }) {
  const perHost = job.file?.total || 0;
  const percent = job.chunks_total ? Math.min(100, (job.chunks_done / job.chunks_total) * 100) : 0;
  const isP2P = job.mode === 'p2p';
  const isSender = job.role === 'sender';
  const receiverCount = (job.hosts || []).filter((h) => h.role === 'receiver').length;
  const statusClass = { complete: 'ok', error: 'bad', cancelled: 'bad' }[job.status] || 'live';

  const cards = [
    {
      icon: Layers,
      label: isSender && isP2P ? 'Chunks seeded' : 'Chunks',
      value: `${job.chunks_done} / ${job.chunks_total || '-'}`,
      sub: isSender && isP2P
        ? `1× file split across ${receiverCount || '?'} peer${receiverCount === 1 ? '' : 's'}`
        : isSender && job.chunks_total
          ? `${perHost} per stream × ${Math.round(job.chunks_total / Math.max(perHost, 1))}`
          : '64 KiB each',
    },
    job.finished
      ? { icon: Gauge, label: isSender ? 'Average upload speed' : 'Average download speed', value: formatSpeed(job.avg_speed), sub: 'whole transfer' }
      : { icon: Gauge, label: isSender ? 'Upload speed' : 'Download speed', value: formatSpeed(job.speed), sub: `average ${formatSpeed(job.avg_speed)}` },
    { icon: Timer, label: 'Elapsed', value: formatSeconds(job.elapsed), sub: job.elapsed > 0 ? (job.finished ? 'final' : 'running') : 'starts at START / first DATA' },
    { icon: Activity, label: 'RTT to server', value: job.rtt_ms != null ? `${job.rtt_ms.toFixed(2)} ms` : '-', sub: isSender ? 'mean of 10 PING/PONG' : 'mean of 5 PING/PONG' },
    isP2P && !isSender
      ? { icon: Layers, label: 'Chunk sources', value: `${job.from_sender || 0} S · ${job.from_peers || 0} P2P`, sub: 'from sender vs from peers' }
      : { icon: RefreshCw, label: isSender ? 'Retransmitted windows' : 'Duplicate chunks', value: String(isSender ? job.retransmits : job.duplicates), sub: isSender ? 'after ACK timeout' : 're-ACKed and dropped' },
    isP2P && !isSender
      ? { icon: ArrowRight, label: 'Shared to peers', value: `${job.forwarded || 0} chunks`, sub: job.retransmits ? `${job.retransmits} window resends` : 'uploaded to other receivers' }
      : { icon: Network, label: 'Mode', value: !job.mode ? '-' : isP2P ? 'P2P swarm' : 'Client-server', sub: !job.mode ? 'known after joining' : isP2P ? (receiverCount > 1 ? `1× upload (saves ${receiverCount - 1}×)` : 'split + peer exchange') : 'S → every receiver' },
  ];

  return (
    <section className="monitor">
      <div className="monitor-head">
        <div><p className="section-label">LIVE TRANSFER · {isSender ? 'SENDER' : `RECEIVER ${job.self_name || ''}`}</p><h2>{job.file?.name || 'Preparing transfer'}</h2><p className="muted">{job.code ? `Code ${job.code} · ` : ''}{formatBytes(job.file?.size || 0)} · server {job.server}{job.local?.ip ? ` · this laptop ${job.local.ip}:${job.local.port}` : ''}</p></div>
        <span className={`status-pill ${statusClass}`}><span className="pill-dot" />{STATUS_LABEL[job.status] || job.status}</span>
      </div>

      {job.status === 'waiting' && (
        <div className="waiting-box">
          <RefreshCw size={16} className="spin" />
          {isSender
            ? <span>Share code <strong>{job.code}</strong> with every receiver. The transfer starts by itself as soon as all receivers set on this page have joined. Until then the server keeps the code valid for 5 minutes.</span>
            : <span>You joined session <strong>{job.code}</strong>. Waiting for the remaining receivers to join; the server then assigns chunk slices and peers.</span>}
        </div>
      )}
      <div className="stat-grid">
        {cards.map(({ icon: Icon, label, value, sub }) => (
          <div className="stat-card" key={label}><span className="stat-label"><Icon size={14} /> {label}</span><strong>{value}</strong><small>{sub}</small></div>
        ))}
      </div>

      <div className="progress-wrap">
        <div className="progress-meta"><span>{percent.toFixed(1)}%</span><span>{formatBytes(job.bytes_done)}{isSender ? (isP2P ? ' seeded across peer swarm (1× file)' : ' acknowledged across all streams') : ` of ${formatBytes(job.file?.size || 0)}`}</span></div>
        <div className={`progress-track ${statusClass}`}><div className="progress-fill" style={{ width: `${percent}%` }} /></div>
      </div>

      <div className="monitor-grid single">
        <div className="monitor-card">
          <div className="card-title"><Network size={15} /> {isP2P ? 'P2P Swarm — Chunk Division & Peer-to-Peer Sharing' : 'Star - direct streams from the source'}</div>
          <SwarmMap job={job} />
        </div>
        <div className="monitor-card">
          <div className="card-title"><Server size={15} /> Hosts</div>
          <HostTable job={job} />
        </div>
      </div>

      <div className="monitor-grid">
        <div className="monitor-card">
          <div className="card-title"><ShieldCheck size={15} /> Integrity</div>
          <HashPanel job={job} />
          {isSender && job.result?.seconds != null && <ResultPanel result={job.result} />}
          {!isSender && job.result?.path && <div className="saved-path"><Check size={14} /> Saved to <code>{job.result.path}</code></div>}
          {job.results_file && <div className="saved-path"><Check size={14} /> Measurement row saved to <code>{job.results_file}</code></div>}
        </div>
        <div className="monitor-card">
          <div className="card-title"><Activity size={15} /> Event log</div>
          <LogConsole log={job.log} />
        </div>
      </div>
    </section>
  );
}

function SwarmMap({ job }) {
  const hosts = (job.hosts || []).filter((host) => host.role !== 'server');
  const total = job.file?.total || 0;
  const source = hosts.find((host) => host.role === 'sender');
  const receivers = hosts.filter((host) => host.role === 'receiver');
  if (!source || receivers.length === 0) {
    return <div className="empty-map"><Users size={20} /><span>The topology appears when every receiver has joined and the server sends START / PEER_LIST.</span></div>;
  }
  if (job.mode === 'p2p') {
    const p2pLinks = job.p2p_links || [];
    const isSender = job.role === 'sender';
    return (
      <div className="p2p-swarm">
        <div className="swarm-stage">
          <p className="stage-label">PHASE 1 · SENDER CHUNK DIVISION ({total} CHUNKS SPLIT ACROSS {receivers.length} PEER{receivers.length === 1 ? '' : 'S'})</p>
          <div className="star-map">
            <HostNode host={source} total={total} isP2P />
            <div className="star-links">
              {receivers.map((host) => {
                const sliceTotal = host.chunk_count != null ? host.chunk_count : total;
                const sliceRange = formatSliceRange(host.chunk_start, host.chunk_end);
                const peerDown = p2pLinks.find((l) => l.direction === 'download' && l.from === host.name);
                const knownChunks = isSender
                  ? host.chunks
                  : host.is_self
                    ? job.from_sender
                    : job.status === 'complete'
                      ? sliceTotal
                      : (peerDown ? peerDown.chunks : null);
                return (
                  <div className="star-row" key={host.name}>
                    <LinkBar
                      host={{ ...host, chunks: knownChunks }}
                      total={sliceTotal}
                      from={source.name}
                      extraLabel={sliceRange}
                    />
                    <HostNode
                      host={{ ...host, chunks: host.chunks ?? (job.status === 'complete' ? (isSender ? sliceTotal : total) : knownChunks) }}
                      total={isSender ? sliceTotal : total}
                      isP2P
                    />
                  </div>
                );
              })}
            </div>
          </div>
        </div>

        {receivers.length > 1 && (
          <div className="swarm-stage">
            <p className="stage-label">PHASE 2 · PEER-TO-PEER CHUNK SHARING (PEERS EXCHANGE SLICES TO COMPLETE ALL {total} CHUNKS)</p>
            {p2pLinks.length > 0 ? (
              <div className="p2p-exchange-grid">
                {p2pLinks.map((link) => {
                  const pct = link.total ? Math.min(100, (link.chunks / link.total) * 100) : 100;
                  const range = formatSliceRange(link.chunk_start, link.chunk_end);
                  return (
                    <div className={`p2p-link-card ${link.direction} ${link.state === 'done' ? 'done' : ''}`} key={`${link.direction}-${link.from}-${link.to}`}>
                      <div className="p2p-link-top">
                        <strong>{link.from} → {link.to}</strong>
                        <span className={`dir-badge ${link.direction}`}>{link.direction === 'upload' ? 'Sharing out' : 'Receiving'}</span>
                      </div>
                      <div className="p2p-link-meta">
                        <span>{range}</span>
                        <span>{link.chunks}/{link.total} chunks</span>
                      </div>
                      <span className="link-track"><span className="link-fill" style={{ width: `${pct}%` }} /></span>
                    </div>
                  );
                })}
              </div>
            ) : (
              <div className="p2p-exchange-grid">
                {receivers.filter((r) => (r.chunk_count ?? 0) > 0).map((r) => {
                  const targets = receivers.filter((other) => other.name !== r.name).map((other) => other.name).join(', ');
                  const done = job.status === 'complete';
                  return (
                    <div className={`p2p-link-card ${done ? 'done' : ''}`} key={`mesh-${r.name}`}>
                      <div className="p2p-link-top">
                        <strong>{r.name} → {targets}</strong>
                        <span className="dir-badge mesh">{done ? 'Synced & verified' : 'Peer exchange'}</span>
                      </div>
                      <div className="p2p-link-meta">
                        <span>Shares {formatSliceRange(r.chunk_start, r.chunk_end)}</span>
                        <span>{r.chunk_count} chunk{r.chunk_count === 1 ? '' : 's'} × {receivers.length - 1} peers</span>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        )}

        <ChunkGrid job={job} total={total} />
      </div>
    );
  }
  return (
    <div className="star-map">
      <HostNode host={source} total={total} />
      <div className="star-links">
        {receivers.map((host) => (
          <div className="star-row" key={host.name}><LinkBar host={host} total={total} from={source.name} /><HostNode host={host} total={total} /></div>
        ))}
      </div>
    </div>
  );
}

function ChunkGrid({ job, total }) {
  const map = job.chunk_map || [];
  const isSender = job.role === 'sender';
  if (!total) return null;
  if (map.length > 0) {
    return (
      <div className="swarm-stage">
        <div className="chunk-grid-head">
          <p className="stage-label">LIVE CHUNK MAP ({total} CHUNKS OF 64 KiB)</p>
          <div className="chunk-legend">
            {isSender ? (
              <>
                <span><i className="swatch sender" /> Seeded to peer</span>
                <span><i className="swatch pending" /> Pending</span>
              </>
            ) : (
              <>
                <span><i className="swatch sender" /> From Sender (S)</span>
                <span><i className="swatch peer" /> From Peer (P2P)</span>
                <span><i className="swatch pending" /> Pending</span>
              </>
            )}
          </div>
        </div>
        <div className="chunk-grid">
          {map.map((src, seq) => {
            const cls = !src ? 'pending' : isSender ? 'sender' : src === 'S' ? 'sender' : 'peer';
            return (
              <div className={`chunk-tile ${cls}`} key={seq} title={src ? (isSender ? `Chunk #${seq} seeded to ${src}` : `Chunk #${seq} received from ${src}`) : `Chunk #${seq} pending`}>
                <b>#{seq}</b>
                <span>{src || '—'}</span>
              </div>
            );
          })}
        </div>
      </div>
    );
  }
  const fromS = isSender ? job.chunks_done : (job.from_sender || 0);
  const fromP = isSender ? 0 : (job.from_peers || 0);
  const sPct = Math.min(100, (fromS / total) * 100);
  const pPct = Math.min(100 - sPct, (fromP / total) * 100);
  return (
    <div className="swarm-stage">
      <div className="chunk-grid-head">
        <p className="stage-label">CHUNK DISTRIBUTION ({total} CHUNKS)</p>
        <div className="chunk-legend">
          <span><i className="swatch sender" /> {isSender ? `Seeded: ${fromS}` : `From S: ${fromS}`}</span>
          {!isSender && <span><i className="swatch peer" /> From Peers: {fromP}</span>}
          <span><i className="swatch pending" /> Pending: {Math.max(0, total - fromS - fromP)}</span>
        </div>
      </div>
      <div className="chunk-summary-bar">
        <span className="seg sender" style={{ width: `${sPct}%` }} />
        <span className="seg peer" style={{ width: `${pPct}%` }} />
      </div>
    </div>
  );
}

function HostNode({ host, total, isP2P = false }) {
  const Icon = host.role === 'sender' ? HardDrive : Users;
  const hasSlice = isP2P && host.role === 'receiver' && host.chunk_start != null && host.chunk_end != null;
  return (
    <div className={`host-node ${host.role} ${host.is_self ? 'self' : ''} state-${slug(host.state)}`}>
      <span className="host-icon"><Icon size={15} /></span>
      <strong>{host.name}{host.is_self && <em>you</em>}</strong>
      <small>{host.ip}:{host.port}</small>
      {hasSlice && <span className="host-slice">Slice {formatSliceRange(host.chunk_start, host.chunk_end)}</span>}
      <span className="host-state">{host.state}</span>
      <span className="host-chunks">{host.chunks == null ? '? chunks' : `${host.chunks}/${total}`}</span>
    </div>
  );
}

function LinkBar({ host, total, from, extraLabel = '' }) {
  const known = host.chunks != null;
  const percent = known && total ? Math.min(100, (host.chunks / total) * 100) : (known && total === 0 ? 100 : 0);
  return (
    <div className={`link-bar ${known ? '' : 'unknown'} ${host.speed > 0 ? 'active' : ''}`}>
      <span className="link-label">{from} → {host.name}{extraLabel ? ` · ${extraLabel}` : ''}</span>
      <span className="link-track"><span className="link-fill" style={{ width: `${percent}%` }} /></span>
      <span className="link-label">{known ? `${host.chunks}/${total}` : (extraLabel ? `${total} assigned` : 'not visible')}{host.speed > 0 ? ` · ${formatSpeed(host.speed)}` : ''}</span>
    </div>
  );
}

function HostTable({ job }) {
  const total = job.file?.total || 0;
  const isP2P = job.mode === 'p2p';
  const isSender = job.role === 'sender';
  return (
    <div className="table-wrap">
      <table className="host-table">
        <thead>
          <tr>
            <th>Host</th>
            <th>Role</th>
            <th>Address</th>
            <th>Gets data from</th>
            {isP2P && <th>Assigned slice</th>}
            <th>State</th>
            <th>Chunks</th>
            <th>Speed</th>
          </tr>
        </thead>
        <tbody>
          {(job.hosts || []).map((host) => {
            const hostTotal = isP2P && isSender && host.role === 'receiver' && host.chunk_count != null ? host.chunk_count : total;
            return (
              <tr key={host.name} className={host.is_self ? 'self' : ''}>
                <td><strong>{host.name}</strong>{host.is_self && <em> (you)</em>}</td>
                <td>{host.role === 'server' ? 'Rendezvous' : host.role === 'sender' ? 'Source' : 'Receiver'}</td>
                <td className="mono">{host.ip}:{host.port}</td>
                <td className="mono">{isP2P && host.role === 'receiver' ? 'S + Peers' : (host.parent || '-')}</td>
                {isP2P && (
                  <td className="mono">
                    {host.role === 'receiver' && host.chunk_start != null
                      ? `${formatSliceRange(host.chunk_start, host.chunk_end)} (${host.chunk_count})`
                      : host.role === 'sender' ? `All (${total})` : '-'}
                  </td>
                )}
                <td><span className={`state-tag state-${slug(host.state)}`}>{host.state}</span></td>
                <td className="mono">{host.role === 'server' ? 'control only' : (host.chunks == null && job.status !== 'complete') ? '?' : `${host.chunks ?? hostTotal}/${hostTotal}`}</td>
                <td className="mono">{host.speed > 0 ? formatSpeed(host.speed) : '-'}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function HashPanel({ job }) {
  const expected = job.file?.sha256 || '';
  const isSender = job.role === 'sender';
  return (
    <div className="hash-panel">
      <div><span className="section-label">{isSender ? 'SOURCE SHA-256 (sent in FILE_OFFER)' : 'EXPECTED SHA-256 (from sender)'}</span><code>{expected || 'not known yet'}</code></div>
      {!isSender && (
        <div><span className="section-label">SHA-256 OF THE DOWNLOADED FILE</span><code>{job.sha256 || 'computed while chunks arrive, checked at the end'}</code></div>
      )}
      {job.verified === true && <div className="verify ok"><Check size={14} /> Hashes match - file is bit-exact</div>}
      {job.verified === false && <div className="verify bad"><X size={14} /> Checksum mismatch - partial file deleted (ERROR 5)</div>}
      {isSender && job.status === 'complete' && <div className="verify ok"><Check size={14} /> Every receiver confirmed DONE after verifying SHA-256</div>}
    </div>
  );
}

function ResultPanel({ result }) {
  const items = [
    ['Total time', `${Number(result.seconds).toFixed(3)} s`],
    ['Throughput', `${Number(result.mbps).toFixed(2)} Mbit/s`],
    ['RTT', `${Number(result.rtt_ms).toFixed(2)} ms`],
    ['ACK window', String(result.ack_every)],
    ['Sender bytes out', formatBytes(Number(result.sender_bytes))],
    ['ACK bytes in', formatBytes(Number(result.sender_recv_bytes))],
    ['Server control bytes', `${result.server_ctrl_bytes} B`],
  ];
  return <div className="result-grid">{items.map(([label, value]) => <div key={label}><span>{label}</span><strong>{value}</strong></div>)}</div>;
}

function LogConsole({ log }) {
  const ref = useRef(null);
  const stick = useRef(true);
  useEffect(() => {
    const element = ref.current;
    if (element && stick.current) element.scrollTop = element.scrollHeight;
  }, [log]);
  return (
    <div className="log-console" ref={ref} onScroll={(event) => { const el = event.currentTarget; stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < 30; }}>
      {(log || []).map((entry, index) => (
        <div className={`log-line ${entry.level}`} key={`${entry.t}-${index}`}><span>{formatClock(entry.t)}</span>{entry.text}</div>
      ))}
      {(!log || log.length === 0) && <div className="log-line">Waiting for events...</div>}
    </div>
  );
}

function ModeCard({ active, disabled, onClick, icon: Icon, title, text }) {
  return (
    <button type="button" role="radio" aria-checked={active} disabled={disabled} className={`mode-card ${active ? 'selected' : ''}`} onClick={onClick}>
      <span className="mode-icon"><Icon size={20} /></span>
      <span className="mode-copy"><strong>{title}</strong><small>{text}</small></span>
      <span className="radio-indicator">{active && <span />}</span>
    </button>
  );
}

function Field({ label, hint, children }) { return <label className="field"><span>{label}</span><small>{hint}</small>{children}</label>; }

function ServerInput({ ip, port, setIp, setPort, disabled }) {
  return <div className="server-input"><input value={ip} disabled={disabled} onChange={(event) => setIp(event.target.value)} placeholder="192.168.1.20" /><b>:</b><input value={port} disabled={disabled} onChange={(event) => setPort(event.target.value)} /></div>;
}

function uploadFile(url, file, onProgress) {
  return new Promise((resolve, reject) => {
    const request = new XMLHttpRequest();
    request.open('POST', url);
    request.setRequestHeader('Content-Type', 'application/octet-stream');
    request.upload.onprogress = (event) => { if (event.lengthComputable) onProgress(Math.round((event.loaded / event.total) * 100)); };
    request.onload = () => {
      let result = {};
      try { result = JSON.parse(request.responseText); } catch { /* handled below */ }
      if (request.status >= 200 && request.status < 300 && result.job_id) resolve(result);
      else reject(new Error(result.error || `Could not start sender (HTTP ${request.status})`));
    };
    request.onerror = () => reject(new Error('Cannot reach the Python bridge - is "python api.py" running?'));
    request.send(file);
  });
}

function clamp(value, low, high) { const number = Number(value); return Number.isFinite(number) ? Math.max(low, Math.min(high, Math.round(number))) : low; }
function slug(text) { return String(text || '').toLowerCase().replace(/[^a-z]+/g, '-'); }
function formatSliceRange(start, end) { if (start == null || end == null) return ''; if (end <= start) return '0 chunks'; return end - start === 1 ? `#${start}` : `#${start}–${end - 1}`; }
function formatDivisionPreview(total, count) {
  if (!total) return 'Empty file (0 chunks).';
  const base = Math.floor(total / count);
  const extra = total % count;
  const perPeer = extra ? `${base}–${base + 1}` : String(base);
  const peerExchange = count > 1 ? `, then peers exchange the remaining chunks P2P until all ${count} receivers have all ${total} chunks.` : ' (1 receiver, no peer exchange needed).';
  return `P2P split preview: ${total} chunk${total === 1 ? '' : 's'} ÷ ${count} receiver${count === 1 ? '' : 's'} → ${perPeer} chunk${perPeer === '1' ? '' : 's'} each from Sender${peerExchange}`;
}
function formatBytes(bytes) { if (!bytes) return '0 B'; if (bytes < 1024) return `${bytes} B`; if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`; if (bytes < 1024 ** 3) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`; return `${(bytes / 1024 ** 3).toFixed(2)} GB`; }
function formatSpeed(bytesPerSecond) { if (!bytesPerSecond) return '0 MB/s'; return `${(bytesPerSecond / (1024 * 1024)).toFixed(2)} MB/s`; }
function formatSeconds(seconds) { if (!seconds) return '0.0 s'; return seconds < 60 ? `${seconds.toFixed(1)} s` : `${Math.floor(seconds / 60)}m ${Math.round(seconds % 60)}s`; }
function formatClock(epoch) { const date = new Date(epoch * 1000); return `${date.toLocaleTimeString([], { hour12: false })}.${String(date.getMilliseconds()).padStart(3, '0')}`; }

createRoot(document.getElementById('root')).render(<StrictMode><App /></StrictMode>);
