import { useEffect, useRef, useState } from 'react'
import Graph from './Graph.jsx'
import { MAX_ALERT_GROUPS, MAX_VISIBLE_ALERT_GROUPS, formatAlertTime, mergeAlertGroups } from './alertUtils.js'
import './App.css'

const WS_URL = import.meta.env.VITE_WS_URL || 'ws://127.0.0.1:8080'
const MAX_VISIBLE_NODES = 45
const MAX_VISIBLE_EDGES = 55
const MAX_VISIBLE_ALERTS = 12
const STALE_AFTER_MS = 5000

const fmt = (v, d = 2) => (v === null || v === undefined || Number.isNaN(Number(v)) ? '–' : Number(v).toFixed(d))
const int = v => (v === null || v === undefined ? '–' : Number(v).toLocaleString())
const pct = v => (v === null || v === undefined ? '–' : `${(v * 100).toFixed(1)}%`)

function Kpi({ label, value, tone, hint }) {
  return (
    <div className="kpi" title={hint}>
      <small>{label}</small>
      <strong className={tone}>{value}</strong>
    </div>
  )
}

function EventInspector({ ev, threshold }) {
  if (!ev) {
    return <div className="waiting">No scored events received yet.<br />Start the DARPA replayer.</div>
  }
  const thr = ev.threshold ?? threshold
  const badge = ev.decision === 'flagged' ? ['FLAGGED', 'flag']
    : ev.decision === 'no_baseline' ? ['NO BASELINE (TICK 1)', 'nob'] : ['NOT FLAGGED', 'ok']
  const fill = thr ? Math.min(100, (Number(ev.anomaly_score) / (thr * 2)) * 100) : 0
  return (
    <div className="inspector">
      <div className="insp-top">
        <b className="mono">{ev.src} → {ev.dst}</b>
        <span className={`badge ${badge[1]}`}>{badge[0]}</span>
      </div>
      <div className="gauge" aria-label="score versus threshold">
        <div className={`gauge-fill ${badge[1]}`} style={{ width: `${fill}%` }} />
        <div className="gauge-mark" style={{ left: '50%' }} title="threshold" />
      </div>
      <div className="gauge-legend"><span>score {fmt(ev.anomaly_score, 3)}</span><span>threshold {fmt(thr, 2)}</span></div>
      <div className="stat-grid">
        <span>Current tick <b>{int(ev.tick)}</b></span>
        <span>Current edge count <b>{int(ev.current_count)}</b></span>
        <span>Cumulative edge count <b>{int(ev.historical_count)}</b></span>
        <span>Expected count / tick <b>{fmt(ev.expected_count)}</b></span>
      </div>
      <p className="why"><b>Why:</b> {ev.explanation}</p>
      {ev.label !== undefined && ev.label !== null && (
        <p className="gt">Ground-truth label (evaluation only): <b>{ev.label === 1 ? '1 – attack' : '0 – normal'}</b></p>
      )}
    </div>
  )
}

function EvalPanel({ ev }) {
  if (!ev) {
    return <div className="waiting">No ground-truth labels in the stream.<br />Replay with <code>--ground-truth</code> to see TP / FP / TN / FN.</div>
  }
  return (
    <>
      <div className="confusion">
        <div className="cm tp"><small>TP</small><b>{int(ev.tp)}</b></div>
        <div className="cm fp"><small>FP</small><b>{int(ev.fp)}</b></div>
        <div className="cm fn"><small>FN</small><b>{int(ev.fn)}</b></div>
        <div className="cm tn"><small>TN</small><b>{int(ev.tn)}</b></div>
      </div>
      <div className="stat-grid">
        <span>Precision <b>{fmt(ev.precision, 4)}</b></span>
        <span>Recall <b>{fmt(ev.recall, 4)}</b></span>
        <span>F1-score <b>{fmt(ev.f1, 4)}</b></span>
        <span>Accuracy <b>{fmt(ev.accuracy, 4)}</b></span>
      </div>
      <p className="note">Labels are used only for evaluation, never as scorer input. Counts cover every event processed since the consumer started, including tick 1 (which has no baseline and is never flagged).</p>
    </>
  )
}

function TopAnomalousPanel({ data }) {
  const topNodes = data?.nodes || []
  const topEdges = data?.edges || []
  if (!topNodes.length && !topEdges.length) {
    return <div className="waiting">No flagged nodes or edges yet.</div>
  }
  return (
    <div className="top-anomalous">
      <div className="top-group">
        <small className="top-subhead">Top source nodes</small>
        {topNodes.map((n, i) => (
          <div className="top-row" key={`node-${n.node}-${i}`}>
            <span className="top-id mono" title={n.node}>{i + 1}. {n.node}</span>
            <span className="top-meta"><b>{int(n.alert_count)}</b> alerts · max {fmt(n.max_score)} · avg {fmt(n.avg_score)}</span>
          </div>
        ))}
      </div>
      <div className="top-group">
        <small className="top-subhead">Top flagged edges</small>
        {topEdges.map((e, i) => {
          const edgeLabel = `${e.src} → ${e.dst}`
          return (
            <div className="top-row" key={`edge-${e.src}-${e.dst}-${i}`}>
              <span className="top-id mono" title={edgeLabel}>{i + 1}. {edgeLabel}</span>
              <span className="top-meta"><b>{int(e.alert_count)}</b> alerts · max {fmt(e.max_score)} · avg {fmt(e.avg_score)}</span>
            </div>
          )
        })}
      </div>
      <p className="note">Ranked by observed MIDAS alert count only. High alert frequency is not proof that a host is malicious; labels are excluded.</p>
    </div>
  )
}

export default function App() {
  const [nodes, setNodes] = useState([])
  const [edges, setEdges] = useState([])
  const [alerts, setAlerts] = useState([])
  const [groupedAlerts, setGroupedAlerts] = useState([])
  const [alertView, setAlertView] = useState('grouped') // grouped | raw
  const [status, setStatus] = useState('connecting') // connecting | connected | disconnected
  const [config, setConfig] = useState(null)
  const [stats, setStats] = useState(null)
  const [latest, setLatest] = useState(null)
  const [lastMsgAt, setLastMsgAt] = useState(0)
  const [now, setNow] = useState(0)
  const queue = useRef([])
  const normalQueue = useRef([])

  useEffect(() => {
    let ws
    let retry
    let stopped = false

    const connect = () => {
      if (stopped) return
      setStatus('connecting')
      try { ws = new WebSocket(WS_URL) } catch { setStatus('disconnected'); retry = setTimeout(connect, 3000); return }
      ws.onopen = () => setStatus('connected')
      ws.onclose = () => {
        setStatus('disconnected')
        if (!stopped) retry = setTimeout(connect, 3000)
      }
      ws.onerror = () => setStatus('disconnected')
      ws.onmessage = (e) => {
        try {
          const msg = JSON.parse(e.data)
          setLastMsgAt(Date.now())
          if (msg.type === 'hello') { setConfig(msg.data); if (msg.data?.stats?.events_processed) setStats(msg.data.stats) }
          else if (msg.type === 'stats') setStats(msg.data)
          else if (msg.type === 'event') { setLatest(msg.data); if (!msg.data.is_alert) normalQueue.current.push(msg.data) }
          else if (msg.type === 'alert' && msg.data) queue.current.push(msg.data)
        } catch { /* ignore malformed messages */ }
      }
    }
    connect()

    const flush = setInterval(() => {
      const batch = queue.current.splice(0)
      const normal = normalQueue.current.splice(0)
      if (!batch.length && !normal.length) return

      if (batch.length) {
        setAlerts(prev => [...batch.slice().reverse(), ...prev].slice(0, MAX_VISIBLE_ALERTS))
        setGroupedAlerts(prev => mergeAlertGroups(prev, batch, MAX_ALERT_GROUPS))
      }

      const incoming = [
        ...normal.map(e => ({ src: e.src, dst: e.dst, score: e.anomaly_score, isAlert: false })),
        ...batch.map(a => ({ src: a.src, dst: a.dst, score: a.score, isAlert: true })),
      ]
      setNodes(prev => {
        const map = new Map(prev.map(n => [String(n.id), n]))
        for (const a of incoming) {
          if (a.src != null) map.set(String(a.src), { id: String(a.src) })
          if (a.dst != null) map.set(String(a.dst), { id: String(a.dst) })
        }
        return Array.from(map.values()).slice(-MAX_VISIBLE_NODES)
      })
      setEdges(prev => {
        const map = new Map(prev.map(e => [`${e.source}|${e.target}`, e]))
        for (const a of incoming) {
          if (a.src == null || a.dst == null) continue
          const key = `${a.src}|${a.dst}`
          const old = map.get(key)
          map.set(key, { source: String(a.src), target: String(a.dst), score: Number(a.score) || 0, isAlert: a.isAlert || old?.isAlert || false })
        }
        return Array.from(map.values()).slice(-MAX_VISIBLE_EDGES)
      })
    }, 300)

    const clock = setInterval(() => setNow(Date.now()), 1000)
    return () => {
      stopped = true
      clearTimeout(retry)
      clearInterval(flush)
      clearInterval(clock)
      try { ws?.close() } catch { /* ignore */ }
    }
  }, [])

  // Drop edges whose endpoints were pruned so the graph never draws dangling lines.
  const nodeIds = new Set(nodes.map(n => n.id))
  const visibleEdges = edges.filter(e => nodeIds.has(e.source) && nodeIds.has(e.target))

  const connected = status === 'connected'
  const streaming = connected && stats && now - lastMsgAt < STALE_AFTER_MS
  const badge = !connected ? (status === 'connecting' ? 'CONNECTING' : 'OFFLINE') : streaming ? 'STREAMING' : 'CONNECTED – IDLE'
  const badgeClass = streaming ? 'live on' : connected ? 'live idle' : 'live'
  const threshold = stats?.threshold ?? config?.threshold

  return (
    <div className="app">
      <header className="header">
        <div>
          <div className="title-row">
            <h1>StreamGuard</h1>
            <span className={badgeClass}><i />{badge}</span>
          </div>
          <p>Real-time anomaly detection over streaming graphs · MIDAS + Count-Min Sketch</p>
        </div>
        <div className="pipeline" aria-label="pipeline status">
          <span className={connected ? 'ok' : 'bad'}>WebSocket</span>
          <span className={config?.database === false ? 'warn' : connected ? 'ok' : 'bad'}>{config?.database === false ? 'DB off' : 'PostgreSQL'}</span>
          <span className={streaming ? 'ok' : 'warn'}>Event stream</span>
        </div>
      </header>

      {status === 'disconnected' && (
        <div className="banner" role="alert">
          Cannot reach the StreamGuard consumer at <code>{WS_URL}</code>. Start it with <code>START_STREAMGUARD.bat</code> (or
          <code> python consumer_v2.py</code>) and check that nothing else uses port 8080. Retrying every 3 s…
        </div>
      )}
      {connected && !stats && (
        <div className="banner info">Connected. Waiting for the first events — start the DARPA replayer.</div>
      )}

      <section className="kpis">
        <Kpi label="Events processed" value={int(stats?.events_processed)} />
        <Kpi label="Alerts raised" value={int(stats?.alerts)} tone="danger" />
        <Kpi label="Alert rate" value={pct(stats?.alert_rate)} hint="alerts / events processed" />
        <Kpi label="Current tick" value={int(stats?.tick)} hint={`tick length ${config?.tick_length_seconds ?? '–'} s`} />
        <Kpi label="Throughput" value={stats ? `${fmt(stats.throughput_eps, 0)} ev/s` : '–'} />
        <Kpi label="Alert threshold" value={fmt(threshold, 2)} hint="alert when score ≥ threshold" />
      </section>

      <main className="layout">
        <section className="graph-section">
          <div className="toolbar">
            <div><b>LIVE GRAPH</b><span>Recent edges: sampled normal traffic and all alerts ({nodes.length} nodes, {visibleEdges.length} edges)</span></div>
            <div className="legend"><span><i className="blue" />Normal</span><span><i className="red" />Anomaly</span><span><em />Alert edge</span></div>
          </div>
          <div className="graph-area">
            <Graph nodes={nodes} edges={visibleEdges} />
            {!nodes.length && (
              <div className="empty"><div className="empty-dot" /><strong>{connected ? 'Waiting for stream data' : 'Not connected'}</strong>
                <span>{connected ? 'Start the DARPA replayer to populate the graph.' : 'Waiting for the consumer WebSocket.'}</span></div>
            )}
          </div>
        </section>

        <aside className="sidebar">
          <section className="panel">
            <div className="panel-head"><h2>LATEST SCORED EVENT</h2><span>EXPLAINABILITY</span></div>
            <EventInspector ev={latest} threshold={threshold} />
          </section>
          <section className="panel">
            <div className="panel-head"><h2>EVALUATION (GROUND TRUTH)</h2></div>
            <EvalPanel ev={stats?.evaluation} />
          </section>
          <section className="panel">
            <div className="panel-head"><h2>TOP ANOMALOUS (ALERTS)</h2><span>TOP 5</span></div>
            <TopAnomalousPanel data={stats?.top_anomalous} />
          </section>
          <section className="panel feed">
            <div className="panel-head">
              <h2>ALERT FEED</h2>
              <div className="feed-controls">
                <div className="seg" role="group" aria-label="Alert feed view mode">
                  <button
                    type="button"
                    className={alertView === 'grouped' ? 'active' : ''}
                    aria-pressed={alertView === 'grouped'}
                    onClick={() => setAlertView('grouped')}
                  >
                    Grouped
                  </button>
                  <button
                    type="button"
                    className={alertView === 'raw' ? 'active' : ''}
                    aria-pressed={alertView === 'raw'}
                    onClick={() => setAlertView('raw')}
                  >
                    Raw
                  </button>
                </div>
                <span className="count">
                  {alertView === 'grouped' ? `${groupedAlerts.length} grp` : `${alerts.length} raw`}
                </span>
              </div>
            </div>
            <p className="feed-subnote">
              {alertView === 'grouped'
                ? `Grouped by (src, dst) (latest ${Math.min(MAX_VISIBLE_ALERT_GROUPS, groupedAlerts.length)} recently active of ${groupedAlerts.length} tracked, max ${MAX_ALERT_GROUPS}; raw alerts & DB unchanged).`
                : `Individual raw alerts (latest ${alerts.length} shown of ${int(stats?.alerts)} total alerts raised).`}
            </p>
            {!alerts.length && <div className="waiting">✓ &nbsp; No alerts yet</div>}
            {alertView === 'grouped'
              ? groupedAlerts.slice(0, MAX_VISIBLE_ALERT_GROUPS).map((g) => (
                <div className="alert" key={g.key}>
                  <div>
                    <b>{g.src} → {g.dst}</b>
                    <small>
                      {int(g.count)} grouped {g.count === 1 ? 'alert' : 'alerts'} ·{' '}
                      {g.firstTick === g.lastTick ? `Tick ${g.firstTick ?? '–'}` : `Ticks ${g.firstTick ?? '–'}–${g.lastTick ?? '–'}`}
                    </small>
                  </div>
                  <strong>max {fmt(g.maxScore)}</strong>
                  <div className="alert-explanation">
                    <p>{g.explanation || 'Explanation metadata is not available for this alert group.'}</p>
                    <div className="explanation-stats">
                      <span>First seen <b>{formatAlertTime(g.firstTimestamp)}</b></span>
                      <span>Last seen <b>{formatAlertTime(g.lastTimestamp)}</b></span>
                      <span>Grouped alerts <b>{int(g.count)}</b></span>
                      <span>Threshold <b>{fmt(g.threshold ?? threshold, 2)}</b></span>
                      <span>Latest score <b>{fmt(g.latestScore)}</b></span>
                      <span>Latest edge count <b>{g.currentCount ?? '–'}</b></span>
                    </div>
                  </div>
                </div>
              ))
              : alerts.map((a, i) => (
                <div className="alert" key={`${a.alert_id ?? ''}-${a.timestamp ?? ''}-${i}`}>
                  <div><b>{a.src} → {a.dst}</b><small>Raw alert · Flagged by MIDAS</small></div>
                  <strong>{fmt(a.score)}</strong>
                  <div className="alert-explanation">
                    <p>{a.explanation || 'Explanation metadata is not available for this alert.'}</p>
                    <div className="explanation-stats">
                      <span>Tick <b>{a.tick ?? '–'}</b></span>
                      <span>Current count <b>{a.current_count ?? '–'}</b></span>
                      <span>Cumulative count <b>{a.historical_count ?? '–'}</b></span>
                      <span>Expected / tick <b>{a.expected_count ?? '–'}</b></span>
                      <span>Threshold <b>{a.threshold ?? '–'}</b></span>
                    </div>
                  </div>
                </div>
              ))}
          </section>
        </aside>
      </main>
    </div>
  )
}
