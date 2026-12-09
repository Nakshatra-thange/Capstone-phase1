# Changes made for Phase-2 Review 1, and what was verified

## Changes
**Kafka consumer** - `consumer_v2.py` rewritten around the working manual-assignment approach, made reliable: `group_id=None`, topic auto-created if missing, *all* partitions assigned (not only 0),
positions resolved before the READY signal, `poll()` loop (also keeps stats flowing when idle), `--from-beginning`, `--no-db`, malformed-event skipping, DB reconnect check and error cap, ready-file for the launcher. Consumer-group polling was not restored.

**WebSocket** - `websocket_server.py`: port probe + bind check with readiness event; a second server now fails immediately with an actionable message instead of dying silently in a thread; `hello`/`alert`/`event`/`stats` messages; binds to 127.0.0.1 by default; frontend URL configurable (`VITE_WS_URL`).

**Startup** - `START_STREAMGUARD.bat` rewritten (port guard, `docker compose up --wait`, waits for consumer readiness, reuses running dashboard, venv-aware, `--strictPort`); new `STOP_STREAMGUARD.bat` (only stops StreamGuard processes) and `SETUP_STREAMGUARD.bat`.

**Scoring/explainability** - scorer formula unchanged (verified against the published formula by the existing test). Additive output fields: `previous_count`, `decision` (`no_baseline|flagged|not_flagged`). `event_processor.py` holds counters and TP/FP/TN/FN computed after scoring (labels never reach the scorer).

**Dashboard** - existing React/D3 app extended: KPI strip, status/pipeline pills, error/empty/idle states, latest-event inspector (tick, current/cumulative count, expected per tick, score vs threshold gauge, decision and reason), evaluation panel, sampled normal edges in the graph, dangling-edge removal. No placeholder numbers.

**Evaluation** - `evaluation/run_evaluation.py` + results (TP/FP/TN/FN, precision, recall, F1, accuracy, AUC, per-tick, threshold sensitivity); `docs/EVALUATION.md`.

**Configuration/packaging** - env-overridable `config.py`, `.env.example`, `.gitignore`; removed `__pycache__`, `node_modules`, logs, the two large full-dataset files; README, troubleshooting, report, presentation, diagrams. The Phase-1 `Readme.md` is kept as `docs/PHASE1_HANDOFF_ORIGINAL.md`. Original data files in the project were not modified.

## Verified in the build environment (Linux, Python 3.12, Node 22)
* `python -m algorithm.test_scorer` passes; `python -m compileall` clean; `python -m tests.test_pipeline_core` passes (label isolation, WebSocket single-instance guard, message flow with a real WebSocket client).
* Offline evaluation runs on the 20,000-event slice (numbers in `EVALUATION.md`).
* `npm install`, `npm run build` and `oxlint` pass; the dashboard was loaded in headless Chromium against the Docker-free simulator with no console errors, showing live KPIs, event inspector and evaluation counts.

## NOT verified (could not be run here)
* Docker Compose services, Redpanda/Kafka consumption, PostgreSQL writes, and therefore the full pipeline end to end.
* The three `.bat` launchers (Windows PowerShell/cmd behaviour). Run them on your machine before the review.
* Live-vs-offline equivalence of results on the same file.
* The dashboard's alert-feed panel and graph alert highlighting were exercised only through the build/lint and message-flow tests, not visually confirmed with alerts present.

---

## Incremental Phase-2 Improvements (Threshold Report, Top Anomalous Panel, Grouped Alert Feed)

* **Post-hoc threshold comparison report & plot (`Backend-N/evaluation/threshold_report.py`):** Reads saved evaluation JSON (`replay_rate200_tick10.json`) without modifying `MidasScorer` or overwriting stored evaluation outputs, and generates `Backend-N/evaluation/results/threshold_comparison_report.md` and `threshold_sensitivity_plot.svg`. Explicitly labelled as post-hoc sensitivity analysis, not independent validation or completed calibration; operational threshold remains `3.0`.
* **Top 5 anomalous nodes and edges (`Backend-N/consumer/event_processor.py`, `frontend/src/App.jsx`):** Tracks bounded LRU summaries (`DEFAULT_MAX_SUMMARY_ENTRIES = 2000`) from `is_alert` events only (ground-truth labels excluded) and adds an optional, backward-compatible `top_anomalous` field (`nodes` and `edges` top 5 by alert count, max score, avg score) to `EventProcessor.stats()`. Displayed in the dashboard's **TOP ANOMALOUS (ALERTS)** panel with a clear disclaimer that alert frequency is not proof of malicious activity.
* **Grouped / Raw alert feed (`frontend/src/alertUtils.js`, `frontend/src/App.jsx`):** Presentation-layer grouping by `(src, dst)` using a collision-safe key (`JSON.stringify([src, dst])`), bounded to `200` LRU groups (`MAX_ALERT_GROUPS = 200`), displaying the `12` most recently active groups alongside a `Grouped | Raw` toggle that preserves the original `12`-item raw alert feed. Raw WebSocket events and PostgreSQL `scores`/`alerts` records are unchanged.

### Verified after these changes
* `Backend-N`: `python -m algorithm.test_scorer` and `python -m tests.test_pipeline_core` (5 unit tests including label isolation, WebSocket single-instance/message flow, threshold report generation/empty guard, and top-5 ranking/bounded-memory/label-isolation).
* `frontend`: `node --test src/alertUtils.test.js` (5 unit tests including grouping, 200-group cap, collision-safe keys, and label invariance), `npm run lint` (`oxlint`), and `npm run build` (`vite build`).

### NOT verified after these changes
* Live Docker Compose / Redpanda / PostgreSQL / Windows `.bat` launcher end-to-end integration run with the updated dashboard.
