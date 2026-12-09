# StreamGuard — Real-Time Anomaly Detection over Streaming Graphs

**Capstone:** B.Tech CSE, DSN4092 — Phase 2  
**Snapshot represented here:** 2 December 2026

StreamGuard replays labelled DARPA network-traffic edge events `(source, destination, timestamp)` through Redpanda/Kafka, scores each edge using a Python implementation of the base MIDAS edge-stream statistic over Count-Min Sketches, stores scores and alerts in PostgreSQL/TimescaleDB, and streams live updates to a React + D3 dashboard.

```text
DARPA CSV → Replayer → Redpanda/Kafka → Python consumer → MIDAS + Count-Min Sketch
                                      ├→ PostgreSQL/TimescaleDB
                                      └→ WebSocket → React + D3 dashboard
```

![Architecture](docs/diagrams/architecture.png)

> **Status and scope:** This repository snapshot reflects the project files dated 2 December 2026. The core scoring, consumer, WebSocket, database, dashboard, offline evaluation, and demo components are present. The implementation is the **base MIDAS scoring rule**, not a verified reproduction of every MIDAS paper variant or its published results. Detection quality is poor on the included 20,000-event evaluation slice; see [Evaluation](docs/EVALUATION.md).

## 1. Prerequisites

| Tool | Version / notes |
|---|---|
| Docker Desktop | Compose v2; required for the full infrastructure pipeline |
| Python | 3.10+ (project ZIP was prepared with Python 3.12) |
| Node.js / npm | Node.js 20+ |
| OS | Windows 10/11 for the provided `.bat` launchers; manual commands can be adapted for macOS/Linux |

The default local services use ports 9092 (Kafka API), 5439 (PostgreSQL), 6379 (Redis), 8080 (WebSocket), and 5173 (Vite).

## 2. Quick start — Windows

From the repository root:

```bat
SETUP_STREAMGUARD.bat
START_STREAMGUARD.bat
```

The setup script prepares the Python environment and frontend dependencies. The start script launches Docker services, the consumer, dashboard, and the configured 20,000-event replay. Open [http://127.0.0.1:5173/](http://127.0.0.1:5173/).

To stop the processes and containers:

```bat
STOP_STREAMGUARD.bat
```

The Docker data volume is retained when the launcher stops the stack. Restart the consumer before a fresh replay because the Count-Min Sketch state and tick counter are held in memory.

## 3. Manual setup

Run commands from the repository root unless a working directory is shown.

```bash
# Create and activate a virtual environment
python -m venv .venv
# Windows:
.venv\\Scripts\\activate
# macOS/Linux:
source .venv/bin/activate

# Install backend/replayer dependencies
pip install -r Backend-N/consumer/requirements.txt
pip install -r Backend-N/ingestion/requirements.txt

# Install frontend dependencies
cd frontend
npm install
cd ..

# Start Redpanda, PostgreSQL/TimescaleDB, and Redis
cd Backend-N
docker compose up -d --wait
```

In a second terminal, from the repository root:

```bash
python Backend-N/consumer/consumer_v2.py
```

Wait for the consumer's ready message. In another terminal:

```bash
cd frontend
npm run dev -- --host 127.0.0.1 --port 5173
```

Replay the included labelled DARPA evaluation slice from the repository root:

```bash
python Backend-N/ingestion/darpa_replayer.py Backend-N/data/darpa_eval_60000_79999.csv --rate 200 --header no --limit 20000 --ground-truth Backend-N/data/darpa_eval_ground_truth_60000_79999.csv
```

The CSV files have no header. The `--ground-truth` option attaches labels to events for evaluation; the scorer is designed to score before the event processor reads the label. Use `--preserve-timestamps` to use dataset timestamps rather than replay-clock timestamps.

### Dashboard-only demo without Docker

```bash
python Backend-N/tools/demo_without_docker.py --events Backend-N/data/darpa_eval_60000_79999.csv --labels Backend-N/data/darpa_eval_ground_truth_60000_79999.csv
```

This exercises the scoring/dashboard path without Kafka or PostgreSQL. It is **not** a full end-to-end infrastructure test.

## 4. Evaluation and tests

From the repository root:

```bash
cd Backend-N
python -m algorithm.test_scorer
python -m tests.test_pipeline_core
python -m evaluation.run_evaluation --events data/darpa_eval_60000_79999.csv --labels data/darpa_eval_ground_truth_60000_79999.csv --out evaluation/results/replay_rate200_tick10
python -m evaluation.threshold_report
```

The evaluation script uses the same `MidasScorer` class as the consumer. Detailed methodology, confusion matrices, threshold sensitivity, and caveats are documented in [docs/EVALUATION.md](docs/EVALUATION.md). Saved outputs are in `Backend-N/evaluation/results/`.

## 5. Evaluation snapshot

The headline run uses 20,000 events from the DARPA slice, 10-second replay-clock ticks, a replay rate of 200 events/second, and the configured threshold of 3.0.

| Metric | Result |
|---|---:|
| Events | 20,000 |
| Label-1 events | 540 |
| True positives | 538 |
| False positives | 14,312 |
| True negatives | 5,148 |
| False negatives | 2 |
| Precision | 0.0362 (3.62%) |
| Recall | 0.9963 (99.63%) |
| F1 | 0.0699 |
| Accuracy | 0.2843 |
| Event-level ROC-AUC | 0.2794 |
| Events alerted | 14,850 (74.25%) |
| Alerts on edges with no earlier-tick occurrence | 11,800 |

**Interpretation:** the high recall is not evidence of useful discrimination. A previously unseen edge scores `tick - 1`; at threshold 3.0, this causes new edges to be flagged from tick 4 onward. Precision is very low and the event-level ROC-AUC is below 0.5 on this slice. The threshold sensitivity report is post-hoc analysis, not an independent validation protocol or completed calibration. Do not present these results as strong detector accuracy or as a reproduction of the MIDAS paper.

See [docs/EVALUATION.md](docs/EVALUATION.md) for the full procedure, robustness runs, per-tick results, and limitations.

## 6. What is implemented

- Base MIDAS edge score over two Count-Min Sketch tables (current tick and cumulative history).
- Event processing that scores before reading labels; labels update evaluation counts only.
- Kafka-compatible consumer and WebSocket broadcasts for hello, alert, event, and stats messages.
- PostgreSQL/TimescaleDB schema for scores and alerts.
- React dashboard with KPI/status panels, a D3 graph, latest-event inspector, evaluation metrics, Top-5 anomalous node/edge summaries, and grouped/raw alert feeds.
- Offline evaluation and post-hoc threshold-sensitivity reporting.
- Docker-free dashboard demo mode.

## 7. Known limitations and unfinished work

The following are **not complete** in this snapshot:

- No MIDAS-R, MIDAS-F, multi-feature variant, or verified paper reproduction; the implemented scorer is the base MIDAS statistic.
- No algorithmic mitigation for the high volume of new-edge false positives.
- No separate validation split or finalized threshold calibration; threshold 3.0 remains operational/post-hoc.
- Redis is provisioned but is not used by the scoring path; k-hop neighbourhood confirmation and graph-context analysis are not implemented.
- The batch baseline is not incremental and its dependencies are separate from the core consumer requirements.
- No GNN baseline, CTU-13 evaluation, or compiled/sharded scoring engine.
- No persistent `run_id` isolation or Count-Min Sketch checkpoint/recovery.
- Explanations are score/count-level templates; no SHAP/LIME attribution, severity tiers, or persisted explanation fields.
- The dashboard does not yet provide full timeline/filter/search or graph-level explanations.
- The consumer writes database rows synchronously; batching/throughput improvements remain outstanding.
- A fresh full Docker + Redpanda + PostgreSQL + Windows launcher end-to-end validation was not established by the 9 December audit after the latest code changes. Do not claim this path was fully revalidated.

The 9 December 2026 engineering audit is a later **read-only assessment** of this 2 December code snapshot. It reported passing focused unit tests and frontend lint checks, but explicitly noted that a fresh full live integration/launcher run was still pending. Its findings are an audit, not evidence of additional development after 2 December.

## 8. Repository layout

```text
Capstone-phase1/
├── Backend-N/
│   ├── algorithm/       # Count-Min Sketch, MIDAS scorer, scorer tests
│   ├── baseline/        # Batch baseline and comparison utilities
│   ├── consumer/        # Kafka consumer, event processor, DB writer, WebSocket
│   ├── data/            # DARPA subsets and aligned evaluation labels
│   ├── evaluation/      # Offline evaluation scripts and saved reports
│   ├── ingestion/       # DARPA-to-Kafka replayer
│   ├── init-db/         # PostgreSQL/TimescaleDB schema
│   ├── tests/           # Pipeline-core tests
│   ├── tools/           # Docker-free demo
│   └── docker-compose.yml
├── frontend/            # React + Vite + D3 dashboard
├── docs/                # Architecture, evaluation, report, presentation, diagrams
├── START_STREAMGUARD.bat
├── STOP_STREAMGUARD.bat
├── SETUP_STREAMGUARD.bat
└── .env.example
```

## 9. Further documentation

- [Architecture](docs/ARCHITECTURE.md)
- [Evaluation procedure and results](docs/EVALUATION.md)
- [Troubleshooting](docs/TROUBLESHOOTING.md)
- [Change log](docs/CHANGES.md)
- [Phase-1 handoff](docs/PHASE1_HANDOFF_ORIGINAL.md)
- [Antigravity handover notes](StreamGuard_Antigravity_Handover.md)

## References

- Bhatia et al., “MIDAS: Microcluster-Based Detector of Anomalies in Edge Streams,” AAAI 2020.
- Cormode & Muthukrishnan, “An Improved Data Stream Summary: The Count-Min Sketch and its Applications,” 2005.
