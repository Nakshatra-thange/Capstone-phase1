# StreamGuard — Real-Time Anomaly Detection over Streaming Graphs

**B.Tech CSE Capstone Project (`DSN4092`) · Group 71 · VIT Bhopal University**  
**Development Snapshot:** 2 December 2026 · **Engineering Audit:** 9 December 2026 ([`docs/PHASE2_AUDIT_2026-12-09.md`](docs/PHASE2_AUDIT_2026-12-09.md))

StreamGuard is a real-time anomaly detection prototype over streaming `(source, destination, timestamp)` network-traffic edge events. It replays labelled DARPA edge streams through Kafka-compatible Redpanda, scores each edge in Python using a base **MIDAS** scoring rule backed by **Count-Min Sketches**, persists scored events and alerts to PostgreSQL/TimescaleDB, and streams alerts, score-level explanations, Top-5 rankings, and live evaluation counters over WebSocket to a React + D3 dashboard.

> **Honest Status Notice:** The decoupled streaming, scoring, explainability, and monitoring pipeline is implemented and passes offline unit and lint checks, while a full end-to-end Docker Compose, Redpanda, PostgreSQL, and Windows `.bat` launcher run has **not** yet been re-verified after the 2 December 2026 updates. On the audited 20,000-event DARPA evaluation slice at the configured operational threshold (`3.0`), **precision is `3.62%`** (`538 TP`, `14,312 FP`), **recall is `99.63%`**, and **event-level ROC-AUC is `0.2794`**. This codebase implements the *base* MIDAS scoring rule—**not** MIDAS-R/F or a verified reproduction of the MIDAS paper's published accuracy.

---

## Table of Contents

1. [Project Overview & Problem Statement](#1-project-overview--problem-statement)
2. [Features & Technology Stack](#2-features--technology-stack)
3. [System Architecture](#3-system-architecture)
4. [Backend & Frontend Architecture](#4-backend--frontend-architecture)
5. [Real-Time Processing Pipeline & MIDAS Anomaly Detection](#5-real-time-processing-pipeline--midas-anomaly-detection)
6. [Database, Messaging & WebSocket Integration](#6-database-messaging--websocket-integration)
7. [Installation & Execution Instructions](#7-installation--execution-instructions)
8. [Testing & Evaluation Results](#8-testing--evaluation-results)
9. [Current Implementation Status & Limitations](#9-current-implementation-status--limitations)
10. [Project Progress & Review Milestones](#10-project-progress--review-milestones)
11. [Phase 2 Review 2 Roadmap](#11-phase-2-review-2-roadmap)
12. [Team Contributions & Academic Information](#12-team-contributions--academic-information)
13. [References](#13-references)

---

## 1. Project Overview & Problem Statement

Network attacks such as port scans, denial-of-service bursts, and lateral movement manifest as sudden frequency or structural changes on `(src, dst)` edges across time. Detecting these anomalies in real time poses three engineering challenges:

1. **Batch detection lag & growing recomputation cost:** Windowed batch detectors emit alerts only after a time window closes and often re-scan prior history (demonstrated by the $O(B \cdot N)$ window loop in `Backend-N/baseline/baseline_batch.py`).
2. **Unbounded exact-edge memory:** Maintaining exact per-edge counters grows linearly with distinct `(src, dst)` pairs in infinite streams. Count-Min Sketches bound sketch memory to fixed $d \times w$ integer tables.
3. **Lack of triage context & explainability:** Emitting raw scalar scores overwhelms analysts when thousands of alerts fire. Analysts need per-event counts, baseline expectations, entity rankings, and grouped alert views—while keeping ground-truth labels strictly isolated from scoring.

StreamGuard addresses these goals incrementally: Phase 1 proved the containerized streaming infrastructure and naive batch comparison; Phase 2 Review 1 hardened consumer/WebSocket reliability, added score-level explainability, Top-5 bounded summaries, a `Grouped | Raw` alert feed, and reproducible offline evaluation with post-hoc threshold sensitivity tooling.

---

## 2. Features & Technology Stack

### Implemented Features (Verified in Codebase)

- **Controlled Dataset Ingestion (`Backend-N/ingestion/darpa_replayer.py`):** Replays DARPA edge CSVs into Redpanda/Kafka with configurable `--rate`, `--limit`, `--header`, `--preserve-timestamps`, and optional `--ground-truth` labels attached strictly for downstream evaluation.
- **Base MIDAS + Count-Min Sketch Scorer (`Backend-N/algorithm/`):** Maintains a per-tick `CountMinSketch(2000, 5)` and a cumulative `CountMinSketch(2000, 5)` using `10 s` ticks and operational threshold `3.0`.
- **Label-Isolated Processing & Bounded Top-5 Ranking (`Backend-N/consumer/event_processor.py`):** Scores events before reading `label`, tracks live `TP/FP/TN/FN` metrics, and maintains bounded LRU `OrderedDict` summaries (`DEFAULT_MAX_SUMMARY_ENTRIES = 2000`, labels excluded) for the Top 5 source nodes and flagged edges (`stats.top_anomalous`).
- **Single-Instance WebSocket Server (`Backend-N/consumer/websocket_server.py`):** Performs a preflight port check on `127.0.0.1:8080`, failing loudly on port conflict, and streams `hello`, `alert`, throttled `event` (`0.2 s`), and periodic `stats` (`0.5 s`) JSON payloads.
- **React + D3 Monitoring Dashboard (`frontend/src/`):**
  - KPI strip (`Events processed`, `Alerts raised`, `Alert rate`, `Current tick`, `Throughput`, `Alert threshold`) and pipeline status pills (`WebSocket`, `PostgreSQL`/`DB off`, `Event stream`).
  - Deterministic 3-column degree-sorted D3 topology graph (`Graph.jsx`, capped at `45` nodes and `55` edges).
  - **Latest Scored Event** inspector (score vs. threshold gauge, tick, current/cumulative counts, expected/tick, `decision`, and explanation).
  - **Evaluation (Ground Truth)** confusion matrix and live metrics.
  - **Top Anomalous (Alerts)** panel showing Top 5 source nodes and flagged edges (alert count, max score, avg score).
  - **Alert Feed** with a presentation-only `Grouped | Raw` toggle (`alertUtils.js`, collision-safe `JSON.stringify([src, dst])` key, bounded at `MAX_ALERT_GROUPS = 200`, displaying up to `12` recently active groups or `12` raw alerts).
- **Offline Evaluation & Post-Hoc Threshold Reporting (`Backend-N/evaluation/`):** Reproducible evaluation (`run_evaluation.py`) and zero-dependency Markdown + SVG report generator (`threshold_report.py`).
- **Docker-Free Simulator & Windows Launchers:** `Backend-N/tools/demo_without_docker.py` reuses `EventProcessor` + `websocket_server.py` without Kafka/PostgreSQL; `SETUP_STREAMGUARD.bat`, `START_STREAMGUARD.bat`, and `STOP_STREAMGUARD.bat` orchestrate local Windows runs.

### Technology Stack

| Component | Technology / Package | Implementation Status |
|---|---|---|
| **Message Broker** | Redpanda (`docker.redpanda.com/redpandadata/redpanda:latest`) | Configured on `9092` (Admin `9644`) |
| **Database** | PostgreSQL 16 + TimescaleDB (`timescale/timescaledb:latest-pg16`) | Configured on host port `5439` (`scores` hypertable + `alerts`) |
| **Cache** | Redis (`redis:7-alpine`, `redis==5.0.1`) | Provisioned on `6379`; **not used** on the scoring path (`DBSIZE = 0`) |
| **Backend Core** | Python 3.10+ (tested 3.12), `kafka-python-ng==2.2.3`, `psycopg2-binary==2.9.9`, `websockets==12.0` | Active in `Backend-N/consumer/` & `Backend-N/ingestion/` |
| **Batch Baseline** | Python (`pandas>=2.0,<3.0`, `numpy>=1.24,<3.0` in `baseline/requirements.txt`) | Separate from `.venv`; not installed by `SETUP_STREAMGUARD.bat` |
| **Frontend** | React `19.2.8`, Vite `8.3.0`, D3 `7.9.0`, `oxlint` `1.81.0` | Active in `frontend/` (`127.0.0.1:5173`) |

---

## 3. System Architecture

### End-to-End Streaming & Offline Evaluation Pipeline

```mermaid
flowchart LR
  A["DARPA CSV + Aligned Labels<br/>(Backend-N/data/)"] --> B["DARPA Replayer<br/>ingestion/darpa_replayer.py"]
  B -->|"JSON events"| C[("Redpanda / Kafka<br/>topic: raw-events (:9092)")]
  C -->|"Manual partition poll"| D["Consumer & EventProcessor<br/>consumer_v2.py"]
  D --> E["MidasScorer<br/>2x CountMinSketch (2000x5)<br/>tick=10s, threshold=3.0"]
  E -->|"Row-by-row commit"| F[("PostgreSQL / TimescaleDB<br/>scores & alerts (:5439)")]
  E -->|"Top-5 LRU (2000)<br/>hello / alert / event / stats"| G["WebSocket Server<br/>127.0.0.1:8080"]
  G --> H["React + D3 Dashboard (:5173)<br/>Graph · Explainability · Eval<br/>Top-5 · Grouped(200)/Raw Feed"]

  A -.->|"Offline evaluation<br/>(labels post-scoring)"| I["run_evaluation.py<br/>-> replay_rate200_tick10.json"]
  I --> J["threshold_report.py<br/>-> .md report + .svg plot"]
  A -.->|"Docker-free check"| K["tools/demo_without_docker.py<br/>(EventProcessor + WS)"]
  K -.-> G
  R[("Redis (:6379)<br/>Provisioned; unused in scoring")]
```

### Per-Event Scoring & Label-Isolation Flow

```mermaid
flowchart LR
  E["Incoming Event<br/>{src, dst, timestamp, label?}"] --> T["Compute Tick t<br/>(ts - start) // 10 + 1"]
  T -->|"t > current_tick"| RST["Reset current_sketch<br/>Keep cumulative total_sketch"]
  RST --> UPD["Update Both CMS<br/>key = src->dst"]
  T -->|"t == current_tick"| UPD
  UPD --> SCR["MIDAS Score<br/>t=1 -> 0.0 (no_baseline)<br/>t>1 -> (a - s/t)^2 * t^2 / (s * (t-1))"]
  SCR --> DEC["Decision & Explanation<br/>score >= 3.0 -> flagged"]
  DEC --> LBL["Attach Optional label<br/>ONLY to TP/FP/TN/FN & DB scores.label"]
  DEC --> TOP["If flagged: update Top-5 LRU<br/>(2000 max, no labels)"]
```

Reference diagrams are also stored in `docs/diagrams/` (`architecture.png`, `modules.png`, `scoring_flow.png`) and documented in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

---

## 4. Backend & Frontend Architecture

### Repository Layout

```text
.
├── .env.example                       # Runtime defaults (Kafka, Postgres, Redis, WS, MIDAS)
├── SETUP_STREAMGUARD.bat              # Creates .venv, installs consumer/ingestion + npm packages
├── START_STREAMGUARD.bat              # Starts Docker -> consumer_v2.py -> Vite -> 20k replay
├── STOP_STREAMGUARD.bat               # Stops StreamGuard processes (8080/5173/replayer) + compose down
├── Backend-N/
│   ├── docker-compose.yml             # Redpanda, PostgreSQL/TimescaleDB, Redis services
│   ├── init-db/01_init.sql            # Hypertable `scores` (with `label`) and `alerts` tables
│   ├── algorithm/
│   │   ├── count_min_sketch.py        # MD5-hashed d x w CMS (decay() unused by scorer)
│   │   ├── midas_scorer.py            # Base MIDAS scorer + explainability payload
│   │   └── test_scorer.py             # Scorer formula & explainability tests
│   ├── consumer/
│   │   ├── config.py                  # Env-overridable settings
│   │   ├── consumer_v2.py             # Manual-assignment Kafka consumer + DB + WS loop
│   │   ├── event_processor.py         # Scoring wrapper, TP/FP/TN/FN, bounded Top-5 LRU
│   │   ├── websocket_server.py        # Single-instance WebSocket broadcaster
│   │   ├── db_writer.py               # Synchronous Postgres inserts for `scores` and `alerts`
│   │   ├── consumer_skeleton.py       # Legacy Phase-1 stub (unused)
│   │   ├── test_producer.py           # Legacy Phase-1 test producer (unused)
│   │   └── db_check.py                # Phase-1 Postgres/Redis round-trip check
│   ├── ingestion/
│   │   ├── darpa_replayer.py          # Paced DARPA CSV -> Kafka publisher
│   │   └── requirements.txt           # kafka-python-ng==2.2.3
│   ├── evaluation/
│   │   ├── run_evaluation.py          # Offline scorer evaluation (replay & dataset tick modes)
│   │   ├── threshold_report.py        # Post-hoc sensitivity report (.md) & plot (.svg)
│   │   └── results/                   # Saved JSON, MD, per-tick CSV, and SVG outputs
│   ├── baseline/                      # Phase-1 batch z-score baseline & Postgres comparison scripts
│   ├── data/                          # 50k DARPA subset + 20k aligned evaluation slice
│   ├── tests/test_pipeline_core.py    # Unit tests (label isolation, WS, Top-5, report)
│   └── tools/demo_without_docker.py   # Docker-free CSV -> EventProcessor -> WS simulator
├── frontend/
│   ├── package.json                   # React 19, Vite 8, D3 7, oxlint
│   └── src/
│       ├── App.jsx / App.css          # Dashboard panels, WS client, Grouped/Raw feed
│       ├── Graph.jsx                  # 3-column degree-sorted D3 graph (no force simulation)
│       ├── alertUtils.js              # Collision-safe bounded (200) (src, dst) grouping
│       └── alertUtils.test.js         # Node built-in tests for grouping & bounds
└── docs/
    ├── PHASE2_AUDIT_2026-12-09.md     # Engineering audit (9 December 2026)
    ├── ARCHITECTURE.md / EVALUATION.md / CHANGES.md / TROUBLESHOOTING.md
    ├── PHASE1_HANDOFF_ORIGINAL.md / REPORT.docx / PRESENTATION.pptx
    └── diagrams/ / screenshots/
```

### Frontend Architecture Details (`frontend/src/`)

- **300 ms Batched UI Flushing (`App.jsx`):** Incoming WebSocket `alert` and sampled normal `event` messages queue in refs and flush every `300 ms` to keep React re-renders bounded under bursty traffic.
- **Stateless 3-Column Topology (`Graph.jsx`):** Places nodes into source-dominant, balanced, and destination-dominant columns sorted by degree, avoiding `d3.forceSimulation()` CPU spikes. Note that each update clears and rebuilds `<svg>` children via `svg.selectAll('*').remove()`.
- **Bounded Client Memory (`alertUtils.js`):** Raw feed retains `MAX_VISIBLE_ALERTS = 12`; grouped feed tracks up to `MAX_ALERT_GROUPS = 200` LRU `(src, dst)` entries (evicting the least-recently-alerted pair) and renders the `12` most recently active groups. Browser refresh clears client-side feed/graph state, while `hello` restores current backend `stats` (including `top_anomalous`).

---

## 5. Real-Time Processing Pipeline & MIDAS Anomaly Detection

1. **Tick Mapping (`MidasScorer._tick_for_timestamp`):** Converts each Unix timestamp to a discrete tick `max(1, (ts - start_time) // tick_length_seconds + 1)` using `TICK_LENGTH_SECONDS = 10` (`2,000` events per tick at `--rate 200`).
2. **Dual Sketch Counters (`CountMinSketch`):** On every `(src, dst)` event, `f"{src}->{dst}"` is hashed with MD5 across `depth = 5` rows of width `width = 2000` in both `current_sketch` (reset when `tick > current_tick`) and `total_sketch` (cumulative without decay; `history_decay` rejects any value other than `None`, `1`, or `1.0`).
3. **MIDAS Scoring Formula:**
   - For `tick <= 1` or `total <= 0`: `score = 0.0` (`decision = "no_baseline"`).
   - For `tick > 1`:
     $$\text{score} = \frac{(\text{current} - \text{expected})^2 \cdot \text{tick}^2}{\text{total} \cdot (\text{tick} - 1)}, \quad \text{where } \text{expected} = \frac{\text{total}}{\text{tick}}$$
4. **Thresholding & Explainability:** Events with `score >= 3.0` (`ANOMALY_THRESHOLD`) are marked `is_alert = True` (`decision = "flagged"`). Each scored dict returns `tick`, `current_count`, `historical_count`, `expected_count`, `previous_count`, `threshold`, `decision`, and a template `explanation`.
5. **Unseen-Edge Behavior:** For any edge with zero earlier-tick occurrences (`current = total = 1`), the formula reduces to `tick - 1`. At threshold `3.0`, every brand-new edge is flagged from tick `4` onward.
6. **Out-of-Order Events & State Lifetime:** Out-of-order timestamps (`tick < current_tick`) are scored against `current_tick`'s sketch without separate window buffering. Both sketches and Top-5 LRU summaries live solely in memory and reset when `consumer_v2.py` restarts.

---

## 6. Database, Messaging & WebSocket Integration

### Messaging (`Redpanda / Kafka`)

- `consumer_v2.py` connects to `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`), auto-creates topic `raw-events` (`num_partitions=1`, `replication_factor=1`) if missing, and assigns all topic partitions manually using `group_id=None` and `enable_auto_commit=False`.
- Manual partition assignment was chosen deliberately to avoid a Windows `kafka-python` consumer-group selector crash (`ValueError: Invalid file descriptor: -1`).
- Supports `--from-beginning` (default reads new events only from end) and `--no-db` (skips PostgreSQL writes). Writes `logs/consumer.ready` once attached to Kafka and unlinks it in `finally:` on clean shutdown.

### Database (`PostgreSQL 16 + TimescaleDB`)

Initialized by [`Backend-N/init-db/01_init.sql`](Backend-N/init-db/01_init.sql) on host port `5439`:

- **`scores`** (TimescaleDB hypertable on `event_time`): `id`, `src`, `dst`, `event_time`, `anomaly_score`, `is_alert`, `label` (`SMALLINT CHECK (label IN (0, 1))`, `NULL` if unlabelled), `ingested_at`.
- **`alerts`**: `alert_id` (`UUID`), `src`, `dst`, `event_time`, `score`, `subgraph_nodes` (`JSONB`, currently hardcoded to `[src, dst]`), `created_at`.
- **Known Persistence Limitations:** `db_writer.py` calls `conn.commit()` synchronously on every single event/alert; `explanation`, `tick`, `decision`, and `top_anomalous` are not stored in PostgreSQL; and tables lack a `run_id` column to isolate separate replay runs (resulting in accumulated rows across runs in `pgdata`).

### WebSocket API (`Backend-N/consumer/websocket_server.py`)

Listens on `WEBSOCKET_HOST:WEBSOCKET_PORT` (default `127.0.0.1:8080`) with a preflight `port_in_use()` check that raises `WebSocketStartError` on conflict:

- `hello`: static configuration (`threshold`, `tick_length_seconds`, `cms_width`, `cms_depth`, `topic`, `database`) plus latest `stats` snapshot.
- `alert`: one message per flagged event (`alert_id` when DB enabled, `src`, `dst`, `timestamp`, `score`, `subgraph_nodes`, `tick`, `current_count`, `historical_count`, `expected_count`, `threshold`, `explanation`, `decision`).
- `event`: latest scored event sampled every `0.2 s` (`EVENT_INTERVAL`).
- `stats`: emitted every `0.5 s` (`STATS_INTERVAL`) with counters, `evaluation` (`TP/FP/TN/FN`, `precision`, `recall`, `f1`, `accuracy` when labels are present), and additive `top_anomalous: {nodes, edges}`.

---

## 7. Installation & Execution Instructions

### Prerequisites

- **Docker Desktop** (Compose v2, ~1 GB RAM for `redpanda`, `postgres`, `redis`)
- **Python 3.10+** (tested on Python 3.12)
- **Node.js 20+** and `npm` (tested on Node 22/26)
- **Free Ports:** `9092` (Kafka API), `5439` (PostgreSQL), `6379` (Redis), `8080` (WebSocket), `5173` (Vite dashboard)

### Environment Variables

Default settings work out of the box without a `.env` file. To customize, copy [`.env.example`](.env.example) (and [`frontend/.env.example`](frontend/.env.example) for `VITE_WS_URL`):

```dotenv
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
KAFKA_TOPIC=raw-events
POSTGRES_HOST=localhost
POSTGRES_PORT=5439
POSTGRES_DB=streamguard
POSTGRES_USER=streamguard
POSTGRES_PASSWORD=streamguard
WEBSOCKET_HOST=127.0.0.1
WEBSOCKET_PORT=8080
TICK_LENGTH_SECONDS=10
ANOMALY_THRESHOLD=3.0
CMS_WIDTH=2000
CMS_DEPTH=5
```

### Option 1: Windows One-Click Launchers

```bat
SETUP_STREAMGUARD.bat      :: One-time: creates .venv, installs consumer/ingestion Python deps + frontend npm deps
START_STREAMGUARD.bat      :: Starts Docker (--wait) -> consumer_v2.py -> Vite (5173) -> 20,000-event replay @ 200 ev/s
STOP_STREAMGUARD.bat       :: Stops consumer/dashboard/replayer processes and runs `docker compose down` (keeps pgdata)
```

> **Note:** Always run `STOP_STREAMGUARD.bat` before starting a new replay so the in-memory sketches and tick counter reset cleanly.

### Option 2: Manual Execution (Windows / macOS / Linux)

```bash
# 0. One-time dependency setup (from repository root)
python -m venv .venv
# Windows: .venv\Scripts\activate  |  macOS/Linux: source .venv/bin/activate
pip install -r Backend-N/consumer/requirements.txt -r Backend-N/ingestion/requirements.txt
(cd frontend && npm install)

# 1. Start infrastructure (Redpanda, PostgreSQL/TimescaleDB, Redis)
cd Backend-N && docker compose up -d --wait

# 2. Terminal A — start MIDAS consumer + WebSocket (from Backend-N)
python consumer/consumer_v2.py            # wait for "[consumer] READY" (optional: --from-beginning, --no-db)

# 3. Terminal B — start React dashboard (from frontend)
cd frontend && npm run dev -- --host 127.0.0.1 --port 5173

# 4. Terminal C — replay labelled 20,000-event DARPA slice (from Backend-N)
python ingestion/darpa_replayer.py data/darpa_eval_60000_79999.csv \
       --rate 200 --header no --limit 20000 \
       --ground-truth data/darpa_eval_ground_truth_60000_79999.csv
```

### Option 3: Docker-Free Dashboard Simulation

```bash
# Terminal A (from Backend-N)
python tools/demo_without_docker.py --events data/darpa_eval_60000_79999.csv \
       --labels data/darpa_eval_ground_truth_60000_79999.csv --rate 200
# Terminal B (from frontend)
npm run dev -- --host 127.0.0.1 --port 5173
```

> **Optional `baseline/` scripts:** `SETUP_STREAMGUARD.bat` does not install `Backend-N/baseline/requirements.txt` (`pandas`, `numpy`). Install it separately (`pip install -r Backend-N/baseline/requirements.txt`) before running `baseline_batch.py` or `compare_final.py`. Full `darpa_processed.csv` (`4,554,344` rows) and `darpa_ground_truth.csv` are omitted from the repository due to file size.

---

## 8. Testing & Evaluation Results

### Automated Checks (Audited 9 December 2026)

| Check | Command | Result | Scope & Gaps |
|---|---|---|---|
| **Scorer unit checks** | `cd Backend-N && python -m algorithm.test_scorer` | **Passed** | Tick-1 zero, tick-4 formula (`2/3`), non-decay, `history_decay` rejection |
| **Pipeline core tests** | `cd Backend-N && python -m tests.test_pipeline_core` | **Passed (5/5)** | Label isolation, unlabelled stats, WS single-instance & messaging, threshold report/empty guard, Top-5 & `2000`-LRU cap |
| **Alert grouping tests** | `cd frontend && node --test src/alertUtils.test.js` | **Passed (5/5)** | Empty state, `(src, dst)` deduplication, `200`-group cap, collision-safe delimiter keys, label invariance |
| **Frontend lint** | `cd frontend && npm run lint` | **Passed** | `oxlint`: 0 warnings, 0 errors across 6 files |
| **Frontend build** | `cd frontend && npm run build` | **Passed (2 Dec)** | `vite build` production bundle |
| **Docker Compose config & health** | `docker compose -f Backend-N/docker-compose.yml config --quiet` & `ps` | **Healthy** | All 3 containers (`postgres`, `redis`, `redpanda`) start healthy; `DBSIZE=0` in Redis; historical rows present in Postgres |
| **Full live E2E integration** | `START_STREAMGUARD.bat` (Docker + Redpanda + Postgres + WS + UI) | **Not re-verified** | Not re-run end-to-end after the 2 Dec updates; `consumer_v2.py`, `db_writer.py`, `darpa_replayer.py`, `baseline/`, and React components have no automated tests |

### Offline Evaluation — 20,000-Event DARPA Slice (`docs/PHASE2_AUDIT_2026-12-09.md`)

Reproducible offline run via `Backend-N/evaluation/run_evaluation.py` on `darpa_eval_60000_79999.csv` (rows `60,000–79,999`: `540` label-1 attack events, `19,460` label-0 normal events; `replay` ticks at `200 ev/s`, `10 s` ticks = `2,000` events/tick; `MidasScorer(10, 2000, 5, threshold=3.0)`):

```bash
cd Backend-N
python -m evaluation.run_evaluation --events data/darpa_eval_60000_79999.csv \
       --labels data/darpa_eval_ground_truth_60000_79999.csv \
       --out evaluation/results/replay_rate200_tick10
python -m evaluation.threshold_report
```

| Measure | Audited Result (`replay_rate200_tick10.json`) |
|---|---:|
| Events | `20,000` (10 ticks) |
| True Positives (`TP`) | `538` |
| False Positives (`FP`) | `14,312` |
| True Negatives (`TN`) | `5,148` |
| False Negatives (`FN`) | `2` |
| **Precision** | **3.62%** (`0.0362`) |
| **Recall** | **99.63%** (`0.9963`) |
| **F1-Score** | **6.99%** (`0.0699`) |
| **Accuracy** | **28.43%** (`0.2843`) |
| **Event-level ROC-AUC** | **0.2794** |
| **Total alerts** | `14,850` (`74.25%` of events) |
| **Alerts on edges with no prior-tick occurrence** | `11,800` (`79.46%` of alerts) |

**Dataset-timestamp robustness runs (`threshold = 3.0`):** `tick=1` (`570` ticks) yielded Precision `0.0277`, Recall `1.0000`, AUC `0.4136`; `tick=10` (`57` ticks) yielded Precision `0.0300`, Recall `1.0000`, AUC `0.2944`.

### Post-Hoc Threshold Sensitivity (`threshold_report.py`)

Generated from saved `replay_rate200_tick10.json` without changing the scorer or operational threshold (`3.0`):

| Threshold | TP | FP | Precision | Recall | F1 |
|---:|---:|---:|---:|---:|---:|
| `1` | 539 | 15,508 | 0.0336 | 0.9981 | 0.0650 |
| **`3` (operational)** | **538** | **14,312** | **0.0362** | **0.9963** | **0.0699** |
| `5` | 15 | 13,573 | 0.0011 | 0.0278 | 0.0021 |
| `10` | 14 | 12,131 | 0.0012 | 0.0259 | 0.0022 |
| `20` | 13 | 10,553 | 0.0012 | 0.0241 | 0.0023 |
| `50` | 10 | 7,733 | 0.0013 | 0.0185 | 0.0024 |
| `100` | 4 | 5,255 | 0.0008 | 0.0074 | 0.0014 |
| `200` | 0 | 2,986 | 0.0000 | 0.0000 | 0.0000 |
| `500` | 0 | 887 | 0.0000 | 0.0000 | 0.0000 |

### Honest Explanation of the High False-Positive Rate

1. **New-edge threshold coincidence:** An unseen edge (`current = total = 1`) scores `tick - 1`. In this slice, `524/540` positives arrive in tick `4` (`score = 3.0`). Threshold `3.0` achieves `99.63%` recall only because it flags **every** unseen edge from tick `4` onward (`11,800` alerts have zero prior history). Raising the threshold to `5` collapses recall to `2.78%` (`15/540`) while still producing `13,573` false positives.
2. **Event-level ROC-AUC below 0.5 (`0.2794`):** Cold-starting at row `60,000` with heavily repeated benign edges causes normal traffic to receive higher average raw scores than the attack burst in this configuration.
3. **Tick-1 blindness:** Tick 1 returns `0.0` (`no_baseline`), forcing `2,000` events to `TN` by construction.
4. **Sensitivity is not calibration:** [`threshold_comparison_report.md`](Backend-N/evaluation/results/threshold_comparison_report.md) and [`threshold_sensitivity_plot.svg`](Backend-N/evaluation/results/threshold_sensitivity_plot.svg) are post-hoc diagnostics only—no threshold should be called optimal without a separate representative validation split.

---

## 9. Current Implementation Status & Limitations

### Feature Matrix (Implemented vs. Partial vs. Pending)

| Category | Status | Audit Evidence & Remaining Gaps |
|---|---|---|
| Base MIDAS + CMS scoring & multi-feature variants | **Partially Implemented** | Base MIDAS formula implemented; MIDAS-R, MIDAS-F, decay (`CountMinSketch.decay()` unused), and paper reproduction are missing. |
| Label-isolated processor & offline eval | **Implemented** | Verified by `test_pipeline_core.py` and `run_evaluation.py`. |
| Kafka consumer (`consumer_v2.py`) & WS server | **Implemented** | Manual partition assignment & single-instance port-8080 guard; full live E2E run post-Dec 2 pending. |
| PostgreSQL persistence | **Partially Implemented** | Writes `scores` (with `label`) and `alerts`; commits synchronously row-by-row; lacks `run_id` isolation and explanation persistence. |
| Threshold calibration | **Partially Implemented** | Post-hoc sensitivity script + SVG plot (`threshold_report.py`); no separate validation dataset or calibrated threshold. |
| New-edge false-positive reduction | **Partially Implemented** | Quantified (`11,800` alerts) and grouped in UI; scoring logic unchanged. |
| Explainable AI (XAI) | **Partially Implemented** | Score-level counts, expectation, score, threshold, and template text in UI; lacks feature attribution, graph XAI, and severity tiers. |
| Graph-aware analysis & dashboard | **Partially Implemented** | Top-5 anomalous nodes/edges + `Grouped | Raw` alert feed work; lacks Redis k-hop confirmation, suspicious subgraphs, timeline, and filtering. |
| Redis k-hop adjacency cache | **Pending** | Container healthy (`DBSIZE = 0`), `redis` package unused on scoring path; `subgraph_nodes` stores `[src, dst]` only. |
| Incremental batch baseline | **Pending** | `baseline_batch.py` re-scans prior windows (`O(B*N)`); `compare_final.py` mixes multi-run DB alerts. |
| GNN baseline, CTU-13 dataset, compiled/sharded engine | **Pending** | Not started. |

### Key Operational Risks Identified in the 9 December 2026 Audit

- **Multi-run DB contamination:** The local `pgdata` volume already accumulated `167,849` `scores` rows and `120,319` `alerts` rows across prior runs without `run_id` isolation, making `Backend-N/baseline/compare_final.py` (`SELECT DISTINCT src, dst FROM alerts`) inaccurate across multiple replays.
- **Row-by-row commit overhead:** Per-event `conn.commit()` limits DB-enabled throughput relative to `--no-db` or `demo_without_docker.py`.
- **Stale readiness artifact:** `logs/consumer.ready` can persist after an unclean exit when port `8080` is no longer listening (`START_STREAMGUARD.bat` deletes it before launch).

---

## 10. Project Progress & Review Milestones

| Review | Status | Documented Summary |
|---|---|---|
| **Phase 1 – Review 1** | **Completed** | Problem definition, motivation, literature survey (Count-Min Sketch, MIDAS, GraphSAGE), and initial system design. |
| **Phase 1 – Review 2** | **Completed** | Docker Compose stack (Redpanda, PostgreSQL/TimescaleDB, Redis), Phase-1 Kafka/DB plumbing (`consumer_skeleton.py`, `test_producer.py`, `db_check.py`), initial CMS/MIDAS prototype, React + D3 dashboard prototype, naive batch baseline (`baseline/`), and 9 future-work recommendations. |
| **Phase 2 – Review 1** | **Completed** *(2 Dec 2026 snapshot; audited 9 Dec 2026)* | Manual-assignment `consumer_v2.py`, single-instance WebSocket server, Windows `.bat` launchers, score-level explainability inspector, isolated `label` evaluation (`run_evaluation.py`), post-hoc threshold report/SVG (`threshold_report.py`), Top-5 anomalous panel, `Grouped | Raw` alert feed, unit/lint tests, and engineering audit ([`docs/PHASE2_AUDIT_2026-12-09.md`](docs/PHASE2_AUDIT_2026-12-09.md)). |
| **Phase 2 – Review 2** | **Upcoming (22–27 February 2027)** | Threshold calibration, false-positive reduction, MIDAS-R/F verification, Redis k-hop analysis, DB reliability/run isolation, incremental baseline, additional datasets, UI filtering, and full E2E verification. |

---

## 11. Phase 2 Review 2 Roadmap

Pending work targeted for **Phase 2 – Review 2 (22–27 February 2027)**:

- [ ] **Threshold calibration & detection accuracy:** Establish a leakage-free representative validation split separate from the 20k evaluation slice and calibrate operating points/rank-based cutoffs.
- [ ] **False-positive reduction:** Mitigate the `score = tick - 1` unseen-edge spike (`11,800` unseen-edge alerts) via warm-up smoothing, decay, or relational scoring.
- [ ] **MIDAS verification:** Implement and verify temporal decay / node-relational (`MIDAS-R`) and filtering (`MIDAS-F`) variants plus out-of-order timestamp handling.
- [ ] **Advanced explainability:** Persist explanation metadata in PostgreSQL and extend score-level templates toward multi-attribute and graph-context explanations.
- [ ] **Graph neighbourhood analysis:** Populate the provisioned Redis container as an adjacency cache to compute real k-hop `subgraph_nodes` around flagged edges.
- [ ] **Incremental baseline:** Refactor `Backend-N/baseline/baseline_batch.py` from `O(B * N)` window re-scans to incremental per-edge statistics and align dependencies with `.venv`.
- [ ] **Database reliability:** Add `run_id` session scoping to `scores`, `alerts`, and `compare_final.py`; switch `db_writer.py` to batched inserts/commits; fix outdated comments in `compare_results.py`.
- [ ] **Additional dataset evaluation:** Evaluate on broader DARPA ranges and an additional benchmark dataset (e.g., CTU-13).
- [ ] **Dashboard improvements:** Add multi-level alert severity badges, timeline/search filtering, and incremental D3 DOM joins (removing full SVG teardown on every 300 ms flush).
- [ ] **End-to-end testing & demonstration:** Execute and verify a clean-state live integration run across Docker Compose, Redpanda, PostgreSQL, Redis, `consumer_v2.py`, `darpa_replayer.py`, `START_STREAMGUARD.bat`, and the live React dashboard.

---

## 12. Team Contributions & Academic Information

- **Course:** DSN4092 — Capstone Project Phase-2
- **Group:** 71
- **Institution:** VIT Bhopal University, Bhopal, Madhya Pradesh
- **Supervisor:** Dr. Jay Prakash Maurya


## 👥 Team Members & Contributions

StreamGuard is developed collaboratively by a team of five members, with individual ownership across system development, streaming infrastructure, anomaly detection, frontend engineering, experimentation, and technical documentation.

| Team Member | Registration ID | Key Responsibilities & Contributions |
|---|---|---|
| **Goonj Chaudhary** | `23BCE11504` | Reproducible demonstration workflow, application launcher verification, deployment checks, and operational validation. |
| **Sanchi Agarwal** | `23BCE11564` | Threshold sensitivity analysis, experimental validation, calibration-related investigations, and evaluation support. |
| **Ishan Rai** | `23BCE11718` | **Frontend engineering and system integration:** Development and integration of dashboard explainability features, Top Anomalous Nodes/Edges panel, Grouped and Raw Alert Feed, real-time visualization, and coordination of frontend-backend data integration. |
| **Nakshatra Thange** | `23BCE11194` | Phase 1 technical development and implementation contributions; Phase 2 technical documentation, project report, presentation preparation, literature review, and documentation coordination. |
| **Esha Srivastava** | `23BCE10707` | Evaluation result organisation, performance metric analysis, experimental comparisons, and preparation of result visualizations and comparison plots. |

### Collaborative Contributions

Beyond their individual responsibilities, all team members contribute to the overall development and academic progress of StreamGuard through:

- Technical discussions and collaborative problem-solving.
- Project report preparation and review documentation.
- Presentation development and review preparation.
- Experiment analysis and progress tracking.
- Testing, validation, and demonstration support.
- Research discussions and future enhancement planning.

**Note:** The responsibilities listed above represent each member's primary areas of contribution and do not imply exclusive ownership. StreamGuard is a collaborative effort, with members supporting one another across development, experimentation, testing, and documentation.

---

## 13. References

1. S. Bhatia, B. Hooi, M. Yoon, K. Shin, and C. Faloutsos, *"MIDAS: Microcluster-Based Detector of Anomalies in Edge Streams,"* Proc. AAAI, pp. 3242–3249, 2020.
2. G. Cormode and S. Muthukrishnan, *"An improved data stream summary: the Count-Min sketch and its applications,"* Journal of Algorithms, vol. 55, no. 1, pp. 58–75, 2005.
3. D. Eswaran and C. Faloutsos, *"SedanSpot: Detecting Anomalies in Edge Streams,"* Proc. IEEE ICDM, 2018.
4. W. Yu, W. Cheng, C. Aggarwal, K. Zhang, H. Chen, and W. Wang, *"NetWalk: A Flexible Deep Embedding Approach for Anomaly Detection in Dynamic Networks,"* Proc. ACM KDD, 2018.
5. W. L. Hamilton, R. Ying, and J. Leskovec, *"Inductive representation learning on large graphs,"* NeurIPS, 2017.
6. L. Akoglu, H. Tong, and D. Koutra, *"Graph based anomaly detection and description: a survey,"* Data Mining and Knowledge Discovery, vol. 29, no. 3, 2015.
7. R. Lippmann et al., *"Evaluating intrusion detection systems: the 1998 DARPA off-line intrusion detection evaluation,"* DISCEX, 2000 (and 1999 DARPA dataset).
8. J. Kreps, N. Narkhede, and J. Rao, *"Kafka: a distributed messaging system for log processing,"* NetDB Workshop, 2011; M. Bostock, V. Ogievetsky, and J. Heer, *"D3: Data-Driven Documents,"* IEEE TVCG, 2011.
