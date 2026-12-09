# StreamGuard - Real-Time Anomaly Detection over Streaming Graphs

B.Tech CSE capstone (DSN4092) - Phase-2 Review-1 package.

StreamGuard replays a DARPA network-traffic edge stream `(source, destination, timestamp)` through Kafka-compatible
Redpanda, scores every edge with a Python implementation of the **MIDAS** edge-stream anomaly score on top of
**Count-Min Sketches**, stores results in PostgreSQL/TimescaleDB and streams alerts with explanations to a live React dashboard.

```
DARPA dataset -> Replayer -> Redpanda/Kafka -> Python consumer -> MIDAS + Count-Min Sketch
              -> PostgreSQL/TimescaleDB -> WebSocket -> React dashboard
```

![architecture](docs/diagrams/architecture.png)

**Honest status.** The pipeline runs end to end and the dashboard shows real backend values. The detector at its
operational threshold (3.0) has very low precision on the prepared evaluation slice (see `docs/EVALUATION.md`).
This is an implementation of the *base* MIDAS scoring rule, **not** a verified reproduction of the paper's results.

## 1. Prerequisites

| Tool | Version | Notes |
|---|---|---|
| Docker Desktop (Compose v2) | recent | must be running; ~1 GB RAM for the three containers |
| Python | 3.10+ (tested 3.12) | |
| Node.js / npm | 20+ (tested 22) | |
| OS | Windows 10/11 for the `.bat` launchers | macOS/Linux: use the manual steps in section 3 |

Free ports: `9092` (Kafka API), `5439` (PostgreSQL), `6379` (Redis), `8080` (WebSocket), `5173` (dashboard).

## 2. Quick start (Windows)

```bat
SETUP_STREAMGUARD.bat      :: once - creates .venv, installs Python + npm packages
START_STREAMGUARD.bat      :: Docker -> consumer -> dashboard -> replay of 20,000 labelled events (~100 s)
STOP_STREAMGUARD.bat       :: stops consumer/dashboard/replayer and `docker compose down` (data volume kept)
```

The launcher refuses to start if port 8080 is already taken (no duplicate WebSocket servers), waits for Docker health
checks, waits until the consumer has really attached to Kafka before replaying, and reuses a dashboard already running on 5173.
Open **http://127.0.0.1:5173/**.

**Restart the consumer (STOP then START) before every new replay.** The cumulative sketch and tick counter are in memory.

## 3. Manual start (any OS)

Configuration lives in environment variables with working defaults; see `.env.example`. No edits are needed for a local run.

```bash
# 0. one-time installs
python -m venv .venv && source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r Backend-N/consumer/requirements.txt -r Backend-N/ingestion/requirements.txt
(cd frontend && npm install)

# 1. infrastructure (Redpanda, PostgreSQL/TimescaleDB, Redis)
cd Backend-N && docker compose up -d --wait

# 2. consumer: MIDAS scoring + DB writes + WebSocket on 127.0.0.1:8080  (terminal A)
python consumer/consumer_v2.py            # wait for the line "READY"

# 3. dashboard (terminal B, from the project root)
cd frontend && npm run dev -- --host 127.0.0.1 --port 5173      # http://127.0.0.1:5173

# 4. replay labelled DARPA events into Kafka (terminal C, from Backend-N)
python ingestion/darpa_replayer.py data/darpa_eval_60000_79999.csv --rate 200 --header no --limit 20000 \
       --ground-truth data/darpa_eval_ground_truth_60000_79999.csv
```

Replayer options: `--rate` events/s (200 events/s x 10 s tick = 2,000 events per tick), `--limit`, `--header no`
(the CSVs have no header), `--ground-truth FILE` (adds `label` to each Kafka event; used for evaluation only),
`--preserve-timestamps` (use the dataset's own timestamps instead of replay time).
Consumer options: `--from-beginning` (re-read the topic), `--no-db` (skip PostgreSQL).

**No Docker available?** `python Backend-N/tools/demo_without_docker.py --events Backend-N/data/darpa_eval_60000_79999.csv --labels Backend-N/data/darpa_eval_ground_truth_60000_79999.csv`
feeds the dashboard from the same scoring code without Kafka/PostgreSQL. It is a dashboard check, not the full pipeline.

## 4. Evaluation (offline, reproducible)

```bash
cd Backend-N
python -m evaluation.run_evaluation --events data/darpa_eval_60000_79999.csv \
       --labels data/darpa_eval_ground_truth_60000_79999.csv --out evaluation/results/replay_rate200_tick10
python -m evaluation.threshold_report       # post-hoc threshold comparison report & SVG plot (from saved JSON)
python -m algorithm.test_scorer          # MIDAS formula + explainability tests
python -m tests.test_pipeline_core       # label isolation, WebSocket single-instance guard, top-5 & report tests
```

Results, method and limitations: **`docs/EVALUATION.md`**. Pre-computed outputs are in `Backend-N/evaluation/results/`.

## 5. Project layout

```
START/STOP/SETUP_STREAMGUARD.bat   launchers          .env.example   configuration template
Backend-N/
  docker-compose.yml, init-db/      Redpanda + TimescaleDB + Redis, schema (scores incl. label, alerts)
  algorithm/                        count_min_sketch.py, midas_scorer.py, test_scorer.py
  ingestion/darpa_replayer.py       dataset -> Kafka
  consumer/                         consumer_v2.py, event_processor.py, websocket_server.py, db_writer.py, config.py
  evaluation/                       run_evaluation.py + results/
  tests/, tools/                    unit tests, Docker-free demo
  baseline/                         Phase-1 batch baseline scripts (unchanged)
  data/                             subset + 20,000-event evaluation slice (full DARPA files not included)
frontend/                           React + Vite + D3 dashboard
docs/                               REPORT (docx), PRESENTATION (pptx), ARCHITECTURE, EVALUATION, TROUBLESHOOTING, CHANGES, diagrams
```

The full DARPA files (`darpa_processed.csv`, 4,554,344 rows, and `darpa_ground_truth.csv`) are not in this ZIP because of size;
copy them into `Backend-N/data/` if you want to replay beyond the included subsets. Source: the MIDAS repository's DARPA data
(`github.com/bhatiasiddharth/MIDAS`).

## 6. Dashboard guide

KPI strip (events, alerts, alert rate, current tick, throughput, threshold), live graph (sampled normal edges + all alerts),
**Latest scored event** inspector (tick, current count, cumulative count, expected count per tick, score vs. threshold, flagged /
not flagged / no baseline, plain-language reason), **Evaluation** panel (TP/FP/TN/FN, precision, recall, F1, accuracy when labels are in the stream),
**Top Anomalous (Alerts)** panel (bounded top 5 source nodes and `src -> dst` edges ranked by observed alert count, max score, and average score; labels excluded)
and the **Alert Feed** (`Grouped` by `(src, dst)` up to 200 bounded groups with first/last seen, grouped count, max score and threshold, toggleable with the `Raw` per-alert feed; DB records unchanged). All numbers come from backend messages; nothing is simulated in the UI.

## 7. Troubleshooting

See `docs/TROUBLESHOOTING.md` (Kafka `Invalid file descriptor: -1`, WebSocket `WinError 10048`, dashboard OFFLINE, no events, Docker/port problems).

## 8. Known limitations

* Windows launchers, Docker/Kafka/PostgreSQL integration and browser flow were **not executable in the build environment**; see `docs/CHANGES.md` for what was and was not tested.
* Threshold 3.0 is operational, not statistically calibrated; precision is very low on the evaluation slice.
* Count-Min Sketch + MIDAS state is in memory (no recovery after consumer restart); single consumer, single partition.
* Redis is provisioned but not used by the scoring path; no k-hop subgraph analysis is implemented (`subgraph_nodes` holds only the two endpoints).

## References

See `docs/REPORT.docx` (Section 9) for the full list. Core: Bhatia et al., *MIDAS*, AAAI 2020; Cormode & Muthukrishnan, *Count-Min Sketch*, J. Algorithms 2005.
