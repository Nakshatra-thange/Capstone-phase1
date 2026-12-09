# StreamGuard Phase 2 — Engineering Audit (9 December 2026)

## Scope and snapshot

This document records the read-only engineering audit dated 9 December 2026. The source package being assessed is the StreamGuard project snapshot whose files are dated 2 December 2026. The audit states that it inspected source, configuration, schemas, scripts, tests, documentation, and available local service state without modifying or creating project files.

This is an assessment of the existing implementation, not a claim that development occurred after 2 December.

## Executive assessment

The project contains a decoupled prototype pipeline:

`consumer_v2.py → EventProcessor → MidasScorer → websocket_server.py → React/D3 dashboard`

It includes focused unit tests for label isolation, the scoring formula, bounded Top-5 summaries, and the bounded grouped-alert feed, as well as offline evaluation and threshold-sensitivity tooling.

The detector's measured performance on the audited 20,000-event DARPA evaluation slice is poor. At threshold 3.0, precision is 3.62%, recall is 99.63%, and event-level ROC-AUC is 0.2794. The audit attributes much of the high recall to unseen edges scoring `tick - 1`, causing alerts on new edges from tick 4 onward.

## Evaluation headline

| Measure | Audited result |
|---|---:|
| Events | 20,000 |
| True positives | 538 |
| False positives | 14,312 |
| True negatives | 5,148 |
| False negatives | 2 |
| Precision | 3.62% |
| Recall | 99.63% |
| Event-level ROC-AUC | 0.2794 |
| Total alerts | 14,850 (74.25% of events) |
| Alerts on edges with no prior-tick occurrence | 11,800 |

These results are specific to the audited slice, tick configuration, and threshold. They do not establish production detector quality or reproduce the MIDAS paper's results.

## Phase-1 recommendation status

| Recommendation | Audit status | Remaining work |
|---|---|---|
| Exact MIDAS formula and multi-feature variants | Partial | Base MIDAS statistic exists; MIDAS-R, MIDAS-F, multi-feature variants, decay, and paper reproduction are not complete. |
| Redis k-hop subgraph confirmation | Not implemented | Redis is provisioned but not used by the scoring path; subgraph nodes contain only source and destination. |
| Incremental batch baseline | Not implemented | Historical data is recomputed per window; per-edge statistics are absent. |
| GNN baseline | Not implemented | No model, dependencies, or training/evaluation scripts. |
| Additional datasets including CTU-13 | Not implemented | Only DARPA subsets and synthetic traffic are present. |
| Compiled/sharded scoring engine | Not implemented | Pure Python single-threaded scoring remains. |
| Threshold calibration | In progress / post-hoc only | Sensitivity reporting exists, but no separate validation split or calibrated live threshold. |
| New-edge false-positive mitigation | Partial diagnostic/UI only | The issue is quantified and alerts are grouped in the UI; scoring logic is unchanged. |
| Explainable AI | Partial, score-level only | Counts, expectation, score, threshold, endpoints, and template explanation are exposed; feature attribution and graph-context explanations are absent. |

## Other operational and product gaps

- PostgreSQL writes are synchronous and committed row by row.
- The database has no `run_id` isolation; the audit observed accumulated rows from prior runs in the local data volume.
- Stale readiness/log artifacts were present while the WebSocket port was not listening.
- Baseline dependencies are separate from the core environment/setup path.
- A fresh full Docker, Redpanda, PostgreSQL, and Windows launcher end-to-end run was not re-verified after the latest code changes.
- `compare_final.py` is incompatible with the multi-run database state observed by the audit.
- Graph-aware functionality is partial: Top-5 anomalous node/edge summaries and grouped/raw alert feeds exist, while k-hop confirmation, suspicious-subgraph analysis, timeline/filter controls, and graph-level explanations remain incomplete.

## What the audit verified as present

- Base MIDAS edge scoring using current-tick and cumulative Count-Min Sketches.
- Label-isolated event processing: labels are read after scoring and used for evaluation counts.
- Bounded LRU summaries for Top-5 anomalous nodes/edges.
- Kafka-compatible consumer and single-instance WebSocket server behavior.
- PostgreSQL/TimescaleDB schema and writer.
- Offline evaluation scripts and threshold sensitivity report/plot.
- React dashboard with KPI/status panels, event inspector, evaluation panel, Top-Anomalous panel, and grouped/raw alert feed.
- Focused unit tests and frontend lint checks reported by the audit.

## Recommended next engineering priorities

1. Address unseen-edge scoring behavior and false positives before presenting recall as evidence of detector quality.
2. Establish a leakage-safe validation protocol and calibrate the threshold on a representative validation split.
3. Add run isolation and reproducible database cleanup/reset procedures.
4. Batch database writes and measure throughput under a repeatable load test.
5. Re-run the complete Docker/Redpanda/PostgreSQL/consumer/WebSocket/frontend/replayer flow from a clean state.
6. Complete graph-neighbourhood analysis and expand explanations only after the scoring behavior is validated.
7. Add and document missing baseline dependencies and test the setup script from a clean environment.

## Provenance

Source: “StreamGuard — Complete Phase-2 Engineering & Implementation Audit,” supplied 9 December 2026. This file preserves the audit's findings and distinguishes implemented, partial, and unimplemented work. It does not replace the detailed run outputs under `Backend-N/evaluation/results/` or `docs/EVALUATION.md`.
