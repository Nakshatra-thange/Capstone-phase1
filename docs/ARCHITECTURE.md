# Architecture

![architecture](diagrams/architecture.png)

```mermaid
flowchart LR
  A[DARPA dataset<br/>CSV + labels] --> B[Replayer<br/>darpa_replayer.py]
  B --> C[(Redpanda / Kafka<br/>topic raw-events)]
  C --> D[Python consumer<br/>consumer_v2.py]
  D --> E[MIDAS + Count-Min Sketch<br/>algorithm/]
  E --> F[(PostgreSQL / TimescaleDB<br/>scores, alerts)]
  E --> G[WebSocket server<br/>:8080]
  G --> H[React + D3 dashboard<br/>:5173]
```

## Modules
![modules](diagrams/modules.png)

## Scoring flow
![scoring](diagrams/scoring_flow.png)

## Message contract (consumer -> dashboard)
`{"type": "hello|alert|event|stats", "data": {...}}`. `alert.data`: `alert_id, src, dst, timestamp, score, subgraph_nodes, tick, current_count, historical_count, expected_count, threshold, explanation, decision`.
`event.data` is the full scored event (alert or not, throttled to ~5/s). `stats.data`: `events_processed, alerts, alert_rate, tick, throughput_eps, threshold, evaluation{tp,fp,tn,fn,precision,recall,f1,accuracy}|null`.

## Database
`scores(id, src, dst, event_time, anomaly_score, is_alert, label, ingested_at)` (TimescaleDB hypertable on `event_time`) and `alerts(alert_id, src, dst, event_time, score, subgraph_nodes JSONB, created_at)`.
