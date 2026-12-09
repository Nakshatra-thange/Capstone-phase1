"""
Docker-free dashboard check: replays a CSV straight through the SAME EventProcessor and
WebSocket server used by the real consumer (no Kafka, no PostgreSQL). Useful to verify the
dashboard, or as a fallback demo if Docker is unavailable. It is NOT the full pipeline.

  python tools/demo_without_docker.py --events data/darpa_eval_60000_79999.csv \
      --labels data/darpa_eval_ground_truth_60000_79999.csv --rate 200
"""
import argparse, csv, sys, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT)); sys.path.insert(0, str(ROOT / "consumer"))
import config, websocket_server as ws  # noqa: E402
from event_processor import EventProcessor  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", required=True); ap.add_argument("--labels")
    ap.add_argument("--rate", type=int, default=200); ap.add_argument("--limit", type=int)
    ap.add_argument("--wait", type=float, default=3.0, help="seconds to wait for a dashboard to connect")
    a = ap.parse_args()
    try:
        ws.start_in_background()
    except ws.WebSocketStartError as exc:
        raise SystemExit(f"ERROR: {exc}")
    p = EventProcessor(config.TICK_LENGTH_SECONDS, config.ANOMALY_THRESHOLD, config.CMS_WIDTH, config.CMS_DEPTH)
    ws.set_hello({"threshold": p.threshold, "tick_length_seconds": p.tick_length_seconds, "database": False,
                  "topic": "(simulation - no Kafka)"})
    rows = list(csv.reader(open(a.events)))
    labels = [int(r[-1]) for r in csv.reader(open(a.labels))] if a.labels else [None] * len(rows)
    time.sleep(a.wait)
    base, last_s, last_e = int(time.time()), 0.0, 0.0
    for i, (r, lab) in enumerate(zip(rows, labels)):
        if a.limit and i >= a.limit: break
        raw = {"src": r[0], "dst": r[1], "timestamp": base + i // a.rate}
        if lab is not None: raw["label"] = lab
        s = p.process(raw)
        if s["is_alert"]:
            ws.broadcast({"src": s["src"], "dst": s["dst"], "timestamp": s["timestamp"], "score": s["anomaly_score"],
                          **{k: s[k] for k in ("tick", "current_count", "historical_count", "expected_count", "threshold", "explanation", "decision")}})
        now = time.time()
        if now - last_e > .2: ws.broadcast_event(s); last_e = now
        if now - last_s > .5: ws.broadcast_stats(p.stats()); last_s = now
        time.sleep(1 / a.rate)
    ws.broadcast_stats(p.stats()); time.sleep(1); print(p.stats())


if __name__ == "__main__":
    main()
