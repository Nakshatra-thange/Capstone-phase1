"""Tests that need no Kafka/Docker: python -m tests.test_pipeline_core  (run from Backend-N)"""
import asyncio, json, os, socket, sys, tempfile
import xml.etree.ElementTree as ET
from pathlib import Path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "consumer"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from event_processor import EventProcessor
from evaluation.threshold_report import generate_threshold_report, load_evaluation_json


def test_processor_labels_not_used_for_scoring():
    base = 1_800_000_000
    events = [("a", "b", base + i // 3) for i in range(60)]
    p1, p2 = EventProcessor(tick_length_seconds=2), EventProcessor(tick_length_seconds=2)
    s1 = [p1.process({"src": s, "dst": d, "timestamp": t, "label": 1}) for s, d, t in events]
    s2 = [p2.process({"src": s, "dst": d, "timestamp": t, "label": 0}) for s, d, t in events]
    assert [x["anomaly_score"] for x in s1] == [x["anomaly_score"] for x in s2]
    assert [x["is_alert"] for x in s1] == [x["is_alert"] for x in s2]
    st = p1.stats()
    assert st["top_anomalous"] == p2.stats()["top_anomalous"]
    assert st["evaluation"]["tp"] + st["evaluation"]["fp"] == st["alerts"]
    assert st["evaluation"]["tp"] + st["evaluation"]["fp"] + st["evaluation"]["tn"] + st["evaluation"]["fn"] == 60


def test_processor_without_labels():
    p = EventProcessor()
    p.process({"src": "x", "dst": "y", "timestamp": 1_800_000_000})
    st = p.stats()
    assert st["evaluation"] is None and st["events_processed"] == 1


def test_websocket_single_instance_and_messages():
    import websockets, config, websocket_server as ws
    s = socket.socket(); s.bind(("127.0.0.1", 0)); config.WEBSOCKET_PORT = s.getsockname()[1]; s.close()
    config.WEBSOCKET_HOST = "127.0.0.1"
    ws.set_hello({"threshold": 3.0})
    ws.start_in_background()
    try:
        ws.start_in_background()
    except ws.WebSocketStartError as e:
        assert "already in use" in str(e)
    else:
        raise AssertionError("second server must be refused")

    async def client():
        async with websockets.connect(f"ws://127.0.0.1:{config.WEBSOCKET_PORT}") as c:
            hello = json.loads(await asyncio.wait_for(c.recv(), 3))
            assert hello["type"] == "hello" and hello["data"]["threshold"] == 3.0
            ws.broadcast({"src": "a", "dst": "b", "score": 4.2})
            ws.broadcast_stats({"events_processed": 5})
            m1 = json.loads(await asyncio.wait_for(c.recv(), 3))
            m2 = json.loads(await asyncio.wait_for(c.recv(), 3))
            assert (m1["type"], m2["type"]) == ("alert", "stats")
    asyncio.run(client())


def test_threshold_report_from_saved_json_and_empty_guard():
    eval_json = Path(__file__).resolve().parents[1] / "evaluation" / "results" / "replay_rate200_tick10.json"
    with tempfile.TemporaryDirectory() as tmp:
        md_path, svg_path = generate_threshold_report(eval_json, tmp)
        md_text = md_path.read_text(encoding="utf-8")
        svg_text = svg_path.read_text(encoding="utf-8")

        assert "post-hoc" in md_text.lower()
        assert "not** an independent validation" in md_text.lower()
        assert "3 (operational)" in md_text
        assert "0.2794" in md_text
        for thr in ("| 1 |", "| **3 (operational)** |", "| 5 |", "| 10 |", "| 20 |", "| 50 |", "| 100 |", "| 200 |", "| 500 |"):
            assert thr in md_text, f"missing row for {thr}"

        root = ET.fromstring(svg_text)
        assert root.tag.endswith("svg")
        assert "NOT independent validation" in svg_text

        bad_json = Path(tmp) / "empty.json"
        bad_json.write_text(json.dumps({"config": {"threshold": 3.0}}), encoding="utf-8")
        try:
            load_evaluation_json(bad_json)
        except ValueError:
            pass
        else:
            raise AssertionError("empty sensitivity table must raise ValueError")


def test_top_anomalous_empty_ranking_and_bounded_memory():
    base = 1_800_000_000
    p = EventProcessor(tick_length_seconds=10, anomaly_threshold=3.0)
    # Empty state before any events / alerts.
    assert p.stats()["top_anomalous"] == {"nodes": [], "edges": []}

    # Tick 1 baseline events never alert.
    p.process({"src": "warm", "dst": "srv", "timestamp": base})
    assert p.stats()["top_anomalous"] == {"nodes": [], "edges": []}

    # From tick 4 onward (ts = base + 30), unseen edges have score = 3.0 >= 3.0.
    # Send 3 alerts from s1->d1, 2 from s2->d2, and 1 each from s3..s7.
    events = [
        ("s1", "d1", base + 30), ("s1", "d1", base + 30), ("s1", "d1", base + 30),
        ("s2", "d2", base + 30), ("s2", "d2", base + 30),
        ("s3", "d3", base + 30), ("s4", "d4", base + 30), ("s5", "d5", base + 30),
        ("s6", "d6", base + 30), ("s7", "d7", base + 30),
    ]
    for s, d, ts in events:
        p.process({"src": s, "dst": d, "timestamp": ts})

    top = p.stats()["top_anomalous"]
    assert len(top["nodes"]) == 5 and len(top["edges"]) == 5
    assert top["nodes"][0]["node"] == "s1" and top["nodes"][0]["alert_count"] == 3
    assert top["nodes"][1]["node"] == "s2" and top["nodes"][1]["alert_count"] == 2
    assert top["nodes"][0]["max_score"] >= top["nodes"][0]["avg_score"] >= 3.0
    assert (top["edges"][0]["src"], top["edges"][0]["dst"]) == ("s1", "d1")
    assert top["edges"][0]["alert_count"] == 3

    # Ground-truth labels must never change top_anomalous rankings.
    p_pos = EventProcessor(tick_length_seconds=10, anomaly_threshold=3.0)
    p_neg = EventProcessor(tick_length_seconds=10, anomaly_threshold=3.0)
    for s, d, ts in [("warm", "srv", base), *events]:
        p_pos.process({"src": s, "dst": d, "timestamp": ts, "label": 1})
        p_neg.process({"src": s, "dst": d, "timestamp": ts, "label": 0})
    assert p_pos.stats()["top_anomalous"] == p_neg.stats()["top_anomalous"]
    assert p_pos.stats()["top_anomalous"] == top

    # Bounded memory: cap summary store at 3 entries while sending 10 distinct alerting edges.
    bounded = EventProcessor(tick_length_seconds=10, anomaly_threshold=3.0, max_summary_entries=3)
    bounded.process({"src": "warm", "dst": "srv", "timestamp": base})
    for idx in range(10):
        bounded.process({"src": f"src_{idx}", "dst": f"dst_{idx}", "timestamp": base + 30})
    assert len(bounded._alert_nodes) <= 3
    assert len(bounded._alert_edges) <= 3
    assert len(bounded.stats()["top_anomalous"]["nodes"]) <= 3


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn(); print("PASS", name)
