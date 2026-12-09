"""
StreamGuard - Phase 2 consumer.

Kafka/Redpanda -> MIDAS scoring -> PostgreSQL -> WebSocket -> dashboard.

Kafka access uses MANUAL partition assignment with group_id=None (no consumer
group, no coordinator, no committed offsets). This is deliberate: consumer-group
polling raised `ValueError: Invalid file descriptor: -1` on Windows with
kafka-python. Manual assignment needs no group rebalancing, and this consumer
is a single reader whose scoring state lives in memory anyway, so committed
offsets would not be meaningful. All partitions of the topic are assigned
(not just partition 0), and the topic is created if it does not exist.

Usage:
    python consumer_v2.py                  # read only NEW events (default)
    python consumer_v2.py --from-beginning # re-read everything already in the topic
    python consumer_v2.py --no-db          # score + dashboard only, skip PostgreSQL

Restart this process between replays: the cumulative sketch and the tick
counter live in memory and are intentionally not persisted.
"""
import argparse
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import config  # noqa: E402
import websocket_server  # noqa: E402
from event_processor import EventProcessor  # noqa: E402

READY_FILE = ROOT.parent / "logs" / "consumer.ready"   # launcher waits for this file

STATS_INTERVAL = 0.5    # seconds between stats broadcasts
EVENT_INTERVAL = 0.2    # seconds between sampled "latest event" broadcasts
MAX_DB_ERRORS = 50


def connect_kafka(from_beginning):
    from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
    from kafka.admin import NewTopic
    from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError

    servers = config.KAFKA_BOOTSTRAP_SERVERS
    topic = config.KAFKA_TOPIC
    for attempt in range(1, 31):
        try:
            admin = KafkaAdminClient(bootstrap_servers=servers, request_timeout_ms=5000)
            break
        except NoBrokersAvailable:
            print(f"[consumer] broker {servers} not reachable yet (attempt {attempt}/30)...")
            time.sleep(2)
    else:
        raise SystemExit(f"Cannot reach Kafka/Redpanda at {servers}. Is Docker running? (docker compose ps)")
    try:
        if topic not in admin.list_topics():
            try:
                admin.create_topics([NewTopic(name=topic, num_partitions=1, replication_factor=1)])
                print(f"[consumer] created topic '{topic}'")
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()

    consumer = KafkaConsumer(
        bootstrap_servers=servers,
        group_id=None,                 # no consumer group -> no coordinator / rebalance
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    partitions = None
    for _ in range(15):
        partitions = consumer.partitions_for_topic(topic)
        if partitions:
            break
        time.sleep(1)
    if not partitions:
        raise SystemExit(f"Topic '{topic}' has no partitions visible yet.")
    tps = [TopicPartition(topic, p) for p in sorted(partitions)]
    consumer.assign(tps)
    if from_beginning:
        consumer.seek_to_beginning(*tps)
    else:
        consumer.seek_to_end(*tps)
    positions = {tp.partition: consumer.position(tp) for tp in tps}  # forces offset resolution now
    print(f"[consumer] assigned partitions {sorted(partitions)}; start offsets {positions} "
          f"({'beginning' if from_beginning else 'end - new events only'})")
    return consumer


def main():
    parser = argparse.ArgumentParser(description="StreamGuard MIDAS consumer")
    parser.add_argument("--from-beginning", action="store_true")
    parser.add_argument("--no-db", action="store_true", help="skip PostgreSQL writes")
    args = parser.parse_args()

    READY_FILE.parent.mkdir(parents=True, exist_ok=True)
    READY_FILE.unlink(missing_ok=True)

    # 1. WebSocket first, so a duplicate consumer fails immediately and clearly.
    try:
        websocket_server.start_in_background()
    except websocket_server.WebSocketStartError as exc:
        raise SystemExit(f"[consumer] ERROR: {exc}")

    db_writer = None
    if not args.no_db:
        import db_writer as dbw
        try:
            dbw.get_connection()
        except Exception as exc:
            raise SystemExit(f"[consumer] ERROR: cannot connect to PostgreSQL at "
                             f"{config.POSTGRES_HOST}:{config.POSTGRES_PORT}: {exc}\n"
                             f"Run 'docker compose up -d' in Backend-N and wait until it is healthy.")
        db_writer = dbw

    processor = EventProcessor(
        tick_length_seconds=config.TICK_LENGTH_SECONDS,
        anomaly_threshold=config.ANOMALY_THRESHOLD,
        width=config.CMS_WIDTH,
        depth=config.CMS_DEPTH,
    )
    websocket_server.set_hello({
        "threshold": processor.threshold,
        "tick_length_seconds": processor.tick_length_seconds,
        "cms_width": config.CMS_WIDTH,
        "cms_depth": config.CMS_DEPTH,
        "topic": config.KAFKA_TOPIC,
        "database": not args.no_db,
    })

    consumer = connect_kafka(args.from_beginning)
    print(f"[consumer] READY - scoring '{config.KAFKA_TOPIC}' with MIDAS "
          f"(tick={config.TICK_LENGTH_SECONDS}s, threshold={config.ANOMALY_THRESHOLD})\n")

    READY_FILE.write_text("ready")
    last_stats = last_event = 0.0
    db_errors = 0
    try:
        while True:
            batches = consumer.poll(timeout_ms=300, max_records=500)
            for records in batches.values():
                for message in records:
                    raw = message.value
                    try:
                        scored = processor.process(raw)
                    except (KeyError, ValueError, TypeError) as exc:
                        print(f"[consumer] skipping malformed event {raw!r}: {exc}")
                        continue

                    if db_writer:
                        try:
                            db_writer.write_score(scored)
                            alert = db_writer.write_alert(scored) if scored["is_alert"] else None
                            db_errors = 0
                        except Exception as exc:
                            db_errors += 1
                            alert = None
                            print(f"[consumer] DB error ({db_errors}/{MAX_DB_ERRORS}): {exc}")
                            if db_errors >= MAX_DB_ERRORS:
                                raise SystemExit("Too many consecutive database errors; stopping.")
                    else:
                        alert = None

                    if scored["is_alert"]:
                        if alert is None:  # --no-db or DB error: build payload without alert_id
                            alert = {**{k: scored[k] for k in ("src", "dst", "timestamp")},
                                     "score": scored["anomaly_score"], "subgraph_nodes": [scored["src"], scored["dst"]]}
                            alert.update({k: scored.get(k) for k in (
                                "tick", "current_count", "historical_count", "expected_count",
                                "threshold", "explanation", "decision")})
                        else:
                            alert["decision"] = scored.get("decision")
                        websocket_server.broadcast(alert)

                    now = time.time()
                    if now - last_event >= EVENT_INTERVAL:
                        websocket_server.broadcast_event(scored)
                        last_event = now

                    if processor.events % 1000 == 0:
                        s = processor.stats()
                        print(f"[consumer] {s['events_processed']} events | {s['alerts']} alerts | "
                              f"tick {s['tick']} | {s['throughput_eps']} events/sec")

            now = time.time()
            if now - last_stats >= STATS_INTERVAL and processor.events:
                websocket_server.broadcast_stats(processor.stats())
                last_stats = now
    except KeyboardInterrupt:
        s = processor.stats()
        print(f"\n[consumer] stopped: {s['events_processed']} events, {s['alerts']} alerts, "
              f"avg {s['throughput_eps']} events/sec")
        if s["evaluation"]:
            print(f"[consumer] labelled evaluation: {s['evaluation']}")
    finally:
        READY_FILE.unlink(missing_ok=True)
        consumer.close()


if __name__ == "__main__":
    main()
