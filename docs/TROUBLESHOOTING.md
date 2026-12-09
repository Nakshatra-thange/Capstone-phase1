# Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ValueError: Invalid file descriptor: -1` in the consumer | Kafka consumer-**group** polling failing on Windows (kafka-python selector) | Already avoided: `consumer_v2.py` uses `group_id=None` + manual partition assignment. Do not re-enable `subscribe()`/group ids. If it still appears, you are running an old copy of `consumer_v2.py`. |
| `OSError: [WinError 10048] only one usage of each socket address` / consumer exits with "Port 8080 is already in use" | An old consumer (or other program) holds port 8080 | Run `STOP_STREAMGUARD.bat` (stops StreamGuard processes only; it reports any foreign program instead of killing it). Or set `WEBSOCKET_PORT=8090` for the consumer **and** `VITE_WS_URL=ws://127.0.0.1:8090` in `frontend/.env`. Find the owner: `netstat -ano \| findstr :8080`. |
| Dashboard shows OFFLINE and a red banner | Consumer not running, wrong port, or it exited at startup | Look at the consumer window for the first error line; restart with `START_STREAMGUARD.bat`. The dashboard retries every 3 s. |
| Dashboard CONNECTED - IDLE, no events | Replay not started, or it started before the consumer attached (the consumer reads only **new** events) | Start the replayer after the consumer prints `READY`, or start the consumer with `--from-beginning`. |
| Alerts/tick numbers look wrong after a second replay | The consumer's sketches and tick counter persist for the process lifetime | Restart the consumer before each replay (STOP then START). |
| `Cannot reach Kafka/Redpanda at localhost:9092` | Docker not running / container unhealthy | Start Docker Desktop; `docker compose -f Backend-N/docker-compose.yml ps`; `docker compose logs redpanda`. |
| `cannot connect to PostgreSQL ... 5439` | Container still starting, or another service on 5439 | Wait for `docker compose ps` to show *healthy*; change the host port in `docker-compose.yml` and `POSTGRES_PORT`. Use `--no-db` to run without PostgreSQL. |
| `column "label" of relation "scores" does not exist` | Database volume created by an older schema | Either `ALTER TABLE scores ADD COLUMN label SMALLINT;` or recreate: `docker compose down -v` (**deletes stored data**) then up. |
| `ModuleNotFoundError: kafka` / `six.moves` errors on Python 3.12+ | Wrong Kafka package | Use the pinned `kafka-python-ng` from `requirements.txt` (not `kafka-python`). |
| `START_STREAMGUARD.bat`: "packages missing" | Setup not run | Run `SETUP_STREAMGUARD.bat` once. |
| Vite: port 5173 in use | Old dashboard | The launcher reuses it; otherwise run STOP, or `npm run dev -- --port 5174` and open that URL. |
| All first-tick events show score 0 | Expected | MIDAS has no baseline in tick 1; see `docs/EVALUATION.md`. |
