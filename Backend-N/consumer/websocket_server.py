"""
StreamGuard - WebSocket server (consumer -> dashboard).

Messages are JSON objects {"type": <str>, "data": <object>}:
  hello  - sent once on connect: scorer configuration + latest stats snapshot
  alert  - one per alert (explainability fields included)
  event  - throttled sample of the latest scored event (alert or not)
  stats  - periodic counters (events, alerts, tick, throughput, confusion matrix)

The server runs in its own thread so the Kafka loop is never blocked.
Starting it is all-or-nothing: if the port is taken, start_in_background()
raises WebSocketStartError with an actionable message instead of dying
silently in a background thread (the old WinError 10048 behaviour).
"""
import asyncio
import json
import socket
import threading

import websockets

import config

_connected_clients = set()
_loop = None
_hello_payload = {}
_latest_stats = {}
_state_lock = threading.Lock()


class WebSocketStartError(RuntimeError):
    pass


def port_in_use(host, port):
    """True if something is already listening on host:port."""
    probe_host = "127.0.0.1" if host in ("0.0.0.0", "") else host
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex((probe_host, port)) == 0


def set_hello(payload: dict):
    """Static configuration sent to every newly connected client."""
    global _hello_payload
    with _state_lock:
        _hello_payload = dict(payload)


async def _handler(websocket):
    _connected_clients.add(websocket)
    print(f"[websocket] client connected ({len(_connected_clients)} total)")
    try:
        with _state_lock:
            hello = {**_hello_payload, "stats": dict(_latest_stats)}
        await websocket.send(json.dumps({"type": "hello", "data": hello}))
        async for _ in websocket:
            pass  # the dashboard never sends anything
    except websockets.ConnectionClosed:
        pass
    finally:
        _connected_clients.discard(websocket)
        print(f"[websocket] client disconnected ({len(_connected_clients)} total)")


async def _send(client, payload):
    try:
        await client.send(payload)
    except Exception:
        _connected_clients.discard(client)


async def _broadcast_async(message: dict):
    if _connected_clients:
        payload = json.dumps(message)
        await asyncio.gather(*[_send(c, payload) for c in list(_connected_clients)])


def _broadcast(message_type: str, data: dict):
    global _latest_stats
    if message_type == "stats":
        with _state_lock:
            _latest_stats = dict(data)
    if _loop is not None:
        asyncio.run_coroutine_threadsafe(
            _broadcast_async({"type": message_type, "data": data}), _loop
        )


def broadcast(alert: dict):
    """Alert message (kept for backward compatibility with the Phase-1 API)."""
    _broadcast("alert", alert)


def broadcast_event(event: dict):
    _broadcast("event", event)


def broadcast_stats(stats: dict):
    _broadcast("stats", stats)


def start_in_background(timeout=5.0):
    """Start the server thread and block until it is really listening.

    Raises WebSocketStartError if the port is already in use or the server
    cannot bind, so the caller can stop instead of running without a dashboard feed.
    """
    host, port = config.WEBSOCKET_HOST, config.WEBSOCKET_PORT
    if port_in_use(host, port):
        raise WebSocketStartError(
            f"Port {port} is already in use - another StreamGuard consumer (or another "
            f"program) is listening there. Close the old consumer window or run "
            f"STOP_STREAMGUARD.bat, or set WEBSOCKET_PORT to a free port (and "
            f"VITE_WS_URL for the frontend)."
        )

    ready = threading.Event()
    error = []

    def run():
        global _loop
        _loop = asyncio.new_event_loop()
        asyncio.set_event_loop(_loop)

        async def main():
            async with websockets.serve(_handler, host, port):
                print(f"[websocket] listening on ws://{host}:{port}")
                ready.set()
                await asyncio.Future()

        try:
            _loop.run_until_complete(main())
        except OSError as exc:
            error.append(exc)
            ready.set()

    threading.Thread(target=run, daemon=True, name="streamguard-ws").start()
    if not ready.wait(timeout):
        raise WebSocketStartError("WebSocket server did not start within the timeout.")
    if error:
        raise WebSocketStartError(f"WebSocket server could not bind to {host}:{port}: {error[0]}")
