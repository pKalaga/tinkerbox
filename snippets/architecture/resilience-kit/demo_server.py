#!/usr/bin/env python3
"""Optional live HTTP server that wires `demo.html` to the real Python `resilience.py`.

You do NOT need to run this server just to explore `demo.html` — opening
`demo.html` directly in any browser works in Standalone Browser Mode.

When you DO run `python3 demo_server.py` and open http://127.0.0.1:8765,
`demo.html` automatically detects this server and executes every click against
the REAL multi-threaded Python `CircuitBreaker`, `Bulkhead`, `IdempotencyStore`,
and `ResiliencePipeline` classes from `resilience.py`!
"""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading
import time
from typing import Any

from resilience import (
    Bulkhead,
    CircuitBreaker,
    IdempotencyStore,
    ResilienceError,
    ResiliencePipeline,
)

HERE = Path(__file__).resolve().parent
DEMO_HTML_PATH = HERE / "demo.html"

# One shared pipeline instance across all concurrent HTTP worker threads so
# firing a 5-request burst from the browser genuinely exercises thread safety!
PIPELINE = ResiliencePipeline(
    circuit_breaker=CircuitBreaker(
        failure_threshold=3,
        recovery_timeout=6.0,
        half_open_max_calls=1,
    ),
    bulkhead=Bulkhead(max_concurrent=2, acquire_timeout=0.0),
    idempotency_store=IdempotencyStore(ttl_seconds=30.0),
)

# Simple thread-safe counter so each fresh downstream call gets a unique receipt ID.
_TX_LOCK = threading.Lock()
_TX_SEQ = 0


def _next_tx_id() -> str:
    global _TX_SEQ
    with _TX_LOCK:
        _TX_SEQ += 1
        return f"TX-{_TX_SEQ:04d}"


def _simulate_downstream(mode: str, amount: int) -> dict[str, Any]:
    """Fake downstream payment gateway controlled by the UI's health selector."""
    if mode == "slow":
        # Hold the Bulkhead slot long enough for a 5-request burst to saturate it.
        time.sleep(1.2)
        return {"tx": _next_tx_id(), "charged": amount, "mode": "slow"}

    if mode == "failing":
        time.sleep(0.08)
        raise RuntimeError("HTTP 503: Upstream payment gateway unavailable")

    # Healthy default
    time.sleep(0.12)
    return {"tx": _next_tx_id(), "charged": amount, "mode": "healthy"}


class ResilienceDemoHandler(BaseHTTPRequestHandler):
    """Handles serving `demo.html` plus three tiny JSON endpoints."""

    # Silence default per-request stderr spam to keep terminal output readable.
    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def _send_json(self, payload: dict[str, Any], status: int = HTTPStatus.OK) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        if self.path in ("/", "/demo.html"):
            html = DEMO_HTML_PATH.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return

        if self.path == "/api/state":
            self._send_json({"engine": "python", **PIPELINE.snapshot()})
            return

        self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            self._send_json({"error": "Invalid JSON body"}, status=HTTPStatus.BAD_REQUEST)
            return

        if self.path == "/api/reset":
            PIPELINE.reset()
            self._send_json({"engine": "python", **PIPELINE.snapshot()})
            return

        if self.path == "/api/call":
            key = str(body.get("key") or "").strip() or None
            mode = str(body.get("mode") or "healthy")
            amount = int(body.get("amount", 50))

            try:
                value = PIPELINE.execute(
                    lambda: _simulate_downstream(mode, amount),
                    idempotency_key=key,
                    payload={"amount": amount},
                )
                snap = PIPELINE.snapshot()
                latest = snap["history"][0] if snap["history"] else {}
                self._send_json(
                    {
                        "engine": "python",
                        "ok": True,
                        "value": value,
                        "replayed": bool(latest.get("replayed", False)),
                        "stopped_at": latest.get("stopped_at", "downstream"),
                        "duration_ms": latest.get("duration_ms", 0),
                        "state": snap,
                    }
                )
            except Exception as exc:
                snap = PIPELINE.snapshot()
                latest = snap["history"][0] if snap["history"] else {}
                self._send_json(
                    {
                        "engine": "python",
                        "ok": False,
                        "error_type": type(exc).__name__,
                        "error_message": str(exc),
                        "is_resilience_error": isinstance(exc, ResilienceError),
                        "stopped_at": latest.get("stopped_at", "downstream"),
                        "duration_ms": latest.get("duration_ms", 0),
                        "state": snap,
                    }
                )
            return

        self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)


def main(host: str = "127.0.0.1", port: int = 8765) -> None:
    server = ThreadingHTTPServer((host, port), ResilienceDemoHandler)
    print(f"Resilience Kit live demo running at http://{host}:{port}")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down demo server.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
