"""A loopback-only HTTP service with its own acceptance and completion ledger."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Lock, Thread

from httpx2 import AsyncClient


@contextmanager
def serve_mock_effect():
    gate = Event()
    lock = Lock()
    ledger: list[dict[str, str]] = []
    allow_completion = False

    def record(kind: str) -> None:
        ledger.append({"kind": kind, "observed_at": datetime.now(UTC).isoformat()})

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: object) -> None:
            pass

        def reply(self, status: int, payload: object) -> None:
            data = json.dumps(payload).encode()
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except (BrokenPipeError, ConnectionResetError):
                # The client may have stopped waiting after the service accepted the job.
                pass

        def do_GET(self) -> None:
            if self.path != "/ledger":
                self.reply(404, {})
                return
            with lock:
                snapshot = list(ledger)
            self.reply(200, snapshot)

        def do_POST(self) -> None:
            nonlocal allow_completion
            if self.path == "/effect":
                with lock:
                    duplicate = bool(ledger)
                    if not duplicate:
                        record("accepted")
                if duplicate:
                    self.reply(409, {})
                    return
                gate.wait()
                with lock:
                    terminal = "completed" if allow_completion else "cancelled"
                    record(terminal)
                self.reply(200, {"status": terminal})
            elif self.path in {"/release", "/cancel"}:
                with lock:
                    accepted = [entry["kind"] for entry in ledger] == ["accepted"]
                    if accepted:
                        allow_completion = self.path == "/release"
                        record("released" if allow_completion else "cancel_received")
                        gate.set()
                self.reply(200 if accepted else 409, {})
            else:
                self.reply(404, {})

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            gate.set()
            server.shutdown()
            thread.join()


async def wait_for_http_event(client: AsyncClient, *kinds: str) -> list[dict[str, str]]:
    while True:
        ledger = (await client.get("/ledger")).raise_for_status().json()
        if any(entry["kind"] in kinds for entry in ledger):
            return ledger
        await asyncio.sleep(0.02)


@asynccontextmanager
async def mock_http_client(enabled: bool, timeout: float):
    if not enabled:
        yield None
        return
    with serve_mock_effect() as address:
        async with AsyncClient(base_url=address, timeout=timeout, trust_env=False) as client:
            yield client
