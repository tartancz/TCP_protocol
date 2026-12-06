"""Thread-backed synchronous wrapper around TcpClient for non-async scripts."""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
from collections.abc import Coroutine, Mapping
from pathlib import Path
from typing import Any, TypeVar

from tcp_protocol.client import TcpClient
from tcp_protocol.config import load_env_connection
from tcp_protocol.protocol import DEFAULT_MAX_FRAME_SIZE, Frame, FrameType

_T = TypeVar("_T")


class SyncTcpClient:
    """Blocking wrapper around TcpClient using a background daemon event loop thread."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        name: str,
        auth_token: str | None = None,
        max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
        handshake_timeout: float = 10.0,
        heartbeat_interval: float | None = 30.0,
        auto_reconnect: bool = False,
    ) -> None:
        self._client = TcpClient(
            host,
            port,
            name=name,
            auth_token=auth_token,
            max_frame_size=max_frame_size,
            handshake_timeout=handshake_timeout,
            heartbeat_interval=heartbeat_interval,
            auto_reconnect=auto_reconnect,
        )
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None

    @classmethod
    def from_env(
        cls,
        name: str,
        *,
        prefix: str = "TCP_PROTOCOL_",
        environ: Mapping[str, str] | None = None,
        env_file: str | Path | None = None,
        host: str | None = None,
        port: int | None = None,
        auth_token: str | None = None,
        **kwargs: Any,
    ) -> SyncTcpClient:
        """Create a SyncTcpClient configured from {prefix}HOST, {prefix}PORT, {prefix}AUTH_TOKEN."""
        resolved_host, resolved_port, resolved_token = load_env_connection(
            prefix=prefix,
            default_host="127.0.0.1",
            default_port=8888,
            environ=environ,
            env_file=env_file,
            host=host,
            port=port,
            auth_token=auth_token,
        )
        return cls(
            resolved_host,
            resolved_port,
            name=name,
            auth_token=resolved_token,
            **kwargs,
        )

    @property
    def is_connected(self) -> bool:
        return self._client.is_connected

    def connect(self) -> None:
        """Start background event loop and connect to the server."""
        if self._thread is not None and self._thread.is_alive():
            if not self._client.is_connected:
                self._run(self._client.connect())
            return

        ready = threading.Event()

        def _worker() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._loop = loop
            ready.set()
            loop.run_forever()
            loop.close()

        self._thread = threading.Thread(target=_worker, name=f"tcp-client-{self._client.name}", daemon=True)
        self._thread.start()
        ready.wait()
        try:
            self._run(self._client.connect())
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        """Close the client and stop the background event loop thread."""
        loop = self._loop
        thread = self._thread
        if loop is not None and loop.is_running():
            try:
                self._run(self._client.close())
            except Exception:
                pass
            loop.call_soon_threadsafe(loop.stop)
        if thread is not None and thread.is_alive():
            thread.join(timeout=3.0)
        self._loop = None
        self._thread = None

    def __enter__(self) -> SyncTcpClient:
        self.connect()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def send(
        self,
        payload: Any,
        *,
        meta: dict[str, Any] | None = None,
        reply_to: str | None = None,
        frame_type: FrameType = FrameType.MESSAGE,
    ) -> None:
        """Send a frame synchronously."""
        self._run(
            self._client.send(
                payload,
                meta=meta,
                reply_to=reply_to,
                frame_type=frame_type,
            )
        )

    def request(
        self,
        payload: Any,
        *,
        timeout: float = 15.0,
        meta: dict[str, Any] | None = None,
    ) -> Frame:
        """Send a request frame and block until a reply arrives or timeout expires."""
        return self._run(self._client.request(payload, timeout=timeout, meta=meta))

    def receive(self, *, timeout: float | None = None) -> Frame:
        """Block until the next incoming frame arrives."""
        return self._run(self._client.receive(timeout=timeout))

    def ping(self, *, timeout: float = 5.0) -> float:
        """Measure round-trip latency to the server in seconds."""
        return self._run(self._client.ping(timeout=timeout))

    def _run(self, coro: Coroutine[Any, Any, _T]) -> _T:
        if self._loop is None or not self._loop.is_running():
            raise RuntimeError("SyncTcpClient is not started; call connect() first.")
        future: concurrent.futures.Future[_T] = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return future.result()
