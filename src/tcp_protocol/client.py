"""Async TCP client with handshake, heartbeat, RPC request/reply, and reconnect."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any

from tcp_protocol.config import load_env_connection

from tcp_protocol.exceptions import (
    AuthenticationError,
    ConnectionClosedError,
    HandshakeError,
    ProtocolError,
    RequestTimeoutError,
)
from tcp_protocol.protocol import (
    DEFAULT_MAX_FRAME_SIZE,
    PROTOCOL_VERSION,
    Frame,
    FrameType,
    read_frame,
    write_frame,
)

logger = logging.getLogger(__name__)

ClientConnectHandler = Callable[[], Awaitable[None]]
ClientDisconnectHandler = Callable[[str | None], Awaitable[None]]
ClientMessageHandler = Callable[[Frame], Awaitable[None]]

_CLOSED_SENTINEL = object()


class TcpClient:
    """Asyncio length-prefixed JSON TCP client."""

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
        reconnect_delay: float = 2.0,
        max_reconnect_delay: float = 30.0,
        on_connect: ClientConnectHandler | None = None,
        on_disconnect: ClientDisconnectHandler | None = None,
        on_message: ClientMessageHandler | None = None,
    ) -> None:
        if not name or not name.strip():
            raise ValueError("Client name must be a non-empty string.")
        self.host = host
        self.port = port
        self.name = name.strip()
        self.auth_token = auth_token
        self.max_frame_size = max_frame_size
        self.handshake_timeout = handshake_timeout
        self.heartbeat_interval = heartbeat_interval
        self.auto_reconnect = auto_reconnect
        self.reconnect_delay = reconnect_delay
        self.max_reconnect_delay = max_reconnect_delay

        self._on_connect = on_connect
        self._on_disconnect = on_disconnect
        self._on_message = on_message

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._write_lock = asyncio.Lock()
        self._pending_requests: dict[str, asyncio.Future[Frame]] = {}
        self._inbox: asyncio.Queue[Frame | object] = asyncio.Queue()
        self._reader_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._closing = False
        self._connected = False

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
    ) -> TcpClient:
        """Create a TcpClient configured from {prefix}HOST, {prefix}PORT, {prefix}AUTH_TOKEN."""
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

    def on_connect(self, func: ClientConnectHandler) -> ClientConnectHandler:
        self._on_connect = func
        return func

    def on_disconnect(self, func: ClientDisconnectHandler) -> ClientDisconnectHandler:
        self._on_disconnect = func
        return func

    def on_message(self, func: ClientMessageHandler) -> ClientMessageHandler:
        self._on_message = func
        return func

    @property
    def is_connected(self) -> bool:
        """Whether the client currently has an active authenticated session."""
        return self._connected and self._writer is not None and not self._writer.is_closing()

    async def connect(self) -> None:
        """Open the TCP connection, complete HELLO handshake, and start background loops."""
        if self.is_connected:
            return
        self._closing = False
        await self._connect_once()
        self._reader_task = asyncio.create_task(self._reader_loop())
        if self.heartbeat_interval is not None and self.heartbeat_interval > 0:
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def close(self) -> None:
        """Close the client connection and stop background tasks."""
        self._closing = True
        self._connected = False

        for task in (self._heartbeat_task, self._reader_task):
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._heartbeat_task = None
        self._reader_task = None

        await self._close_transport()
        self._fail_pending("Client closed.")
        await self._inbox.put(_CLOSED_SENTINEL)

    async def __aenter__(self) -> TcpClient:
        await self.connect()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def send(
        self,
        payload: Any,
        *,
        meta: dict[str, Any] | None = None,
        reply_to: str | None = None,
        frame_type: FrameType = FrameType.MESSAGE,
    ) -> None:
        """Send a frame to the server."""
        frame = Frame(
            type=frame_type,
            payload=payload,
            sender=self.name,
            target="server",
            id=reply_to,
            meta=dict(meta) if meta else {},
        )
        await self._write_connected_frame(frame)

    async def request(
        self,
        payload: Any,
        *,
        timeout: float = 15.0,
        meta: dict[str, Any] | None = None,
    ) -> Frame:
        """Send a MESSAGE frame and wait for a reply frame with matching id."""
        if not self.is_connected:
            raise ConnectionClosedError("Client is not connected.")

        req_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Frame] = loop.create_future()
        self._pending_requests[req_id] = fut

        frame = Frame(
            type=FrameType.MESSAGE,
            payload=payload,
            sender=self.name,
            target="server",
            id=req_id,
            meta=dict(meta) if meta else {},
        )
        try:
            await self._write_connected_frame(frame)
            return await asyncio.wait_for(fut, timeout=timeout)
        except TimeoutError as exc:
            raise RequestTimeoutError(
                f"Request {req_id} timed out after {timeout}s."
            ) from exc
        finally:
            self._pending_requests.pop(req_id, None)

    async def ping(self, *, timeout: float = 5.0) -> float:
        """Send a PING frame and return round-trip latency in seconds."""
        if not self.is_connected:
            raise ConnectionClosedError("Client is not connected.")

        req_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Frame] = loop.create_future()
        self._pending_requests[req_id] = fut

        started = time.monotonic()
        try:
            await self._write_connected_frame(
                Frame(type=FrameType.PING, sender=self.name, target="server", id=req_id)
            )
            await asyncio.wait_for(fut, timeout=timeout)
            return time.monotonic() - started
        except TimeoutError as exc:
            raise RequestTimeoutError(f"Ping timed out after {timeout}s.") from exc
        finally:
            self._pending_requests.pop(req_id, None)

    async def receive(self, *, timeout: float | None = None) -> Frame:
        """Wait for and return the next incoming non-control Frame."""
        coro = self._inbox.get()
        item = await (asyncio.wait_for(coro, timeout=timeout) if timeout is not None else coro)
        if item is _CLOSED_SENTINEL:
            raise ConnectionClosedError("Client connection closed.")
        assert isinstance(item, Frame)
        return item

    def __aiter__(self) -> AsyncIterator[Frame]:
        return self._frame_iterator()

    async def _frame_iterator(self) -> AsyncIterator[Frame]:
        while True:
            try:
                yield await self.receive()
            except ConnectionClosedError:
                return

    async def _connect_once(self) -> None:
        reader, writer = await asyncio.open_connection(self.host, self.port)
        self._reader = reader
        self._writer = writer

        meta: dict[str, Any] = {"version": PROTOCOL_VERSION}
        if self.auth_token is not None:
            meta["token"] = self.auth_token

        try:
            await write_frame(
                writer,
                Frame(
                    type=FrameType.HELLO,
                    payload={"name": self.name, "version": PROTOCOL_VERSION},
                    sender=self.name,
                    target="server",
                    meta=meta,
                ),
                max_frame_size=self.max_frame_size,
            )
            reply = await read_frame(
                reader,
                max_frame_size=self.max_frame_size,
                timeout=self.handshake_timeout,
            )
        except TimeoutError as exc:
            await self._close_transport()
            raise HandshakeError("Server handshake timed out.") from exc
        except Exception:
            await self._close_transport()
            raise

        if reply.type == FrameType.ERROR:
            await self._close_transport()
            code = reply.meta.get("code")
            detail = str(reply.payload or "Handshake rejected.")
            if code == "auth_failed":
                raise AuthenticationError(detail)
            raise HandshakeError(detail)

        if reply.type != FrameType.HELLO_OK:
            await self._close_transport()
            raise HandshakeError(f"Expected HELLO_OK, got {reply.type.value}.")

        self._connected = True
        await self._emit_connect()

    async def _write_connected_frame(self, frame: Frame) -> None:
        async with self._write_lock:
            if not self.is_connected or self._writer is None:
                raise ConnectionClosedError("Client is not connected.")
            await write_frame(self._writer, frame, max_frame_size=self.max_frame_size)

    async def _close_transport(self) -> None:
        writer = self._writer
        self._writer = None
        self._reader = None
        if writer is not None:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    def _fail_pending(self, reason: str) -> None:
        for req_id, fut in list(self._pending_requests.items()):
            self._pending_requests.pop(req_id, None)
            if not fut.done():
                fut.set_exception(ConnectionClosedError(reason))

    async def _reader_loop(self) -> None:
        delay = self.reconnect_delay
        while not self._closing:
            reason: str | None = None
            try:
                assert self._reader is not None
                while not self._closing:
                    frame = await read_frame(self._reader, max_frame_size=self.max_frame_size)
                    if frame.type == FrameType.PING:
                        await self._write_connected_frame(
                            Frame(
                                type=FrameType.PONG,
                                payload=frame.payload,
                                sender=self.name,
                                target="server",
                                id=frame.id,
                            )
                        )
                        continue

                    if frame.id and frame.id in self._pending_requests:
                        fut = self._pending_requests.get(frame.id)
                        if fut is not None and not fut.done():
                            fut.set_result(frame)
                            continue

                    if frame.type == FrameType.PONG:
                        continue

                    await self._inbox.put(frame)
                    await self._emit_message(frame)
            except asyncio.CancelledError:
                raise
            except (ConnectionClosedError, ProtocolError, OSError) as exc:
                reason = str(exc)
            except Exception as exc:
                reason = str(exc)
                logger.exception("Unexpected error in TcpClient reader loop")

            self._connected = False
            await self._close_transport()
            self._fail_pending(reason or "Disconnected.")
            await self._emit_disconnect(reason)

            if self._closing or not self.auto_reconnect:
                if not self._closing:
                    await self._inbox.put(_CLOSED_SENTINEL)
                return

            while not self._closing:
                try:
                    await asyncio.sleep(delay)
                    if self._closing:
                        return
                    await self._connect_once()
                    delay = self.reconnect_delay
                    break
                except asyncio.CancelledError:
                    raise
                except AuthenticationError:
                    logger.error("Auto-reconnect stopped due to authentication failure.")
                    await self._inbox.put(_CLOSED_SENTINEL)
                    return
                except Exception as exc:
                    logger.warning("Reconnect attempt failed (%s); retrying in %.1fs", exc, delay)
                    delay = min(delay * 2, self.max_reconnect_delay)

    async def _heartbeat_loop(self) -> None:
        assert self.heartbeat_interval is not None
        while not self._closing:
            await asyncio.sleep(self.heartbeat_interval)
            if self._closing:
                return
            if self.is_connected:
                try:
                    await self.ping(timeout=min(self.heartbeat_interval, 10.0))
                except Exception as exc:
                    logger.debug("Heartbeat ping failed: %s", exc)

    async def _emit_connect(self) -> None:
        if self._on_connect is None:
            return
        try:
            await self._on_connect()
        except Exception:
            logger.exception("Error in client on_connect callback")

    async def _emit_disconnect(self, reason: str | None) -> None:
        if self._on_disconnect is None:
            return
        try:
            await self._on_disconnect(reason)
        except Exception:
            logger.exception("Error in client on_disconnect callback")

    async def _emit_message(self, frame: Frame) -> None:
        if self._on_message is None:
            return
        try:
            await self._on_message(frame)
        except Exception:
            logger.exception("Error in client on_message callback")
