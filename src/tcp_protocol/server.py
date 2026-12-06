"""Async TCP server supporting named clients, auth tokens, broadcasts, and RPC."""

from __future__ import annotations

import asyncio
import logging
import secrets
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from tcp_protocol.config import load_env_connection

from tcp_protocol.exceptions import (
    ClientNotFoundError,
    ConnectionClosedError,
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

ConnectHandler = Callable[[str], Awaitable[None]]
DisconnectHandler = Callable[[str, str | None], Awaitable[None]]
MessageHandler = Callable[[str, Frame], Awaitable[None]]


@dataclass
class _ClientConnection:
    name: str
    writer: asyncio.StreamWriter
    write_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class TcpServer:
    """Asyncio length-prefixed JSON TCP server with named client sessions."""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 8888,
        *,
        auth_token: str | None = None,
        max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
        handshake_timeout: float = 10.0,
        replace_existing: bool = True,
        on_connect: ConnectHandler | None = None,
        on_disconnect: DisconnectHandler | None = None,
        on_message: MessageHandler | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.auth_token = auth_token
        self.max_frame_size = max_frame_size
        self.handshake_timeout = handshake_timeout
        self.replace_existing = replace_existing

        self._on_connect = on_connect
        self._on_disconnect = on_disconnect
        self._on_message = on_message

        self._clients: dict[str, _ClientConnection] = {}
        self._pending_requests: dict[str, tuple[str, asyncio.Future[Frame]]] = {}
        self._server: asyncio.AbstractServer | None = None
        self._client_tasks: set[asyncio.Task[None]] = set()

    @classmethod
    def from_env(
        cls,
        *,
        prefix: str = "TCP_PROTOCOL_",
        environ: Mapping[str, str] | None = None,
        env_file: str | Path | None = None,
        host: str | None = None,
        port: int | None = None,
        auth_token: str | None = None,
        **kwargs: Any,
    ) -> TcpServer:
        """Create a TcpServer configured from {prefix}HOST, {prefix}PORT, {prefix}AUTH_TOKEN."""
        resolved_host, resolved_port, resolved_token = load_env_connection(
            prefix=prefix,
            default_host="0.0.0.0",
            default_port=8888,
            environ=environ,
            env_file=env_file,
            host=host,
            port=port,
            auth_token=auth_token,
        )
        return cls(
            host=resolved_host,
            port=resolved_port,
            auth_token=resolved_token,
            **kwargs,
        )

    def on_connect(self, func: ConnectHandler) -> ConnectHandler:
        """Decorator to register an async client-connected callback."""
        self._on_connect = func
        return func

    def on_disconnect(self, func: DisconnectHandler) -> DisconnectHandler:
        """Decorator to register an async client-disconnected callback."""
        self._on_disconnect = func
        return func

    def on_message(self, func: MessageHandler) -> MessageHandler:
        """Decorator to register an async incoming-message callback."""
        self._on_message = func
        return func

    @property
    def is_running(self) -> bool:
        """Whether the TCP server socket is actively serving."""
        return self._server is not None and self._server.is_serving()

    @property
    def bound_port(self) -> int | None:
        """Return the bound port (useful when initialized with port=0)."""
        if self._server is None or not self._server.sockets:
            return None
        return int(self._server.sockets[0].getsockname()[1])

    async def start(self) -> None:
        """Start listening for incoming TCP client connections (idempotent)."""
        if self._server is not None:
            return
        self._server = await asyncio.start_server(
            self._accept_client,
            self.host,
            self.port,
        )
        logger.info("TcpServer listening on %s:%s", self.host, self.bound_port or self.port)

    async def stop(self) -> None:
        """Close the server socket and all connected clients."""
        for req_id, (_, fut) in list(self._pending_requests.items()):
            self._pending_requests.pop(req_id, None)
            if not fut.done():
                fut.set_exception(ConnectionClosedError("Server stopped."))

        conns = list(self._clients.values())
        self._clients.clear()
        for conn in conns:
            conn.writer.close()
            try:
                await conn.writer.wait_closed()
            except Exception:
                pass

        for task in list(self._client_tasks):
            task.cancel()
        if self._client_tasks:
            await asyncio.gather(*self._client_tasks, return_exceptions=True)
            self._client_tasks.clear()

        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
            logger.info("TcpServer stopped.")

    async def __aenter__(self) -> TcpServer:
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.stop()

    def connected_clients(self) -> list[str]:
        """Return sorted names of currently connected clients."""
        return sorted(self._clients.keys())

    async def send(
        self,
        client_name: str,
        payload: Any,
        *,
        meta: dict[str, Any] | None = None,
        frame_type: FrameType = FrameType.MESSAGE,
        reply_to: str | None = None,
    ) -> None:
        """Send a frame to a specific connected client."""
        conn = self._clients.get(client_name)
        if conn is None:
            raise ClientNotFoundError(f"Client '{client_name}' is not connected.")

        frame = Frame(
            type=frame_type,
            payload=payload,
            sender="server",
            target=client_name,
            id=reply_to,
            meta=dict(meta) if meta else {},
        )
        await self._write_conn(conn, frame)

    async def broadcast(
        self,
        payload: Any,
        *,
        meta: dict[str, Any] | None = None,
        exclude: set[str] | None = None,
    ) -> list[str]:
        """Send a MESSAGE frame to all connected clients except excluded names."""
        excluded = exclude or set()
        sent: list[str] = []
        for name in list(self._clients.keys()):
            if name in excluded:
                continue
            try:
                await self.send(name, payload, meta=meta)
                sent.append(name)
            except (ClientNotFoundError, ConnectionClosedError):
                pass
        return sent

    async def request(
        self,
        client_name: str,
        payload: Any,
        *,
        timeout: float = 15.0,
        meta: dict[str, Any] | None = None,
    ) -> Frame:
        """Send a request frame to a client and await a reply frame with matching id."""
        conn = self._clients.get(client_name)
        if conn is None:
            raise ClientNotFoundError(f"Client '{client_name}' is not connected.")

        req_id = uuid.uuid4().hex
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Frame] = loop.create_future()
        self._pending_requests[req_id] = (client_name, fut)

        frame = Frame(
            type=FrameType.MESSAGE,
            payload=payload,
            sender="server",
            target=client_name,
            id=req_id,
            meta=dict(meta) if meta else {},
        )
        try:
            await self._write_conn(conn, frame)
            return await asyncio.wait_for(fut, timeout=timeout)
        except TimeoutError as exc:
            raise RequestTimeoutError(
                f"Request {req_id} to client '{client_name}' timed out after {timeout}s."
            ) from exc
        finally:
            self._pending_requests.pop(req_id, None)

    async def _write_conn(self, conn: _ClientConnection, frame: Frame) -> None:
        async with conn.write_lock:
            await write_frame(conn.writer, frame, max_frame_size=self.max_frame_size)

    def _accept_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        task = asyncio.create_task(self._handle_client(reader, writer))
        self._client_tasks.add(task)
        task.add_done_callback(self._client_tasks.discard)

    async def _handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        name: str | None = None
        disconnect_reason: str | None = None
        conn: _ClientConnection | None = None

        try:
            try:
                hello = await read_frame(
                    reader,
                    max_frame_size=self.max_frame_size,
                    timeout=self.handshake_timeout,
                )
            except TimeoutError:
                await self._send_error_and_close(writer, "Handshake timeout.", code="timeout")
                return

            if hello.type != FrameType.HELLO:
                await self._send_error_and_close(
                    writer,
                    f"Expected HELLO frame, got {hello.type.value}.",
                    code="handshake",
                )
                return

            if self.auth_token is not None:
                provided = hello.meta.get("token")
                if provided is None and isinstance(hello.payload, dict):
                    provided = hello.payload.get("token")
                if not isinstance(provided, str) or not secrets.compare_digest(
                    provided, self.auth_token
                ):
                    await self._send_error_and_close(
                        writer,
                        "Invalid authentication token.",
                        code="auth_failed",
                    )
                    return

            raw_name = hello.sender
            if raw_name is None and isinstance(hello.payload, dict):
                raw_name = hello.payload.get("name")
            if not isinstance(raw_name, str) or not raw_name.strip():
                await self._send_error_and_close(
                    writer,
                    "Client name must be a non-empty string.",
                    code="invalid_name",
                )
                return
            name = raw_name.strip()

            existing = self._clients.get(name)
            if existing is not None:
                if self.replace_existing:
                    self._clients.pop(name, None)
                    existing.writer.close()
                else:
                    name = None
                    await self._send_error_and_close(
                        writer,
                        "Client name is already connected.",
                        code="duplicate_name",
                    )
                    return

            conn = _ClientConnection(name=name, writer=writer)
            self._clients[name] = conn

            await self._write_conn(
                conn,
                Frame(
                    type=FrameType.HELLO_OK,
                    payload={"name": name, "version": PROTOCOL_VERSION},
                    sender="server",
                    target=name,
                ),
            )
            await self._emit_connect(name)

            while True:
                frame = await read_frame(reader, max_frame_size=self.max_frame_size)
                if frame.type == FrameType.PING:
                    await self._write_conn(
                        conn,
                        Frame(
                            type=FrameType.PONG,
                            payload=frame.payload,
                            sender="server",
                            target=name,
                            id=frame.id,
                        ),
                    )
                    continue

                if frame.id and frame.id in self._pending_requests:
                    owner, fut = self._pending_requests[frame.id]
                    if owner == name and not fut.done():
                        fut.set_result(frame)
                        continue

                if frame.type in (FrameType.MESSAGE, FrameType.EVENT, FrameType.ERROR):
                    await self._emit_message(name, frame)
        except asyncio.CancelledError:
            disconnect_reason = "server shutdown"
            raise
        except ConnectionClosedError:
            disconnect_reason = "closed"
        except ProtocolError as exc:
            disconnect_reason = str(exc)
            logger.warning("Protocol error for client %s: %s", name or "<unknown>", exc)
            try:
                await write_frame(
                    writer,
                    Frame(
                        type=FrameType.ERROR,
                        payload=str(exc),
                        sender="server",
                        meta={"code": "protocol_error"},
                    ),
                    max_frame_size=self.max_frame_size,
                )
            except Exception:
                pass
        except Exception as exc:
            disconnect_reason = str(exc)
            logger.exception("Unexpected error handling client %s", name or "<unknown>")
        finally:
            if name is not None and conn is not None and self._clients.get(name) is conn:
                del self._clients[name]
                for req_id, (owner, fut) in list(self._pending_requests.items()):
                    if owner == name:
                        self._pending_requests.pop(req_id, None)
                        if not fut.done():
                            fut.set_exception(
                                ConnectionClosedError(f"Client '{name}' disconnected.")
                            )
                await self._emit_disconnect(name, disconnect_reason)

            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _send_error_and_close(
        self,
        writer: asyncio.StreamWriter,
        message: str,
        *,
        code: str,
    ) -> None:
        try:
            await write_frame(
                writer,
                Frame(
                    type=FrameType.ERROR,
                    payload=message,
                    sender="server",
                    meta={"code": code},
                ),
                max_frame_size=self.max_frame_size,
            )
        except Exception:
            pass

    async def _emit_connect(self, name: str) -> None:
        if self._on_connect is None:
            return
        try:
            await self._on_connect(name)
        except Exception:
            logger.exception("Error in on_connect callback for %s", name)

    async def _emit_disconnect(self, name: str, reason: str | None) -> None:
        if self._on_disconnect is None:
            return
        try:
            await self._on_disconnect(name, reason)
        except Exception:
            logger.exception("Error in on_disconnect callback for %s", name)

    async def _emit_message(self, name: str, frame: Frame) -> None:
        if self._on_message is None:
            return
        try:
            await self._on_message(name, frame)
        except Exception:
            logger.exception("Error in on_message callback for %s", name)
