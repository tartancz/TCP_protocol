"""Length-prefixed JSON wire framing for tcp_protocol."""

from __future__ import annotations

import asyncio
import json
import struct
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from tcp_protocol.exceptions import (
    ConnectionClosedError,
    FrameTooLargeError,
    ProtocolError,
)

PROTOCOL_VERSION = 1
DEFAULT_MAX_FRAME_SIZE = 4 * 1024 * 1024  # 4 MiB
_HEADER_STRUCT = struct.Struct("!I")


class FrameType(str, Enum):
    """Supported frame kinds on the wire."""

    HELLO = "hello"
    HELLO_OK = "hello_ok"
    MESSAGE = "message"
    EVENT = "event"
    PING = "ping"
    PONG = "pong"
    ERROR = "error"


@dataclass(frozen=True)
class Frame:
    """Single protocol frame carried as length-prefixed UTF-8 JSON."""

    type: FrameType
    payload: Any = None
    sender: str | None = None
    target: str | None = None
    id: str | None = None
    meta: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize this frame into a JSON-compatible dictionary."""
        data: dict[str, Any] = {"type": self.type.value}
        if self.payload is not None:
            data["payload"] = self.payload
        if self.sender is not None:
            data["sender"] = self.sender
        if self.target is not None:
            data["target"] = self.target
        if self.id is not None:
            data["id"] = self.id
        if self.meta:
            data["meta"] = self.meta
        return data

    @classmethod
    def from_dict(cls, data: Any) -> Frame:
        """Deserialize and validate a frame dictionary."""
        if not isinstance(data, Mapping):
            raise ProtocolError("Frame JSON root must be an object.")

        raw_type = data.get("type")
        try:
            frame_type = FrameType(raw_type)
        except ValueError as exc:
            raise ProtocolError(f"Unknown frame type: {raw_type!r}") from exc

        sender = data.get("sender")
        if sender is not None and not isinstance(sender, str):
            raise ProtocolError("Frame 'sender' must be a string or null.")

        target = data.get("target")
        if target is not None and not isinstance(target, str):
            raise ProtocolError("Frame 'target' must be a string or null.")

        frame_id = data.get("id")
        if frame_id is not None and not isinstance(frame_id, str):
            raise ProtocolError("Frame 'id' must be a string or null.")

        meta = data.get("meta")
        if meta is None:
            meta_dict: dict[str, Any] = {}
        elif isinstance(meta, Mapping):
            meta_dict = dict(meta)
        else:
            raise ProtocolError("Frame 'meta' must be an object or null.")

        return cls(
            type=frame_type,
            payload=data.get("payload"),
            sender=sender,
            target=target,
            id=frame_id,
            meta=meta_dict,
        )


def encode_frame(
    frame: Frame,
    *,
    max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
) -> bytes:
    """Encode a Frame into a 4-byte big-endian length prefix + UTF-8 JSON body."""
    try:
        body = json.dumps(
            frame.to_dict(),
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ProtocolError(f"Frame payload is not JSON-serializable: {exc}") from exc

    if len(body) > max_frame_size:
        raise FrameTooLargeError(
            f"Encoded frame size ({len(body)} bytes) exceeds max_frame_size ({max_frame_size})."
        )
    return _HEADER_STRUCT.pack(len(body)) + body


async def read_frame(
    reader: asyncio.StreamReader,
    *,
    max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
    timeout: float | None = None,
) -> Frame:
    """Read and decode a single length-prefixed Frame from an asyncio StreamReader."""
    try:
        header_coro = reader.readexactly(_HEADER_STRUCT.size)
        header = await (
            asyncio.wait_for(header_coro, timeout=timeout)
            if timeout is not None
            else header_coro
        )
        (length,) = _HEADER_STRUCT.unpack(header)
        if length == 0:
            raise ProtocolError("Invalid empty frame (length 0).")
        if length > max_frame_size:
            raise FrameTooLargeError(
                f"Incoming frame size ({length} bytes) exceeds max_frame_size ({max_frame_size})."
            )
        body_coro = reader.readexactly(length)
        body = await (
            asyncio.wait_for(body_coro, timeout=timeout)
            if timeout is not None
            else body_coro
        )
    except asyncio.IncompleteReadError as exc:
        raise ConnectionClosedError("Connection closed while reading frame.") from exc
    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        raise ConnectionClosedError(f"Connection error while reading frame: {exc}") from exc

    try:
        text = body.decode("utf-8")
        data = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"Malformed frame JSON: {exc}") from exc

    return Frame.from_dict(data)


async def write_frame(
    writer: asyncio.StreamWriter,
    frame: Frame,
    *,
    max_frame_size: int = DEFAULT_MAX_FRAME_SIZE,
) -> None:
    """Encode and flush a Frame to an asyncio StreamWriter."""
    raw = encode_frame(frame, max_frame_size=max_frame_size)
    try:
        writer.write(raw)
        await writer.drain()
    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        raise ConnectionClosedError(f"Connection closed while writing frame: {exc}") from exc
