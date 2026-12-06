"""Lightweight async & sync length-prefixed JSON TCP client/server library."""

from tcp_protocol.client import TcpClient
from tcp_protocol.exceptions import (
    AuthenticationError,
    ClientNotFoundError,
    ConnectionClosedError,
    FrameTooLargeError,
    HandshakeError,
    ProtocolError,
    RequestTimeoutError,
)
from tcp_protocol.protocol import (
    DEFAULT_MAX_FRAME_SIZE,
    PROTOCOL_VERSION,
    Frame,
    FrameType,
    encode_frame,
    read_frame,
    write_frame,
)
from tcp_protocol.server import TcpServer
from tcp_protocol.sync_client import SyncTcpClient

__version__ = "0.1.0"

__all__ = [
    "AuthenticationError",
    "ClientNotFoundError",
    "ConnectionClosedError",
    "DEFAULT_MAX_FRAME_SIZE",
    "Frame",
    "FrameTooLargeError",
    "FrameType",
    "HandshakeError",
    "PROTOCOL_VERSION",
    "ProtocolError",
    "RequestTimeoutError",
    "SyncTcpClient",
    "TcpClient",
    "TcpServer",
    "__version__",
    "encode_frame",
    "read_frame",
    "write_frame",
]
