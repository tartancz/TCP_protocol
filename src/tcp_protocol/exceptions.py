"""Custom exceptions for tcp_protocol."""

from __future__ import annotations


class ProtocolError(Exception):
    """Base exception for all tcp_protocol errors."""


class ConnectionClosedError(ProtocolError):
    """Raised when the underlying TCP connection is closed or reset."""


class FrameTooLargeError(ProtocolError):
    """Raised when an encoded or incoming frame exceeds max_frame_size."""


class HandshakeError(ProtocolError):
    """Raised when the HELLO/HELLO_OK handshake fails."""


class AuthenticationError(HandshakeError):
    """Raised when the server rejects the client's auth token."""


class ClientNotFoundError(ProtocolError):
    """Raised when targeting a client name that is not currently connected."""


class RequestTimeoutError(ProtocolError):
    """Raised when a request() call does not receive a matching reply in time."""
