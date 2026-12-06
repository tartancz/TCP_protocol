"""Unit tests for length-prefixed JSON wire framing."""

from __future__ import annotations

import asyncio
import struct
import unittest

from tcp_protocol import (
    ConnectionClosedError,
    Frame,
    FrameTooLargeError,
    FrameType,
    ProtocolError,
    encode_frame,
    read_frame,
)


class TestProtocolFraming(unittest.IsolatedAsyncioTestCase):
    async def test_round_trip_multiline_utf8_and_structured_payloads(self) -> None:
        frames = [
            Frame(
                type=FrameType.MESSAGE,
                payload="Řádek 1\nŘádek 2\nPříliš žluťoučký kůň",
                sender="worker-a",
                target="server",
                id="req-1",
                meta={"priority": 1},
            ),
            Frame(
                type=FrameType.EVENT,
                payload={"ok": True, "items": [1, 2, {"nested": "data"}]},
                sender="server",
                target="worker-a",
            ),
        ]

        reader = asyncio.StreamReader()
        for frame in frames:
            reader.feed_data(encode_frame(frame))
        reader.feed_eof()

        for expected in frames:
            decoded = await read_frame(reader)
            self.assertEqual(decoded, expected)

        with self.assertRaises(ConnectionClosedError):
            await read_frame(reader)

    async def test_oversized_frame_and_malformed_json(self) -> None:
        big = Frame(type=FrameType.MESSAGE, payload="x" * 200)
        with self.assertRaises(FrameTooLargeError):
            encode_frame(big, max_frame_size=100)

        reader = asyncio.StreamReader()
        reader.feed_data(struct.pack("!I", 500))
        with self.assertRaises(FrameTooLargeError):
            await read_frame(reader, max_frame_size=100)

        bad_reader = asyncio.StreamReader()
        bad_body = b"{not-valid-json"
        bad_reader.feed_data(struct.pack("!I", len(bad_body)) + bad_body)
        with self.assertRaises(ProtocolError):
            await read_frame(bad_reader)
