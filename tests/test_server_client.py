"""Integration tests for TcpServer, TcpClient, and SyncTcpClient."""

from __future__ import annotations

import asyncio
import unittest

from tcp_protocol import (
    AuthenticationError,
    ClientNotFoundError,
    Frame,
    RequestTimeoutError,
    SyncTcpClient,
    TcpClient,
    TcpServer,
)


class TestServerAndClient(unittest.IsolatedAsyncioTestCase):
    async def test_connect_auth_messaging_broadcast_and_rpc(self) -> None:
        events: list[tuple[str, str]] = []
        server_received: list[tuple[str, Frame]] = []
        connected_evt = asyncio.Event()
        msg_evt = asyncio.Event()

        server = TcpServer(host="127.0.0.1", port=0, auth_token="secret-tok")

        @server.on_connect
        async def on_connect(name: str) -> None:
            events.append(("connect", name))
            connected_evt.set()

        @server.on_disconnect
        async def on_disconnect(name: str, reason: str | None) -> None:
            events.append(("disconnect", name))

        @server.on_message
        async def on_message(name: str, frame: Frame) -> None:
            server_received.append((name, frame))
            if frame.payload == "ping-rpc" and frame.id:
                await server.send(name, {"pong": True}, reply_to=frame.id)
            msg_evt.set()

        async with server:
            port = server.bound_port
            assert port is not None

            # Wrong auth token is rejected
            bad_client = TcpClient("127.0.0.1", port, name="intruder", auth_token="wrong")
            with self.assertRaises(AuthenticationError):
                await bad_client.connect()

            async with (
                TcpClient("127.0.0.1", port, name="alpha", auth_token="secret-tok") as alpha,
                TcpClient("127.0.0.1", port, name="beta", auth_token="secret-tok") as beta,
            ):
                await asyncio.wait_for(connected_evt.wait(), timeout=2.0)
                self.assertEqual(server.connected_clients(), ["alpha", "beta"])

                # Multi-line UTF-8 message from client to server
                await alpha.send("Line 1\nLine 2\nČeština")
                await asyncio.wait_for(msg_evt.wait(), timeout=2.0)
                self.assertEqual(server_received[0][0], "alpha")
                self.assertEqual(server_received[0][1].payload, "Line 1\nLine 2\nČeština")

                # Ping round-trip
                rtt = await alpha.ping()
                self.assertGreaterEqual(rtt, 0.0)

                # Client -> Server RPC
                reply = await alpha.request("ping-rpc", timeout=2.0)
                self.assertEqual(reply.payload, {"pong": True})

                # Server -> Client targeted send & broadcast
                await server.send("beta", {"cmd": "status"})
                b_frame = await beta.receive(timeout=2.0)
                self.assertEqual(b_frame.payload, {"cmd": "status"})

                sent_to = await server.broadcast("all-hands", exclude={"beta"})
                self.assertEqual(sent_to, ["alpha"])
                a_frame = await alpha.receive(timeout=2.0)
                self.assertEqual(a_frame.payload, "all-hands")

                # Server -> Client RPC + timeout
                async def beta_responder() -> None:
                    req = await beta.receive(timeout=2.0)
                    await beta.send({"answer": 42}, reply_to=req.id)

                responder_task = asyncio.create_task(beta_responder())
                srv_reply = await server.request("beta", "what-is-answer", timeout=2.0)
                await responder_task
                self.assertEqual(srv_reply.payload, {"answer": 42})

                with self.assertRaises(RequestTimeoutError):
                    await server.request("alpha", "no-reply", timeout=0.05)

                with self.assertRaises(ClientNotFoundError):
                    await server.send("ghost", "hi")

    async def test_auto_reconnect_after_server_restart(self) -> None:
        reconnected = asyncio.Event()
        connect_count = 0

        server = TcpServer(host="127.0.0.1", port=0)
        await server.start()
        port = server.bound_port
        assert port is not None

        async def on_connect() -> None:
            nonlocal connect_count
            connect_count += 1
            if connect_count >= 2:
                reconnected.set()

        client = TcpClient(
            "127.0.0.1",
            port,
            name="resilient",
            auto_reconnect=True,
            reconnect_delay=0.05,
            max_reconnect_delay=0.1,
            heartbeat_interval=None,
            on_connect=on_connect,
        )
        await client.connect()
        try:
            self.assertEqual(connect_count, 1)
            await server.stop()

            server2 = TcpServer(host="127.0.0.1", port=port)
            await server2.start()
            try:
                await asyncio.wait_for(reconnected.wait(), timeout=3.0)
                self.assertEqual(server2.connected_clients(), ["resilient"])
            finally:
                await server2.stop()
        finally:
            await client.close()

    async def test_sync_client_wrapper(self) -> None:
        received: list[object] = []
        done = asyncio.Event()

        server = TcpServer(host="127.0.0.1", port=0, auth_token="tok")

        @server.on_message
        async def on_msg(name: str, frame: Frame) -> None:
            received.append((name, frame.payload))
            await server.send(name, {"ack": frame.payload})
            done.set()

        async with server:
            port = server.bound_port
            assert port is not None

            def run_sync() -> object:
                with SyncTcpClient("127.0.0.1", port, name="syncer", auth_token="tok") as cli:
                    cli.send({"hello": "sync"})
                    reply = cli.receive(timeout=2.0)
                    return reply.payload

            payload = await asyncio.to_thread(run_sync)
            await asyncio.wait_for(done.wait(), timeout=2.0)
            self.assertEqual(received, [("syncer", {"hello": "sync"})])
            self.assertEqual(payload, {"ack": {"hello": "sync"}})
