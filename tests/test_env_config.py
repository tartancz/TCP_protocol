"""Unit tests for .from_env() configuration on TcpServer, TcpClient, and SyncTcpClient."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from tcp_protocol import SyncTcpClient, TcpClient, TcpServer


class TestEnvConfig(unittest.IsolatedAsyncioTestCase):
    def test_defaults_and_custom_prefix(self) -> None:
        srv = TcpServer.from_env(environ={})
        self.assertEqual((srv.host, srv.port, srv.auth_token), ("0.0.0.0", 8888, None))

        cli = TcpClient.from_env("worker", environ={})
        self.assertEqual((cli.host, cli.port, cli.name, cli.auth_token), ("127.0.0.1", 8888, "worker", None))

        custom = TcpClient.from_env(
            "worker",
            prefix="SERVER_",
            environ={
                "SERVER_HOST": "10.0.0.5",
                "SERVER_PORT": "9009",
                "SERVER_AUTH_TOKEN": "tok-123",
            },
        )
        self.assertEqual(
            (custom.host, custom.port, custom.auth_token),
            ("10.0.0.5", 9009, "tok-123"),
        )

    def test_env_file_overrides_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            env_path = Path(tmpdir) / ".env"
            env_path.write_text(
                "# comment\n"
                "TCP_PROTOCOL_HOST=127.0.0.1\n"
                "TCP_PROTOCOL_PORT=9123\n"
                'TCP_PROTOCOL_AUTH_TOKEN="file-secret"\n',
                encoding="utf-8",
            )

            cli = TcpClient.from_env("worker", environ={}, env_file=env_path)
            self.assertEqual((cli.host, cli.port, cli.auth_token), ("127.0.0.1", 9123, "file-secret"))

            # Explicit environ & explicit kwargs override env_file
            overridden = TcpClient.from_env(
                "worker",
                environ={"TCP_PROTOCOL_HOST": "192.168.1.50", "TCP_PROTOCOL_AUTH_TOKEN": "   "},
                env_file=env_path,
                port=7777,
            )
            self.assertEqual((overridden.host, overridden.port, overridden.auth_token), ("192.168.1.50", 7777, None))

            with self.assertRaises(ValueError):
                TcpServer.from_env(environ={"TCP_PROTOCOL_PORT": "abc"})
            with self.assertRaises(ValueError):
                TcpServer.from_env(environ={"TCP_PROTOCOL_PORT": "70000"})

    async def test_live_round_trip_with_from_env(self) -> None:
        received: list[tuple[str, object]] = []
        done = asyncio.Event()

        env = {
            "TCP_PROTOCOL_HOST": "127.0.0.1",
            "TCP_PROTOCOL_PORT": "0",
            "TCP_PROTOCOL_AUTH_TOKEN": "env-pass",
        }
        server = TcpServer.from_env(environ=env)

        @server.on_message
        async def on_msg(name: str, frame) -> None:  # type: ignore[no-untyped-def]
            received.append((name, frame.payload))
            done.set()

        async with server:
            port = server.bound_port
            assert port is not None
            client_env = {**env, "TCP_PROTOCOL_PORT": str(port)}

            async with TcpClient.from_env("async-cli", environ=client_env) as cli:
                await cli.send("hello async env")
                await asyncio.wait_for(done.wait(), timeout=2.0)

            done.clear()

            def run_sync() -> None:
                with SyncTcpClient.from_env("sync-cli", environ=client_env) as scli:
                    scli.send("hello sync env")

            await asyncio.to_thread(run_sync)
            await asyncio.wait_for(done.wait(), timeout=2.0)

        self.assertEqual(
            received,
            [("async-cli", "hello async env"), ("sync-cli", "hello sync env")],
        )
