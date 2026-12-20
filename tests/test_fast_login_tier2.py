"""Offline unit tests for Tier-2 fast login (pure TLS prewarm, skip/concurrent role query, parallel TCP)."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import gzip
import socket as socket_mod
import struct
import unittest
from unittest.mock import AsyncMock, patch

from aiohttp import web

from src.accounts.login import (
    PrewarmedHttpConnection,
    http_login,
    prewarm_login_tls,
)
from src.accounts.session import (
    cached_zone_endpoint,
    clear_zone_endpoint_cache,
    initialize_player_and_session_burst,
    open_context,
    sleep_until_precise,
    wait_and_prewarm_for_login,
)
from src.network.context import MessageRouter
from src.network.server_probe import probe_server
from src.network.socket_client import GameSocket, login_and_connect, preconnect_tcp
from src.service.runtime import Redactor
from src.service.worker_host import WorkerHost

POLICY = b'<cross-domain-policy><allow-access-from domain="*" to-ports="*" /></cross-domain-policy>\0'


def _login_xml(account: str = "acc1", user_id: str = "9123456", sid: str = "sid-tier2", host: str = "127.0.0.1", port: int = 8001) -> str:
    return (
        f"<r><c>ok</c><sid>{sid}</sid><d>{account}</d><u>{user_id}</u>"
        f"<svr>{host}:{port}:0:offline.invalid</svr>"
        f"<zn>1007 测试星/0/1/0/0/0/1</zn></r>"
    )


class PrewarmAndFastHttpLoginTests(unittest.IsolatedAsyncioTestCase):
    async def test_prewarm_sends_zero_bytes_before_trigger_and_reuses_same_connection(self):
        connections = 0
        first_byte_events: list[asyncio.Event] = []
        received_requests: list[bytes] = []

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            nonlocal connections
            connections += 1
            ev = asyncio.Event()
            first_byte_events.append(ev)
            try:
                first = await reader.read(1)
                if not first:
                    return
                ev.set()
                rest = await reader.read(4096)
                received_requests.append(first + rest)
                body = _login_xml().encode("utf-8")
                response = (
                    b"HTTP/1.1 200 OK\r\n"
                    b"Content-Type: text/xml; charset=utf-8\r\n"
                    + f"Content-Length: {len(body)}\r\n".encode("ascii")
                    + b"Connection: close\r\n\r\n"
                    + body
                )
                writer.write(response)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            url = f"http://127.0.0.1:{port}/newLogin.jsp"
            conn = await prewarm_login_tls(url, network_mode="system", timeout=3.0)
            self.assertIsInstance(conn, PrewarmedHttpConnection)
            raw_sock = conn.writer.get_extra_info("socket")
            self.assertEqual(raw_sock.getsockopt(socket_mod.IPPROTO_TCP, socket_mod.TCP_NODELAY), 1)

            # Wait briefly after prewarm: server must have accepted TCP, but received ZERO HTTP bytes.
            await asyncio.sleep(0.05)
            self.assertEqual(connections, 1)
            self.assertFalse(first_byte_events[0].is_set())

            result = await http_login(
                "acc1",
                "pw",
                char_id=0,
                login_url=url,
                register_url=f"http://127.0.0.1:{port}/should-not-be-called",
                network_mode="system",
                skip_role_query=True,
                prewarmed_connection=conn,
            )
            self.assertTrue(result.success, result.error_msg)
            self.assertEqual(result.session_id, "sid-tier2")
            self.assertEqual(result.user_id, "9123456")
            self.assertEqual(connections, 1)
            self.assertTrue(first_byte_events[0].is_set())
            self.assertIn(b"POST /newLogin.jsp HTTP/1.1", received_requests[0])
        finally:
            server.close()
            await server.wait_closed()

    async def test_stale_prewarmed_socket_falls_back_to_aiohttp(self):
        connections = 0

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            nonlocal connections
            connections += 1
            if connections == 1:
                # Immediately close the prewarmed socket to simulate server idle close.
                writer.close()
                await writer.wait_closed()
                return
            try:
                data = await reader.read(4096)
                self.assertIn(b"POST /newLogin.jsp", data)
                body = _login_xml(sid="sid-fallback").encode("utf-8")
                writer.write(
                    b"HTTP/1.1 200 OK\r\n"
                    + f"Content-Length: {len(body)}\r\n".encode("ascii")
                    + b"Connection: close\r\n\r\n"
                    + body
                )
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            url = f"http://127.0.0.1:{port}/newLogin.jsp"
            conn = await prewarm_login_tls(url, network_mode="system", timeout=3.0)
            await asyncio.sleep(0.03)
            result = await http_login(
                "acc1",
                "pw",
                login_url=url,
                network_mode="system",
                skip_role_query=True,
                prewarmed_connection=conn,
            )
            self.assertTrue(result.success, result.error_msg)
            self.assertEqual(result.session_id, "sid-fallback")
            self.assertEqual(connections, 2)
        finally:
            server.close()
            await server.wait_closed()

    async def test_prewarmed_chunked_gzip_and_429_retry_after(self):
        mode = "chunked_gzip"

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            try:
                await reader.read(4096)
                if mode == "chunked_gzip":
                    gz = gzip.compress(_login_xml(sid="sid-gz").encode("utf-8"))
                    chunk1, chunk2 = gz[:15], gz[15:]
                    payload = (
                        f"{len(chunk1):x}\r\n".encode("ascii") + chunk1 + b"\r\n"
                        + f"{len(chunk2):x}\r\n".encode("ascii") + chunk2 + b"\r\n"
                        + b"0\r\n\r\n"
                    )
                    writer.write(
                        b"HTTP/1.1 200 OK\r\n"
                        b"Content-Encoding: gzip\r\n"
                        b"Transfer-Encoding: chunked\r\n"
                        b"Connection: close\r\n\r\n"
                        + payload
                    )
                else:
                    body = b"rate limited"
                    writer.write(
                        b"HTTP/1.1 429 Too Many Requests\r\n"
                        b"Retry-After: 420\r\n"
                        + f"Content-Length: {len(body)}\r\n".encode("ascii")
                        + b"Connection: close\r\n\r\n"
                        + body
                    )
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            url = f"http://127.0.0.1:{port}/newLogin.jsp"
            conn = await prewarm_login_tls(url, network_mode="system", timeout=3.0)
            result = await http_login(
                "acc1",
                "pw",
                login_url=url,
                network_mode="system",
                skip_role_query=True,
                prewarmed_connection=conn,
            )
            self.assertTrue(result.success, result.error_msg)
            self.assertEqual(result.session_id, "sid-gz")

            mode = "429"
            conn2 = await prewarm_login_tls(url, network_mode="system", timeout=3.0)
            with patch("src.accounts.login._save_login_failure", return_value="redacted"):
                blocked = await http_login(
                    "acc1",
                    "pw",
                    login_url=url,
                    network_mode="system",
                    skip_role_query=True,
                    prewarmed_connection=conn2,
                )
            self.assertFalse(blocked.success)
            self.assertEqual(blocked.http_status, 429)
            self.assertIn("HTTP 429", blocked.blocked_reason)
            self.assertEqual(blocked.retry_after, 420.0)
        finally:
            server.close()
            await server.wait_closed()

    async def test_concurrent_role_query_runs_in_parallel(self):
        both_in_flight = asyncio.Event()
        in_flight = 0

        async def handler(request: web.Request):
            nonlocal in_flight
            in_flight += 1
            if in_flight == 2:
                both_in_flight.set()
            await asyncio.wait_for(both_in_flight.wait(), timeout=1.0)
            if request.path == "/roles":
                return web.Response(text="0,9123456,nick,0")
            return web.Response(text=_login_xml())

        app = web.Application()
        app.router.add_post("/{path}", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        try:
            result = await http_login(
                "acc1",
                "pw",
                login_url=f"http://127.0.0.1:{port}/login",
                register_url=f"http://127.0.0.1:{port}/roles",
                network_mode="system",
                concurrent_role_query=True,
            )
            self.assertTrue(result.success, result.error_msg)
            self.assertTrue(both_in_flight.is_set())
        finally:
            await runner.cleanup()


class PreconnectTcpAndParallelSessionTests(unittest.IsolatedAsyncioTestCase):
    def tearDown(self):
        clear_zone_endpoint_cache()

    async def test_preconnect_tcp_sets_nodelay_and_is_reused_by_login_and_connect(self):
        accepted = 0

        async def handle_game(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            nonlocal accepted
            accepted += 1
            try:
                writer.write(POLICY)
                await writer.drain()
                # Read one framed client login packet: [4B len][len bytes]
                hdr = await reader.readexactly(4)
                length = struct.unpack(">I", hdr)[0]
                await reader.readexactly(length)
                # Send headered logOK system reply: [type=0][action=20022? legacy ok payload]
                # Use legacy sys frame decoded by packet_decoder: type=0 + "logOK"
                # Easier: mock GameSocket.login after checking socket reuse, or send valid frame.
                await asyncio.sleep(0.2)
            except asyncio.IncompleteReadError:
                pass
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(handle_game, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            sock = await preconnect_tcp("127.0.0.1", port, network_mode="system", timeout=3.0)
            self.assertIsNotNone(sock)
            assert sock is not None
            self.assertTrue(sock.connected)
            self.assertEqual(sock.connected_endpoint, ("127.0.0.1", port))
            raw_sock = sock._writer.get_extra_info("socket")
            self.assertEqual(raw_sock.getsockopt(socket_mod.IPPROTO_TCP, socket_mod.TCP_NODELAY), 1)
            self.assertEqual(accepted, 1)

            zone = type("Z", (), {"host": "127.0.0.1", "flash_port": port, "port": 0, "zone_index": 1007, "zone_name": "测试星", "domain": ""})()
            with patch.object(sock, "login", new_callable=AsyncMock, return_value={"_cmd": "logOK", "id": 9123456}) as mock_login:
                logged = await login_and_connect(
                    zone,
                    "9123456",
                    "sid-bound",
                    network_mode="system",
                    tcp_retry_window=10.0,
                    preconnected_socket=sock,
                )
            self.assertIs(logged, sock)
            self.assertEqual(accepted, 1)
            mock_login.assert_awaited_once_with("1007 测试星", "9123456", "sid-bound")
            await sock.close()
        finally:
            server.close()
            await server.wait_closed()

    async def test_wait_and_prewarm_never_fires_early_and_cleans_up_on_cancel(self):
        accepted = 0
        bytes_seen = 0

        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            nonlocal accepted, bytes_seen
            accepted += 1
            try:
                data = await reader.read(16)
                bytes_seen += len(data)
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            url = f"http://127.0.0.1:{port}/newLogin.jsp"
            target_time = datetime.now(timezone.utc) + timedelta(milliseconds=90)
            warmed = await wait_and_prewarm_for_login(
                target_time,
                login_url=url,
                network_mode="system",
                prewarm_tls=True,
                prewarm_lead=0.5,
            )
            woke_at = datetime.now(timezone.utc)
            self.assertGreaterEqual(woke_at, target_time)
            self.assertLess((woke_at - target_time).total_seconds(), 0.05)
            self.assertEqual(accepted, 1)
            self.assertEqual(bytes_seen, 0)
            self.assertIsNotNone(warmed["prewarmed_connection"])
            await warmed["prewarmed_connection"].close()

            # Cancellation closes prewarmed socket cleanly.
            far_time = datetime.now(timezone.utc) + timedelta(seconds=5)
            task = asyncio.create_task(
                wait_and_prewarm_for_login(
                    far_time,
                    login_url=url,
                    network_mode="system",
                    prewarm_tls=True,
                    prewarm_lead=10.0,
                )
            )
            await asyncio.sleep(0.05)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual(bytes_seen, 0)
        finally:
            server.close()
            await server.wait_closed()

    async def test_open_context_fast_login_runs_tcp_in_parallel_with_http(self):
        clear_zone_endpoint_cache()
        tcp_started = asyncio.Event()
        http_started = asyncio.Event()

        async def handle_game(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            tcp_started.set()
            try:
                await asyncio.wait_for(http_started.wait(), timeout=1.0)
                writer.write(POLICY)
                await writer.drain()
                await asyncio.sleep(0.2)
            finally:
                writer.close()
                await writer.wait_closed()

        game_server = await asyncio.start_server(handle_game, "127.0.0.1", 0)
        game_port = game_server.sockets[0].getsockname()[1]

        async def login_handler(request: web.Request):
            http_started.set()
            await asyncio.wait_for(tcp_started.wait(), timeout=1.0)
            return web.Response(text=_login_xml(host="127.0.0.1", port=game_port))

        app = web.Application()
        app.router.add_post("/newLogin.jsp", login_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        http_port = site._server.sockets[0].getsockname()[1]

        try:
            with patch.object(GameSocket, "login", new_callable=AsyncMock, return_value={"_cmd": "logOK", "id": 9123456}), \
                 patch("src.accounts.session.MessageRouter") as router_cls, \
                 patch("src.accounts.session.start_player_initialization"):
                router_cls.return_value.start = lambda: None
                ctx = await open_context({
                    "account": "acc1",
                    "password": "pw",
                    "zone_index": 1007,
                    "zone_host": "127.0.0.1",
                    "zone_flash_port": game_port,
                    "login_url": f"http://127.0.0.1:{http_port}/newLogin.jsp",
                    "network_mode": "system",
                    "fast_login": True,
                    "login_once": True,
                })
            # Both handlers had to meet at the barrier before either returned, proving true concurrency.
            self.assertTrue(tcp_started.is_set() and http_started.is_set())
            self.assertEqual(cached_zone_endpoint(1007), ("127.0.0.1", game_port))
            await ctx.socket.close()
        finally:
            await runner.cleanup()
            game_server.close()
            await game_server.wait_closed()

    async def test_server_probe_fast_login_reuses_parallel_tcp_and_prewarmed_http(self):
        tcp_connections = 0

        async def handle_game(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            nonlocal tcp_connections
            tcp_connections += 1
            try:
                writer.write(POLICY)
                await writer.drain()
                await asyncio.sleep(0.3)
            finally:
                writer.close()
                await writer.wait_closed()

        game_server = await asyncio.start_server(handle_game, "127.0.0.1", 0)
        game_port = game_server.sockets[0].getsockname()[1]

        async def login_handler(request: web.Request):
            return web.Response(text=_login_xml(host="127.0.0.1", port=game_port))

        app = web.Application()
        app.router.add_post("/newLogin.jsp", login_handler)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        http_port = site._server.sockets[0].getsockname()[1]

        try:
            url = f"http://127.0.0.1:{http_port}/newLogin.jsp"
            conn = await prewarm_login_tls(url, network_mode="system", timeout=3.0)
            outcome = {}
            target = {
                "host": "127.0.0.1",
                "flash_port": game_port,
                "h5_port": 0,
                "domain": "offline.invalid",
                "zone_index": 1007,
                "transport": "flash",
            }
            config = {
                "account": "acc1",
                "password": "pw",
                "login_url": url,
                "network_mode": "system",
                "fast_login": True,
                "prewarmed_connection": conn,
            }
            with patch.object(GameSocket, "login", new_callable=AsyncMock, return_value={"_cmd": "logOK", "id": 9123456}):
                await probe_server(config, target, 3.0, outcome, Redactor(None, config))
            self.assertEqual(outcome["flash"]["status"], "available")
            self.assertEqual(tcp_connections, 1)
        finally:
            await runner.cleanup()
            game_server.close()
            await game_server.wait_closed()

    async def test_worker_host_prewarm_and_timed_connect_respects_start_at(self):
        async def handle_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
            try:
                await reader.read(16)
            finally:
                writer.close()
                await writer.wait_closed()

        server = await asyncio.start_server(handle_client, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            url = f"http://127.0.0.1:{port}/newLogin.jsp"
            connect_times = []
            seen_prewarmed = []

            class DummyConnection:
                def __init__(self, spec):
                    self.spec = spec
                    self.context = None
                    self.state = "在线"
                    self.last_error = ""
                    self.login_block_reason = ""

                async def connect(self, retries=1):
                    connect_times.append(datetime.now(timezone.utc))
                    conn = self.spec.config.get("prewarmed_connection")
                    seen_prewarmed.append(conn is not None and conn.is_usable(url, network_mode="system"))
                    return True

                async def disconnect(self):
                    return None

            host = WorkerHost(connection_factory=DummyConnection)
            prewarm_res = await host.operate(
                {"op": "prewarm", "account_id": "a1", "data": {"config": {"login_url": url}}},
                {},
            )
            self.assertTrue(prewarm_res["prewarmed"])

            start_at = datetime.now(timezone.utc) + timedelta(milliseconds=60)
            res = await host.operate(
                {
                    "op": "connect",
                    "account_id": "a1",
                    "data": {
                        "label": "违心",
                        "start_at": start_at.isoformat(),
                        "config": {"account": "acc1", "password": "pw", "login_url": url, "fast_login": True},
                    },
                },
                {},
            )
            self.assertTrue(res["connected"])
            self.assertEqual(seen_prewarmed, [True])
            self.assertGreaterEqual(connect_times[0], start_at)
        finally:
            server.close()
            await server.wait_closed()

    async def test_sleep_until_precise_does_not_return_early(self):
        target = datetime.now(timezone.utc) + timedelta(milliseconds=45)
        await sleep_until_precise(target)
        now = datetime.now(timezone.utc)
        self.assertGreaterEqual(now, target)
        self.assertLess((now - target).total_seconds(), 0.03)

    async def test_burst_init_sends_all_seven_before_waiting_and_starts_session_clock(self):
        sent = []
        started_times = []

        class StubSocket:
            login_response = {"lastLoginTime": 1797743822000}

            async def send_xt_message(self, ext_id, cmd, params):
                sent.append((ext_id, cmd, params))

        router = MessageRouter(StubSocket())

        class StubClock:
            def start(self, initial_time: int):
                started_times.append(initial_time)

        ctx = type("Ctx", (), {"socket": StubSocket(), "messages": router, "session_clock": StubClock()})()
        init_task = asyncio.create_task(initialize_player_and_session_burst(ctx, timeout=2.0))
        await asyncio.sleep(0.02)

        # All 7 messages must have been sent back-to-back BEFORE any reply arrived.
        self.assertEqual(
            [(ext_id, cmd) for ext_id, cmd, _ in sent],
            [
                (1, "getCurrentTime"),
                (9, "11_1"),
                (1, "getStartInfo"),
                (13, "1101"),
                (13, "1212"),
                (18, "55_9"),
                (18, "55_1"),
            ],
        )
        self.assertFalse(init_task.done())

        # Deliver all 7 replies (even out of order) and verify completion + session_clock start.
        for reply in (
            {"_cmd": "11_1r"},
            {"_cmd": "getCurrentTime", "t": "1797743822999"},
            {"_cmd": "getStartInfo"},
            {"_cmd": "2101"},
            {"_cmd": "55_9", "r": 1},
            {"_cmd": "2212"},
            {"_cmd": "55_1", "time": 580},
        ):
            router.publish(reply)

        await init_task
        self.assertEqual(started_times, [580])

    async def test_burst_init_rejects_bad_55_9_or_55_1(self):
        class StubSocket:
            login_response = {"lastLoginTime": 0}

            async def send_xt_message(self, ext_id, cmd, params):
                return None

        router = MessageRouter(StubSocket())
        ctx = type("Ctx", (), {"socket": StubSocket(), "messages": router, "session_clock": type("C", (), {"start": lambda self, t: None})()})()
        init_task = asyncio.create_task(initialize_player_and_session_burst(ctx, timeout=2.0))
        await asyncio.sleep(0.01)
        router.publish({"_cmd": "55_9", "r": 0})
        with self.assertRaisesRegex(ConnectionError, "55_9.r=0"):
            await init_task


if __name__ == "__main__":
    unittest.main()
