"""One-shot game login probes; called only inside the selected egress worker."""
import asyncio
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import math
from time import monotonic

from src.accounts.login import http_login
from src.accounts.session import start_player_initialization, wait_and_prewarm_for_login
from src.network.context import AppContext, MessageRouter
from src.network.socket_client import GameSocket, preconnect_tcp
from src.service.execution_runner import run_execution


def now():
    return datetime.now(timezone.utc).isoformat()


def transport_result():
    return {"status": "not_tested", "stage": None, "started_at": None, "finished_at": None,
            "duration_ms": None, "stage_durations_ms": {},
            "connection_status": "not_attempted", "login_status": "not_attempted",
            "connected_at": None, "logged_in_at": None,
            "authentication_response": {}, "login_response": {},
            "initialization_status": "not_attempted", "initialized_at": None,
            "execution": {}, "attempts": [], "skipped_slots": [],
            "server_index": None, "zone_index": None, "zone_name": None, "error": None}


def safe_response(value, redactor):
    if isinstance(value, dict):
        return {str(key): "[redacted]" if str(key).casefold() in redactor._secret_keys
                else safe_response(item, redactor) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [safe_response(item, redactor) for item in value]
    if isinstance(value, str):
        return redactor.clean(value)
    return value if value is None or isinstance(value, (int, float, bool)) else redactor.clean(value)


def blocked_code(reason):
    text = str(reason).casefold()
    if any(marker in text for marker in ("captcha", "verification", "人机验证")):
        return "verification_required"
    if any(marker in text for marker in ("429", "限流", "频繁", "rate_limit", "rate limit", "too many")):
        return "rate_limited"
    return "login_blocked" if reason else None


async def close_socket(socket, timeout):
    transports = [getattr(getattr(socket, name, None), "transport", None) for name in ("_ws", "_writer")]
    try:
        await asyncio.wait_for(socket.close(), timeout)
    except TimeoutError:
        for transport in transports:
            if transport is not None:
                transport.abort()
        raise


async def _probe_once(config, target, timeout, outcome, redactor, transport, steps, log, deadline=None,
                      authentication_cache=None):
    """Fill partial results even on cancellation; never return credentials or raw replies."""
    outcome.update(flash=transport_result(), h5=transport_result())
    if not target["flash_port"]:
        outcome["flash"]["status"] = "not_supported"
    if not target["h5_port"] or not target["domain"]:
        outcome["h5"]["status"] = "not_supported"
    for selected_transport in (transport,):
        row = outcome[selected_transport]
        if row["status"] == "not_supported":
            continue
        started = monotonic()
        stage_started = started
        row.update(status="running", stage="authenticate", started_at=now())
        socket = None
        context = None
        prewarmed_conn = config.pop("prewarmed_connection", None)
        preconn_sock = config.pop("preconnected_socket", None)
        parallel_tcp_task = None

        async def _close_unused_speculative(active_socket):
            nonlocal prewarmed_conn, preconn_sock, parallel_tcp_task
            if prewarmed_conn is not None:
                try:
                    await prewarmed_conn.close()
                finally:
                    prewarmed_conn = None
            if parallel_tcp_task is not None:
                if not parallel_tcp_task.done():
                    parallel_tcp_task.cancel()
                try:
                    spec = await parallel_tcp_task
                except BaseException:
                    spec = None
                parallel_tcp_task = None
                if spec is not None and spec is not active_socket:
                    await close_socket(spec, max(1, timeout))
            if preconn_sock is not None and preconn_sock is not active_socket:
                try:
                    await close_socket(preconn_sock, max(1, timeout))
                finally:
                    preconn_sock = None

        def phase_timeout():
            remaining = (deadline - datetime.now(timezone.utc)).total_seconds() if deadline else timeout
            if remaining <= 0:
                raise TimeoutError("测试窗口已结束")
            return min(timeout, remaining)
        try:
            fast_login = bool(config.get("fast_login"))
            cached = authentication_cache.pop("authenticated", None) if authentication_cache is not None else None
            if cached:
                login, authenticated_at = cached
                if prewarmed_conn is not None:
                    await prewarmed_conn.close()
                    prewarmed_conn = None
            else:
                want_parallel_tcp = (
                    transport == "flash"
                    and preconn_sock is None
                    and bool(config.get("parallel_tcp") or fast_login)
                    and bool(target.get("host"))
                    and int(target.get("flash_port") or 0) > 0
                )
                extra_http_kwargs = {}
                if "skip_role_query" in config:
                    extra_http_kwargs["skip_role_query"] = bool(config["skip_role_query"])
                elif fast_login and not config.get("concurrent_role_query"):
                    extra_http_kwargs["skip_role_query"] = True
                if config.get("concurrent_role_query"):
                    extra_http_kwargs["concurrent_role_query"] = True
                if config.get("expected_user_id"):
                    extra_http_kwargs["expected_user_id"] = str(config["expected_user_id"])
                if prewarmed_conn is not None:
                    extra_http_kwargs["prewarmed_connection"] = prewarmed_conn
                    prewarmed_conn = None
                async with asyncio.timeout(phase_timeout()):
                    if want_parallel_tcp:
                        parallel_tcp_task = asyncio.create_task(
                            preconnect_tcp(
                                target["host"],
                                target["flash_port"],
                                timeout=timeout,
                                network_mode=config.get("network_mode", "system"),
                                **({"proxy_url": config["proxy_url"]} if config.get("proxy_url") else {}),
                            ),
                            name="probe-parallel-tcp",
                        )
                    login = await http_login(config["account"], config["password"],
                        char_id=config.get("char_id", 0), login_url=config.get("login_url"),
                        register_url=config.get("register_url"), browser_verification=False,
                        network_mode=config.get('network_mode', 'system'), timeout=timeout,
                        diagnostic_dir=config.get("diagnostic_dir"),
                        **({'proxy_url': config['proxy_url']} if config.get('proxy_url') else {}),
                        **extra_http_kwargs)
                authenticated_at = now()
            row["stage_durations_ms"]["authenticate"] = round((monotonic() - stage_started) * 1000, 1)
            redactor.add(login.session_id)
            redactor.add(login.user_id)
            row["authentication_response"] = safe_response({
                "success": login.success, "http_stage": login.http_stage,
                "http_status": login.http_status, "blocked_reason": login.blocked_reason,
                "error": login.error_msg, "reused": bool(cached), "authenticated_at": authenticated_at}, redactor)
            if not login.success:
                code = blocked_code(login.blocked_reason)
                row.update(status="authentication_failed", error=redactor.clean(login.error_msg))
                if code:
                    outcome["blocked_code"] = code
                    break
                continue
            # Indices can change between snapshots: resolve the complete endpoint again.
            server = next((s for s in login.server_list if
                (s.host, s.flash_port, s.h5_port, s.domain.lower().rstrip(".")) ==
                (target["host"], target["flash_port"], target["h5_port"], target["domain"])), None)
            if server is None:
                row.update(status="endpoint_missing", stage="resolve", error="登录响应中未找到目标服务器条目")
                continue
            row["server_index"] = server.server_index
            zones = [z for z in login.zone_list if z.server_index == server.server_index]
            if not zones:
                row.update(status="no_zone", stage="resolve", error="服务器条目没有关联的可测试区服")
                continue
            zone = (next((z for z in zones if z.zone_index == target["zone_index"]), None)
                    if target.get("zone_index") is not None else min(zones, key=lambda z: z.zone_index))
            if zone is None:
                row.update(status="no_zone", stage="resolve", error="目标服务器中没有指定区服")
                continue
            row.update(zone_index=zone.zone_index, zone_name=zone.zone_name, stage="connect")
            stage_started = monotonic()
            if authentication_cache is not None:
                authentication_cache["authenticated"] = (login, authenticated_at)
            if parallel_tcp_task is not None:
                try:
                    async with asyncio.timeout(phase_timeout()):
                        preconn_sock = await parallel_tcp_task
                except Exception:
                    preconn_sock = None
                finally:
                    parallel_tcp_task = None
            reused_tcp = (
                transport == "flash"
                and preconn_sock is not None
                and preconn_sock.connected
                and preconn_sock.connected_endpoint == (server.host, server.flash_port)
            )
            if reused_tcp:
                preconn_sock.set_session_id(login.session_id)
                socket = preconn_sock
                preconn_sock = None
                connected = True
            else:
                if preconn_sock is not None:
                    await close_socket(preconn_sock, max(1, timeout))
                    preconn_sock = None
                socket = GameSocket(login.session_id, network_mode=config.get('network_mode', 'system'),
                                    **({'proxy_url': config['proxy_url']} if config.get('proxy_url') else {}))
                async with asyncio.timeout(phase_timeout()):
                    connected = await (socket.connect_tcp(server.host, server.flash_port, timeout)
                        if transport == "flash" else socket.connect_ws(server.domain, server.h5_port, timeout))
            row["stage_durations_ms"]["connect"] = round((monotonic() - stage_started) * 1000, 1)
            row["connection_status"] = "succeeded" if connected else "failed"
            if not connected:
                row.update(status="connection_failed", error=redactor.clean(socket.disconnect_reason))
                continue
            row["connected_at"] = now()
            row["stage"] = "login"
            stage_started = monotonic()
            # Once a game login packet may be sent, do not assume its SID is reusable.
            if authentication_cache is not None:
                authentication_cache.clear()
            async with asyncio.timeout(phase_timeout()):
                reply = await socket.login(f"{zone.zone_index} {zone.zone_name}", login.user_id, login.session_id)
            row["stage_durations_ms"]["login"] = round((monotonic() - stage_started) * 1000, 1)
            row["login_response"] = safe_response(socket.login_response or reply or {}, redactor)
            # The existing protocol also has a legacy numeric-id success reply without _cmd.
            command = (reply or {}).get("_cmd")
            legacy_success = command is None and str((reply or {}).get("id", "")).isdigit() and int(reply["id"]) > 0
            success = bool(reply) and (command == "logOK" or legacy_success)
            rejected = socket.login_response.get("_cmd") == "logKO"
            row.update(status="available" if success else "login_rejected" if rejected else "login_unconfirmed",
                       login_status="succeeded" if success else "rejected" if rejected else "unconfirmed",
                       error=None if success else redactor.clean(socket.login_response.get("msg") or "未收到游戏登录成功响应"))
            if success:
                row["logged_in_at"] = now()
            if success and steps:
                router = MessageRouter(socket)
                context = AppContext(config, login, zone, socket, router, log_callback=log)
                router.start()
                row["stage"] = "initialize"
                stage_started = monotonic()
                row["initialization_status"] = "running"
                start_player_initialization(context, timeout=timeout)
                async with asyncio.timeout(timeout * 5):
                    await context.wait_for_player_initialization()
                row["stage_durations_ms"]["initialize"] = round((monotonic() - stage_started) * 1000, 1)
                row.update(initialization_status="succeeded", initialized_at=now(), stage="execute")
                stage_started = monotonic()
                row["execution"] = {"status": "running", "started_at": now()}
                async with asyncio.timeout(60):
                    await run_execution(config.get("label", "probe"), context, steps, row["execution"],
                                        repetitions=1, message_delay=.2)
                row["execution"].update(status="succeeded" if row["execution"]["success"] else "failed",
                                        finished_at=now())
                if not row["execution"]["success"]:
                    errors = [s["error"] for s in row["execution"].get("step_results", []) if s.get("error")]
                    row.update(status="execution_failed", error=redactor.clean("；".join(errors) or "脚本执行失败"))
        except TimeoutError:
            row.update(status="timeout", error="阶段超时")
            if row["stage"] in {"connect", "login"}:
                row["connection_status" if row["stage"] == "connect" else "login_status"] = "timeout"
            elif row["stage"] == "initialize":
                row["initialization_status"] = "timeout"
            elif row["stage"] == "execute":
                row["execution"].update(status="timeout", success=False, finished_at=now())
        except asyncio.CancelledError:
            row["status"] = "cancelled"
            raise
        except Exception as error:
            row.update(status="failed", error=redactor.clean(error))
            if row["stage"] == "initialize":
                row["initialization_status"] = "failed"
            elif row["stage"] == "execute":
                row["execution"].update(status="failed", success=False, finished_at=now())
        finally:
            if row["stage"] in {"authenticate", "connect", "login", "initialize", "execute"} and row["stage"] not in row["stage_durations_ms"]:
                row["stage_durations_ms"][row["stage"]] = round((monotonic() - stage_started) * 1000, 1)
            try:
                await _close_unused_speculative(socket)
                if socket is not None:
                    async def close(context=context, socket=socket):
                        if context is not None:
                            try:
                                await asyncio.wait_for(context.close(), max(1, timeout))
                            finally:
                                await close_socket(socket, max(1, timeout))
                        else:
                            await close_socket(socket, max(1, timeout))
                    cleanup = asyncio.create_task(close())
                    try:
                        await asyncio.shield(cleanup)
                    except asyncio.CancelledError:
                        row["status"] = "cancelled"
                        await cleanup
                        raise
                    except TimeoutError:
                        row.update(status="cleanup_failed", error="关闭连接超时，已中止底层传输")
            finally:
                row.update(finished_at=now(), duration_ms=round((monotonic() - started) * 1000, 1))


async def probe_server(config, target, timeout, outcome, redactor, *, steps=(), attempts=1, log=None, window=None):
    """One account owns both transports, including retries, script and complete cleanup."""
    outcome.update(flash=transport_result(), h5=transport_result())
    for transport in ("flash", "h5"):
        if target.get("transport") and target["transport"] != transport:
            outcome[transport]["status"] = "not_selected"
            continue
        history = []
        skipped = []
        slot = 0
        start = datetime.fromisoformat(window["start"]) if window else None
        deadline = datetime.fromisoformat(window["until"]) if window else None
        authentication_cache = {} if window else None
        if window:
            slot = max(0, math.ceil((datetime.now(timezone.utc) - start).total_seconds()))
            skipped.extend({"slot": missed, "scheduled_at": (start + timedelta(seconds=missed)).isoformat(),
                            "reason": "worker_not_ready"} for missed in range(min(slot, attempts)))
            outcome[transport]["skipped_slots"] = skipped
        for attempt in range(1, attempts + 1):
            if window:
                tick = start + timedelta(seconds=slot)
                if slot >= attempts or tick >= deadline or datetime.now(timezone.utc) >= deadline:
                    break
                if config.get("fast_login") or config.get("prewarm_tls"):
                    warmed = await wait_and_prewarm_for_login(
                        tick,
                        login_url=config.get("login_url"),
                        proxy_url=config.get("proxy_url"),
                        network_mode=config.get("network_mode", "system"),
                        prewarm_tls=bool(config.get("prewarm_tls", True)) and not (authentication_cache and "authenticated" in authentication_cache),
                        prewarm_lead=float(config.get("prewarm_lead", 1.5)),
                        preconnect_target=(
                            (target["host"], target["flash_port"])
                            if transport == "flash" and config.get("preconnect_tcp") and target.get("host") and target.get("flash_port")
                            else None
                        ),
                        preconnect_lead=float(config.get("preconnect_lead", 0.5)),
                        timeout=min(5.0, float(timeout)),
                    )
                    if warmed["prewarmed_connection"] is not None:
                        config["prewarmed_connection"] = warmed["prewarmed_connection"]
                    if warmed["preconnected_socket"] is not None:
                        config["preconnected_socket"] = warmed["preconnected_socket"]
                else:
                    await asyncio.sleep(max(0, (tick - datetime.now(timezone.utc)).total_seconds()))
                if datetime.now(timezone.utc) >= deadline:
                    if config.get("prewarmed_connection") is not None:
                        await config.pop("prewarmed_connection").close()
                    if config.get("preconnected_socket") is not None:
                        await config.pop("preconnected_socket").close()
                    break
            current = {}
            prefix = f"{target['host']}:{target[transport + '_port']} {transport} 第{attempt}/{attempts}次"
            if log:
                log(prefix + " 开始登录")
            try:
                await _probe_once(config, target, timeout, current, redactor, transport, steps, log, deadline,
                                  authentication_cache)
            finally:
                if transport in current:
                    row = current[transport]
                    timing = {"slot": slot, "scheduled_at": tick.isoformat()} if window else {}
                    history.append(deepcopy(safe_response({**row, "attempt": attempt, **timing}, redactor)))
                    outcome[transport] = {**safe_response(row, redactor), "attempts": history, "skipped_slots": skipped}
                    if log:
                        log(prefix + " 结果 " + json.dumps(outcome[transport], ensure_ascii=False))
                if current.get("blocked_code"):
                    outcome["blocked_code"] = current["blocked_code"]
            if outcome.get("blocked_code"):
                return
            if row["login_status"] == "succeeded" or row["status"] in {"not_supported", "cleanup_failed"}:
                break
            if window:
                next_slot = max(slot + 1, math.ceil((datetime.now(timezone.utc) - start).total_seconds()))
                for missed in range(slot + 1, min(next_slot, attempts)):
                    missed_at = start + timedelta(seconds=missed)
                    if missed_at < deadline:
                        skipped.append({"slot": missed, "scheduled_at": missed_at.isoformat(), "reason": "previous_attempt_busy"})
                slot = next_slot
            elif attempt < attempts:
                await asyncio.sleep(.5)
