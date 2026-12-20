"""Authentication, zone selection, connection and context lifecycle."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import logging
import time

from src.network.context import AppContext, MessageRouter
from src.accounts.login import (
    LoginBlockedError,
    LoginResult,
    PrewarmedHttpConnection,
    ZoneData,
    http_login,
    prewarm_login_tls,
)
from src.network.socket_client import GameSocket, login_and_connect, preconnect_tcp
from src.protocol.operations import init_game

logger = logging.getLogger(__name__)

_ZONE_ENDPOINT_CACHE: dict[int, tuple[str, int]] = {}


def remember_zone_endpoint(zone: ZoneData) -> None:
    port = zone.flash_port or zone.port
    if zone.host and port > 0:
        _ZONE_ENDPOINT_CACHE[zone.zone_index] = (zone.host, port)


def cached_zone_endpoint(zone_index: int) -> tuple[str, int] | None:
    return _ZONE_ENDPOINT_CACHE.get(zone_index)


def clear_zone_endpoint_cache() -> None:
    _ZONE_ENDPOINT_CACHE.clear()


async def sleep_until_precise(target: datetime, *, spin_window: float = 0.025) -> None:
    """Sleep until ``target`` (UTC-aware) with sub-millisecond final wakeup accuracy."""
    while True:
        remaining = (target - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            return
        if remaining > spin_window:
            await asyncio.sleep(remaining - spin_window)
        elif remaining > 0.002:
            await asyncio.sleep(0.001)
        else:
            deadline = time.perf_counter() + remaining
            while time.perf_counter() < deadline:
                pass
            if datetime.now(timezone.utc) >= target:
                return


async def wait_and_prewarm_for_login(
    start_at: datetime,
    *,
    login_url: str | None = None,
    proxy_url: str | None = None,
    network_mode: str = "system",
    prewarm_tls: bool = True,
    prewarm_lead: float = 1.5,
    preconnect_target: tuple[str, int] | None = None,
    preconnect_lead: float = 0.5,
    timeout: float = 5.0,
) -> dict[str, object]:
    """Wait until ``start_at`` while optionally pre-warming pure TCP+TLS / anonymous TCP.

    Strictly guarantees zero HTTP authentication bytes are sent before ``start_at``.
    """
    prewarmed: PrewarmedHttpConnection | None = None
    preconnected: GameSocket | None = None

    async def _cleanup() -> None:
        if prewarmed is not None:
            await prewarmed.close()
        if preconnected is not None:
            await preconnected.close()

    try:
        if prewarm_tls:
            prewarm_at = start_at.timestamp() - max(0.0, prewarm_lead)
            delay = prewarm_at - datetime.now(timezone.utc).timestamp()
            if delay > 0:
                await asyncio.sleep(delay)
            remaining = (start_at - datetime.now(timezone.utc)).total_seconds()
            if remaining > 0.05:
                try:
                    prewarmed = await prewarm_login_tls(
                        login_url=login_url,
                        timeout=min(timeout, max(0.1, remaining - 0.02)),
                        proxy_url=proxy_url,
                        network_mode=network_mode,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("TLS 预热失败，将回退到普通建连：%s", exc)

        if preconnect_target is not None:
            host, port = preconnect_target
            preconnect_at = start_at.timestamp() - max(0.0, preconnect_lead)
            delay = preconnect_at - datetime.now(timezone.utc).timestamp()
            if delay > 0:
                await asyncio.sleep(delay)
            remaining = (start_at - datetime.now(timezone.utc)).total_seconds()
            if remaining > 0.05:
                try:
                    preconnected = await preconnect_tcp(
                        host,
                        port,
                        timeout=min(timeout, max(0.1, remaining - 0.02)),
                        proxy_url=proxy_url,
                        network_mode=network_mode,
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.debug("游戏服匿名 TCP 预建连失败，将回退到普通建连：%s", exc)

        await sleep_until_precise(start_at)
        return {
            "prewarmed_connection": prewarmed,
            "preconnected_socket": preconnected,
        }
    except BaseException:
        await _cleanup()
        raise


def select_zone(result: LoginResult, preferred_zone: int = 1025) -> ZoneData | None:
    available = [
        zone for zone in result.zone_list
        if (zone.host and zone.flash_port > 0) or (zone.domain and zone.port > 0)
    ]
    return next(
        (zone for zone in available if zone.zone_index == preferred_zone),
        None,
    )


async def authenticate(config: dict) -> tuple[LoginResult, ZoneData]:
    attempts = 1 if config.get("login_once") else 3
    attempt = 0
    fast_login = bool(config.get("fast_login"))
    prewarmed = config.get("prewarmed_connection")
    extra_login_kwargs: dict[str, object] = {}
    if "skip_role_query" in config:
        extra_login_kwargs["skip_role_query"] = bool(config["skip_role_query"])
    elif fast_login and not config.get("concurrent_role_query"):
        extra_login_kwargs["skip_role_query"] = True
    if config.get("concurrent_role_query"):
        extra_login_kwargs["concurrent_role_query"] = True
    if config.get("expected_user_id"):
        extra_login_kwargs["expected_user_id"] = str(config["expected_user_id"])

    try:
        while attempt < attempts:
            call_kwargs = dict(extra_login_kwargs)
            if prewarmed is not None:
                call_kwargs["prewarmed_connection"] = prewarmed
                prewarmed = None
            result = await http_login(
                config["account"],
                config["password"],
                char_id=int(config.get("char_id", 0)),
                login_url=config.get("login_url"),
                register_url=config.get("register_url"),
                browser_verification=False,
                timeout=float(config.get("timeout", 30)),
                **({"network_mode": config["network_mode"], "diagnostic_dir": config.get("diagnostic_dir")}
                   if config.get("network_mode") in {"system", "proxy"} else {}),
                **({"proxy_url": config["proxy_url"]} if config.get("proxy_url") else {}),
                **call_kwargs,
            )
            if result.success:
                break
            if result.blocked_reason:
                if config.get("login_once"):
                    break
                delay = max(300.0, result.retry_after)
                logger.warning("登录受阻：%s；等待 %.0f 秒后重新登录，可取消任务",
                               result.blocked_reason, delay)
                await asyncio.sleep(delay)
                attempt = 0
                continue
            attempt += 1
            logger.warning("HTTP 认证第 %d/%d 次失败，阶段=%s，HTTP状态=%s%s",
                           attempt, attempts, result.http_stage, result.http_status,
                           "；0.5 秒后重试" if attempt < attempts else "；已用完重试次数")
            if attempt < attempts:
                await asyncio.sleep(0.5)
    finally:
        if prewarmed is not None:
            await prewarmed.close()
    if not result.success:
        if result.blocked_reason:
            raise LoginBlockedError(result.blocked_reason, result.error_msg)
        raise ConnectionError(result.error_msg or "HTTP 登录失败")

    zone_index = int(config.get("zone_index", 1))
    zone = select_zone(result, zone_index)
    if zone is None:
        raise ConnectionError(f"指定区服 {zone_index} 不存在或没有可用的 TCP/WSS 地址")
    remember_zone_endpoint(zone)
    return result, zone


async def initialize_player_context(
    context: AppContext, timeout: float = 15.0
) -> None:
    """Run the H5 post-login handshake and wait for player-data readiness."""
    start_info = context.messages.subscribe(max_queue_size=200)
    try:
        login_response = getattr(context.socket, "login_response", {})
        last_login_time = int(login_response.get("lastLoginTime", 0) or 0)
        await init_game(
            context.socket,
            last_login_time=last_login_time,
        )
        expected = {"getCurrentTime", "11_1r", "getStartInfo"}
        seen: set[str] = set()
        deadline = asyncio.get_running_loop().time() + timeout
        while seen != expected:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                missing = "、".join(sorted(expected - seen))
                raise ConnectionError(f"等待启动响应超时：{missing}")
            try:
                response = await start_info.wait_for(
                    lambda message: str(message.get("_cmd", "")) in expected,
                    timeout=remaining,
                )
            except asyncio.TimeoutError as exc:
                missing = "、".join(sorted(expected - seen))
                raise ConnectionError(f"等待启动响应超时：{missing}") from exc
            if response.get("msg"):
                raise ConnectionError(str(response["msg"]))
            seen.add(str(response.get("_cmd", "")))

        for command, response_command in (("1101", "2101"), ("1212", "2212")):
            await context.socket.send_xt_message(13, command, {})
            try:
                response = await start_info.wait_for(
                    lambda message, expected=response_command: str(
                        message.get("_cmd", "")
                    )
                    == expected,
                    timeout=timeout,
                )
            except asyncio.TimeoutError as exc:
                raise ConnectionError(
                    f"等待玩家资料响应 {response_command} 超时"
                ) from exc
            if response.get("msg"):
                raise ConnectionError(
                    f"服务器返回 {response_command}：{response['msg']}"
                )
    finally:
        start_info.close()


async def initialize_session_clock(
    context: AppContext, timeout: float = 15.0
) -> None:
    """Start the official 55_9 -> 55_1 -> periodic 55_2 session flow."""
    responses = context.messages.subscribe(max_queue_size=50)
    try:
        await context.socket.send_xt_message(18, "55_9", {"platformId": 1})
        try:
            response = await responses.wait_for(
                lambda message: str(message.get("_cmd", "")) == "55_9",
                timeout=timeout,
            )
        except asyncio.TimeoutError as exc:
            raise ConnectionError("等待会话响应 55_9 超时") from exc
        if response.get("msg"):
            raise ConnectionError(f"服务器返回 55_9：{response['msg']}")
        if "r" in response and response.get("r") != 1:
            raise ConnectionError(f"服务器返回 55_9.r={response.get('r')!r}")

        await context.socket.send_xt_message(18, "55_1", {})
        try:
            response = await responses.wait_for(
                lambda message: str(message.get("_cmd", "")) == "55_1",
                timeout=timeout,
            )
        except asyncio.TimeoutError as exc:
            raise ConnectionError("等待会话响应 55_1 超时") from exc
        if response.get("msg"):
            raise ConnectionError(f"服务器返回 55_1：{response['msg']}")
        session_time = response.get("time")
        if (
            isinstance(session_time, bool)
            or not isinstance(session_time, int)
            or session_time < 0
        ):
            raise ConnectionError(f"55_1.time 必须是非负整数：{session_time!r}")
        context.session_clock.start(session_time)
    finally:
        responses.close()


async def initialize_player_and_session_burst(
    context: AppContext, timeout: float = 15.0
) -> None:
    """Send all 7 post-login init messages with 0ms delay and wait for all replies."""
    responses = context.messages.subscribe(max_queue_size=300)
    try:
        login_response = getattr(context.socket, "login_response", {})
        last_login_time = int(login_response.get("lastLoginTime", 0) or 0)
        init_packets = (
            (1, "getCurrentTime", {}),
            (9, "11_1", {}),
            (
                1,
                "getStartInfo",
                {
                    "firstLogin": last_login_time < 0,
                    "lastLoginTime": last_login_time,
                },
            ),
            (13, "1101", {}),
            (13, "1212", {}),
            (18, "55_9", {"platformId": 1}),
            (18, "55_1", {}),
        )
        for ext_id, command, params in init_packets:
            await context.socket.send_xt_message(ext_id, command, params)

        expected = {
            "getCurrentTime",
            "11_1r",
            "getStartInfo",
            "2101",
            "2212",
            "55_9",
            "55_1",
        }
        seen: dict[str, dict] = {}
        deadline = asyncio.get_running_loop().time() + timeout
        while len(seen) < len(expected):
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                missing = "、".join(sorted(expected - set(seen)))
                raise ConnectionError(f"等待玩家初始化响应超时：{missing}")
            try:
                response = await responses.wait_for(
                    lambda message: (
                        str(message.get("_cmd", "")) in expected
                        and str(message.get("_cmd", "")) not in seen
                    ),
                    timeout=remaining,
                )
            except asyncio.TimeoutError as exc:
                missing = "、".join(sorted(expected - set(seen)))
                raise ConnectionError(f"等待玩家初始化响应超时：{missing}") from exc
            cmd = str(response.get("_cmd", ""))
            if response.get("msg"):
                raise ConnectionError(f"服务器返回 {cmd}：{response['msg']}")
            if cmd == "55_9" and "r" in response and response.get("r") != 1:
                raise ConnectionError(f"服务器返回 55_9.r={response.get('r')!r}")
            seen[cmd] = response

        session_time = seen["55_1"].get("time")
        if (
            isinstance(session_time, bool)
            or not isinstance(session_time, int)
            or session_time < 0
        ):
            raise ConnectionError(f"55_1.time 必须是非负整数：{session_time!r}")
        context.session_clock.start(session_time)
    finally:
        responses.close()


async def _run_player_initialization(
    context: AppContext, timeout: float
) -> None:
    context.log("正在初始化玩家资料")
    try:
        config = getattr(context, "config", None)
        use_burst = True if not isinstance(config, dict) else config.get("burst_init", True)
        if use_burst:
            await initialize_player_and_session_burst(context, timeout=timeout)
        else:
            await initialize_player_context(context, timeout=timeout)
            await initialize_session_clock(context, timeout=timeout)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        context.player_initialization_error = str(exc)
        context.log(f"玩家资料初始化失败：{exc}")
        logger.warning("player initialization failed: %s", exc)
    else:
        context.player_initialized = True
        context.player_initialization_error = ""
        context.log("玩家资料已就绪；尚未进入房间")
        logger.info("player initialization completed")


def start_player_initialization(
    context: AppContext, timeout: float = 15.0
) -> None:
    context.player_initialization_task = asyncio.create_task(
        _run_player_initialization(context, timeout),
        name="player-context-initialization",
    )


def _resolve_parallel_tcp_target(config: dict) -> tuple[str, int] | None:
    host = config.get("zone_host")
    port = int(config.get("zone_flash_port") or 0)
    if host and port > 0:
        return str(host), port
    return cached_zone_endpoint(int(config.get("zone_index", 1)))


async def open_context(config: dict) -> AppContext:
    preconnected: GameSocket | None = config.get("preconnected_socket")
    parallel_task: asyncio.Task[GameSocket | None] | None = None
    want_parallel = bool(config.get("parallel_tcp") or config.get("fast_login"))
    if preconnected is None and want_parallel:
        endpoint = _resolve_parallel_tcp_target(config)
        if endpoint is not None:
            host, port = endpoint
            parallel_task = asyncio.create_task(
                preconnect_tcp(
                    host,
                    port,
                    timeout=float(config.get("timeout", 2)),
                    **({"network_mode": config["network_mode"]} if config.get("network_mode") in {"system", "proxy"} else {}),
                    **({"proxy_url": config["proxy_url"]} if config.get("proxy_url") else {}),
                ),
                name="parallel-game-tcp-preconnect",
            )

    try:
        result, zone = await authenticate(config)
        if parallel_task is not None:
            try:
                preconnected = await parallel_task
            except asyncio.CancelledError:
                raise
            except Exception:
                preconnected = None
            finally:
                parallel_task = None
    except BaseException:
        if parallel_task is not None:
            parallel_task.cancel()
            try:
                speculative = await parallel_task
            except BaseException:
                speculative = None
            if speculative is not None:
                await speculative.close()
        if preconnected is not None:
            await preconnected.close()
        raise

    socket = await login_and_connect(
        zone,
        result.user_id,
        result.session_id,
        timeout=float(config.get("timeout", 2)),
        tcp_retry_window=10.0,
        **({"single_attempt": True} if config.get("login_once") else {}),
        **({"network_mode": config["network_mode"]} if config.get("network_mode") in {"system", "proxy"} else {}),
        **({"proxy_url": config["proxy_url"]} if config.get("proxy_url") else {}),
        **({"preconnected_socket": preconnected} if preconnected is not None else {}),
    )
    if socket is None:
        raise ConnectionError("游戏长连接登录失败")

    router = MessageRouter(socket)
    context = AppContext(config, result, zone, socket, router)
    router.start()
    start_player_initialization(
        context, timeout=float(config.get("timeout", 15))
    )
    return context
