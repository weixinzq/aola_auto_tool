"""
login.py — HTTP 登录、响应解析和服务器列表模型
"""
from __future__ import annotations
import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
import json
import os
from pathlib import Path
import re
import socket as socket_mod
import ssl
import time
from typing import Optional
import urllib.parse
import xml.etree.ElementTree as ET
import zlib
import aiohttp
from aiohttp_socks import ProxyConnectionError, ProxyError, ProxyTimeoutError

from src.config import PROJECT_ROOT, load_user_config, default_config


def is_captcha_page(text: str) -> bool:
    """Recognize a login challenge response from its content."""
    text = text.lower()
    return any(marker in text for marker in ("tcaptcha.js", "tencentcaptcha", "/wafcaptcha"))


@dataclass
class ServerEndpoint:
    server_index: int
    host: str
    flash_port: int
    h5_port: int
    domain: str = ""


def parse_server_list(text: str) -> list[ServerEndpoint]:
    servers = []
    for index, entry in enumerate(text.split(";")):
        parts = entry.strip().split(":")
        if len(parts) != 4:
            continue
        try:
            servers.append(ServerEndpoint(index, parts[0], int(parts[1]), int(parts[2]), parts[3]))
        except ValueError:
            continue
    return servers


@dataclass
class ZoneData:
    zone_index: int
    zone_name: str
    host: str
    port: int
    flash_port: int = 0
    user_num: int = 0
    is_new: bool = False
    is_hot: bool = False
    domain: str = ""
    server_index: int = -1


@dataclass
class LoginResult:
    success: bool
    user_id: str = ""
    duoduo_id: str = ""
    session_id: str = ""
    zone_list: list[ZoneData] = field(default_factory=list)
    error_msg: str = ""
    blocked_reason: str = ""
    server_list: list[ServerEndpoint] = field(default_factory=list)
    http_stage: str = ""
    http_status: int | None = None
    retry_after: float = 0.0


class LoginBlockedError(ConnectionError):
    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class RoleInfo:
    char_id: int
    user_id: str
    nickname: str


def _get_element_text(element, key: str) -> str:
    children = element.findall(key)
    if not children:
        return ""
    child = children[0]
    text = child.text
    if text is None:
        text = ''.join(child.itertext()).strip()
    return text or ""


def md5_password(password: str) -> str:
    return hashlib.md5(password.encode('utf-8')).hexdigest()


def parse_role_response(text: str) -> list[RoleInfo]:
    roles: list[RoleInfo] = []
    seen_char_ids: set[int] = set()
    for index, raw_role in enumerate(text.split("|"), start=1):
        raw_role = raw_role.strip()
        if not raw_role:
            continue
        parts = raw_role.split(",", 3)
        if len(parts) < 3:
            raise ValueError(f"角色列表第 {index} 项格式错误")
        try:
            char_id = int(parts[0])
        except ValueError as exc:
            raise ValueError(f"角色列表第 {index} 项 charId 无效") from exc
        user_id = parts[1].strip()
        nickname = parts[2].strip()
        if char_id < 0 or not user_id or not nickname:
            raise ValueError(f"角色列表第 {index} 项字段无效")
        if char_id in seen_char_ids:
            raise ValueError(f"角色列表包含重复 charId={char_id}")
        seen_char_ids.add(char_id)
        roles.append(RoleInfo(char_id, user_id, nickname))
    if not roles:
        raise ValueError("账号没有可用角色")
    return roles


def select_role(roles: list[RoleInfo], char_id: int) -> RoleInfo:
    role = next((item for item in roles if item.char_id == char_id), None)
    if role is None:
        available = "、".join(str(item.char_id) for item in roles)
        raise ValueError(f"配置的 charId={char_id} 不存在；可用值：{available}")
    return role


def build_login_params(account: str, password: str, char_id: int) -> dict[str, str]:
    return {
        "account": account,
        "password": md5_password(password),
        "charId": str(char_id),
        "logintype": "",
        "wyToken": "",
        "fromurl": "",
        "webSite": "",
        "token": "",
        "cookieId": "",
        "pi": "",
        "sessionId": "",
        "content": "",
    }


def validate_game_login(result: LoginResult, account: str, role: Optional[RoleInfo] = None) -> None:
    if not result.success:
        if result.blocked_reason:
            raise LoginBlockedError(result.blocked_reason, result.error_msg)
        raise ValueError(result.error_msg)
    if result.duoduo_id != account:
        raise ValueError("游戏登录响应的账号与当前账号不匹配")
    if not result.session_id or not result.user_id:
        raise ValueError("游戏登录响应缺少 sid 或角色 ID")
    if role is not None and result.user_id != role.user_id:
        raise ValueError(f"角色校验失败：charId={role.char_id} 的 userId 不匹配")


def parse_login_response(xml_text: str) -> LoginResult:
    try:
        root = ET.fromstring(xml_text)
        result_code = _get_element_text(root, "c")

        if result_code != "ok":
            error_msgs = {
                "freeze": "账号异常，已被冻结！",
                "error": "网络或服务器发生错误",
                "invalid": "用户名或密码错误！",
                "busy": "服务器繁忙",
                "maintain": "系统维护中",
            }
            return LoginResult(
                success=False,
                error_msg=error_msgs.get(result_code, f"Error:{result_code}"),
                blocked_reason="服务器返回 IP 登录限制" if result_code == "ip_limit" else "",
            )

        duoduo_id = _get_element_text(root, "d") or _get_element_text(root, "ddid")
        player_id = _get_element_text(root, "u")
        session_id = _get_element_text(root, "sid")

        svr_text = _get_element_text(root, "svr")
        zn_text = _get_element_text(root, "zn")

        server_list = parse_server_list(svr_text)
        servers_by_index = {server.server_index: server for server in server_list}
        zone_info_list = [z for z in zn_text.split(";") if z.strip()]

        zone_list = []
        for zone_info in zone_info_list:
            parts = zone_info.split("/")
            if len(parts) < 5:
                continue
            zone_names = parts[0].split(" ")
            zone_index = int(zone_names[0])
            server_idx = int(parts[1])
            if server_idx not in servers_by_index:
                continue
            server = servers_by_index[server_idx]
            host, flash_port, h5_port, domain = server.host, server.flash_port, server.h5_port, server.domain
            if flash_port <= 0 and h5_port <= 0:
                continue
            if zone_index >= 100000:
                continue
            zone_list.append(ZoneData(
                zone_index=zone_index,
                zone_name=zone_names[1] if len(zone_names) > 1 else "",
                host=host,
                port=h5_port,
                flash_port=flash_port,
                user_num=int(parts[6]) if len(parts) > 6 and parts[6].replace('-', '').strip() else 0,
                is_new=parts[3] == "1" if len(parts) > 3 else False,
                is_hot=parts[4] == "1" if len(parts) > 4 else False,
                domain=domain,
                server_index=server_idx,
            ))

        zone_list.sort(key=lambda z: z.user_num)

        return LoginResult(
            success=True,
            user_id=player_id,
            duoduo_id=duoduo_id,
            session_id=session_id,
            zone_list=zone_list,
            server_list=server_list,
        )
    except ET.ParseError as e:
        return LoginResult(success=False, error_msg=f"XML parse error: {e}")


def _save_login_failure(stage, request_url, response, body, error, account, password, diagnostic_dir=None):
    def redact(text):
        for value in (md5_password(password), urllib.parse.quote_plus(password), password, account):
            if value:
                text = text.replace(value, "[REDACTED]")
        text = re.sub(
            r"(<(?:sid|token|sessionId|password|loginkey)\b[^>]*>).*?(</(?:sid|token|sessionId|password|loginkey)\s*>)",
            r"\1[REDACTED]\2", text, flags=re.IGNORECASE | re.DOTALL,
        )
        return re.sub(
            r'''(["']?\b(?:sid|token|session_?id|password|pwd|wyToken|loginkey)["']?\s*[:=]\s*["']?)[^"'\s<>&;,}]+''',
            r"\1[REDACTED]", text, flags=re.IGNORECASE,
        )

    def safe_url(url):
        parts = urllib.parse.urlsplit(str(url))
        return redact(urllib.parse.urlunsplit((
            parts.scheme, parts.netloc.rsplit("@", 1)[-1], parts.path, "", "",
        )))

    text = body.decode("utf-8", errors="replace")
    markers = [marker for marker in ("TCaptcha.js", "TencentCaptcha", "/WafCaptcha")
               if marker.lower() in text.lower()]
    status = response.status if response is not None else None
    if markers:
        analysis = "疑似 WAF 人机验证页面（检测到腾讯验证码标记）"
    elif status == 429:
        analysis = "HTTP 429：请求受到限流"
    elif re.search(r"<!doctype\s+html|<html\b|<script\b", text, re.IGNORECASE):
        analysis = "收到 HTML/脚本页面，而非预期的登录数据"
    elif status is not None and status >= 400:
        analysis = f"HTTP {status}：请求失败"
    else:
        analysis = "角色查询或登录失败，详见错误与响应正文"
    now = datetime.now(timezone.utc)
    output_dir = Path(diagnostic_dir) if diagnostic_dir is not None else (Path(os.environ["AOLA_DIAGNOSTIC_DIR"]) if os.environ.get("AOLA_DIAGNOSTIC_DIR") else PROJECT_ROOT / "evidence" / "login-failures")
    name = f"{now.strftime('%Y%m%dT%H%M%S%fZ')}-{stage}"
    metadata_path = output_dir / f"{name}.json"
    body_path = output_dir / f"{name}.response.txt"
    metadata = {
        "captured_at_utc": now.isoformat(),
        "stage": stage,
        "method": "POST",
        "request_url": safe_url(request_url),
        "final_url": safe_url(response.url) if response is not None else None,
        "http_status": status,
        "content_type": response.headers.get("Content-Type", "") if response is not None else "",
        "retry_after": response.headers.get("Retry-After", "") if response is not None else "",
        "redirects": [
            {"status": item.status, "url": safe_url(item.url)}
            for item in response.history
        ] if response is not None else [],
        "body_bytes": len(body),
        "response_file": body_path.name,
        "response_redacted": True,
        "analysis": analysis,
        "captcha_markers": markers,
        "error": redact(error),
    }
    try:
        output_dir.mkdir(parents=True, exist_ok=True)
        body_path.write_text(redact(text), encoding="utf-8")
        metadata_path.write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")
    except OSError as exc:
        return f"{redact(error)}；诊断保存失败：{exc}"
    return f"{redact(error)}；{analysis}；诊断文件：{metadata_path}"


class _PrewarmFallback(Exception):
    """Internal signal to fall back to a fresh aiohttp request."""


class _CaseInsensitiveHeaders:
    def __init__(self, pairs: list[tuple[str, str]]):
        self._items: dict[str, str] = {}
        for key, value in pairs:
            self._items[key.lower()] = value

    def get(self, key: str, default: str = "") -> str:
        return self._items.get(key.lower(), default)


class _SimpleHttpResponse:
    def __init__(self, url: str, status: int, headers: _CaseInsensitiveHeaders):
        self.url = url
        self.status = status
        self.headers = headers
        self.history: tuple = ()


def _enable_tcp_nodelay(writer: asyncio.StreamWriter) -> None:
    if not isinstance(writer, asyncio.StreamWriter):
        return
    raw_sock = writer.get_extra_info("socket")
    if raw_sock is not None:
        try:
            raw_sock.setsockopt(socket_mod.IPPROTO_TCP, socket_mod.TCP_NODELAY, 1)
        except OSError:
            pass


def _parse_http_endpoint(url: str) -> tuple[str, str, int, str]:
    parsed = urllib.parse.urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError(f"不支持的 HTTP 登录地址：{url}")
    port = parsed.port or (443 if scheme == "https" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    return scheme, parsed.hostname, port, path


@dataclass
class PrewarmedHttpConnection:
    """Pure TCP(+TLS) pre-handshaked socket with zero HTTP bytes sent before trigger."""

    url: str
    scheme: str
    host: str
    port: int
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    created_at: float
    proxy_url: Optional[str] = None
    network_mode: str = "legacy"
    _used: bool = False

    def is_usable(
        self,
        url: str,
        *,
        max_age: float = 15.0,
        proxy_url: Optional[str] = None,
        network_mode: Optional[str] = None,
    ) -> bool:
        if self._used or self.writer.is_closing() or self.reader.at_eof():
            return False
        transport = getattr(self.writer, "transport", None)
        if transport is not None and transport.is_closing():
            return False
        if (time.monotonic() - self.created_at) > max_age:
            return False
        if proxy_url != self.proxy_url:
            return False
        if network_mode is not None and network_mode != self.network_mode:
            return False
        try:
            scheme, host, port, _ = _parse_http_endpoint(url)
        except ValueError:
            return False
        return (scheme, host, port) == (self.scheme, self.host, self.port)

    async def close(self) -> None:
        self._used = True
        if not self.writer.is_closing():
            self.writer.close()
        try:
            await self.writer.wait_closed()
        except Exception:
            pass


async def prewarm_login_tls(
    login_url: Optional[str] = None,
    *,
    timeout: float = 10.0,
    proxy_url: Optional[str] = None,
    network_mode: str = "legacy",
    ssl_context: Optional[ssl.SSLContext] = None,
) -> PrewarmedHttpConnection:
    """Open a pure TCP+TLS connection to ``login_url`` without sending any HTTP request."""
    conf = {} if network_mode in {"system", "proxy"} else load_user_config()
    if network_mode == "proxy" and not proxy_url:
        raise ValueError("独立代理模式必须指定代理地址")
    target_url = login_url or conf.get("login_url", default_config()["login_url"])
    scheme, host, port, _ = _parse_http_endpoint(target_url)

    from src.network.proxy import process_proxy, proxy_socket

    effective_proxy = (
        None if network_mode == "system"
        else proxy_url if network_mode == "proxy"
        else (proxy_url or process_proxy())
    )
    tls_ctx = (ssl_context or ssl.create_default_context()) if scheme == "https" else None
    server_hostname = host if tls_ctx is not None else None

    if effective_proxy:
        raw_sock = await proxy_socket(effective_proxy, host, port, timeout)
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(sock=raw_sock, ssl=tls_ctx, server_hostname=server_hostname),
                timeout=timeout,
            )
        except BaseException:
            raw_sock.close()
            raise
    else:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=tls_ctx, server_hostname=server_hostname),
            timeout=timeout,
        )
    _enable_tcp_nodelay(writer)
    return PrewarmedHttpConnection(
        url=target_url,
        scheme=scheme,
        host=host,
        port=port,
        reader=reader,
        writer=writer,
        created_at=time.monotonic(),
        proxy_url=effective_proxy,
        network_mode=network_mode,
    )


async def _read_chunked_body(reader: asyncio.StreamReader) -> bytes:
    chunks: list[bytes] = []
    while True:
        size_line = await reader.readline()
        if not size_line:
            raise aiohttp.ClientError("Chunked HTTP response truncated")
        size_token = size_line.split(b";", 1)[0].strip()
        chunk_size = int(size_token, 16)
        if chunk_size == 0:
            while True:
                trailer = await reader.readline()
                if trailer in (b"", b"\r\n", b"\n"):
                    break
            break
        chunks.append(await reader.readexactly(chunk_size))
        crlf = await reader.readexactly(2)
        if crlf != b"\r\n":
            raise aiohttp.ClientError("Invalid chunk delimiter in HTTP response")
    return b"".join(chunks)


def _decode_http_body(body: bytes, encoding: str) -> bytes:
    enc = encoding.strip().lower()
    if not enc or enc == "identity":
        return body
    if enc == "gzip":
        return zlib.decompress(body, 16 + zlib.MAX_WBITS)
    if enc == "deflate":
        try:
            return zlib.decompress(body)
        except zlib.error:
            return zlib.decompress(body, -zlib.MAX_WBITS)
    return body


async def _post_over_prewarmed(
    conn: PrewarmedHttpConnection,
    url: str,
    params: dict[str, str],
    headers: dict[str, str],
    timeout: float,
) -> tuple[_SimpleHttpResponse, bytes]:
    conn._used = True
    scheme, host, port, path = _parse_http_endpoint(url)
    default_port = 443 if scheme == "https" else 80
    host_header = host if port == default_port else f"{host}:{port}"
    body_bytes = urllib.parse.urlencode(params).encode("utf-8")

    request_lines = [
        f"POST {path} HTTP/1.1",
        f"Host: {host_header}",
        f"Content-Length: {len(body_bytes)}",
        "Accept-Encoding: identity",
        "Connection: close",
    ]
    for key, value in headers.items():
        if key.lower() not in {"host", "content-length", "connection", "accept-encoding"}:
            request_lines.append(f"{key}: {value}")
    raw_request = ("\r\n".join(request_lines) + "\r\n\r\n").encode("ascii") + body_bytes

    try:
        async with asyncio.timeout(timeout):
            try:
                conn.writer.write(raw_request)
                await conn.writer.drain()
                status_line = await conn.reader.readline()
            except (ConnectionResetError, BrokenPipeError, OSError) as exc:
                raise _PrewarmFallback(f"prewarmed write/status failed: {exc}") from exc

            if not status_line:
                raise _PrewarmFallback("prewarmed connection closed before status line")

            parts = status_line.decode("iso-8859-1", errors="replace").strip().split(" ", 2)
            if len(parts) < 2 or not parts[0].upper().startswith("HTTP/"):
                raise aiohttp.ClientError(f"Invalid HTTP status line: {status_line!r}")
            status = int(parts[1])

            header_pairs: list[tuple[str, str]] = []
            while True:
                line = await conn.reader.readline()
                if line in (b"", b"\r\n", b"\n"):
                    break
                decoded = line.decode("iso-8859-1", errors="replace").strip()
                if ":" in decoded:
                    k, v = decoded.split(":", 1)
                    header_pairs.append((k.strip(), v.strip()))
            resp_headers = _CaseInsensitiveHeaders(header_pairs)

            if status in {301, 302, 303, 307, 308}:
                raise _PrewarmFallback(f"HTTP {status} redirect requires aiohttp")

            transfer_encoding = resp_headers.get("transfer-encoding").lower()
            content_length = resp_headers.get("content-length")
            if "chunked" in transfer_encoding:
                body = await _read_chunked_body(conn.reader)
            elif content_length:
                body = await conn.reader.readexactly(int(content_length))
            else:
                body = await conn.reader.read()

            body = _decode_http_body(body, resp_headers.get("content-encoding"))
            return _SimpleHttpResponse(url, status, resp_headers), body
    finally:
        await conn.close()


async def http_login(
    account: str,
    password: str,
    char_id: int = 0,
    login_url: Optional[str] = None,
    register_url: Optional[str] = None,
    browser_verification: bool = False,
    timeout: Optional[float] = None,
    proxy_url: Optional[str] = None,
    network_mode: str = "legacy",
    diagnostic_dir: Optional[str] = None,
    *,
    skip_role_query: bool = False,
    concurrent_role_query: bool = False,
    expected_user_id: Optional[str] = None,
    prewarmed_connection: Optional[PrewarmedHttpConnection] = None,
) -> LoginResult:
    """Query the configured role and perform HTTP login.

    Optional Tier-2 optimizations:
    - ``skip_role_query=True``: skips the extra ``newRegister.jsp`` round trip.
    - ``concurrent_role_query=True``: runs role query and login in parallel.
    - ``prewarmed_connection``: reuses a pure TCP(+TLS) pre-handshaked socket for ``login_url``.
    """
    conf = {} if network_mode in {"system", "proxy"} else load_user_config()
    if network_mode == "proxy" and not proxy_url:
        if prewarmed_connection is not None:
            await prewarmed_connection.close()
        raise ValueError('独立代理模式必须指定代理地址')
    total_timeout = float(timeout if timeout is not None else conf.get("timeout", 30))
    request_timeout = aiohttp.ClientTimeout(total=total_timeout)
    if login_url is None:
        login_url = conf.get("login_url", default_config()["login_url"])
    if register_url is None:
        register_url = conf.get(
            "register_url", default_config()["register_url"]
        )
    if isinstance(char_id, bool) or not isinstance(char_id, int) or char_id < 0:
        if prewarmed_connection is not None:
            await prewarmed_connection.close()
        return LoginResult(success=False, error_msg="charId 必须是非负整数")

    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Origin": "https://aola.100bt.com",
        "Referer": "https://aola.100bt.com/",
    }

    stage = "login" if skip_role_query else "role_query"
    request_url = login_url if skip_role_query else register_url
    response = None
    response_body = b""
    try:
        from src.network.proxy import process_proxy, proxy_connector
        effective_proxy = (None if network_mode == "system" else proxy_url if network_mode == "proxy"
                           else (proxy_url or process_proxy()))
        session_options = {"connector": proxy_connector(effective_proxy)} if effective_proxy else {}
        if network_mode in {"system", "proxy"}:
            session_options["trust_env"] = False

        login_params = build_login_params(account, password, char_id)

        async def post_with_session(session, url, params, name):
            nonlocal stage, request_url, response, response_body
            stage, request_url, response, response_body = name, url, None, b""
            async with session.post(url, data=urllib.parse.urlencode(params),
                                    headers=headers, timeout=request_timeout) as resp:
                response = resp
                response_body = await resp.read()
                resp.raise_for_status()
                return response_body.decode("utf-8", errors="replace")

        async def post_login(session=None):
            nonlocal stage, request_url, response, response_body
            if prewarmed_connection is not None and prewarmed_connection.is_usable(
                login_url, proxy_url=effective_proxy, network_mode=network_mode
            ):
                stage, request_url, response, response_body = "login", login_url, None, b""
                try:
                    simple_resp, body = await _post_over_prewarmed(
                        prewarmed_connection, login_url, login_params, headers, total_timeout
                    )
                    response = simple_resp
                    response_body = body
                    if simple_resp.status >= 400:
                        raise aiohttp.ClientError(f"HTTP {simple_resp.status}")
                    return body.decode("utf-8", errors="replace")
                except _PrewarmFallback:
                    pass
            if session is not None:
                return await post_with_session(session, login_url, login_params, "login")
            async with aiohttp.ClientSession(**session_options) as fresh_session:
                return await post_with_session(fresh_session, login_url, login_params, "login")

        if skip_role_query:
            login_text = await post_login()
            result = parse_login_response(login_text)
            validate_game_login(result, account, None)
            if expected_user_id is not None and result.user_id != str(expected_user_id):
                raise ValueError(f"角色校验失败：charId={char_id} 的 userId 不匹配")
        elif concurrent_role_query:
            async with aiohttp.ClientSession(**session_options) as session:
                role_task = asyncio.create_task(
                    post_with_session(session, register_url, {"type": "query_role_info", "duoduoId": account}, "role_query")
                )
                login_task = asyncio.create_task(post_login(session))
                try:
                    role_text, login_text = await asyncio.gather(role_task, login_task)
                except BaseException:
                    for pending in (role_task, login_task):
                        if not pending.done():
                            pending.cancel()
                    await asyncio.gather(role_task, login_task, return_exceptions=True)
                    raise
            role = select_role(parse_role_response(role_text), char_id)
            result = parse_login_response(login_text)
            validate_game_login(result, account, role)
        else:
            async with aiohttp.ClientSession(**session_options) as session:
                role_text = await post_with_session(session, register_url, {"type": "query_role_info", "duoduoId": account}, "role_query")
                role = select_role(parse_role_response(role_text), char_id)
                result = parse_login_response(await post_login(session))
                validate_game_login(result, account, role)
    except LoginBlockedError as e:
        result = LoginResult(success=False, error_msg=str(e), blocked_reason=e.reason)
    except ValueError as e:
        result = LoginResult(success=False, error_msg=str(e))
    except aiohttp.ClientError as e:
        result = LoginResult(success=False, error_msg=f"HTTP error: {e}")
    except (ProxyConnectionError, ProxyError, ProxyTimeoutError) as e:
        result = LoginResult(success=False, error_msg=f"Proxy error: {e}")
    except asyncio.TimeoutError:
        result = LoginResult(success=False, error_msg="Login request timed out")
    finally:
        if prewarmed_connection is not None:
            await prewarmed_connection.close()
    result.http_stage = stage
    result.http_status = response.status if response is not None else None
    if not result.success:
        status = response.status if response is not None else None
        if status in (403, 429):
            result.blocked_reason = f"HTTP {status}：服务器拒绝继续登录"
        elif is_captcha_page(response_body.decode("utf-8", errors="replace")):
            result.blocked_reason = "登录需要人机验证"
        result.error_msg = _save_login_failure(
            stage, request_url, response, response_body, result.error_msg, account, password,
            **({"diagnostic_dir": diagnostic_dir} if diagnostic_dir is not None else {}),
        )
        if result.blocked_reason and response is not None:
            retry_after = response.headers.get("Retry-After", "")
            try:
                result.retry_after = max(0.0, float(int(retry_after)))
            except (ValueError, OverflowError):
                try:
                    deadline = parsedate_to_datetime(retry_after)
                    result.retry_after = max(0.0, (deadline - datetime.now(timezone.utc)).total_seconds())
                except (ValueError, TypeError, OverflowError):
                    pass
    return result
