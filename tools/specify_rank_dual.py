"""Dual-account honor leaderboard CLI: 1 query account + 1 idle main registrar."""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.specify_rank import (  # noqa: E402
    QUERY,
    REGISTER,
    parse_total,
    valid_query_reply,
)
from src.accounts.session import open_context  # noqa: E402
from src.service.runtime import Redactor, account_identity  # noqa: E402
from src.service.secrets import SecretBox  # noqa: E402

EXT_ID = 42
MIN_INTERVAL_MS = 200
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "service" / "service.sqlite3"


def scrub_value(redactor: Redactor | None, value: Any) -> Any:
    if redactor is None:
        return value
    if isinstance(value, dict):
        return {str(k): scrub_value(redactor, v) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub_value(redactor, item) for item in value]
    if isinstance(value, str):
        return redactor.clean(value)
    return value


def load_dual_account_configs(
    db_path: Path,
    main_label: str,
    query_label: str,
    redactor: Redactor,
    *,
    proxy_url: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Load and decrypt 1 main account and 1 distinct query account (read-only)."""
    main_label = main_label.strip()
    query_label = query_label.strip()
    if not main_label or not query_label:
        raise ValueError("主账号和查询账号的 label 均不能为空")
    if main_label == query_label:
        raise ValueError("双账号分离模式要求主账号与查询账号使用不同的 label")

    resolved_db = Path(db_path).resolve()
    if not resolved_db.exists():
        raise FileNotFoundError(f"数据库文件不存在：{resolved_db}")

    found: dict[str, tuple[str, dict[str, Any]]] = {}
    with contextlib.closing(
        sqlite3.connect(f"file:{resolved_db}?mode=ro", uri=True)
    ) as conn:
        for account_id, raw_config in conn.execute("select account_id, config from accounts"):
            cfg = json.loads(raw_config)
            label = cfg.get("label")
            if label in {main_label, query_label}:
                found[label] = (account_id, cfg)

    missing = [label for label in (main_label, query_label) if label not in found]
    if missing:
        raise ValueError(f"数据库中未找到账号：{', '.join(missing)}")

    main_id, main_cfg = found[main_label]
    query_id, query_cfg = found[query_label]
    if main_id == query_id or account_identity(main_cfg) == account_identity(query_cfg):
        raise ValueError("主账号与查询账号不能是同一个底层登录账号")

    secrets = SecretBox(resolved_db.parent)

    def prepare(cfg: dict[str, Any]) -> dict[str, Any]:
        item = dict(cfg)
        redactor.collect(item)
        if isinstance(item.get("password"), str):
            item["password"] = secrets.decrypt(item["password"])
        redactor.collect(item)
        item.pop("proxy_url", None)
        if proxy_url:
            redactor.add(proxy_url)
            item["network_mode"] = "proxy"
            item["proxy_url"] = proxy_url
        else:
            item["network_mode"] = "system"
        item["browser_verification"] = False
        item["login_once"] = True
        item["timeout"] = 15.0
        return item

    return prepare(main_cfg), prepare(query_cfg)


class DualAccountRankCoordinator:
    """Coordinate 1 polling account and 1 idle main registrar in one event loop."""

    def __init__(
        self,
        main_ctx: Any,
        query_ctx: Any,
        *,
        petid: int,
        index: int,
        rank: int,
        interval_ms: int = MIN_INTERVAL_MS,
        timeout: float = 300.0,
        register_timeout: float = 15.0,
        ignore_overshoot: bool = False,
        dry_run: bool = False,
        redactor: Redactor | None = None,
    ) -> None:
        if type(petid) is not int or petid <= 0:
            raise ValueError("petid 必须是正整数")
        if type(index) is not int or index < 0:
            raise ValueError("index 必须是非负整数")
        if type(rank) is not int or rank < 1:
            raise ValueError("rank 必须是正整数")
        if type(interval_ms) is not int or interval_ms < MIN_INTERVAL_MS:
            raise ValueError(f"interval_ms 必须是 >= {MIN_INTERVAL_MS} 的整数")
        if timeout <= 0:
            raise ValueError("timeout 必须大于 0")
        if register_timeout <= 0:
            raise ValueError("register_timeout 必须大于 0")

        self.main_ctx = main_ctx
        self.query_ctx = query_ctx
        self.petid = petid
        self.index = index
        self.rank = rank
        self.target_total = rank - 1
        self.interval_s = interval_ms / 1000.0
        self.timeout = timeout
        self.register_timeout = register_timeout
        self.ignore_overshoot = ignore_overshoot
        self.dry_run = dry_run
        self.redactor = redactor

    async def run(self) -> dict[str, Any]:
        await asyncio.gather(
            self.main_ctx.wait_for_player_initialization(),
            self.query_ctx.wait_for_player_initialization(),
        )

        stop_event = asyncio.Event()
        triggered = False
        status = "running"
        observed_total: int | None = None
        last_total: int | None = None
        queries_sent = 0
        valid_replies = 0
        trigger_perf: float | None = None
        trigger_to_send_ms: float | None = None
        register_rtt_ms: float | None = None
        register_reply: dict[str, Any] | None = None
        register_task: asyncio.Task[None] | None = None

        async def _send_register() -> None:
            nonlocal status, trigger_to_send_ms, register_rtt_ms, register_reply
            self.main_ctx.assert_automation_allowed()
            if not self.main_ctx.socket.connected:
                raise ConnectionError("主账号连接已断开，无法发送登记")

            with self.main_ctx.messages.subscribe() as sub:
                send_start = time.perf_counter()
                if trigger_perf is not None:
                    trigger_to_send_ms = round((send_start - trigger_perf) * 1000.0, 3)
                await self.main_ctx.socket.send_xt_message(
                    EXT_ID,
                    REGISTER,
                    {"petId": self.petid, "index": self.index},
                )
                try:
                    reply = await sub.wait_for(
                        lambda msg: msg.get("_cmd") == REGISTER,
                        timeout=self.register_timeout,
                    )
                except TimeoutError:
                    status = "register_timeout"
                    return
                register_rtt_ms = round((time.perf_counter() - send_start) * 1000.0, 3)
                register_reply = scrub_value(self.redactor, dict(reply))
                status = "registered"

        def on_query_message(message: dict[str, Any]) -> None:
            nonlocal triggered, status, observed_total, last_total
            nonlocal valid_replies, trigger_perf, register_task
            if not valid_query_reply(message):
                return
            total = parse_total(message.get("total"))
            if total is None:
                return
            valid_replies += 1
            last_total = total
            if triggered or stop_event.is_set():
                return
            if total == self.target_total:
                triggered = True
                observed_total = total
                trigger_perf = time.perf_counter()
                stop_event.set()
                if self.dry_run:
                    status = "dry_run_triggered"
                else:
                    register_task = asyncio.create_task(
                        _send_register(), name="dual-rank-register"
                    )
            elif not self.ignore_overshoot and total >= self.rank:
                observed_total = total
                status = "overshoot"
                stop_event.set()

        async def _poll_loop() -> None:
            nonlocal queries_sent
            start = time.perf_counter()
            step_index = 0
            while not stop_event.is_set():
                target = start + step_index * self.interval_s
                rem = target - time.perf_counter()
                if rem > 0:
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=rem)
                        break
                    except TimeoutError:
                        pass
                if stop_event.is_set():
                    break
                self.query_ctx.assert_automation_allowed()
                if not self.query_ctx.socket.connected:
                    raise ConnectionError("查询账号连接已断开")
                await self.query_ctx.socket.send_xt_message(
                    EXT_ID,
                    QUERY,
                    {"start": 0, "index": self.index, "size": 1},
                )
                queries_sent += 1
                step_index += 1

        self.query_ctx.messages.add_observer(on_query_message)
        poller = asyncio.create_task(_poll_loop(), name="dual-rank-poller")
        try:
            stop_waiter = asyncio.create_task(stop_event.wait())
            try:
                done, _ = await asyncio.wait(
                    {poller, stop_waiter},
                    timeout=self.timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done and not stop_event.is_set():
                    status = "timeout"
                    stop_event.set()
                elif poller in done and not poller.cancelled():
                    exc = poller.exception()
                    if exc is not None:
                        raise exc
            finally:
                stop_waiter.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await stop_waiter
        finally:
            stop_event.set()
            poller.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await poller
            self.query_ctx.messages.remove_observer(on_query_message)

        if register_task is not None:
            await register_task

        return {
            "status": status,
            "petid": self.petid,
            "index": self.index,
            "rank": self.rank,
            "target_total": self.target_total,
            "observed_total": observed_total,
            "last_total": last_total,
            "queries_sent": queries_sent,
            "valid_replies": valid_replies,
            "trigger_to_send_ms": trigger_to_send_ms,
            "register_rtt_ms": register_rtt_ms,
            "register_reply": register_reply,
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="双账号分离荣耀榜轮询与登记（1 个查询号 + 1 个空闲待命主号）"
    )
    parser.add_argument("--petid", type=int, required=True, help="登记宠物 petId（正整数）")
    parser.add_argument("--index", type=int, required=True, help="榜单 index（非负整数）")
    parser.add_argument("--rank", type=int, required=True, help="目标名次 rank（正整数，total == rank - 1 触发）")
    parser.add_argument("--main-label", required=True, help="负责登记的主账号 label")
    parser.add_argument("--query-label", required=True, help="负责轮询查询的副账号 label")
    parser.add_argument(
        "--interval-ms",
        type=int,
        default=MIN_INTERVAL_MS,
        help=f"查询号发送间隔毫秒（默认且最小 {MIN_INTERVAL_MS} ms）",
    )
    parser.add_argument("--timeout", type=float, default=300.0, help="轮询总超时秒数（默认 300）")
    parser.add_argument("--register-timeout", type=float, default=15.0, help="主号登记回包超时秒数（默认 15）")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB_PATH, help="service.sqlite3 数据库路径")
    parser.add_argument("--proxy-url", default=None, help="可选 SOCKS5 代理地址，省略则直连")
    parser.add_argument("--ignore-overshoot", action="store_true", help="total >= rank 时不停止继续等待")
    parser.add_argument("--dry-run", action="store_true", help="演练模式：命中后不发送 MostGloriousPMResponder_3")
    parser.add_argument("--output", type=Path, default=None, help="可选 JSON 结果输出路径")
    return parser


async def run_cli(args: argparse.Namespace) -> int:
    redactor = Redactor(None)
    main_cfg, query_cfg = load_dual_account_configs(
        args.db,
        args.main_label,
        args.query_label,
        redactor,
        proxy_url=args.proxy_url,
    )
    main_ctx = None
    query_ctx = None
    try:
        print(
            f"[CONNECT] Connecting main={args.main_label!r} and query={args.query_label!r}..."
        )
        main_ctx, query_ctx = await asyncio.gather(
            open_context(main_cfg),
            open_context(query_cfg),
        )
        redactor.add(main_ctx.login_result.session_id)
        redactor.add(main_ctx.login_result.user_id)
        redactor.add(query_ctx.login_result.session_id)
        redactor.add(query_ctx.login_result.user_id)

        coordinator = DualAccountRankCoordinator(
            main_ctx,
            query_ctx,
            petid=args.petid,
            index=args.index,
            rank=args.rank,
            interval_ms=args.interval_ms,
            timeout=args.timeout,
            register_timeout=args.register_timeout,
            ignore_overshoot=args.ignore_overshoot,
            dry_run=args.dry_run,
            redactor=redactor,
        )
        result = await coordinator.run()
        payload = {
            "main_label": args.main_label,
            "query_label": args.query_label,
            "interval_ms": args.interval_ms,
            "dry_run": args.dry_run,
            **result,
        }
        text = redactor.clean(json.dumps(payload, ensure_ascii=False, indent=2))
        if args.output is not None:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(text, encoding="utf-8")
        print(text)
        return 0 if result["status"] in {"registered", "dry_run_triggered"} else 1
    finally:
        for ctx in (query_ctx, main_ctx):
            if ctx is not None:
                with contextlib.suppress(Exception):
                    await ctx.close()


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return asyncio.run(run_cli(args))


if __name__ == "__main__":
    raise SystemExit(main())
