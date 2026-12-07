"""Poll the honor leaderboard and register once using the workbench session."""
from __future__ import annotations

import asyncio
import math
from typing import TYPE_CHECKING

from pydantic import BaseModel, Field, ValidationError

if TYPE_CHECKING:
    from src.service.execution import ScriptContext

SCRIPT_NAME = "亚比排名轮询"
SCRIPT_DESCRIPTION = "单账号查询，当 total == rank - 1 时立即发送登记；必填参数 petid、index、rank，可选 interval_ms、timeout、ignore_overshoot。"

QUERY = "MostGloriousPMResponder_8"
REGISTER = "MostGloriousPMResponder_3"


class SpecifyRankParams(BaseModel):
    petid: int = Field(gt=0, strict=True)
    index: int = Field(ge=0, strict=True)
    rank: int = Field(ge=1, strict=True)
    interval_ms: int = Field(default=200, ge=100, strict=True)
    timeout: float = Field(default=300.0, gt=0, allow_inf_nan=False)
    ignore_overshoot: bool = False


PARAMS_MODEL = SpecifyRankParams


def parse_total(value: object) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    return None


def valid_query_reply(message: dict) -> bool:
    return message.get("_cmd") == QUERY and message.get("r") == 1 and parse_total(message.get("total")) is not None


async def run(context: ScriptContext) -> None:
    try:
        params = SpecifyRankParams.model_validate(getattr(context, "params", {}))
    except ValidationError as exc:
        fields = ", ".join(".".join(map(str, error["loc"])) or "params" for error in exc.errors(include_input=False))
        raise ValueError(f"亚比排名轮询参数无效（{fields}），请检查类型与取值范围") from None

    loop = asyncio.get_running_loop()
    deadline = loop.time() + params.timeout
    polling = asyncio.timeout_at(deadline)
    try:
        async with polling:
            await context.wait_for_player_initialization()
            with context.messages.subscribe() as sub:
                while True:
                    context.assert_automation_allowed()
                    started = loop.time()
                    await context.socket.send_xt_message(42, QUERY, {"start": 0, "index": params.index, "size": 1})
                    try:
                        reply = await sub.wait_for(valid_query_reply, timeout=min(5.0, deadline - loop.time()))
                    except TimeoutError:
                        pass
                    else:
                        total = int(reply["total"])
                        if total == params.rank - 1:
                            break
                        if total >= params.rank and not params.ignore_overshoot:
                            context.log(f"已越过目标，total={total} >= rank={params.rank}，停止轮询")
                            return
                    await asyncio.sleep(max(0.0, started + params.interval_ms / 1000 - loop.time()))
    except TimeoutError:
        if polling.expired():
            context.log(f"荣耀榜轮询超时（{params.timeout:g} 秒），未登记")
        raise

    context.assert_automation_allowed()
    with context.messages.subscribe() as sub:
        await context.socket.send_xt_message(42, REGISTER, {"petId": params.petid, "index": params.index})
        try:
            reply = await sub.wait_for(lambda msg: msg.get("_cmd") == REGISTER, timeout=15.0)
        except TimeoutError:
            context.log("登记已发送，等待回包超时（15 秒），结果未知")
            raise
    result = parse_total(reply.get("r"))
    context.log(f"荣耀榜登记收到回包，total={total}，r={result if result is not None else '未知'}")
