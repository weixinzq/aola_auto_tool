"""Copy to a non-underscore filename to register a new script."""

from src.scripting import AppContext

SCRIPT_NAME = "示例脚本"
SCRIPT_DESCRIPTION = "在当前账号会话中执行一个示例步骤。"


async def run(context: AppContext) -> None:
    await context.wait_for_player_initialization()
    context.log("示例步骤完成")
