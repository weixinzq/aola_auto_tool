"""Discovery and validation for selectable interaction scripts."""
from __future__ import annotations

import importlib
import inspect
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Awaitable, Callable

from pydantic import BaseModel

from src.config import RESOURCE_ROOT
from src.messaging.dispatcher import SendResult
from src.network.context import AppContext

ScriptRunner = Callable[[AppContext], Awaitable[None | tuple[SendResult, ...]]]


class ScriptExecutionError(RuntimeError):
    def __init__(self, message: str, send_results: tuple[SendResult, ...], *, step_results=()) -> None:
        super().__init__(message)
        self.send_results = send_results
        self.step_results = step_results


@dataclass(frozen=True)
class InteractionScript:
    module_name: str
    name: str
    description: str
    run: ScriptRunner
    params_schema: dict | None = None


def _load_script(module_name: str) -> InteractionScript:
    module: ModuleType = importlib.import_module(module_name)
    runner = getattr(module, "run", None)
    if runner is None or not inspect.iscoroutinefunction(runner):
        raise TypeError(f"{module_name} 必须提供 async run(context)")
    model = getattr(module, "PARAMS_MODEL", None)
    params_schema = model.model_json_schema() if inspect.isclass(model) and issubclass(model, BaseModel) else None
    return InteractionScript(
        module_name=module_name,
        name=str(getattr(module, "SCRIPT_NAME", module_name.rsplit(".", 1)[-1])),
        description=str(getattr(module, "SCRIPT_DESCRIPTION", "")),
        run=runner,
        params_schema=params_schema,
    )


def script_module_names(directory: Path | None = None):
    scripts_dir = directory or RESOURCE_ROOT / "scripts"
    for path in sorted(scripts_dir.glob("*.py")):
        if (
            path.name == "__init__.py"
            or path.name.startswith("_")
            or path.stem.startswith("test_")
            or path.stem == "verify"
        ):
            continue
        yield f"scripts.{path.stem}"


def discover_scripts(directory: Path | None = None) -> list[InteractionScript]:
    discovered = []
    for module_name in script_module_names(directory):
        try:
            discovered.append(_load_script(module_name))
        except TypeError:
            # Standalone tools such as verify.py are intentionally not shown.
            continue
    return discovered
