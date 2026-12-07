# 脚本引擎与游戏业务能力 (`scripting_game.md`)

> **隶属主文档**：[main.md](./main.md)  
> **覆盖路径**：`src/scripting/`, `src/game/`, `scripts/`

---

## 1. 模块职责

提供可组合的自动化脚本框架、可复用的游戏领域能力（战斗、道具、宠物、本地 OCR），以及面向具体活动/日常玩法的专用脚本集合。

---

## 2. 脚本引擎 (`src/scripting/`)

| 文件路径 | 核心类/函数 | 职责说明 |
| :--- | :--- | :--- |
| `src/scripting/__init__.py` | `AppContext`, `MessageSubscription`, `SendMessage`, `SendResult`, `MessageBatchStep`, `ScriptStep`, `InteractionScript`, `ScriptExecutionError`, `execute_steps()`, `execute_combination()` | 脚本 SDK 入口，集中导出公共契约。 |
| `src/scripting/loader.py` | `InteractionScript`, `discover_scripts()`, `script_module_names()` | 自动发现并校验 `scripts/` 目录下的可选交互脚本及其元数据/参数定义。 |
| `src/scripting/composer.py` | `MessageBatchStep`, `ScriptStep`, `execute_steps()`, `execute_combination()` | 将通用 `#send` 报文批次与专用交互脚本按顺序编排执行，支持重复次数、间隔与跳过统计。 |
| `src/scripting/isolation.py` | `call_in_process()` | 在一次性子进程中限时调用同步第三方函数（如 OCR 推理），防止阻塞主事件循环或崩溃污染 Worker。 |
| `src/scripting/jobs.py` & `job_worker.py` | `load_job()`, `build_steps()`, `run_accounts()`, `SecretFilter` | 配置驱动型 CLI 作业的预检、账号并发调度与脱敏结果落盘。 |
| `src/scripting/good_ids.py` | `HotGoodIds` | 进程内缓存双人自动战斗脚本的可编辑目标角色 ID 列表（支持热更新）。 |

---

## 3. 游戏领域能力 (`src/game/`)

### 3.1 战斗自动化与状态管理 (`src/game/battle/`)
| 文件路径 | 核心类/函数 | 职责说明 |
| :--- | :--- | :--- |
| `auto_battle.py` | `AutoBattle` | 独立为每个可控出战位选择技能及阵亡替补亚比。 |
| `state.py` | `BattleLifecycle` | 单账号局部的战斗标识、进入就绪态与完整生命周期状态机。 |
| `control.py` | `RoundScope`, `BattleStateError`, `BattleRoundSkipped`, `begin_round()`, `abort_round()` | 单账号战斗超时截止控制与单轮放弃/跳过信号传递。 |
| `message_log.py` | `BattleMessageLog` | 账号级临时战斗报文取证缓存（断线即释放）。 |
| `key_logs.py` | `is_key_log()` | 过滤仅允许跨 Worker/Session 边界上报的关键生命周期与恢复日志。 |
| `diagnostics.py` | `emit()`, `capture()` | 单账号单次脚本调用的可选诊断采集。 |

### 3.2 道具、宠物与本地 OCR (`src/game/`)
| 文件路径 | 核心类/函数 | 职责说明 |
| :--- | :--- | :--- |
| `src/game/items.py` | `get_item_count()` | 复用当前账号会话实时查询道具库存（不购买、不缓存）。 |
| `src/game/pets/storage.py` | `find_storage_i()` | 宠物仓库查询与记录定位（复用已有会话）。 |
| `src/game/ocr/fast_ocr.py` & `ocr.py` | `Recognition`, `recognize()`, `recognize_bytes()` | 本地轻量数字/验证码特征提取与识别。 |

---

## 4. 内置专用脚本清单 (`scripts/`)

| 脚本文件 | 入口函数 | 功能说明 |
| :--- | :--- | :--- |
| `scripts/auto_arena.py` | `run()` | 竞技场自动匹配与校验，支持自动战斗或逃跑策略。 |
| `scripts/auto_hatch.py` | `run()` | 自动更新孵化状态、查询并收取孵化产物。 |
| `scripts/item_count.py` | `run()`, `PARAMS_MODEL` | 查询道具数量，`item_id` 为正整数。 |
| `scripts/mt250816.py` | `run()`, `keep_mt250816_best()`, `PARAMS_MODEL` | 活动 `MT250816` 分数选择，`stage` 为 1～4 的整数。 |
| `scripts/rank_info.py` | `run()`, `parse_rank()` | 查询账号排位赛季信息并输出当前展示段位。 |
| `scripts/specify_rank.py` | `run()`, `PARAMS_MODEL` | 在当前会话轮询荣耀榜。必填 `petid`、`index`、`rank`，当 `total == rank - 1` 时发送一次登记。默认每 200 ms 查询，越过目标即停止，可用 `ignore_overshoot` 继续等待。 |

---

## 5. 维护注意点

- **会话复用原则**：`src/game/` 与 `scripts/` 中的业务操作严禁自行新建连接，必须复用调用方传入的 `ScriptContext` / 会话上下文。
- **日志克制原则**：高频战斗或轮询脚本应尽量通过 `key_logs.py` 控制跨进程日志频率，避免在高并发在线场景下产生日志风暴。
- 新增脚本可复制 `scripts/_template.py` 并改为普通文件名。发现器会跳过以下划线开头的文件。公共契约可从 `src.scripting` 导入，写法见 `scripts/auto_arena.py` 和 `scripts/auto_hatch.py`。
- 脚本可选声明 `PARAMS_MODEL` 为 Pydantic `BaseModel` 子类。发现器将 JSON Schema 保存到 `InteractionScript.params_schema`，供脚本清单展示。执行时仍由脚本读取 `context.params` 并按原有规则检查参数。
- 单次请求可用 `context.request_xt(...)` 等待符合条件的回包。自行处理多步或多条回包时，用 `with context.messages.subscribe() as subscription` 在离开代码块时关闭订阅。
- 荣耀榜脚本的 `interval_ms` 最小为 100，`timeout` 默认 300 秒，包含初始化和轮询。超时会记录日志并抛出 `TimeoutError`。登记发送后单独等待回包 15 秒，未收到回包时任务报告超时，登记结果未知。
- 双账号分离 CLI 工具 `tools/specify_rank_dual.py`（`DualAccountRankCoordinator`）支持同一事件循环内的 1 个查询号（`interval_ms >= 200`）+ 1 个空闲待命主号分离协作：查询号命中 `total == rank - 1` 后立即由空闲主号发送一次 `MostGloriousPMResponder_3` 登记（支持 `--dry-run` 演练、`--ignore-overshoot` 与脱敏结果输出）。
- `tests/test_parser_and_scripting.py` 覆盖脚本发现、参数 Schema 提取、回包成功与超时清理。快速 OCR 模板未配置时，`recognize_bytes()` 使用现有的通用识别路径。
- 更新脚本后，同步维护本子文档第 4 节的内置脚本清单及 [main.md](./main.md) 变更日志。
