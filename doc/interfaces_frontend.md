# 接口层与前端界面 (`interfaces_frontend.md`)

> **隶属主文档**：[main.md](./main.md)  
> **覆盖路径**：`cli_main.py`, `backend_main.py`, `src/interfaces/`, `src/ui/`, `frontend/`

---

## 1. 模块职责

负责对外暴露统一的控制面入口，将 HTTP 请求、命令行指令和浏览器交互转换为对 `Application` 应用服务的调用；**不包含核心业务状态**，所有状态归属 `src/service/`。

服务器启动、浏览器访问和 CLI 操作见 [新版工作台使用手册](./linux_usage.md)。

---

## 2. 入口与文件清单

| 文件路径 | 职责说明 |
| :--- | :--- |
| `cli_main.py` | 公共 HTTP CLI 与 Linux 服务启动入口，转发至 `src.interfaces.cli.main`。 |
| `backend_main.py` | 独立后台服务启动入口（自动注入 `serve` 子命令）。 |
| `src/interfaces/http.py` | FastAPI 应用工厂 `create_app()`，负责生命周期、同源校验、可选 Bearer 鉴权、`/api/v1` 路由及前端静态文件托管。 |
| `src/interfaces/schemas.py` | 公开响应模型（OpenAPI 与前端 `api.generated.ts` 的类型来源），包含 `AccountRecord`、`SessionRecord`、`EgressGroupRecord`、`TaskRecord`、`TaskSummary`、`TaskResults`、`LogEntry` 等。 |
| `src/interfaces/cli.py` | 基于 Typer 的 CLI 客户端；`serve` 启动 `uvicorn(..., workers=1)`，其余命令（`accounts` 等）通过 HTTP 调用运行中的后台服务。 |
| `src/ui/runtime_log.py` | 持久化运行诊断日志（`configure_runtime_logging`、`LoggerStream`），临时目录下的回退路径为 `aola_auto_tool/logs`。 |
| `frontend/src/` | Vue 3 + TypeScript + Vite 前端项目，构建产物输出至 `frontend/dist`，由 FastAPI 直接托管。 |
| `scripts/_export_openapi.py`, `doc/openapi.json` | 从 FastAPI 应用工厂导出 OpenAPI 规范，供前端生成类型。 |
| `check.ps1`, `.github/workflows/ci.yml` | Windows 一键自检与云端质量检查。 |
| `tests/test_api_cli.py` | 通过 FastAPI 测试客户端和本机回环 CLI 验证公开接口，使用临时 SQLite、模拟会话和模拟出口。 |

---

## 3. HTTP API 路由总览 (`/api/v1`)

| 分组 | 路由 | 方法 | 作用 |
| :--- | :--- | :--- | :--- |
| **健康检查** | `/health` | GET | 服务存活探针 |
| **账号管理** | `/accounts`, `/accounts/{id}` | GET/POST/PATCH/DELETE | 账号增删改查 |
| **账号批量** | `/accounts/import`, `/accounts/assign-egress` | POST | 配置导入、出口分配 |
| **出口分组** | `/egress-groups`, `/egress-groups/{id}` | GET/POST/PUT/DELETE | 出口分组管理 |
| **出口运行态** | `/egress-groups/runtime`, `/egress-groups/rules`, `/egress-groups/{id}/probe` | GET/POST | Mihomo 状态、Clash 规则导出、出口公网 IP 探测 |
| **会话控制** | `/sessions`, `/sessions/{connect,reconnect,disconnect}` | GET/POST | 查询在线会话、提交会话变更任务（202） |
| **报文与脚本** | `/messages/parse`, `/messages/validate`, `/scripts` | POST/GET | `#send` 报文解析预检、可用脚本清单及可选的 `params_schema` |
| **任务与探测** | `/tasks`, `/tasks/validate`, `/tasks/{id}`, `/tasks/{id}/cancel`, `/tasks/{id}/results`, `/tasks/{id}/logs` | GET/POST/DELETE | 任务预检、提交（202）、查询、取消、结果与日志拉取 |
| **服务器探测** | `/server-probes/validate`, `/server-probes` | POST | 服务器可用性与错峰登录探测 |
| **实时事件** | `/events` | GET (SSE) | 全局流接收状态事件，`task_id` 流接收匹配任务的状态和日志，15 秒心跳保活 |

---

## 4. 前端核心结构 (`frontend/src/`)

- **核心模块**：`App.vue`（主布局与状态驱动）、`api.ts` + `api.generated.ts`（后端 OpenAPI 生成的强类型客户端）、`types.ts`、`presentation.ts`、`scriptParams.ts`、`accountPagination.ts`。
- **关键组件 (`frontend/src/components/`)**：
  - `AccountPagination.vue`：账号列表分页与批量选择
  - `EgressGroups.vue`：出口分组管理、探测与启停
  - `TaskComposer.vue` & `ScriptParameters.vue`：组合步骤与脚本参数表单编排
  - `TaskDetail.vue`：任务详情、单账号结果与实时日志查看

---

## 5. 维护注意点

- 服务可通过 `serve --api-token` 或环境变量 `AOLA_API_TOKEN` 启用 Bearer 鉴权。绑定到 `127.0.0.1`、`localhost` 和 `::1` 以外的地址时必须设置 token。
- 鉴权开启时，控制面请求使用 `Authorization: Bearer <token>`，认证失败返回 401。`GET /api/v1/health` 仍可直接探活。`/api/v1/events` 在缺少 `Authorization` 时还可使用 `token` 查询参数，CLI 服务在开启鉴权时关闭请求访问日志。
- CLI 客户端在子命令前使用 `--token`，或读取 `AOLA_API_TOKEN`。普通请求与 `logs follow` 均发送 Bearer 请求头。当前浏览器前端沿用回环访问方式，Bearer 模式下可由可信的同源反向代理为前端 API 请求注入请求头。
- **同源校验**：非 `GET/HEAD/OPTIONS` 请求携带 `Origin` 头时必须与服务同源（`_same_origin`），否则返回 `403 origin_mismatch`。
- **敏感字段保护**：`RequestValidationError` 处理器故意裁剪了提交值（避免密码随 422 错误回显）。
- 账号和任务列表、日志分页、报文解析和规则生成的同步工作通过线程池运行。活动任务详情在事件循环上获取快照，脱敏、存储查询与 JSON 序列化交给线程池。账号状态或凭据有变化时，重新生成活动任务的响应。
- 会话列表在线程池读取账号后在事件循环组装运行态。任务预检、账号修改与删除、已完成任务清理均在线程池执行数据库操作。
- 任务详情 SSE 将已提交的日志批次合并为一次传输，每条日志仍有独立的 `data:` 帧和 `event: "log"` 字段。客户端可继续使用原有事件解析与 `after` 分页游标。
- 活动任务日志分页直接返回已提交记录，通常在 200 ms 批处理窗口内可查。日志查询和 JSON 响应在线程池完成，终态查询等待已入队日志提交。
- 会话连接、重连和断开请求的 HTTP `concurrency` 上限为 500，CLI 的 `--concurrency` 上限为 100，实际同时连接数仍受运行时登录名额与出口容量限制。
- `GET /api/v1/scripts` 的每项记录保留 `script_id`、`name` 和 `description`。脚本声明 `PARAMS_MODEL` 时，`params_schema` 返回对应 JSON Schema，否则为 `null`。
- 在项目根目录运行 `python scripts/_export_openapi.py` 导出 `doc/openapi.json`。脚本加载当前检出的 FastAPI 应用工厂并直接调用 `openapi()`。生成后可用 `git diff --exit-code -- doc/openapi.json` 检查规范差异。
- 在 `frontend` 下运行 `npm run api:generate` 更新 `src/api.generated.ts`，用 `npm run api:check` 验证两者一致。
- 在项目根目录运行 `python -m unittest tests.test_api_cli -v`。测试覆盖携带 `Origin` 的写请求、账号脱敏、池化会话与出口排队、任务列表与详情、日志分页、SSE 断开后的任务状态及 CLI 错误响应。CLI 选项断言比较去掉终端色码后的文本，以兼容彩色 CI 日志。
- 前端 CI 执行 `npm ci`、`npm run typecheck`、`npm run test` 和 `npm run api:check`。Vitest 用例覆盖脚本参数的 JSON 结构与数字边界，以及账号列表分页和收缩后的页码校正。
- Windows 自检使用干净的项目检出。先在根目录运行 `python -m pip install -r requirements.lock -e ".[test]"`，再到 `frontend` 下运行 `npm ci`。回到项目根目录执行 `.\check.ps1` 跑完整套检查。
