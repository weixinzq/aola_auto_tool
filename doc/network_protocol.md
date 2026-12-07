# 账号认证、网络传输与二进制协议 (`network_protocol.md`)

> **隶属主文档**：[main.md](./main.md)  
> **覆盖路径**：`src/accounts/`, `src/network/`, `src/protocol/`, `src/messaging/`, `src/config.py`

---

## 1. 模块职责

封装奥拉星客户端从 HTTP 登录鉴权、选服建连、二进制协议加解密/AMF3 编解码，到长连接消息路由、通用 `#send` 报文分发与服务器可用性探测的全链路底层能力。

---

## 2. 子模块与文件清单

### 2.1 账号认证与会话建连 (`src/accounts/`)
| 文件路径 | 核心类/函数 | 职责说明 |
| :--- | :--- | :--- |
| `src/accounts/login.py` | `http_login()`, `parse_server_list()`, `select_role()`, `validate_game_login()`, `is_captcha_page()`, `LoginResult`, `LoginBlockedError`, `ZoneData` | 异步 HTTP 登录、角色与区服解析，通过 HTTP 状态码及响应内容识别风控、人机验证。 |
| `src/accounts/session.py` | `authenticate()`, `select_zone()`, `open_context()`, `initialize_player_context()`, `initialize_session_clock()` | 串联认证、区服选择、TCP 建连、服务端时钟同步与玩家初始化握手。 |
| `src/accounts/manager.py` | `AccountSpec`, `AccountConnection`, `AccountManager`, `load_account_specs()` | 单账号独立连接生命周期管理（`connect`/`disconnect`/`probe_server`）与重试封装。 |

### 2.2 网络传输与消息路由 (`src/network/`)
| 文件路径 | 核心类/函数 | 职责说明 |
| :--- | :--- | :--- |
| `src/network/socket_client.py` | `GameSocket`, `login_and_connect()` | 异步 TCP 长连接与二进制协议帧收发（上行：`[4B长度][4B序号][XOR加密包体]`；下行：`[4B长度][1B类型][消息体]`），使用 `_send_lock` 保证发包有序。 |
| `src/network/context.py` | `AppContext`, `MessageRouter`, `MessageSubscription`, `SessionClock` | 单读者（Single-Reader）消息分发中心，将下行包按命令/条件路由至多个异步订阅者，并维护断线观察者与战斗收包日志开关。 |
| `src/network/context.py` | `AppContext.request_xt()` | 先订阅再发送请求，默认等待 `_cmd` 与请求命令相同的首条回包，自定义谓词可匹配其他回包。默认等待 30 秒，订阅队列上限为 100 条。 |
| `src/network/server_probe.py` | `probe_server()`, `transport_result()` | 一次性 Flash/H5 服务器可用性与错峰登录探测，仅在选定出口的 Worker 内执行。 |
| `src/network/proxy.py` | `process_proxy()`, `proxy_connector()`, `proxy_socket()` | 显式 SOCKS5 代理路由，供登录 HTTP 与游戏 TCP 共用。 |

### 2.3 协议编解码与加密 (`src/protocol/`, `src/config.py`)
| 文件路径 | 核心类/函数 | 职责说明 |
| :--- | :--- | :--- |
| `src/config.py` | `UpCmd`, `DownCmd`, `Amf3Type`, `load_user_config()` | 协议命令号、AMF3 类型常量与默认配置（精确对照 H5 源码）。 |
| `src/protocol/amf3.py` & `_amf3_native.cpp` | `Amf3Writer`, `Amf3Reader`, `TraitsInfo` | AMF3 二进制序列化/反序列化，优先走 C++ 原生扩展加速（由 `setup.py` 编译）。 |
| `src/protocol/encrypt.py` | `encrypt_byte_array()`, `outer_xor_encrypt()` | 双层协议加密与外层 XOR 加密实现。 |
| `src/protocol/msgseq.py` | `MsgSeq`, `InnerSeq` | 上行外层包序号与内层消息序号生成器。 |
| `src/protocol/as3_compat.py` | `to_as3_int32()`, `as3_remainder()` | 严格模拟 ActionScript 3 有符号 32 位整数与取余语义。 |
| `src/protocol/message_codec.py` | `build_login_message()`, `build_xt_request()`, `build_message()` | 登录包与扩展命令（`extId + cvt + AMF3`）打包/解析纯函数。 |
| `src/protocol/packet_decoder.py` | `decode_server_body()`, `parse_headered_system()`, `read_prefix_string()`, `parse_sys_fields_legacy()` | 纯下行包体解码，覆盖 SYS、EXT 和原始字节载荷。`GameSocket` 负责收发及解码后的活动房间状态。 |
| `src/protocol/operations.py` | `init_game()`, `send_activity_cmd()` | 高层游戏协议指令封装。 |

### 2.4 通用 `#send` 报文解析与分发 (`src/messaging/`)
| 文件路径 | 核心类/函数 | 职责说明 |
| :--- | :--- | :--- |
| `src/messaging/parser.py` | `SendMessage`, `parse_send_message()`, `parse_pipe_separated_messages()` | 解析抓包导出的 `#send=<JSON>|` 格式报文。 |
| `src/messaging/dispatcher.py` | `validate_messages()`, `execute_messages()`, `dispatch_to_accounts()`, `_BattleExecutor` | 报文预检、账号隔离分发、房间切换与内嵌战斗报文执行。 |
| `src/messaging/audit_log.py` | `append_send_results()` | 无凭据的 JSONL 发送结果审计日志。 |

---

## 3. 维护注意点

- **协议严格一致性**：`src/protocol/` 与 `src/config.py` 精确对照游戏 H5 源码语义（特别是 `as3_compat`、`MsgSeq`、`encrypt`），任何改动必须验证二进制包字节级一致。
- **C++ 扩展编译**：修改 `src/protocol/_amf3_native.cpp` 后需重新运行 `setup.py` 构建扩展，并保持与 `amf3.py` 纯 Python 回退实现行为一致。
- `tests/test_protocol_amf3.py` 验证整数边界、浮点值、容器引用、原生与 Python 解码结果、协议加密往返及序列边界。`tests/test_parser_and_scripting.py` 验证 `#send` 语法和回包订阅生命周期。
- `tests/test_packet_decoder.py` 验证合成帧的字段、解码失败分支、房间状态变化及异常帧后的继续收包。
- **日志与敏感信息**：网络层异常和登录失败诊断（`diagnostic_dir`）可能包含 `sid`/`loginkey`，向外部暴露前必须经过 `Redactor` 脱敏。
- 全局战斗收包跟踪启用后，将 JSONL 记录提交到 2,048 条的有界队列，由一个守护线程写入。队列满时丢弃新记录，并在正常退出时汇报累计值。正常退出会等待队列排空。默认 `logs` 目录不可写时，回退到系统临时目录下的 `aola_auto_tool/logs`。
- **服务端发包间隔实测约束（`MostGloriousPMResponder_8`, extId=42）**：2026-12-06 使用账号 `违心`（1007 区）按 50 连发测试不同间隔：每轮独立建连逆序测试时，`200ms` 有效回包 `50/50`（100%），`100ms`、`50ms`、`20ms`、`10ms` 均仅前 `4/50`（8%）返回有效包且不断线/不返回错误码；单连接快到慢连测（间隔 2s 冷却）在 `10ms`、`20ms` 各回 `4/50` 后，后续 `50ms`/`100ms`/`200ms` 均降为 `0/50`。在 `(100ms, 200ms]` 区间采用全独立新建连二分定位并复测确认，50 连发稳定 `50/50` 的最小整数间隔为 **157 ms**（`150ms` 为 `33/50`，`156ms` 为 `49/50`，`157ms` 两次独立实测均为 `50/50` 且后续探活正常）。此外在同连接连续复用测试中观测到单连接累计上限：第 2 轮 50 连发（含前后探活约第 98–99 个请求处）在 `162ms`、`169ms` 和 `170ms` 下均于 `46/50` 处截断且冷却后探活无回包，提示同连接高频长连发需保留余量（如 `src/messaging/dispatcher.py` 默认 `DEFAULT_MESSAGE_DELAY = 0.2`）。进一步实测非均匀突发序列：`[200ms, 200ms, 200ms, 20ms]` 重复 20 组（共 81 包，均值 `155.003ms`）回包 **`81/81`（100%）**；而 `[20ms, 200ms, 20ms, 200ms]` 重复 20 组（均值 `110.002ms`）与 `[20ms, 20ms, 20ms, 200ms]` 重复 20 组（均值 `65.005ms`）均触发限流，两者均仅前 **`4/81`（4.94%）** 回包，后续 77 包被静默丢弃（冷却 ~5s 后探活恢复）。同日对 `118.89.168.165:8001` 的 50×200ms 链路实测（`TCP_NODELAY=1`）：本机路由经由 `Meta` 虚拟 TUN 网卡（`198.18.0.2`，底层 `WLAN` Wi-Fi 6），因 TUN 接管导致 `tracert` 显示为 1 跳（`34/35/61 ms`）且本地 TCP 握手被代理层应答（`p50=1.719ms`），应用层往返延迟 `min=37.475ms`、`p50=39.697ms`、`mean=49.952ms`、`p95=113.576ms`、`max=168.512ms`（相邻包抖动 `p50=1.384ms`、`p95=78.582ms`）。在云主机 `aliyun` 停止 `aola-mihomo-root.service`（关闭 `aola-tun` 切回 `eth0` 直连）后，使用账号 `179小号`（1007 区）同测 50×200ms：前 7 跳 `tracepath` 经 5 跳云内路由（`1.6–2.6ms`）跨网跳至 `23.5–24.5ms`（第 8 跳起屏蔽 UDP）；纯 TCP 握手 RTT `min=23.871ms`、`p50=28.111ms`、`mean=29.877ms`；应用层 RTT `min=31.997ms`、`p50=32.191ms`、`mean=32.847ms`、`p95=32.598ms`、`max=62.943ms`（`50/50` 有效），相邻抖动 `p50=0.073ms`、`p95=1.195ms`，显著比本机无线+TUN 稳定。
- **荣耀榜分段查询实测（2026-12-06）**。`MostGloriousPMResponder_8` 在 1007 区以 `start=664`、`size=5` 查询 `index=495–574`，相邻请求至少间隔 500 ms，收到 80 条 `r=1` 的回包。回包未回显 `index`，逐条等待响应后再发送下一条。`top` 有 17 个空数组和 63 个五条数组，后者各包含 `rk=665`、`666`、`667`，共 189 条目标记录。`ti` 为 Unix 毫秒，表格同时保留原值和精确到毫秒的北京时间（UTC+8）。回包摘录与结果表位于 `data/rank-audits/most-glorious-20261206-495-574/`。
- **相邻名次时间差**。每个非空 `index` 以原始 `ti` 计算 `666−665` 和 `667−666`，共 126 个毫秒差值，两列均放在该 `index` 的 `rk=665` 行。
- **Markdown 明细**。`data/rank-audits/most-glorious-20261206-495-574/荣耀榜-index495-574.md` 每个非空 `index` 占一行，包含三个名次的 `info`、北京时间、原始 `ti` 及两段毫秒差。
- **本机开启系统代理、关闭 TUN 时的直连实测（2026-12-06）**。Clash Verge 监听 `127.0.0.1:7897`，Windows 系统代理已启用，TUN 已关闭。Windows 选路和测试进程的 `ESTABLISHED` 连接均证实原始 TCP 通过 `WLAN` 从 `172.26.69.28` 直连 `118.89.168.165:8001`，默认网关为 `172.26.127.254`。`tracert` 在第 17 跳到达目标，目标的三个探测值均为 35 ms。单次 TCP 建连耗时 35.211 ms。使用 `违心` 在同一连接以约 1 秒间隔逐条发送 `MostGloriousPMResponder_8`（`start=664`、`index=521`、`size=5`），200 条全部收到 `r=1`。应用层 RTT 的最小值、中位数、均值、P95、P99 和最大值分别为 34.560、53.297、74.453、154.390、211.061 和 284.982 ms。逐条记录与路由跟踪保存在 `data/rank-audits/most-glorious-20261206-495-574/` 下的 `rtt-direct-20261206.jsonl` 和 `tracert-current-20261206.txt`。
- **本机开启 TUN 后的同报文对照（2026-12-06）**。Windows 由 `Meta` 虚拟网卡将 `198.18.0.1` 发往 `118.89.168.165:8001`，下一跳为 `198.18.0.2`。Mihomo 实时连接表在第 5、95、185 条回包后均匹配到同一条 TCP 连接，规则 `GEOIP,cn` 命中「🇨🇳 国内网站」，实际出站为 `DIRECT`。`违心` 以约 1 秒间隔发送相同报文，200 条均收到 `r=1`。应用层 RTT 最小值、中位数、均值、P95、P99 和最大值分别为 35.034、81.485、96.196、203.848、256.763 和 377.494 ms。较前一轮 WLAN 直连，中位数增加 28.188 ms，P95 增加 49.458 ms。两轮先后测量，差值包含当时的网络波动。逐条记录及三次节点核对保存在同目录的 `rtt-tun-20261206.jsonl` 和 `mihomo-tun-20261206.jsonl`。
