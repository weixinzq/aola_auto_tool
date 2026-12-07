# 新版工作台使用手册

适用于 `aliyun:/root/workspace/aola_auto_tool`。服务器上的 `run-service.sh` 默认监听 `127.0.0.1:8766`，账号、出口配置和任务记录保存在新工作区的 `data/service/`。Linux 运行文件的路径见服务器目录下的 `linux-deployment.md`。

## 1. 启动服务并打开网页

在 Windows PowerShell 连到服务器的 `tmux` 会话。

~~~powershell
ssh -t aliyun 'tmux new-session -A -s aola-auto-tool -c /root/workspace/aola_auto_tool'
~~~

第一次进入该会话时，在服务器终端运行以下命令。服务已经运行时，直接进入下一步。

~~~bash
./run-service.sh
~~~

看到 Uvicorn 监听 `127.0.0.1:8766` 后，可以按 `Ctrl+B`，松开后按 `D`。服务会继续在 `tmux` 中运行。需要查看服务输出或停服时，重新进入同一个会话。停服用 `Ctrl+C`，等服务完成退出。

在另一个本机 PowerShell 窗口建立 SSH 转发，并保持该窗口打开。

~~~powershell
ssh -o ExitOnForwardFailure=yes -N -L 127.0.0.1:18766:127.0.0.1:8766 aliyun
~~~

浏览器打开 [奥拉工作台](http://127.0.0.1:18766/)。也可以在本机 PowerShell 检查健康接口，正常时返回 `status = ok`。

~~~powershell
Invoke-RestMethod http://127.0.0.1:18766/api/v1/health
~~~

本机 `18766` 与服务器 `8766` 是两个端口。本机端口被占用时，换一个本机端口，并在后续浏览器和 CLI 命令里使用同一个新端口。

## 2. 配置一个可用出口

第一次使用可以从自己有权使用的服务器直连开始。

1. 打开 **IP 池**，在 **添加出口** 中填入名称，出口类型选 **服务器直连**，策略为 `DIRECT`。
2. 保存后点 **检测出口**，核对显示的公网 IP。
3. 当前使用外部模式时，点该出口的 **编辑**，勾选 **已部署本出口进程规则并核对出口**，保存。
4. 点 **启用**，直到出口显示 **参与分配**。

账号会从可用 IP 池自动分配出口。每个公网 IP 提供 25 个在线名额，同一公网 IP 的出口只需启用一组。没有可用名额时，账号会显示 **等待出口**。

### 使用已有代理节点

- **外部 Clash 模式**使用服务器上的已有代理路由。填写实际策略名，用 **生成 Clash 规则** 获取该工作区的 Worker 路径规则。应用规则后，再检测、确认并启用出口。
- **独立 Mihomo 模式**适用于有自用节点配置与 Linux Mihomo 可执行文件的情况。把节点文件和内核放到新工作区。节点 YAML 需包含非空的 `proxies` 列表。下面的命令假设文件已放到 `mihomo/nodes.yaml` 和 `mihomo/mihomo`。在 `tmux` 中停掉当前前台服务后，再用这组参数启动。

~~~bash
./run-service.sh --mihomo-config ./mihomo/nodes.yaml --mihomo-binary ./mihomo/mihomo
~~~

托管实例启动成功后，节点会出现在 **IP 池** 中。依次检测并启用要用的节点。原有出口的配置会保留，服务重启后若显示 **等待重新检测**，重新检测该组即可。

## 3. 添加账号并连接

在 **账号管理** 点 **添加账号**，填写备注名称、登录账号、密码、角色 ID 和区服序号。也可以选择 **导入配置**，上传形如以下内容的 JSON。请把示例值替换成自己的账号和区服参数。

~~~json
{
  "accounts": [
    {
      "label": "测试账号",
      "account": "example-account",
      "password": "replace-this-password",
      "char_id": 0,
      "zone_index": 1
    }
  ]
}
~~~

勾选需要使用的账号，点 **连接**，在 **在线会话** 确认状态为 **就绪**。首次建议只连一个账号，方便核对出口与区服。使用完毕时，在同一页选中该账号并点 **断开**。

## 4. 提交任务和查看结果

1. 打开 **提交任务**。做单个已注册脚本时选 **专用任务**。需要编排多个步骤时选 **组合任务**，依序添加脚本或消息。
2. 先用一个就绪账号核对任务流程。选择 **组合任务**，添加一条消息步骤并填入 `#time=1|`。后台执行这个步骤时等待一秒。勾选账号并提交。
3. 到 **任务记录** 点 **查看详情**。在这里看任务状态、单账号结果和日志。
4. 停止执行时点 **取消任务**，等状态到达终态。结束账号连接可以另外到 **在线会话** 点 **断开**。

新版执行任务使用池化会话。后台优先复用已经就绪的账号，任务也可以等待离线账号取得名额。任务完成后可以继续复用会话。关闭网页后，由服务器继续执行已提交任务。服务重启后，之前尚未完成的任务会标记为中断。

### Linux 一次性定时任务

先通过 `/api/v1/tasks/validate` 预检组合任务，再将任务 JSON 保存在服务器工作区的 `data/service/scheduled-tasks/`。systemd 定时器按 `Asia/Shanghai` 的指定时间调用同一后台的 `POST /api/v1/tasks`。到时由后台获取出口名额和建立会话，账号就绪后依次执行消息。服务器错过触发时刻时，本次任务不会补跑。

查看「179小号」定时器的下次触发时间，以及触发后任务接口的返回结果。返回的 `task_id` 可在工作台的任务记录或 CLI 中查询。

~~~powershell
ssh aliyun 'systemctl status aola-send-179-20261127-055843.timer --no-pager'
ssh aliyun 'journalctl -u aola-send-179-20261127-055843.service --no-pager'
~~~

## 5. 用 CLI 操作同一后台

以下命令从本机 PowerShell 执行。文件参数读取本机文件。先保持 SSH 转发，再在项目目录运行。

~~~powershell
Set-Location D:\game\aola_auto_tool
$py = '.\.venv\Scripts\python.exe'
$url = 'http://127.0.0.1:18766'

& $py cli_main.py --url $url --json egress list
& $py cli_main.py --url $url --json accounts list
& $py cli_main.py --url $url --json sessions list
& $py cli_main.py --url $url --json scripts list
~~~

如果打算用 CLI 添加第一个直连出口，也可以按下列顺序操作。检测后核对实际公网 IP，再执行确认和启用。

~~~powershell
$egress = & $py cli_main.py --url $url --json egress create --name '服务器直连' --policy DIRECT | ConvertFrom-Json
$groupId = $egress.group_id
& $py cli_main.py --url $url --json egress probe $groupId
~~~

核对返回的公网 IP 后，再确认并启用。

~~~powershell
& $py cli_main.py --url $url --json egress confirm $groupId
& $py cli_main.py --url $url --json egress enable $groupId
~~~

可将上面的导入示例保存为本机 `accounts.local.json`，再执行 `accounts import`。从账号列表复制实际的 `account_id`，用于会话和任务命令。

~~~powershell
& $py cli_main.py --url $url --json accounts import --file .\accounts.local.json
$accountId = '<实际 account_id>'
& $py cli_main.py --url $url --json sessions connect $accountId --concurrency 1
& $py cli_main.py --url $url --json sessions list
~~~

将下面的任务保存为本机 `task.local.json`，替换其中的 `account_id`。这是与网页示例相同的一秒等待任务。

~~~json
{
  "account_ids": ["<实际 account_id>"],
  "steps": [
    {
      "kind": "messages",
      "messages": [{"id": -1, "cmd": "#time", "param": {"seconds": 1}}]
    }
  ]
}
~~~

先执行预检，确认返回 `valid: true`。

~~~powershell
& $py cli_main.py --url $url --json tasks validate --file .\task.local.json
~~~

提交返回的 `task_id` 用于查状态、结果和日志。需要执行一个专用脚本时，可用 `scripts list` 返回的 `script_id` 作为任务 JSON 的 `script_id` 值，并移除示例中的 `steps` 字段。

~~~powershell
$task = & $py cli_main.py --url $url --json tasks start --file .\task.local.json | ConvertFrom-Json
$taskId = $task.task_id

& $py cli_main.py --url $url --json tasks status $taskId
& $py cli_main.py --url $url --json tasks results $taskId
& $py cli_main.py --url $url --json logs show $taskId
~~~

要持续查看这个任务的实时事件，可以运行 `logs follow`，按 `Ctrl+C` 停止跟踪。取消后台任务要使用 `tasks cancel`。

~~~powershell
& $py cli_main.py --url $url --json logs follow $taskId
~~~

需要取消一个正在运行的任务时，单独执行以下命令。

~~~powershell
& $py cli_main.py --url $url --json tasks cancel $taskId
~~~

## 6. 常见状态

| 现象 | 先检查什么 |
| :--- | :--- |
| 网页打不开 | 确认 `tmux` 中的服务已启动，本地 SSH 转发仍连接。先请求健康接口。 |
| 账号一直等待出口 | 打开 **IP 池**，确认有 **参与分配** 且占用低于 25 的出口。 |
| 出口启用按钮不可用 | 先检测公网 IP。外部模式下还要编辑并确认路由。 |
| 账号已被占用 | 在 **任务记录** 查看该账号的任务，在 **在线会话** 查看会话状态。等待清理完成再重试。 |
| 任务日志短时间为空 | 活动日志按批提交。打开任务详情等实时事件，或稍后用 `logs show` 查询。 |

接口与前端契约见 [接口文档](./interfaces_frontend.md)。
