# Agent Notifier — DeepSeek Harness 插件

[DeepSeek Harness](https://github.com/deepseek-ai)（DSH）插件：把 DSH 中各个 Agent 的
运行状态折叠成**一个**聚合状态，通过本机 IPC 发给 `notifierd` 守护进程，由它驱动
Agent Notifier 状态灯。插件本身**不连接蓝牙**。

```
DSH 会话 / Agent 生命周期 / 审批 / 提问
            │
            ▼
     plugin/index.js  ── 本机 TCP IPC（默认 127.0.0.1:7521）──▶  notifierd  ──BLE──▶  状态灯
```

本仓库只包含 DSH 插件（`plugin/`）。设备固件、守护进程分别在：

- 固件：<https://github.com/Meowpheus/agent-notifier-firmware>
- 守护进程（含 SDK / CLI / GUI）：<https://github.com/Meowpheus/agent-notifier-daemon>

## 工作方式

- 监听 `agent/created`、`agent/status`、`agent/disposed` 与会话事件
  `turn/start`、`turn/end`，同时通过两个 human-interaction waterfall
  （`approval/request`、`user-questions/request`）观察等待状态（只观察、不回答）。
- 把多会话折叠成一个状态，优先级
  `auth > ask > busy > error > done > idle`；默认忽略子代理（`includeSubagents` 可开）。
- `done` / `error` 在 `holdMs`（缺省 15 s）后回落到 `idle`。
- 用一条长连接把状态发给 `notifierd`。空闲满 `idleReleaseMs`（缺省 120000 ms）后发
  `release` 归还槽位但保持连接，下一轮 `busy`/`ask`/`auth` 自动重新占位；
  `idleReleaseMs: 0` 关闭自动释放。插件卸载时发 `idle` 并关闭连接，槽位随之释放。
- 如果连不上守护进程且 `spawnDaemon` 没关，插件会兜底拉起一个分离的
  `notifierd.py` 实例；用户主动 `stop` 过守护进程（`daemon.stopped` 标记）时不会拉起。
- 日志与状态镜像在 `$DSH_HOME/agent-notifier/`（未设置 `DSH_HOME` 时是
  `~/.dsh/agent-notifier/`）。

## 前置条件

1. 一个可用的守护进程实例（Python 3.10+、`bleak`、BLE 适配器与已烧录的状态灯），
   或一个 `--dry-run` 守护进程用于无板调试。启动方式见守护进程仓库的 README：

   ```powershell
   python <daemon-repo>\daemon\notifierd.py install     # 登录自启 + 现在启动
   # 或只本次后台运行：
   python <daemon-repo>\daemon\notifierd.py start
   ```

2. DSH 的本地插件安装入口 `plugin_manager(action="install_bundle", target=...)`。

## 安装

把 `target` 指向本仓库的 `plugin/` 目录（绝对路径，目录里是 `package.json`、
`cordis.patch.yml` 与 `index.js`）：

```
plugin_manager(
  action="install_bundle",
  target="<绝对路径>/agent-notifier-dsh/plugin"
)
```

插件包名是 `@local/agent-notifier`，安装后由 DSH 的 Cordis 加载。生效后可在
守护进程侧确认：

```powershell
python <daemon-repo>\daemon\notifierd.py status
# 或
python <daemon-repo>\tools\notify.py status
```

应该能看到 `dsh` 对应的来源与槽位（`status.sources` / `status.slots`）。

> **`daemonPath` 提示**：插件默认在 `plugin/../daemon/notifierd.py` 查找守护进程。
> 单独克隆本仓库时没有这个目录，因此兜底拉起会失败（只记告警，不影响已有守护进程
> 的连接）。把守护进程独立跑起来即可正常使用；若要让插件的兜底拉起也生效，请在
> 插件配置里把 `daemonPath` 设为守护进程仓库的 `daemon/notifierd.py` 绝对路径。

## 配置

插件配置对象（`apply(ctx, config)` 的 `config`）：

| 配置项 | 默认 | 说明 |
|---|---|---|
| `agent` | `dsh` | 逻辑 Agent 名，也是主题色键（内置 `brand` 配色里的 DSH 青） |
| `color` | 空 | 可选主题色，如 `"#00BEDC"`；留空用 preset 的 DSH 色 |
| `source` | `dsh:<host>:<pid>` | 上报给守护进程的生产者名 |
| `holdMs` | `15000` | `done` / `error` 保持多久后回落 `idle` |
| `idleReleaseMs` | `120000` | 空闲多久后释放槽位；`0` 不释放 |
| `includeSubagents` | `false` | 是否也跟踪子代理的会话 |
| `spawnDaemon` | `true` | 连不上守护进程时是否兜底拉起（别名 `spawnBridge`） |
| `daemonPath` | `plugin/../daemon/notifierd.py` | 守护进程脚本路径（别名 `bridgePath`） |
| `pythonPath` | 空（用 `python`） | 兜底拉起守护进程时用的 Python 可执行文件 |
| `device` | 空（守护进程默认 `AgentNotifier`） | 仅兜底拉起时传给守护进程的 BLE 名/MAC |
| `ipcPort` | `7521` | 守护进程 TCP 端口；缺省还读 `AGENT_NOTIFIER_PORT` 与 `daemon.json` |
| `ipcHost` | `127.0.0.1` | 守护进程地址（只应指向本机回环） |
| `stateFile` | 空 | 可选：把插件侧聚合状态镜像写入文件，便于调试 |

## 测试

需要 Node.js（ESM）；Python 测试只用标准库。

```powershell
# 插件命名/元数据静态检查
python -m unittest discover -s tests -p "test_*.py" -v

# 空闲释放状态机（假 socket / 假时钟）+（可选）真实 plugin → dry-run daemon
node tests\test_plugin_idle.mjs

# 在 mock Cordis 中加载真实插件，综合验证聚合与生命周期
node tools\selftest.js --no-daemon
```

`test_plugin_idle.mjs` 的端到端部分与 `tools\selftest.js` 的守护进程断言需要另外的
守护进程仓库。把环境变量 `NOTIFIERD` 指向它的 `daemon/notifierd.py`（或把
`agent-notifier-daemon` 克隆到本仓库同级目录）后会一起运行；找不到时它们会打印
`SKIP` / 只跑插件侧断言，不会失败。`tools\selftest.js --device AgentNotifier`
还会通过 `notifierd` 驱动真实板子（需要 BLE 连接成功）。

```powershell
$env:NOTIFIERD = "<绝对路径>\agent-notifier-daemon\daemon\notifierd.py"
node tests\test_plugin_idle.mjs
node tools\selftest.js
```

默认使用 `python`；可用 `PYTHON` 环境变量指定解释器。

## 目录

```
plugin/
  index.js            ESM 插件实现（事件聚合 + IPC 客户端）
  package.json        DSH bundle 元数据（@local/agent-notifier 4.2.0）
  cordis.patch.yml    Cordis 插件声明
  icon.svg            图标
  locale/en.json      英文界面文案
  locale/zh.json      中文界面文案
tests/
  test_plugin_idle.mjs   空闲释放状态机 + 可选端到端测试
  test_plugin_naming.py  通用命名/元数据检查
tools/
  selftest.js          mock Cordis 端到端自测（不带 DSH 应用）
```
