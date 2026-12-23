# 8. 客户端

属于 [operord 设计](../daemon.md)。

## 8.1 operor 命令行

| 命令 | 说明 |
|---|---|
| `operor run …` | 不变，在自己的进程里执行，不经过 operord |
| `operor submit -d <dir> <recipe> [--dry-run] [--note <str>] [--attach]` | 交给 operord 执行，打印运行 ID 后返回；`--attach` 表示提交后直接 attach |
| `operor ps` | 列出运行及其状态 |
| `operor attach <id>` | 显示运行的输出，格式和 `operor run` 相同；运行结束时以运行的结果作为退出码 |
| `operor stop <id>` | 取消运行 |
| `operor rm <run>...` | 删除已结束的运行及其记录（活动目录含 `run.sqlite`、本地 ZIP 与索引），不碰外部 CSV（`file_path`）和独立备份 |
| `operor daemon start\|stop [--cancel-runs]\|status\|install\|uninstall` | 启动 operord、关闭它（等它退出才返回）、查看它的状态；让服务管理器按需启动它，或者撤销（6.2）。operord 没在运行时 `status` 以 1 退出 |

- 都已实现（`src/cli/`），通过 `protocol.Client` 连接。operord 没在运行时，`submit`、`ps`、`attach`、`stop`、`rm` 在 Windows 上会启动它，在 Linux、macOS 上说明怎样让服务管理器启动它（6.2）。
- 在 `attach` 里按 Ctrl-C 只会断开，不会停止运行。误按一下 Ctrl-C 不应该停掉跑了一整晚的测量，要停止就显式执行 `operor stop`。
- `attach` 从第一个事件开始显示，用的是 `operor run` 的 `TextRenderer`，所以输出和 `operor run` 逐字节相同（缓冲区占用等随时序变化的数字除外）。运行失败时以 1 退出，并在 stderr 写出错误名。
- `submit --attach` 把运行 ID 写到 stderr，stdout 和 `operor run` 一样。
- `ps` 和 `attach` 支持 `--json`：`ps --json` 每行一个运行，`attach --json` 每行一个 `run.event` 的参数。

`operor` 和 `operord` 均支持 `--config <path>` 指定配置文件；`operord` 另外接受 `--visa-lib <path>` 和 `--idle-timeout <秒>`。目录用 `OPEROR_RUNTIME_DIR`、`OPEROR_STATE_DIR` 覆盖，必须是绝对路径。

## 8.2 `api_port` 服务

继续保留，用浏览器看数据很方便，通过 4.5 的订阅接口取数据（已实现）。绑定地址由 `config.toml` 的 `[api].host` 控制，默认 `127.0.0.1`，需要跨机访问时设为 `0.0.0.0`（见 [Settings](../config.md)）。

Web UI（8.3）的曲线直接用 `run.subscribe` 推送的帧，不经过 `api_port`。`api_port` 留给用户自己写的前端，以及在远程访问做好之前从别的机器看数据。
