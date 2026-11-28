# 6. operord 进程

属于 [operord 设计](../daemon.md)。

## 6.1 启动与单实例

operord 从不自己转入后台：不 fork、不 setsid，也不改工作目录。它就是一个普通的前台程序，"在后台常驻"由启动它的一方负责：服务管理器（6.2）、Windows 上的 operor，或者调试时在终端里直接运行它。这是 systemd 的 daemon(7) 对新式 daemon 的要求，launchd 也一样。启动顺序：

1. 看服务管理器有没有把监听 socket 交给它（`src/daemon/activation.zig`）。systemd 按 sd_listen_fds(3) 的约定：`LISTEN_PID` 等于自己的进程 ID 时，从文件描述符 3 开始接过 `LISTEN_FDS` 个 socket。launchd 通过 `launch_activate_socket("Listeners")` 交出它在 job 里定义的 socket。operord 只监听一个 socket，数量不对就报错退出。接过来的描述符改成阻塞模式，并设置 close-on-exec。
2. 创建或检查目录（权限 0700，属主是当前用户，见 5.1）。
3. 要自己监听时，先连一下 socket：能连上说明已经有人在监听（另一个 operord，或者服务管理器），报错退出，不去动它。这一步在拿锁之前做，因为连服务管理器的 socket 会让它拉起一个 operord，那个 operord 要拿锁。
4. 打开 `operord.lock`，用 `std.Io.File.tryLock` 加排他锁。失败说明已经有 operord 在运行，报错退出。
5. 要自己监听时，删掉没人监听的残留 `operord.sock` 再 bind，退出时删除它。socket 属于服务管理器时这两件事都不做：operord 退出后，服务管理器继续在上面监听。
6. 打开日志文件（6.5），读回 `runs/` 里的运行记录（5.4）。日志在拿到锁之后才打开，所以只有一个 operord 写它。
7. VISA 在第一次需要时才加载，加载失败只让对应的请求报错。没装 VISA 的机器上照样能跑 dry-run。

以上都已实现（`src/daemon/activation.zig`、`src/daemon/RuntimeDir.zig`、`src/operord/main.zig`）。operord 可以用 `--visa-lib` 指定 VISA 库，和 `operor run` 一样。

原计划还要写 `operord.json`（pid、版本、协议版本、socket 路径、启动时间），供 `operor daemon status` 读取。没有做：`daemon.status` 不要求 `hello`，任何版本的客户端都能直接问到这些信息，这个文件就没有读者了。

进程崩溃时操作系统会释放文件锁，所以不会因为锁文件残留而起不来。

## 6.2 按需启动

operord 由平台的服务管理器在第一个客户端连接时启动（socket activation），客户端只管连接：

- Linux：systemd 用户实例里的 `operord.socket` 和 `operord.service`（`~/.config/systemd/user/`）。socket 单元监听 `$XDG_RUNTIME_DIR/operor/operord.sock`（`SocketMode=0600`、`DirectoryMode=0700`），有连接进来时启动 service 单元里的 operord，并把 socket 交给它。`operor daemon install` 若检测到当前会话尚无 `nice -10` 权限，会通过一次 `sudo` 同时给 `operor`/`operord` 设置 `cap_sys_nice+ep`（立即生效）并写入 `/etc/security/limits.d/operor-<user>.conf`（下次登录后跨升级持久生效）；`sudo` 失败或非交互终端无法提权时直接报错退出（见 [CLI 文档](../cli.md#scheduling-priority-and-sleep-prevention)）。
- macOS：launchd 的 launch agent（`~/Library/LaunchAgents/io.github.uwni.operord.plist`），在 `Sockets` 里定义同一个 socket（权限 0600），并设置 `ProcessType = Interactive`，避免系统把正在采样的守护进程当作低优先后台任务限流。

后台运行的一切由服务管理器负责：operord 没有终端，标准输出接到 journal（systemd）或丢弃（launchd），在服务管理器给的 cgroup 和工作目录里运行；用户注销时它被停止，`stop` 时收到 SIGTERM。operord 空闲退出（6.3）后，服务管理器继续监听，下一个连接再拉起一个。所以不需要传统的双重 fork：那是没有服务管理器的 SysV 时代，程序只能自己把自己变成后台进程的做法。在 systemd 下这样做反而会让 systemd 失去对进程的管理，而且也逃不出登录会话的 cgroup。

`operor daemon install` 写好这些文件，再让服务管理器加载（`systemctl --user enable --now operord.socket`，或 `launchctl bootstrap gui/<uid>`），最后连接一次，确认服务管理器确实会拉起 operord，并显示它的 pid。launchd 在 `launchctl` 返回之后才建好 socket，所以这次连接可能要稍等一下，和 Windows 上等 operord 启动用的是同一段代码。`operor daemon uninstall` 停掉并删除它们（`src/cli/service.zig`）。安装脚本装好二进制文件后会运行 `daemon install`。

- 单元和 property list 里都写绝对路径。operord 就是 operor 所在目录下的那个；socket 路径由 `protocol.paths` 算出，和客户端连接的完全一致。安装时设置了的 `OPEROR_RUNTIME_DIR`、`OPEROR_STATE_DIR` 会写进 service 的环境，让 operord 和客户端用同一组目录。
- 安装前如果有 operord 在运行，先请它关闭，再卸掉旧的定义，这样服务管理器才能接管 socket；它有进行中的运行时拒绝安装。
- Linux 上需要 `XDG_RUNTIME_DIR`，也就是要在登录会话里安装。

客户端连不上 socket 时：

- Linux、macOS：说明服务管理器没在为 operord 监听。客户端不会自己启动它，而是提示运行 `operor daemon install`，或者在终端里直接运行 `operord`。没有 systemd 的 Linux 只能用后者，或者把它写进自己的 init 系统的服务定义。
- Windows：AF_UNIX 没有按需激活的机制，所以由 operor 自己启动 operord（`daemon_client.launch`）。它不开控制台窗口，收不到这个终端里的 Ctrl-C；工作目录设为安装目录，不占用客户端的工作目录；带上和服务管理器启动时一样的空闲超时。然后每隔 5 到 200 毫秒重试连接，最多等 2 秒。Windows 没有僵尸进程和控制终端的问题。这一点还没在 Windows 上实际验证。

`operor daemon start` 在 Linux、macOS 上只是连接一次，服务管理器随之启动 operord；在 Windows 上和上面一样启动它。连上之后 `hello` 返回 `protocol_mismatch` 时，客户端用 `daemon.status` 问出对方的版本，提示先 `operor daemon stop`。

## 6.3 空闲退出

没有进行中的运行、没有客户端连接、也没有交互会话，持续 `--idle-timeout` 后自动退出；这期间有任何变化，计时都从头开始。默认值取决于谁启动了它：服务管理器启动的（以及 Windows 上 operor 启动的）默认 10 分钟，因为下一个客户端会让它再被启动；在终端里直接运行的默认不退出。`--idle-timeout 0` 表示不自动退出。已结束运行的记录在 `runs/` 里，operord 退出后仍然能查到。

已实现：`Activity`（`src/daemon/Activity.zig`）在一个锁下记录客户端数和未结束的运行数，变化时广播；`Server` 里有一个等待任务，用 `std.Io.Condition.waitTimeout` 等到空闲满时长后请求关闭，没有轮询。

## 6.4 关闭

收到 SIGTERM、SIGINT、SIGHUP 或 `daemon.shutdown` 时：

1. 停止接受新连接和新运行。
2. 处理进行中的运行：`daemon.shutdown` 默认拒绝，`cancel_runs` 为 true 时才取消；SIGTERM（服务管理器停止它、系统关机或 `kill`）和 SIGHUP（运行它的终端关了）直接取消所有运行。
3. 等待运行执行完 teardown 并关闭仪器，最多等 30 秒。
4. 删除自己创建的 socket（属于服务管理器的不动），释放锁，退出。

现在的实现（`Server.serve`）：信号处理函数、`daemon.shutdown` 和空闲计时都只设置一个 `std.Io.Event`；`serve` 醒来后取消空闲计时和 accept 任务，取消连接所在的 `std.Io.Group`（连接的订阅推送随之停止），再请求所有运行停止，最多等 30 秒（`Activity.waitForRuns`）。每个运行有一个等待任务，运行停下后写好 `run.json` 才算结束。都停下了就删除自己创建的 socket、释放锁、正常退出；30 秒内没停下的，记一条错误后直接以 1 退出，这些运行在下次启动时记为 `OperordExited`（5.4）。

`operor daemon stop` 发出 `daemon.shutdown` 后，一直等到 operord 释放锁才返回：它用阻塞的 `File.lock` 等锁，和 35 秒的 `sleep` 一起放进 `std.Io.Select`，谁先完成就用谁，没有轮询。所以 `operor daemon stop && operor daemon start` 不会撞上还没退出的旧进程。operord 由服务管理器启动时，`daemon stop` 会说明下一个客户端连接时它会再被启动。

## 6.5 日志

operord 自己的日志写到 `operord.log`：启动和退出、客户端连接和断开（带 `hello` 里的客户端名）、运行开始、结束和删除、空闲退出、内部错误。超过 10 MiB 时改名为 `operord.log.1`（替换上一个），再开一个新文件。运行本身的输出不写在这里，而是在各自的事件日志里。

已实现（`src/daemon/LogFile.zig`）：operord 通过 `std_options.logFn` 把 `std.log` 接到日志文件，daemon 的代码直接用 `std.log`。每行以 UTC 时间开头，例如 `2026-11-27T03:20:55.123Z info: run 20261127_032055_123_a4f9 finished`。写日志时屏蔽取消，和 `std.log.defaultLog` 一样。每行同时写到 stderr：在终端里直接运行时能看到，systemd 启动时进 journal，launchd 启动时丢弃。

## 6.6 构建与发布

- `build.zig` 增加第二个可执行文件 `operord`，入口是 `src/operord/main.zig`（已实现）。`zig build test` 也运行 protocol 模块和 operord 的测试。
- 发布包里同时放 `operor` 和 `operord`（CI 的 Package Artifact 步骤），`install.sh` 和 `install.ps1` 两个都安装；没有 `operord` 的旧版本照样能装。
- `install.sh` 先把新文件复制到同一目录下的临时文件，再改名替换，正在运行的 operord 继续用它启动时的文件。然后运行 `operor daemon install`（6.2），它会停掉没有进行中运行的旧 operord；注册失败（比如没有 systemd）只给出提示，不让安装失败。Windows 不能替换正在运行的 exe，`install.ps1` 复制失败时提示先停掉它再装。
- 两个程序必须来自同一个版本。协议版本不同时 `hello` 失败，客户端提示先 `operor daemon stop`；只是版本号不同时照常工作，`operor daemon status` 会同时列出两边的版本（见第 11 节）。
