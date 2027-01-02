# 命令行工具

七个工具都由 `tunnel/cmd/` 下的源码构建，release 的 `ktubeel-tools-<os>-<arch>.zip` 里各平台一套（解压即用的干净文件名：`ktubeeld`、`ktubeel-client`、`ktubeel-ping`、`ktubeel-echo`、`ktubeel-rtt`、`ktubeel-probe`、`ktubeel-check`），CI 的 `tunnel-binaries` 产物也包含全部平台版本。

没装压缩包时也可以单独装：

```bash
go install github.com/ppoottaatto/ktubeel/tunnel/cmd/<工具名>@latest
```

## ktubeel-check

判断当前网络的 NAT 类型，决定双向打洞能不能成。

```powershell
ktubeel-check.exe
```

输出会说明是锥形（cone）还是对称（symmetric）：

- **锥形**：同一个内网端口对外始终映射到同一个公网端口，打洞可行；
- **对称**：每个目标地址分配不同的公网端口，打洞基本不可能，只能用中转或原版 TCP。

```powershell
ktubeel-check.exe -psk "候选密码"
```

带上密码时会同时检查这个密码是否已被别的服务端占用。

## ktubeel-ping

测一次通过 KCP 隧道的延迟，用来判断链路质量。

```powershell
ktubeel-ping.exe <host:port>
```

输出示例：

```
经 KCP 隧道: min=42ms p95=61ms avg=48ms
```

## ktubeel-rtt

链路 RTT 明细（逐包），用于排查抖动。

```powershell
ktubeel-rtt.exe <host:port>
```

## ktubeel-echo

在本机起一个回声服务，用来验证隧道能不能通到某一端。

```powershell
ktubeel-echo.exe -port 9000
```

对端可以 `ktubeel-probe <你的地址>:9000` 打回来验证。

## ktubeel-probe

单次连通性探测：发出一个探测包，打印是否收到回应及耗时。

```powershell
ktubeel-probe.exe <host:port>
```

## ktubeel-client

命令行客户端，把本地 TCP 连接经隧道转发到对端。CI 的 `java <-> go interop` 作业就是用它和 Java 客户端互通的。

```powershell
ktubeel-client.exe -peer 1.2.3.4:26000 -listen 127.0.0.1:25565
```

- `-peer`：对端隧道地址（`host:port`）；
- `-listen`：本地监听地址，连上来的 TCP 会被转发过去。

## ktubeeld

服务端网关，见 README 的「快速开始」。

```powershell
ktubeeld.exe -port 26000 -psk "密码"
```

常用参数：

| 参数 | 说明 |
| --- | --- |
| `-port` | 默认端口（UDP 与 Minecraft 都用它） |
| `-port-udp` | 单独指定对外 UDP 端口 |
| `-port-mc` | 单独指定 Minecraft TCP 端口 |
| `-port-tcp` | 额外监听 TCP：`KTUB` 握手进 Ktubeel 协议，否则原始字节转发（保留 Ktubeel 记录层压缩/引用/缓存/恢复） |
| `-signal-port` | 自建信令端口（裸 TCP 帧，无 HTTP），启用后不再连公共 MQTT / ntfy |
| `-proxy-protocol` | 转发时带 PROXY protocol，让服务端看到玩家真实 IP |
| `-psk` | 共享密码（也可用环境变量 `KTUBEEL_PSK` 提供） |
| `-psk-only` | 拒绝无法出示共享密码的匿名直连客户端 |
| `-log` | 日志文件 |
| `-v` | 详细日志（含会话统计 `stats ... refs= batch= resumes=`） |

同名文本文件（`ktubeeld.txt` 之类）里的参数会自动追加到命令行后面，见 README。
