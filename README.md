<p align="center">
  <img src="docs/ktubeel-lockup.svg" alt="Ktubeel" width="420">
</p>

# Ktubeel

Ktubeel 是 Minecraft Java 版的 **P2P 隧道 + 网关侧带宽优化** 工具：服务端只需在原版 / 插件服旁边运行一个独立的 Go 网关 `ktubeeld`，玩家客户端安装一个 Fabric 模组，就能在 UDP 隧道或 TCP 连接上获得类似 [Keel](https://github.com/chaoji233/Keel) 的传输层优化——**跨包字典压缩、重复包引用、本地磁盘缓存**。

> **重要前提：Minecraft 服务端必须关闭在线模式（`server.properties` 里 `online-mode=false`）。**
> 开启在线模式时，登录阶段双方会协商出端到端加密，网关只能看到密文，Ktubeel 会自动回退为原始字节透传——此时仍能正常进服，但**没有任何压缩、引用或缓存优化**。原因与处理方式见下文「兼容性与注意事项」。

- **服务端零改动**：不需要安装任何插件或模组，`ktubeeld` 只通过本地 TCP 连接原版 Minecraft 服务端；
- **自动识别**：隧道连接（`p2p:` / `udp:`）在连接时自动探测对端，TCP 地址（`tcp:` / `tcp:主机:端口` / 普通 `主机[:端口]`）在后台做一次轻量探测并缓存结果；对端是 `ktubeeld` 网关就经本地桥接启用记录层优化，是普通服务器则直接连接、不绕桥；
- **小包合并**：同方向已排队的多个小数据包会合并进一条 `RecordBatch` 记录再压缩（由握手能力位协商，旧版模组/网关自动退回逐包记录），明显降低小包场景的记录头、压缩块与 KCP 分段开销；队列一空立即发送，不给孤立小包增加定时等待；
- **UDP 隧道与 TCP 都支持优化**：UDP 走 KCP + AES-GCM + P2P 打洞（隧道层沿自我的另一个项目 [Tuberl](https://github.com/ppoottaatto/tuberl)）；TCP（`tcp:`、`tcp:主机:端口`、`-port-tcp` 监听的网关）识别为 Ktubeel 网关时同样启用记录层压缩/引用/恢复；普通 TCP 服务器则和原版客户端一样直接连接；
- **掉线等待重连**：网络闪断时客户端不会退出游戏，网关保留服务端连接与会话状态，在恢复窗口内重连成功后继续原字节流，玩家留在服务器里；
- **自建信令**：不想依赖公共 MQTT / ntfy 时，`ktubeeld -signal-port` 开一个只跑原始 TCP 帧的信令端口（无 HTTP），客户端写 `p2p:{主机:端口}` 即可直连自己的信令服务器；
- **配置外置**：服务器列表放在游戏目录的 `config/ktubeel.cfg`（首次启动由 jar 内模板复制），升级模组不再覆盖；网关也支持同名参数文件（`ktubeeld.txt`）；
- **不改动游戏**：只改变传输编码，不解析 play 阶段数据包，与插件、模组、游戏版本无关。

> 许可证：**LGPL-3.0-only**，与我的 Tuberl 相同（见 `LICENSE`、`GPL-3.0.txt`、`NOTICE`）。

## 工作原理

```
 Minecraft 客户端（Fabric + ktubeel 模组）                  服务端所在网络
 ┌──────────────────────────────────┐                ┌──────────────────────────────────┐
 │ 原版连接逻辑（未改动）             │                │  Minecraft 插件服 / 原版服         │
 │   TCP 127.0.0.1:<临时端口>        │                │   原版 TCP 25565（零改动）         │
 │            ▲                     │                │            ▲                     │
 │            │ 普通 TCP             │                │            │ 普通 TCP             │
 │  LoopbackBridge（隧道/已识别网关） │                │  ktubeeld：Ktubeel 网关            │
 │   ├─ 对端支持 Ktubeel → 记录层     │                │   ├─ 记录层：DEFLATE + 32 KiB 字典 │
 │   └─ 否则 → 原始字节透传           │                │   ├─ 重复包 → 16 字节引用           │
 │  KCP + AES-GCM 隧道 或 直接 TCP    │                │   └─ 登录态观察 / 在线模式回退        │
 └──────────────┬───────────────────┘                └──────────────┬───────────────────┘
                │   UDP 打洞（KCP，AES-GCM）或 TCP 直连                 │
                └────────────────────────────────────────────────────┘
```

## 地址形式

模组拦截以下地址（前缀不区分大小写，可写进游戏目录的 `config/ktubeel.cfg`，也可在游戏内「直接连接」里填写）：

| 地址 | 路径 | 说明 |
| --- | --- | --- |
| `p2p:<密码>` | STUN + 公共 rendezvous 打洞 + UDP/KCP 隧道 | 默认入口，适合没有公网 IP 的客户端 |
| `p2p:{主机:端口}{主机2:端口}` | 自建信令（`ktubeeld -signal-port`）+ UDP/KCP 隧道 | 大括号里是信令服务器地址，可写多个、先响应的为准；不需要密码；信令里只有公网端点密文，数据通道用匿名 X25519（ECDH）握手加密 |
| `udp:主机[:端口][#密码]` | 直连已知 UDP 端点（KCP 隧道） | 无需 rendezvous；不写端口按 25565；`#密码` 可省略（匿名直连，服务端未开 `-psk-only` 时可用） |
| `tcp:<密码>` | 通过 rendezvous 查询服务端公网 IPv6，再用 TCP 连接 | 不走 KCP 隧道；对端识别为 Ktubeel 网关时经桥接启用优化，普通服务器直接连接；括号显示 `IPv6 Direct` |
| `tcp:主机:端口` | 只用 TCP，不经过 rendezvous | 对端识别为 Ktubeel 网关时经本地桥接并启用优化，普通服务器直接连接；不额外显示协议括号 |
| `主机[:端口]`（原版直连） | 同时尝试 UDP 隧道与 TCP 两条路 | UDP 立刻开始、TCP 晚 50 毫秒发起，先连上者生效；不写端口按 25565；TCP 一侧对普通服务器直接连接，识别为 Ktubeel 网关时走桥接优化 |

纯 `主机[:端口]`（和原版写法完全一样；不写端口按 25565）会**同时尝试两条路**：立刻开始 UDP 隧道，50 毫秒后再发起 TCP 连接，哪条先连上就用哪条；连接界面的状态文字后面会标出实际生效的协议，例如 `正在连接到服务器… (UDP)` 或 `(TCP)`。服务端只开了 UDP 隧道、只开了 TCP、或两个都开时，都不需要再手动选协议。

**TCP 地址的优化识别方式**（`tcp:` / `tcp:主机:端口` / 普通 `主机[:端口]` 的 TCP 路径）：

1. 模组对每个 TCP 端口在后台做一次轻量探测（一条 TCP 连接 + 一个 `KTUB` 握手），不阻塞连接流程；结果按端点缓存：识别为网关后 10 分钟内直接复用并后台刷新，普通服务器 60 秒后才会重新探测；
2. 对端回 `KTBA`（是 `ktubeeld` 网关）：该地址的后续连接走本地桥接，启用记录层压缩、重复包引用、磁盘缓存与会话恢复；
3. 对端不回 `KTBA`（普通 Minecraft 服务器、旧版 `tuberld`）：完全按 Tuberl / 原版方式**直接连接**，没有本地回环转发，也没有 1.5 秒探测等待；
4. 探测在服务器列表 ping、启动预读配置时就会提前发起；如果点「加入」时第一次探测还没完成，这次先直连（经网关 TCP 时就是原始字节转发），探测完成后下次连接即走优化。

**隧道连接（`p2p:` / `udp:`）会自动判断优化是否可用**，不需要特殊前缀：

1. 模组先向对端发送 Ktubeel 握手（`KTUB`）；
2. 对端是 `ktubeeld` 网关并回 `KTBA`：这条连接启用记录层压缩与重复包引用；
3. 对端是旧版 `tuberld` 网关或普通 Minecraft 服务端：自动改用新连接做原始字节透传；
4. 探测失败的结果会记住 60 秒，期间的后续连接直接透传，不再重复等待。

另外，纯 `主机[:端口]` 的竞速在一边胜出后会立即取消另一边：UDP 输掉时关闭正在握手的隧道，TCP 输掉时不再发起多余的连接。

**自建信令**：默认的 `p2p:<密码>` 经公共 `broker.emqx.io` / `test.mosquitto.org` / `ntfy.sh` 交换地址；不想用公共服务时，给 `ktubeeld` 加 `-signal-port <端口>`，客户端把密码位置换成大括号里的信令服务器地址即可，见下文「自建信令」。

## 下载

预编译产物在 [Releases](https://github.com/ppoottaatto/ktubeel/releases)（当前版本 `v1.2.0`，共 10 个文件）：

| 文件 | 说明 |
| --- | --- |
| `ktubeel-1.2.0+mc26.3fabric.jar` | Minecraft 26.3 客户端模组（Java 25） |
| `ktubeel-1.2.0+mc1.21.11fabric.jar` | Minecraft 1.21.11 客户端模组（Java 21） |
| `ktubeeld-windows-amd64.exe` / `ktubeeld-windows-arm64.exe` | 服务端网关，Windows x64 / ARM64 |
| `ktubeeld-linux-amd64` / `ktubeeld-linux-arm64` | 服务端网关，Linux x64 / ARM64 |
| `ktubeel-tools-windows-amd64.zip` 等 4 个 | 各平台全部命令行工具（解压即用，干净文件名） |

国内网络可以用镜像下载，把文件名换成上表任意一个即可：

```
https://v6.gh-proxy.org/https://github.com/ppoottaatto/ktubeel/releases/download/v1.2.0/ktubeel-1.2.0+mc26.3fabric.jar
```

### 命令行工具（可选）

release 里另附四个压缩包，一个平台一个，里面装齐该平台的全部工具：

| 压缩包 | 内容 |
| --- | --- |
| `ktubeel-tools-windows-amd64.zip` | `ktubeeld.exe`、`ktubeel-client.exe`、`ktubeel-ping.exe`、`ktubeel-echo.exe`、`ktubeel-rtt.exe`、`ktubeel-probe.exe`、`ktubeel-check.exe` |
| `ktubeel-tools-windows-arm64.zip` | 同上，Windows arm64 |
| `ktubeel-tools-linux-amd64.zip` | 同上，Linux amd64 |
| `ktubeel-tools-linux-arm64.zip` | 同上，Linux arm64 |

有 Go 环境（1.27+）的话也可以只装单个工具：

```bash
go install github.com/ppoottaatto/ktubeel/tunnel/cmd/ktubeel-check@latest
```

各工具用途见 [docs/TOOLS.md](docs/TOOLS.md)。

## 快速开始

### 1. 服务端：运行网关 `ktubeeld`

```bash
# UDP 与 Minecraft TCP 都用 25565
./ktubeeld -port 25565 -psk "换成随机串"
```

```bash
# 分开指定端口，并同时开启 TCP 监听（监听 TCP 端口，Ktubeel 握手或原始字节转发）
# UDP 26001 与 TCP 26001 都转发到本机 Minecraft 的 TCP 26000
./ktubeeld -port 26001 -port-mc 26000 -port-tcp 26001 -psk "换成随机串"
```

```bash
# 同时开一个自建信令端口（裸 TCP 帧，无 HTTP），不再连接公共 MQTT / ntfy
./ktubeeld -port 26001 -port-mc 26000 -port-tcp 26001 -psk "换成随机串" -signal-port 7000
```

- `-port` 同时作为 UDP 监听端口与默认的 Minecraft TCP 目标端口；
- `-port-udp` / `-port-mc` 分别覆盖两者；
- `-port-tcp` 额外监听一个 TCP 端口：客户端以 `KTUB` 握手就进入 Ktubeel 协议（启用压缩/引用/缓存/恢复），否则按原始字节转发给 Minecraft 服务端（原版客户端，或还没被探测识别的连接）。`tcp:` 地址使用服务端的公网 IPv6 端口，因此要让 `tcp:` 生效，`-port-tcp` 应与公网 UDP 端口相同；`tcp:主机:端口` 则直接连到指定的端口；
- UDP 必须能从公网（或对端）直达；`-psk` 用于 rendezvous 与 `p2p:` 客户端（也可用环境变量 `KTUBEEL_PSK`）；
- `-signal-port` 开一个自建信令端口（只跑裸 TCP 帧，完全无 HTTP），同时禁用公共 MQTT / ntfy；对外的 7000 端口需要能从客户端连到；
- `ktubeeld` 启动时还会读当前目录里与自己同名的文本文件（如 `ktubeeld.txt`），把里面的内容拆成参数追加到命令行后面，见下文「用同名文件传参数」；
- `-v` 打印每条会话的统计（见下文）；
- 其它参数（`-stun`、`-rendezvous`、`-proxy-protocol`、`-idle`、`-refresh`、`-check-psk`、`-log`）见 `ktubeeld -h`、[docs/TOOLS.md](docs/TOOLS.md) 与 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

### 2. 客户端：安装模组

把对应版本的模组 jar 放进该游戏实例的 `mods/` 目录，不需要 Fabric API：

- `ktubeel-1.2.0+mc26.3fabric.jar`：Minecraft 26.3 / Java 25 / Fabric Loader ≥ 0.20.1；
- `ktubeel-1.2.0+mc1.21.11fabric.jar`：Minecraft 1.21.11 / Java 21 / Fabric Loader ≥ 0.16.14。

在游戏内「多人游戏 → 直接连接」填上表中的任意一种地址即可。也可以把服务器写进**游戏目录下的 `config/ktubeel.cfg`**（一行一个，`名称:地址`，规则见文件内注释）：模组首次启动时会从 jar 内的模板 `ktubeel.cfg` 自动生成这个文件，之后直接编辑该文件、重启游戏即可，升级模组不会覆盖它：

```
我的插件服:p2p:my-secret
自建信令服:p2p:{1.2.3.4:7000}
直连优化服:udp:203.0.113.7:26001#my-secret
IPv6 直连:tcp:my-secret
原版直连:mc.example.com
```

引号规则、注释写法等见 `config/ktubeel.cfg` 内的注释。旧版把列表放在 jar 内 `ktubeel.txt` 的方式已不再使用，从 1.1.0 升级后把原来的行贴进 `config/ktubeel.cfg` 即可。

### 自建信令（不走公共 MQTT）

默认用 `broker.emqx.io` / `test.mosquitto.org` / `ntfy.sh` 交换地址。不想用公共服务的，让 `ktubeeld` 自己开一个信令端口：

```powershell
ktubeeld.exe -port 26001 -port-mc 26000 -port-tcp 26001 -psk "换成随机串" -signal-port 7000
```

- 这个端口**只跑原始 TCP 帧，完全没有 HTTP**（4 字节大端长度前缀 + 单行 ASCII：`SUB` / `PUB` / `PING` / `MSG`），可以安全地经过带 DPI 的 TCP 隧道；
- 加了 `-signal-port` 就**不再连接任何公共 MQTT / ntfy**；
- 连接先做一次明文 X25519 交换（`HELLO` / `WELCOME`），之后每帧都用会话密钥做 AES-GCM 加密，信令服务器只转发密文；
- 普通信令订阅空闲 3 分钟回收，客户端每 45 秒 `PING` 一次，单帧上限 64 KiB。

客户端把密码位置换成大括号包住的信令服务器地址，可以写多个，谁先响应就用谁：

```
p2p:{1.2.3.4:7000}{example.com:7000}
```

- 大括号里是 `host:port`，对外暴露几个写几个；
- `p2p:<密码>` 的老写法保持可用（走公共 MQTT / ntfy）；
- 自建信令**不需要独立密码**：信令通道的 topic 与负载密钥是固定占位值（`ktubeel-signal-v1`），里面只有公网端点密文；`p2p:{主机:端口}` 地址本身不带密码，所以数据通道用匿名 X25519（ECDH）握手加密，**网关不要加 `-psk-only`**（否则会拒绝这类匿名客户端）；需要 PSK 鉴权时用 `p2p:<密码>` 或 `udp:主机:端口#密码`。

### 用同名文件传参数

`ktubeeld` 启动时会看**自己所在目录**里和自己同名的文件（忽略后缀，排除自己）。

- 同名文件按忽略后缀计，但排除 `.log` / `.exe` / `.dll` / `.sys` / `.old` / `.bak` / `.tmp` / `.syso`（如日志 `ktubeeld.log` 不算）；
- 匹配到的文件数量 **≠ 1**：什么都不做，只按命令行参数运行；
- 有且仅有 **1** 个：当成文本读（超过 64 KiB、含 NUL 或不是合法 UTF-8 则忽略），把内容拆成参数**拼在命令行后面**；
- 拆出来的参数如果写错，报错和真在命令行里敲错完全一样（`flag provided but not defined: ...` + 用法，退出码 2）。

例如把 `ktubeeld.exe` 放在 `C:\Servers\ny\`，再放一个 `ktubeeld.txt`：

```
-port 26001 -port-mc 26000 -port-tcp 26001 -psk 换成随机串 -signal-port 7000
```

双击 `ktubeeld.exe` 就等于带着这些参数启动（命令行里直接敲的 `ktubeeld` 同样会读同目录的这个文件）。引号可以包住带空格的值，单双引号都行，不支持转义。

## 确认优化生效

以 `-v` 运行 `ktubeeld`，会话结束后日志会出现类似：

```
stats raw_in=2546091 client_raw=64 backend_wire=205777 tunnel_out=181943 refs=98 ref_bytes=164160 raw_packets=336 manifest=0 resumes=0 saved_payload=92.9% saved_wire=11.6% batch=true
```

- `raw_in`：服务器下发、**解压后**的数据包负载总字节。原版服务端对 ≥ 256 B 的包本来就会逐包 zlib 压缩，所以它比原版真实线缆流量大得多；
- `backend_wire`：网关从 Minecraft 服务端 TCP 实际读到的字节数（原版压缩后的真实线缆流量，公平基线）；
- `tunnel_out`：写入隧道的记录层字节（不含 KCP 重传、UDP/IP 头与加密开销）；
- `refs` / `ref_bytes`：被替换为 16 字节引用的包数及对应的解压负载字节数；
- `manifest`：客户端握手时带来的磁盘缓存哈希数量（回访玩家 > 0）；
- `resumes`：该会话在掉线后成功恢复的次数；
- `batch`：该会话是否协商启用了小包批量合并（`RecordBatch`）；
- `saved_payload = 1 - tunnel_out / raw_in`：相对解压负载的压缩率，包含原版本来就有的 zlib，**不代表**相对原版的带宽节省；
- `saved_wire = 1 - tunnel_out / backend_wire`：相对原版直连线缆流量的节省上限。首次进服通常只有百分之十几到三四十；带热缓存的回访由于命中跨连接引用，可以接近 90%。实际隧道还包含 KCP/UDP/IP 开销，因此真实端到端节省会略低于该值。

客户端侧：

- 首次进服后游戏目录下会出现 `ktubeel-cache/`（32 位十六进制哈希文件名），之后进服 `logs/latest.log` 中可见 `ktubeel: session accepted, manifest=<非 0>`；
- 日志中的 `ktubeel: peer does not speak the Ktubeel protocol, using raw passthrough` 表示对端不支持 Ktubeel，已自动纯字节透传。

## 掉线等待重连（会话恢复）

对协商启用 Ktubeel 的连接（`p2p:` / `udp:` 隧道，以及被识别为 Ktubeel 网关的 TCP 地址），传输中途断开不再立刻把玩家踢出：

- **客户端不退出游戏**：模组的本地回环连接保持打开，Minecraft 画面停在当前世界（期间不会收到新数据），后台自动重连；最多等待约 15 秒，从 0.25 秒逐步退避到 1 秒重试一次。
- **服务端保留玩家**：`ktubeeld` 不关闭到 Minecraft 服务端的连接，并保留记录层压缩字典、重复包缓存与已发送数据历史；重连成功后服务端以为连接从未断开，玩家仍留在世界里（仍可能受到游戏内伤害）。
- **续传字节流**：每个方向保留最近 2 MiB 已发送流历史；重连时双方交换已完整解码的字节偏移（`KTUR`/`KTRA` 握手，会话 token 鉴权），从对端偏移重放并继续，重复包、压缩状态、游戏协议都不会错位。
- **何时判定掉线**：物理连接读写报错立即触发；超过 20 秒没有任何入站数据（Minecraft 服务端大约每 15 秒发一次 KeepAlive）也会判定中断并尝试恢复。
- **正常关闭不等待**：玩家主动退出或服务端关闭连接时通过 `RecordBye` 干净结束，不会进入重连等待。
- **边界**：连接普通服务器的 TCP 直连（尚未识别为 Ktubeel 网关）没有记录层，不支持会话恢复；超过恢复窗口、需要重放的数据超出 2 MiB 历史、对端是旧网关/普通服务端（原始透传）或在线上模式回退到原始透传之后，也都会按正常断线处理。`p2p:`/`udp:` 重连时会重新打开通道，底层 UDP 路径失效时还会重建 P2P 客户端并重新打洞。

网关 `-v` 统计中 `resumes=<次数>` 显示该会话成功恢复的次数；客户端日志会打印 `ktubeel: connection lost ... reconnecting` 和 `ktubeel: connection restored`。

## 游戏内流量面板（F3+K）

进入服务器后按 **F3 + K** 可以打开一个实时统计面板，再按依次切换「详细 → 简略 → 关闭」。面板只读取本机连接的计数器，不向服务器额外发包，也不会上报任何数据。

详细模式示例：

```
Ktubeel（UDP）  已连接 8m39s
数据流        原版预估    当前实测    节省率
下载速率      298 KiB/s   8.26 KiB/s  97.2%
上传速率      62 B/s      36 B/s      41.0%
总带宽        2.443 Mbps  0.068 Mbps  97.2%
累计下载      160 MiB     13.1 MiB    91.8%
累计上传      175 KiB     107 KiB     38.8%
合计流量      160 MiB     13.3 MiB    91.7%
预计节省 147 MiB
重复包引用 657 次（替代 16.8 MiB）
会话恢复 3 次
```

- **原版预估**：不走 Ktubeel 时原版 TCP 实际要传的字节数——下载为网关从 Minecraft 服务端读到并每秒上报的原始线缆字节（服务端自己的逐包压缩后大小 + 长度前缀），上传为游戏写入本地回环连接的原始字节（含游戏自身的压缩与长度前缀）；两者都不含 TCP/IP 头部；
- **当前实测**：Ktubeel 记录层实际读写的字节（含记录头、批量合并与记录层压缩）；两侧都不含 KCP/UDP/IP 或 TCP/IP 头部，因此口径与网关的 `saved_wire` 接近，真实链路节省还会再低一点（KCP/UDP 头开销）；
- 旧版（1.0.0）网关不会上报下载基线：此时面板提示「等待网关上报原版下载流量」并只显示上传对比；上传或个别小包方向如果记录层字节反而多于原版，节省率会如实显示为负数（橙色），不做修饰；
- **重复包引用**：本次连接中由 16 字节引用替代下发的包次数与被替代的负载字节；
- **会话恢复**：掉线后成功自动续传的次数；链路中断等待重连期间标题会显示「链路中断，等待重连…」；
- **原始透传与回退**：对端不支持 Ktubeel（旧 `tuberld`、普通服务器）时显示「原始透传（未启用优化）」；在线模式等触发加密回退后显示「已回退原始透传」，此后不再统计节省；
- 简略模式只显示标题、总带宽与预计节省；打开任意界面（背包、聊天、暂停等）或按 F1 隐藏 HUD、打开 F3 调试界面时面板自动隐藏。

## 做了什么 / 没做什么

**做了**（全部是传输编码层面的优化，不改变游戏语义）：

1. **跨包流式压缩**：把原版帧解为负载后，用「最近 32 KiB 明文字典 + 原始 DEFLATE」重新压缩，窗口跨包共享；
2. **重复包引用**：登录结束后，长度 256 B – 4 MiB 的客户端下行包按内容哈希寻址；本会话内重复或客户端磁盘缓存中已有的包只发 16 字节引用；
3. **跨连接缓存**：客户端把见过的包缓存在 `ktubeel-cache/`，下次连接在握手中声明最近使用的至多 2048 条哈希，回访时网关可直接引用；
4. **安全回退**：登录阶段不缓存不引用；后端发出 `Encryption Request`（在线模式）时，等客户端回应后双方切回原始字节透传，不破坏连接；
5. **TCP 与 UDP 均可用**：UDP/KCP 隧道与 `-port-tcp` 的 TCP 连接共用同一套 Ktubeel 协议；
6. **会话恢复**：物理链路中断时保留两端连接与压缩/缓存状态，重连后按已解码偏移续传字节流（见上文）。
7. **小包批量合并**：握手协商后，同方向的多个小包合并为一条 `RecordBatch` 记录共享记录头与 DEFLATE 流（4 ms / 16 KiB 窗口，大包立即发送），减少记录层开销与下层的分段/数据报数量。

**没做**（与服务端同进程的 Keel 相比的边界）：

- 拿不到服务端语义（区块、调色板、光照、实体追踪等），没有区块级语义压缩；
- 不降低服务端 CPU/发包开销，两端各多一次分帧解码与重新压缩；
- 在线模式（`online-mode=true`）后端会回退到原始字节透传，能正常游戏但没有包级优化；离线模式（`online-mode=false`，多数插件服/私服）全程生效；
- 新探索区域首次出现的包只有流式压缩收益，重复包与回访收益需相同内容再次出现。

## 兼容性与注意事项

- **在线模式**：自动回退原始透传，不破坏账号验证与端到端加密；回退后的原始透传连接不支持会话恢复；
- **TCP 传输与 Minecraft 自身加密**：`tcp:` / `tcp:主机:端口` / 原版地址的 TCP 路径不叠加隧道那层 AES-GCM 加密，承载的就是原版 Minecraft TCP 字节流——Minecraft 协议自身协商的加密照常保留并原样透传；识别为 Ktubeel 网关时链路仍只是明文 TCP（只有记录层压缩/引用，无隧道加密），普通服务器则完全直连。需要独立于游戏的隧道加密请使用 `p2p:` / `udp:` 的 KCP + AES-GCM；
- **孤儿会话清理**：掉线后若超过 15 秒恢复窗口仍未重连，网关关闭对应的 Minecraft 服务端连接，与普通掉线一致；
- **模组兼容**：不替换 Minecraft 网络栈，与 Sodium、ReplayMod、Fabric API 等模组共存；
- **网关构建**：`ktubeeld` 必须用 **Go 1.27+** 编译。Go 1.25/1.26 的 `compress/flate` 在预置字典 + stored 块输出时有已知 bug（详见 [docs/KTUBEEL.md](docs/KTUBEEL.md)），`tunnel/go.mod` 已声明 `go 1.27`，旧工具链下网关会退化为不带字典的 DEFLATE 并打印 warning；
- **单人游戏**：原版单人世界与世界内局域网联机都不经过桥接；普通多人 TCP 服务器也直接连接，只有识别为 Ktubeel 网关的地址和隧道地址使用桥接；
- **配置文件位置**：服务器列表读游戏目录的 `config/ktubeel.cfg`（首次启动从 jar 内模板生成），不再读 jar 内的 `ktubeel.txt`；从 1.1.0 升级后把原列表贴进 `config/ktubeel.cfg` 即可。
- **版本互操作与发布**：release 同时保留 `v1.0.0`（未含流量面板与小包合并的旧版）、`v1.1.0`（1.2.0 之前的版本）和当前 `v1.2.0`。1.2.0 模组与 1.1.0 网关（或反之）仍可正常使用压缩、引用、缓存、`RecordBatch`、`RecordServerStats` 与断线重连（按握手能力位自动协商）；自建信令地址 `p2p:{主机:端口}` 需要模组与网关都是 1.2.0。
- **Tuberl 兼容**：隧道握手、加密、PSK 派生、普通地址的 UDP/TCP 自动选路（含胜出后取消另一条、直接连接普通 TCP 服务器）与自建信令沿用 Tuberl 1.2.0（PSK 派生前缀仍为 `tuberl-psk-v1|`）；旧版 `tuberld` 服务端的隧道连接可以被本模组自动识别并退回纯字节透传（不压缩也能正常进入），`ktubeeld` 同样兼容旧版 Tuberl 客户端与直接连接 TCP 监听的原版客户端。

## 目录

| 路径 | 内容 |
| --- | --- |
| `tunnel/` | Go 服务端：`ktubeeld` 网关（KCP、STUN、rendezvous、TCP 转发）与命令行工具；`internal/ktubeel/` 为 Ktubeel 协议实现 |
| `transport/` | 纯 Java 客户端传输层：KCP 隧道、Ktubeel 协议（`ktubeel.stream`）、`LoopbackBridge`、CLI 工具 |
| `mod/` | Fabric 26.3 客户端模组（Mixin 接入原版连接流程） |
| `mod-1.21.11/` | Fabric 1.21.11 客户端模组（同一份源码的旧版本适配） |
| `assets/` | Windows 网关可执行文件图标（`assets/ktubeel/icon.ico`，由 CI 用 `rsrc` 嵌入） |
| `docs/` | 协议与架构文档（见下） |
| `tools/` | 推送（`push.mjs`）与发布（`release.mjs`）脚本 |
| `.github/workflows/ci.yml` | 持续集成：Go 测试、图标资源与交叉编译（含工具压缩包）、Gradle 单测与模组构建、Java↔Go 互操作 |

## 构建与测试

构建与测试由 GitHub Actions 自动完成（`push` 触发），本地无特殊依赖：

- **`tunnel (go)`**：Go 1.27，`go vet ./...`、`go test ./...`，用 `rsrc` 为 Windows 构建嵌入图标，交叉编译 Windows/Linux × amd64/arm64 的 7 个命令行工具，并打包 4 个 `ktubeel-tools-<os>-<arch>.zip`；
- **`mod (gradle)`**：Java 25，`./gradlew :transport:test :mod:build :mod-1.21.11:build :transport:cliJar`，并校验模组 jar 中声明的 Mixin 类均存在；
- **`java <-> go interop`**：真实 `ktubeeld` + 假服务端 `ktubeel-mockmc` + Java 桥的端到端测试，覆盖 UDP/KCP 透传、Ktubeel（首次 `refs=2`、复用缓存 `refs=4`）、TCP 监听上的 Ktubeel，以及自动回退到原始 TCP。

## 文档

- [docs/KTUBEEL.md](docs/KTUBEEL.md)：Ktubeel 流协议 v1 的格式、两端一致性规则与自动探测说明；
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)：隧道架构（KCP、加密、信令、线程模型）；
- [docs/NAT-TRAVERSAL.md](docs/NAT-TRAVERSAL.md)：打洞原理与自检 `ktubeel-check`；
- [docs/RENDEZVOUS.md](docs/RENDEZVOUS.md)：rendezvous 传输、自建裸 TCP 信令与私有化部署；
- [docs/TOOLS.md](docs/TOOLS.md)：命令行工具与 `ktubeeld` 参数说明；
- [docs/RELEASE.md](docs/RELEASE.md)：当前版本（1.2.0）的更新日志（历史版本见 `docs/RELEASE-1.1.0.md`、`docs/RELEASE-1.0.0.md`）。

## 许可

LGPL-3.0-only。Ktubeel 和 [Tuberl](https://github.com/ppoottaatto/tuberl) 都是我的项目；隧道、传输、Fabric 客户端与构建工具来自 Tuberl，Ktubeel 协议与优化层为新增部分，均以 LGPL-3.0-only 发布。
