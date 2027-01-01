# Ktubeel v1.1.0

Ktubeel 是一个面向 Minecraft Java 版的 **P2P 隧道 + 网关侧带宽优化** 项目：服务端只需要一个独立的 Go 网关进程（`ktubeeld`），插件服本身不用装任何服务端模组；玩家客户端装一个 Fabric 模组，就能在 UDP 隧道或 TCP 连接上获得类似 Keel 的重复包去重与流式压缩收益。

> **重要前提：Minecraft 服务端必须关闭在线模式（`server.properties` 里 `online-mode=false`）。** 开启在线模式时登录阶段会协商端到端加密，网关只能看到密文，Ktubeel 自动回退为原始字节透传，能正常进服但没有压缩/引用/缓存优化。

## 下载

| 文件 | 说明 |
| --- | --- |
| `ktubeel-1.1.0+mc26.3fabric.jar` | Minecraft 26.3 客户端模组（Java 25，Fabric Loader ≥ 0.20.1，不需要 Fabric API） |
| `ktubeel-1.1.0+mc1.21.11fabric.jar` | Minecraft 1.21.11 客户端模组（Java 21，Fabric Loader ≥ 0.16.14） |
| `ktubeeld-windows-amd64.exe` | 服务端网关，Windows x64 |
| `ktubeeld-windows-arm64.exe` | 服务端网关，Windows ARM64 |
| `ktubeeld-linux-amd64` | 服务端网关，Linux x64 |
| `ktubeeld-linux-arm64` | 服务端网关，Linux ARM64 |

## 功能一览

- **网关侧 Ktubeel 流协议 v1**：网关在 Minecraft 服务端 TCP 与客户端传输之间插入一层记录层。
  - 每个方向维护最近 32 KiB 明文的滚动字典，记录用带预设字典的原始 DEFLATE 压缩，连续相似数据包的压缩率显著提高。
  - 登录阶段结束后，长度 ≥ 256 B 且 ≤ 4 MiB 的客户端下行包以 16 字节 SHA-256 前缀做内容寻址：相同内容第二次出现直接发引用（`RecordRef`），不再传原文。
  - 客户端把见过的包缓存在游戏目录 `ktubeel-cache/`，下次连接在握手 manifest 里声明最多 2048 条，网关在登录完成前绝不引用，登录后即可跨连接复用；会话内另有 8 MiB 环形缓存。
  - 在线模式（后端发出 Encryption Request）自动回退：等客户端回应后双方切为纯字节透传，不破坏连接，只是不再做包级优化。
  - 兼容旧客户端：通道首 4 字节不是 `KTUB` 的客户端按原有 Tuberl 协议逐字节透传，老玩家照常进服。
- **地址统一并自动探测**：只保留原有的 `p2p:`、`udp:`、`tcp:` 三种前缀；不需要任何特殊前缀来开启优化——模组对每条连接先发 Ktubeel 握手，对端是 `ktubeeld` 就自动启用压缩/引用/缓存，是旧网关或普通服务端就自动退回原始字节透传（失败结果缓存 60 秒）。
- **TCP 压缩传输**：`ktubeeld -port-tcp` 现在同时支持 Ktubeel 与原始字节转发；`tcp:<密码>` 地址（经 rendezvous 查到公网 IPv6 后走 TCP）与原版直连 `主机:端口` 到 TCP 监听端口，都会自动探测并启用优化。
- **原版直连也能压缩**：在游戏内直接用 `主机:端口` 连接 `ktubeeld` 的 TCP 监听端口时，模组会经本地桥接自动探测并启用 Ktubeel；连接普通服务器则透明 TCP 转发（单人游戏不受影响）。
- **掉线等待重连（会话恢复）**：协商启用 Ktubeel 的连接在物理链路中断后不再立刻断线——客户端保持游戏内连接并自动重连（最长约 15 秒），网关保留 Minecraft 服务端连接、记录层字典与重复包缓存；重连成功后通过 `KTUR`/`KTRA` 握手按已完整解码的字节偏移续传（每方向保留最近 2 MiB 历史，会话 token 鉴权），玩家留在服务器里继续游戏。正常退出与服务端断开用 `RecordBye` 干净结束；超过恢复窗口或历史不足时按正常断线处理。`p2p:`/`udp:` 重连会重建通道并在底层路径失效时重新打洞。
- **小包批量合并（RecordBatch）**：同方向 4 毫秒内到达或累计不足 16 KiB 的小包（真实大小 < 16 KiB，多为实体更新、移动、方块变化等）会被合并进同一条 `RecordBatch` 记录，共享一次记录头和一次带 32 KiB 字典的 DEFLATE 压缩流；超过阈值的单个大包（区块数据、登录阶段大包等）立即按原记录发送，不额外等待。网关与客户端在握手时用独立的 `FlagBatch` 能力位协商，旧版模组/网关照常逐包记录；TCP 与 UDP/KCP 路径共用，小包场景下记录层字节与 KCP 分段数/数据报数量都明显下降。
- **游戏内流量面板（F3+K）**：游戏中按 `F3 + K` 打开实时统计面板，再按依次切换「详细 → 简略 → 关闭」。按原版预估、当前实测、节省率三列对照显示下载/上传速率、总带宽、累计下载/上传与合计流量，并给出预计节省字节、重复包引用次数（含替代的负载字节）与会话恢复次数；链路中断重连中、回退原始透传、对端不支持时都有对应提示。只读取本机连接计数，不额外发包。
- **与 Tuberl 兼容**：隧道握手、加密与 PSK 派生沿用我的 Tuberl 1.1.0；旧版 `tuberld` 服务端可被自动识别并退回纯字节透传（不压缩也可正常进入），`ktubeeld` 也兼容旧 Tuberl 客户端与直接连接 TCP 监听的原版客户端。
- **自带传输层**：自实现 KCP 可靠流、每个数据报 AES-GCM 加密、密钥交换与 PSK 认证、IPv4/IPv6 双栈、`-proxy-protocol` 透传玩家地址。
- **实测结果**（真实 Leaf 26.3 离线服、`network-compression-threshold=256`，直接对照原版线缆流量）：
  - 原版对照（脚本化登录 + 配置 + 出生点 15 秒，共 305 帧）：解压后 payload 2,380,939 B，原版 TCP 线缆实际只发了 205,777 B（原版逐包 zlib 已把它压到 8.6%）；
  - Ktubeel 首次进服（无缓存，manifest=0）：记录层输出 181,943 B，相比原版线缆流量节省约 12%（相对解压 payload 是 92.9%，但那个口径包含原版本来就会做的压缩，不代表真实带宽节省）；
  - 带热缓存第二次进服（manifest=190）：记录层输出 17,257 B，196 个引用替代 2,310,220 B payload，相比原版线缆流量节省约 92%；
  - 实际游戏实测（首次进服约 1 分 50 秒，会话内 628 个引用替代 8.49 MB payload）：记录层输出 1.46 MB，按原版约 8.6% 线缆/负载比估算，相对原版线缆流量节省约 35–45%；
  - 以上 `tunnel_out` 均为记录层字节，不含 KCP/UDP/IP 开销；网关 `stats` 同时打印 `saved_payload`（相对解压 payload）与 `saved_wire`（相对原版线缆字节，上限估计）两种口径。
- **工具链要求**：网关必须用 Go 1.27+ 编译（Go 1.25/1.26 的 `compress/flate` 在预置字典 + stored 块下会输出损坏数据，Go 1.27 已修复；旧工具链下网关会自动退化并打印 warning）。

## 快速开始

### 服务端网关

```bash
# 隧道 UDP 端口与 Minecraft TCP 端口相同（默认 25565）
./ktubeeld -port 25565 -psk <共享密码>

# 分开指定端口，并同时开启 TCP 监听（UDP 26001、TCP 26001 都转发到本机 Minecraft 的 TCP 26000）
./ktubeeld -v -port 26001 -port-mc 26000 -port-tcp 26001 -psk <共享密码> -log ktubeeld.log
```

常用参数：`-port`（UDP 与默认 TCP 目标）、`-port-udp`、`-port-mc`、`-port-tcp`、`-psk`、`-psk-only`、`-stun`、`-rendezvous`、`-proxy-protocol`、`-idle`、`-log`；`ktubeeld -h` 可看完整说明，架构细节见 `docs/ARCHITECTURE.md`。`-port-tcp` 需与公网 UDP 端口同号才能让 `tcp:` 地址走通；TCP 监听不叠加 Ktubeel/UDP 隧道那层 AES-GCM 加密，承载的是原版 Minecraft TCP 字节流，Minecraft 自身协商的协议加密照常透传（此时自动回退原始字节转发）。

### 客户端

1. 把对应游戏版本的 `ktubeel-*.jar` 放进该实例的 `mods/` 目录。
2. 游戏内「多人游戏 → 直接连接」填 `p2p:<共享密码>`（外网/打洞）、`udp:主机:端口[#密码]`（直连 UDP）、`tcp:<共享密码>`（IPv6 TCP），或直接填原版地址 `主机:端口`。
3. 也可以按 `ktubeel.txt` 的规则写服务器列表：

```
我的插件服:p2p:my-secret
直连优化服:udp:203.0.113.7:26001#my-secret
IPv6 直连:tcp:my-secret
原版直连:mc.example.com
```

### 确认优化生效

- 网关 `-v` 日志每条会话结束打印 `stats raw_in=… backend_wire=… tunnel_out=… refs=… ref_bytes=… manifest=… resumes=… saved_payload=…% saved_wire=…%`；`saved_wire` 才是相对原版线缆流量的节省上限估计，第二次进服 `refs` 与 `saved_wire` 会明显更高，`resumes` 为掉线恢复次数，`batch=true` 表示本次会话启用了小包批量合并。
- 客户端游戏目录出现 `ktubeel-cache/`（32 位十六进制哈希文件名）即缓存已生效；第二次连接的 `logs/latest.log` 中可见 `ktubeel: session accepted, manifest=<非 0>`；退回透传时可见 `ktubeel: peer does not speak the Ktubeel protocol, using raw passthrough`。

## 兼容性

- 客户端模组：Fabric，Minecraft 26.3（Java 25 / Loader ≥ 0.20.1）与 1.21.11（Java 21 / Loader ≥ 0.16.14）。
- 不修改 Minecraft 的网络栈与数据包内容，可与 Sodium、ReplayMod、Fabric API 等模组共存。
- 在线模式（`online-mode=true`）后端：连接自动回退为纯字节透传，能正常游戏但没有包级优化与会话恢复。
- 服务端旧版 `tuberld` 或普通 Minecraft 服务端：模组自动退回纯字节透传，可正常连接（无压缩）。
- 会话恢复仅适用于 Ktubeel 记录层生效的连接；原始透传与在线模式回退后的连接不支持恢复，超过约 15 秒恢复窗口后按正常断线处理。
- 版本互操作：1.1.0 模组连 1.0.0 网关（或 1.0.0 模组连 1.1.0 网关）仍可正常使用压缩、引用、缓存与会话恢复，只是不启用 `RecordBatch` 小包合并（由握手能力位自动协商）；1.0.0 的模组、网关与发布页继续保留在 release 中。

## 文档与许可

- `README.md`：总览、地址说明与构建/测试
- `docs/KTUBEEL.md`：Ktubeel 流协议 v1 规范（含 `RecordBatch` 与握手能力位）与自动探测说明
- `docs/ARCHITECTURE.md`、`docs/NAT-TRAVERSAL.md`、`docs/RENDEZVOUS.md`：隧道、打洞与信令细节
- 许可：LGPL-3.0-only；Ktubeel 和 [Tuberl](https://github.com/ppoottaatto/tuberl) 都是我的项目，隧道/传输/模组基础来自 Tuberl（见 `NOTICE`），Ktubeel 新增部分同样以 LGPL-3.0-only 发布。
