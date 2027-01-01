# Ktubeel

把 Minecraft Java 服务端的 **TCP 字节流**装进 **UDP + KCP + P2P 打洞**隧道（这部分来自
[Tuberl](https://github.com/ppoottaatto/tuberl)），并在此之上加了 **Ktubeel 流协议**：
对插件服 / 原版服做类似 [Keel](https://github.com/chaoji233/Keel) 的传输层优化——
跨包字典压缩 + 内容寻址的重复包引用 + 本地磁盘缓存——**服务端无需任何插件或 Mod**，
只要在服务器旁边跑一个网关 `ktubeeld`。

> 许可证与 Tuberl 一致：**LGPL-3.0-only**（见 `LICENSE`、`GPL-3.0.txt`、`NOTICE`）。

```
 Minecraft 客户端（Fabric + ktubeel 模组）                    服务端所在网络
 ┌───────────────────────────────────┐                ┌───────────────────────────────────┐
 │ 原版连接逻辑（完全没改）            │                │  Minecraft 插件服 / 原版服          │
 │   TCP 127.0.0.1:<临时端口>         │                │   原版 TCP 25565（零改动）          │
 │            ▲                      │                │            ▲                      │
 │            │ 普通 TCP              │                │            │ 普通 TCP              │
 │  LoopbackBridge（本机回环）         │                │  ktubeeld：Ktubeel 网关             │
 │   ├─ 普通地址：字节透传              │                │   ├─ 记录层：DEFLATE + 32K 字典      │
 │   └─ kp2p/kudp：Ktubeel 会话       │                │   ├─ 重复包 → 16 字节引用            │
 │  KCP(conv) + AES-GCM               │                │   └─ 登录态观察 / 在线模式回退         │
 └───────────────┬───────────────────┘                └───────────────┬───────────────────┘
                 │        UDP 打洞（无中转，直连）                        │
                 └───────────────────────────────────────────────────────┘
                       STUN 发现公网地址 → 交换地址 → 双向打洞 → KCP
```

## 地址形式

模组拦截以下虚拟地址（不区分大小写，可写在 `ktubeel.txt` 或服务器列表里）：

| 地址 | 路径 | 隧道协议 | 说明 |
| --- | --- | --- | --- |
| `p2p:<密码>` | STUN + rendezvous 打洞 | 透传字节（Tuberl 兼容） | 适用于任意 `ktubeeld`（老 `tuberld` 亦可） |
| `udp:主机:端口[#密码]` | 直连已知 UDP 端点 | 透传字节 | 无需 rendezvous；可匿名（X25519）或带 `#密码` |
| `tcp:<密码>` | rendezvous 问服务端公网 IPv6 | 无隧道（原版 TCP 直连） | 不经过网关，无优化 |
| `kp2p:<密码>` | STUN + rendezvous 打洞 | **Ktubeel** | 连接运行 `ktubeeld` 的服务端，启用优化 |
| `kudp:主机:端口[#密码]` | 直连已知 UDP 端点 | **Ktubeel** | 同上，直连形式 |

- `ktubeeld` 对两种客户端都兼容：客户端首 4 字节是 `KTUB` 即进入 Ktubeel 协议，
  否则按旧版 Tuberl 行为逐字节桥接。
- 只有 `kp2p:` / `kudp:` 会请求优化；普通 `p2p:` / `udp:` 保持纯透传，不会打扰没升级的网关。

## 快速开始

### 1. 服务端：运行网关 `ktubeeld`

`ktubeeld` 的参数与 `tuberld` 完全相同（它本身就是同一个程序改了名字并加了 Ktubeel 网关）：

```powershell
ktubeeld.exe -port 25565 -psk "换成随机串"
```

- `-port` 同时作为 UDP 监听端口和 Minecraft TCP 目标端口（默认 25565）；
- `-port-udp` / `-port-mc` 分别覆盖它们，例如 Minecraft 在 26000 而 UDP 26000 已被别的程序占用时：
  `ktubeeld.exe -port 26100 -port-mc 26000 -psk "随机串"`；
- UDP 必须能从公网（或对端）直达；`-psk` 用于 rendezvous 与 `p2p:`/`kp2p:` 客户端；
  匿名直连（无密码的 `udp:`/`kudp:`）默认可用，`-psk-only` 拒绝匿名；
- `-v` 打印每条会话的统计（`stats raw_in=… backend_wire=… tunnel_out=… refs=… saved_payload=…% saved_wire=…%`）；
- 其它参数（`-stun`、`-rendezvous`、`-proxy-protocol`、`-port-tcp`、`-idle`、`-refresh`、
  `-check-psk`、`-log`）含义见 `ktubeeld -h` 与 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

### 2. 客户端：安装模组

把 `ktubeel-1.0.0+mc26.3fabric.jar`（MC 26.3 / Java 25，Fabric Loader ≥ 0.20.1）或
`ktubeel-1.0.0+mc1.21.11fabric.jar`（MC 1.21.11 / Java 21，Loader ≥ 0.16.14）放进 `mods/`，
**不需要 Fabric API**。

服务器列表来自 jar 内的 `ktubeel.txt`（一行一个，规则与 Tuberl 相同：`名称:地址`；
带引号时以引号为界）：

```
我的插件服:kp2p:my-secret
直连优化服:kudp:203.0.113.7:25565
旧版隧道服:p2p:other-secret
原版直连:mc.example.com
```

也可以在「直接连接」里填 `kp2p:<密码>` 或 `kudp:主机:端口[#密码]`。

### 3. 确认优化生效

以 `-v` 运行 `ktubeeld`，玩家断线后（或 `-idle` 超时后）日志会出现类似：

```
stats raw_in=2546091 client_raw=64 backend_wire=205777 tunnel_out=181943 refs=98 ref_bytes=164160 raw_packets=336 manifest=0 saved_payload=92.9% saved_wire=11.6%
```

- `raw_in`：服务器下发、**解压后**的包 payload 总字节。原版服务端对 ≥256 B 的包本来就会逐包
  zlib 压缩，所以它比原版真实线缆流量大得多（实测约 8.6% 线缆/负载比）；
- `backend_wire`：网关从 Minecraft 服务端 TCP 实际读到的线缆字节（原版压缩后，公平基线）；
- `tunnel_out`：写入隧道的记录层字节（不含 KCP 重传、UDP/IP 头与加密 tag 开销）；
- `refs` / `ref_bytes`：被替换成引用的包数与对应解压 payload 字节数；
- `manifest`：客户端 Hello 里带来的磁盘缓存哈希数（回访玩家 > 0）；
- `saved_payload = 1 - tunnel_out/raw_in`：记录层相对解压 payload 的压缩率，数字好看但**不是**
  相对原版的带宽节省；
- `saved_wire = 1 - tunnel_out/backend_wire`：相对原版直连线缆流量的节省上限（仍未扣 KCP/UDP
  开销）。首次进服通常只有百分之十几到三四十，带热缓存的回访可以到 ~90%。

## Ktubeel 做了什么 / 没做什么

**做了**（全部是包级别的传输编码，不改游戏语义、不改服务端）：

1. **跨包流式压缩**：把原版帧解成 payload 后，用「上 32 KiB 明文字典 + 原始 DEFLATE」重新
   压缩，窗口跨包共享，重复/相似数据远好于逐包 zlib；单条记录缩小到 20 字节级别很常见。
2. **重复包引用**：clientbound payload 的 16 字节内容哈希在「本会话 8 MiB 确定性 ring」或
   「客户端 Hello 声明的 manifest」里命中时，只发 `RecordRef`（1+16 字节）；
   客户端用同一套算法维护 ring，并在磁盘缓存里保存 payload，回访时 manifest 命中后
   **连第一次都不用重发**。
3. **零服务端改动**：`ktubeeld` 在服务器旁边作为独立进程（或与服务器同机）运行，只连
   `127.0.0.1:<mc端口>` 的原版 TCP；网关只理解原版分帧与 clientbound 登录阶段 3 个包 id，
   play 数据包完全按字节转发，因此与插件、模组、版本无关。
4. **安全回退**：登录阶段（凭据/密钥交换）绝不缓存；一旦后端发 `Encryption Request`
   （在线模式），双方在 `Encryption Response` 后切回**原始字节透传**，端到端加密照常。

**没做**（与服务端同进程的 Keel 相比的边界）：

- 无法拿到服务端语义（区块、调色板、光照、heightmap 编码、实体追踪裁剪）→ 没有 Keel 那种
  区块级语义压缩；
- 无法降低服务端 CPU / 发包开销，反而两端各多一次分帧解码与 DEFLATE；
- 在线模式（正版验证）后端会在加密后回退原始透传，无优化；离线模式（`online-mode=false`，
  多数插件服/私服、以及 Velocity/Paper 关掉加密的后端）全程生效；
- 首次进入新区块/新场景时只有流式压缩收益，重复包与回访收益要等相同 payload 再次出现。

## 目录

| 路径 | 内容 |
| --- | --- |
| `tunnel/` | Go 服务端：`ktubeeld` 网关（含自实现 KCP、STUN、rendezvous）与命令行工具；`internal/ktubeel/` 是网关侧 Ktubeel 协议实现 |
| `transport/` | 纯 Java（21）客户端传输层：隧道、`ktubeel.stream` 协议实现、`LoopbackBridge`、CLI 工具 |
| `mod/` | Fabric 26.3 客户端模组（Mixin 接入原版连接流程） |
| `mod-1.21.11/` | Fabric 1.21.11 客户端模组（同一份源码的旧版本适配） |
| `docs/` | [KTUBEEL.md](docs/KTUBEEL.md) 协议规范、[ARCHITECTURE.md](docs/ARCHITECTURE.md) 隧道架构、NAT 打洞与 rendezvous 说明 |
| `.github/workflows/ci.yml` | 全部编译/测试在 GitHub Actions 完成（Go 单测、Gradle 构建与 mixin 校验、Java↔Go 互操作） |

## 构建与测试

本仓库不使用本地 Gradle 依赖，全部构建交给 GitHub Actions（push 触发）：

- `tunnel (go)`：Go 1.27 + `go vet ./...`、`go test ./...`，交叉编译 7 个服务端/客户端工具到 `dist/`；
  > 网关必须用 **Go 1.27+** 编译：Go 1.25/1.26 的 `compress/flate` 存在预置字典 + stored 块
  > 输出损坏的 bug（详见 [docs/KTUBEEL.md](docs/KTUBEEL.md) 记录层一节），`tunnel/go.mod`
  > 已声明 `go 1.27`，且 `ktubeeld` 启动自检发现旧工具链时会自动退化并打 warning。
- `mod (gradle)`：Java 25 + Gradle，`./gradlew :transport:test :mod:build :mod-1.21.11:build :transport:cliJar`，
  并校验两个模组 jar 中声明的 mixin 类都存在；其中 `:transport:test` 包含 Ktubeel 协议单测
  与会话测试；
- `java <-> go interop`：两组端到端测试
  - 原有透传：`ktubeel-echo` + `ktubeeld` + `BridgeMain` + `SelfTest`；
  - Ktubeel：`ktubeel-mockmc`（脚本化假服务端）+ `ktubeeld -v` + `BridgeMain --ktubeel --cache`
    + `KtubeelClientTest`，第一遍要求网关日志 `refs=2`，复用磁盘缓存的第二遍要求 `refs=4`。

也可以用 `node tools/push.mjs` 推送代码到 GitHub、`node tools/release.mjs` 发布 release：

- **版本号固定 `1.0.0`**（模组、transport、`ktubeeld` 一致；除非特别要求改版本，不改号）；
- **仓库始终只保留一个 release**：每次发布脚本先删除全部旧 release 与 tag，再以 `v1.0.0` 重新
  创建全新 release，并上传 `dist/` 里的 6 个产物（`ktubeel-1.0.0+mc*.jar` 与四个 `ktubeeld-*`）；
- **release 介绍固定取自 [docs/RELEASE.md](docs/RELEASE.md)**，每次都按「全新发布」写一份面向新访客
  的完整项目介绍（功能、下载物、用法、实测数据），不写版本间的增量 changelog。

## 文档

- [docs/RELEASE.md](docs/RELEASE.md)：当前 release 的完整介绍（每次发布按全新发布重写）；
- [docs/KTUBEEL.md](docs/KTUBEEL.md)：Ktubeel 流协议 v1 的完整格式与两端一致性规则；
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)：隧道（KCP、加密、信令、线程模型）；
- [docs/NAT-TRAVERSAL.md](docs/NAT-TRAVERSAL.md)：打洞原理与自检 `ktubeel-check`；
- [docs/RENDEZVOUS.md](docs/RENDEZVOUS.md)：rendezvous 传输与私有化替换。

## 许可

LGPL-3.0-only。派生自 Tuberl（Copyright 其作者），Ktubeel 新增部分同样以 LGPL-3.0-only 发布。
