# Ktubeel v1.0.0

Ktubeel 是一个面向 Minecraft Java 版的 **P2P 隧道 + 网关侧带宽优化** 项目：服务端只需要一个独立的 Go 网关进程（`ktubeeld`），插件服本身不用装任何服务端模组；玩家客户端装一个 Fabric 模组，就能在打洞或直连的 UDP 隧道上获得类似 Keel 的重复包去重与流式压缩收益。

## 下载

| 文件 | 说明 |
| --- | --- |
| `ktubeel-1.0.0+mc26.3fabric.jar` | Minecraft 26.3 客户端模组（Java 25，Fabric Loader ≥ 0.20.1，不需要 Fabric API） |
| `ktubeel-1.0.0+mc1.21.11fabric.jar` | Minecraft 1.21.11 客户端模组（Java 21，Fabric Loader ≥ 0.16.14） |
| `ktubeeld-windows-amd64.exe` | 服务端网关，Windows x64 |
| `ktubeeld-windows-arm64.exe` | 服务端网关，Windows ARM64 |
| `ktubeeld-linux-amd64` | 服务端网关，Linux x64 |
| `ktubeeld-linux-arm64` | 服务端网关，Linux ARM64 |

## 这一版做了什么

- **网关侧 Ktubeel 流协议 v1**：网关在本地 TCP（原版 Minecraft 流量）与隧道之间插入一层记录层。
  - 每个方向维护最近 32 KiB 明文的滚动字典，记录用带预设字典的原始 DEFLATE 压缩，连续相似数据包的压缩率显著提高。
  - 登录阶段结束后，长度 ≥ 256 B 的客户端下行包以 16 字节 SHA-256 前缀做内容寻址：相同内容第二次出现直接发引用（`RecordRef`），不再传原文。
  - 客户端把见过的包缓存在游戏目录 `ktubeel-cache/`，下次连接在握手 manifest 里声明最多 2048 条，网关在登录完成前绝不引用，登录后即可跨连接复用；会话内另有 8 MiB 环形缓存。
  - 在线模式（后端发出 Encryption Request）自动回退：等客户端回应后双方切为纯字节透传，不破坏连接，只是不再做包级优化。
  - 兼容旧客户端：通道首 4 字节不是 `KTUB` 的客户端按原有 Tuberl 协议逐字节透传，老玩家照常进服。
- **两种新地址**：`kp2p:<密码>` 走 STUN + rendezvous（MQTT / ntfy）+ UDP 打洞；`kudp:主机:端口[#密码]` 直连。旧的 `p2p:` / `udp:` / `tcp:` 不受影响。
- **自带传输层**：自实现 KCP 可靠流、每个数据报 AES-GCM 加密、密钥交换与 PSK 认证、IPv4/IPv6 双栈、`-proxy-protocol` 透传玩家地址。
- **实测结果**（真实 Leaf 26.3 离线服，`network-compression-threshold=256`，配置阶段到进服初期的全部下行流量）：
  - 首次登录：原始 2,404,563 B → 隧道 186,866 B，节省 **92.2%**；
  - 带 `ktubeel-cache/` 的第二次登录：原始 2,739,923 B → 隧道 105,375 B，节省 **96.2%**，其中 181 个包（1,100,307 B）由引用替代。
- **工具链要求**：网关必须用 Go 1.27+ 编译（Go 1.25/1.26 的 `compress/flate` 在预置字典 + stored 块下会输出损坏数据，Go 1.27 已修复；旧工具链下网关会自动退化并打印 warning）。

## 快速开始

### 服务端网关

```bash
# 隧道 UDP 端口与 Minecraft TCP 端口相同（默认 25565）
./ktubeeld -port 25565 -psk <共享密码>

# 或者分开指定：UDP 26001 转发到本机 Minecraft 的 TCP 26000
./ktubeeld -v -port 26001 -port-mc 26000 -psk <共享密码> -log ktubeeld.log
```

常用参数：`-port`（UDP 与默认 TCP 目标）、`-port-udp`、`-port-mc`、`-psk`、`-psk-only`、`-stun`、`-rendezvous`、`-proxy-protocol`、`-port-tcp`、`-idle`、`-log`；`ktubeeld -h` 可看完整说明，架构细节见 `docs/ARCHITECTURE.md`。

### 客户端

1. 把对应游戏版本的 `ktubeel-*.jar` 放进该实例的 `mods/` 目录。
2. 游戏内「多人游戏 → 直接连接」填 `kp2p:<共享密码>`（外网/打洞）或 `kudp:主机:端口[#密码]`（直连）。
3. 也可以按 `ktubeel.txt` 的规则写服务器列表：

```
我的插件服:kp2p:my-secret
直连优化服:kudp:203.0.113.7:26001#my-secret
旧版隧道服:p2p:other-secret
原版直连:mc.example.com
```

### 确认优化生效

- 网关 `-v` 日志每条会话结束打印 `stats raw_in=… client_raw=… tunnel_out=… refs=… ref_bytes=… manifest=… saved=…%`；第二次进服 `refs` 与 `saved` 会明显更高。
- 客户端游戏目录出现 `ktubeel-cache/`（32 位十六进制哈希文件名）即缓存已生效；第二次连接的 `logs/latest.log` 中可见 `[ktubeel] ktubeel: session accepted, manifest=<非 0>`。

## 兼容性

- 客户端模组：Fabric，Minecraft 26.3（Java 25 / Loader ≥ 0.20.1）与 1.21.11（Java 21 / Loader ≥ 0.16.14）。
- 不修改 Minecraft 的网络栈与数据包内容，可与 Sodium、ReplayMod、Fabric API 等模组共存。
- 正版验证（`online-mode=true`）后端：连接自动回退为纯字节透传，能正常游戏但没有包级优化。
- 版本策略：Ktubeel 的版本号保持 `1.0.0`，仓库始终只保留本 release，每次发布都是全新发布并重写本说明。

## 文档与许可

- `README.md`：总览与构建/测试说明
- `docs/KTUBEEL.md`：Ktubeel 流协议 v1 规范
- `docs/ARCHITECTURE.md`、`docs/NAT-TRAVERSAL.md`、`docs/RENDEZVOUS.md`：隧道、打洞与信令细节
- 许可：LGPL-3.0-only；派生自 Tuberl（见 `NOTICE`），Ktubeel 新增部分同样以 LGPL-3.0-only 发布。
