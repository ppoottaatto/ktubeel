# Ktubeel v1.1.0 更新日志

> 重要前提：Minecraft 服务端必须关闭在线模式（`server.properties` 里 `online-mode=false`）。开启在线模式时登录阶段会协商端到端加密，网关只能看到密文，Ktubeel 会自动回退为原始字节透传（能正常进服，但没有压缩/引用/缓存与会话恢复优化）。

1.1.0 在 1.0.0 的基础上新增了游戏内流量面板与小包批量合并，并修复了长时间游玩时的引用失效断线与面板速率误差。

## 新增功能

- **游戏内流量面板（F3+K）**：进服后按 `F3 + K` 打开实时统计面板，再按依次切换「详细 → 简略 → 关闭」。
  - 详细模式按「数据流 / 原版预估 / 当前实测 / 节省率」四列显示下载速率、上传速率、总带宽、累计下载、累计上传与合计流量，下方给出预计节省字节、重复包引用次数（含替代的负载字节）与会话恢复次数。
  - 简略模式只保留标题、总带宽（含原版预估与节省百分比）与预计节省。
  - 口径：**原版预估·下载** 是网关从 Minecraft 服务端 TCP 实际读到的原始线缆字节（含服务端自身逐包压缩与长度前缀），由 1.1.0 网关每秒上报；**原版预估·上传** 是游戏写入本地回环连接的原始字节；**当前实测** 是 Ktubeel 记录层实际收发的字节。两侧都不含 KCP/UDP/IP 与 TCP/IP 头部，真实链路节省会比面板略低。
  - 链路中断重连中、回退原始透传、对端不支持 Ktubeel、等待网关基线、连接断开都有对应状态提示；检测到加密回退后停止统计节省。
  - 只读取本机连接计数与网关统计记录，不额外发送游戏数据包。
- **小包批量合并（`RecordBatch`）**：同方向 4 毫秒内到达或累计不足 16 KiB 的小包（真实大小 < 16 KiB，多为实体更新、移动、方块变化等）合并进同一条 `RecordBatch` 记录，共享一次记录头和一次带 32 KiB 字典的 DEFLATE 压缩流；超过阈值的单个大包（区块数据、登录阶段大包等）立即按原记录发送，不额外等待。握手新增 `FlagBatch`（flags bit 1）能力位协商，旧版模组/网关自动退回逐包记录；TCP 与 UDP/KCP 路径共用，小包场景下记录层字节与 KCP 分段数/数据报数量明显下降。
- **网关原版下载基线上报（`RecordServerStats`）**：握手新增 `FlagStats`（flags bit 2）能力位协商；协商后网关会在会话中约每秒发送一条 `0x06` 记录，内容为它从 Minecraft 服务端 TCP 读到的累计原版线缆字节，作为面板「原版预估·下载」的基线，与网关日志的 `saved_wire` 同口径。旧版网关或未协商时面板提示等待网关上报，不影响正常进服。
- **协议与日志**：`docs/KTUBEEL.md` 补充 `RecordBatch`、`RecordServerStats` 与握手能力位规范；网关 `-v` 会话统计新增 `batch=true/false` 字段与 `resumes=<次数>`（1.0.0 已有）。

## 改进

- **交互延迟优化（自适应批量合并）**：`RecordBatch` 现在只合并已经排在同一突发里的后续小包，队列一空立刻刷出；孤立小包不再等待 4 ms 定时器（4 ms 只作半帧等待兜底）。本地回环实测往返延迟从约 15.6 ms 降到约 0.5–0.9 ms（TCP 与 UDP/KCP 路径均如此），批量合并的带宽收益仍保留在突发场景。
- **面板传输标签**：标题只显示 `Ktubeel（UDP）` 或 `Ktubeel（TCP）`，不再显示 `IPv4 P2P` 这类路径名。
- **面板下载基线修正**：原版预估·下载改用网关上报的真实线缆字节（此前初版误用解压后的包负载，会虚高到 99% 左右）；上传基线改用本地回环原始字节。现在面板数字与网关 `saved_wire` 量级一致，小包方向如果记录层字节反而多于原版，会如实显示橙色的负节省。
- **发布说明与文档**：README、`docs/RELEASE.md`、`NOTICE` 中关于 Tuberl 的表述统一为「Ktubeel 和 Tuberl 都是我的项目」；README 显眼位置注明服务端必须关闭在线模式。

## 修复

- **修复玩一段时间后突然「连接中断」的问题**：客户端磁盘缓存（64 MiB）在会话中写入新数据时会淘汰旧条目，而被淘汰的包可能仍列在握手时上报的 manifest 里，网关继续下发 `RecordRef` 时客户端找不到对应缓存，抛出 `gateway referenced a packet that is not cached` 并断开连接（约 5 分钟或大量加载新区块后触发）。现在会话期间会把本连接 manifest 里的条目固定（pin），不允许缓存淘汰；会话结束后再解除并恢复正常的容量回收，跨连接引用不受影响。
- **修复加载新区块时面板节省率出现负百分之十几的问题**：下载基线与下载实测原先由客户端与网关在不同时刻分别采样，突发下载区块数据时 1 秒对齐误差会让速率列短暂显示负节省。现在客户端在收到每条 `RecordServerStats` 时同时捕获当时的记录层字节数，下载基线与实测始终配对使用同一快照，速率列与累计列都不会再出现这种错位负值。
- **修复 HUD 在 26.3 上无法判断界面隐藏的问题**：26.3 的 `Options` 没有 `hideGui` 字段，改用 `Hud.isHidden()`；打开聊天/背包等界面、F3 调试界面或隐藏 HUD 时面板自动隐藏。

## 兼容性

- 客户端模组：Fabric，Minecraft 26.3（Java 25 / Fabric Loader ≥ 0.20.1）与 Minecraft 1.21.11（Java 21 / Fabric Loader ≥ 0.16.14），不修改原版网络栈与数据包内容。
- 服务端仍然只是外置的 Go 网关 `ktubeeld`（Go 1.27+ 编译），不需要给 Minecraft 服务端装任何模组或插件。
- 在线模式（`online-mode=true`）后端或普通 Minecraft 服务端：自动回退为纯字节透传，能正常进入，没有包级优化与会话恢复。
- 旧版 `tuberld` 服务端：自动识别并退回纯字节透传，不压缩也可正常进入。
- 版本互操作：1.1.0 模组连 1.0.0 网关（或反之）仍可正常使用压缩、引用、缓存与会话恢复，只是不启用 `RecordBatch` 与 `RecordServerStats`（按握手能力位自动协商）。
- 会话恢复（掉线后留在服务器内等待重连，最长约 15 秒）沿用 1.0.0 的 `KTUR`/`KTRA` 握手续传机制；仅对 Ktubeel 记录层生效的连接有效。

## 下载

| 文件 | 说明 |
| --- | --- |
| `ktubeel-1.1.0+mc26.3fabric.jar` | Minecraft 26.3 客户端模组（Java 25） |
| `ktubeel-1.1.0+mc1.21.11fabric.jar` | Minecraft 1.21.11 客户端模组（Java 21） |
| `ktubeeld-windows-amd64.exe` | 服务端网关，Windows x64 |
| `ktubeeld-windows-arm64.exe` | 服务端网关，Windows ARM64 |
| `ktubeeld-linux-amd64` | 服务端网关，Linux x64 |
| `ktubeeld-linux-arm64` | 服务端网关，Linux ARM64 |

升级方式：模组替换 `mods/` 里的旧 jar；服务端替换 `ktubeeld` 后按原参数重启。`v1.0.0` 发布页保留上一版（无流量面板与小包合并）。

## 文档与许可

- `README.md`：总览、地址说明、F3+K 面板、会话恢复与构建/测试
- `docs/KTUBEEL.md`：Ktubeel 流协议 v1 规范（含会话恢复、`RecordBatch`、`RecordServerStats` 与握手能力位）
- `docs/ARCHITECTURE.md`、`docs/NAT-TRAVERSAL.md`、`docs/RENDEZVOUS.md`：隧道、打洞与信令细节
- 许可：LGPL-3.0-only；Ktubeel 和 [Tuberl](https://github.com/ppoottaatto/tuberl) 都是我的项目，隧道/传输/模组基础来自 Tuberl（见 `NOTICE`），Ktubeel 新增部分同样以 LGPL-3.0-only 发布。
