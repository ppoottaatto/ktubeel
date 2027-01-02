# Ktubeel 流协议（版本 1）

Ktubeel 在 Tuberl 的加密 KCP 隧道**之上**再加一层「通道内协议」，用于给原版 Minecraft
（含插件服）做类似 Keel 的带宽优化，同时**不改动服务端、不解析 play 阶段数据包**。

- 网关：`ktubeeld`（就是原来的 Tuberl 转发器）。UDP/KCP 通道在握手与 AES-GCM 解密之后、以及
  `-port-tcp` 的 TCP 监听连接，都进入同一个 `internal/ktubeel.Serve`。
- 客户端：Fabric 模组的回环桥 `LoopbackBridge`，经由 `ktubeel.stream.KtubeelSession` 在
  「本机原版 TCP」与「对端字节流（KCP 通道或直连 TCP）」之间转码；每条桥连接都会自动探测对端。
  隧道地址（`p2p:` / `udp:`）直接使用桥；TCP 地址（`tcp:`、`tcp:主机:端口`、原版 `主机[:端口]` 的 TCP 路径）
  先在后台做一次轻量能力探测（见 1.1 节），识别为 `ktubeeld` 网关时才走桥接并启用记录层，
  普通 Minecraft 服务器则直接连接，不经过桥。

一句话：**网关理解原版分帧（长度 VarInt + 可选 zlib），把解压后的数据包负载用
「跨包字典的原始 DEFLATE 记录」重新压缩，并对内容相同的 clientbound 包直接发 16 字节
引用；其余一律字节透传。**

## 1. 通道建立与 Hello

每条通道可以是：

- **UDP/KCP 隧道**里的一个 KCP conv（`p2p:` / `udp:`，隧道内每个数据报 AES-GCM 加密）；
- **TCP 直连**（`ktubeeld -port-tcp` 的监听端口，明文 TCP；客户端的 `tcp:`、`tcp:主机:端口` 或原版地址 TCP 路径在后台探测确认对端是 `ktubeeld` 网关后，同样经本地桥以 `KTUB` 握手进入这里；普通服务器则直接连接，不经过桥）。

通道建立后，客户端先发 4 字节魔数：

```
"KTUB"                                    4 字节
version  u16 big-endian                   2 字节（当前为 1）
flags    u32 big-endian                   4 字节（能力位，见下）
count    u32 big-endian                   4 字节（≤ 2048）
hashes   count × 16 字节                  SHA-256(payload) 的前 16 字节
```

- 服务端若读到的前 4 字节不是 `KTUB`，按旧版 Tuberl / 原版客户端处理，原样字节桥接
  （`ktubeeld` 兼容未升级的客户端与直接连 TCP 监听的原版客户端）。
- 否则回 11 字节 Ack：

```
"KTBA"                                    4 字节
version  u16 big-endian                   2 字节
flags    u32 big-endian                   4 字节
status   u8                               1 字节
```

  status：`0` 接受；`1` 版本不符（此 version 字段为网关支持的版本）；`2` manifest 过大；`3` 后端不可达。
- **会话恢复协商（flag bit 0）**：客户端在 hello 的 flags 里置 `1` 表示支持恢复；网关若支持，在 ack 的 flags 里同样置 `1`，并在 11 字节 ack 之后紧接 16 字节随机会话 token；否则 flags 为 `0` 且没有 token，双方退回不支持恢复的普通会话。旧客户端（flags=0）与旧网关（ack flags=0）都保持原有行为。
- **批量记录协商（flag bit 1）**：客户端在 hello 的 flags 里置 `2` 表示支持 `RecordBatch`；网关若支持，在 ack 的 flags 里同样置 `2`。只有 ack 置位时双方才发送/接受批量记录；旧客户端（不置 `2`）与旧网关（回 flags 不含 `2`）仍逐包记录，行为不变。bit 0 与 bit 1 相互独立。
- **统计上报协商（flag bit 2）**：客户端在 hello 的 flags 里置 `4` 表示希望网关上报原版线缆基线；网关若支持，在 ack 的 flags 里同样置 `4`，并在会话中周期发送 `RecordServerStats`（见第 2 节）。未协商时网关不发送该记录，旧客户端也不会收到未知类型。
- `hashes` 是客户端对同内容 payload 的缓存声明（来自本地 `ktubeel-cache/` 目录，最多 2048
  个，最近使用的优先）。网关只会在**登录阶段结束后**用这些哈希发引用，绝不会用于登录包。
- 客户端在收到 Ack 且 `status == 0`、`version == 1` 之后才开始原版 Minecraft 协议交互。

### 1.1 客户端自动探测与回退

**隧道地址（`p2p:` / `udp:`）**不区分是否优化，每条本机连接建立对应的 KCP 通道后：

1. 先发送完整 Hello；
2. 最多等待 `1500 ms` 读取 Ack：前 4 字节是 `KTBA` 且 `status == 0` → 该连接使用 Ktubeel；
   若是 `KTBA` 但版本不符 / status 非 0 → 直接报错（对端确实是 Ktubeel 网关，但无法协商）；
3. 若 Ack 前 4 字节不是 `KTBA`、读取出错或等待超时 → 判定对端不支持 Ktubeel，丢弃这次
   通道（隧道则新开一个 conv），在新通道上做**原始字节透传**；
   本机连接本身不受影响，游戏正常继续；
4. 探测失败的结果在该回环桥上缓存 60 秒，期间的后续连接直接透传，不再重复发送 Hello；
   60 秒后会再探测一次（以防对端升级成 `ktubeeld`）。

**TCP 地址（`tcp:` / `tcp:主机:端口` / 原版 `主机[:端口]` 的 TCP 路径）**先做后台端点探测：

1. 在服务器列表 ping、启动预读配置、以及发起连接时，客户端对 `host:port` 发起一次轻量探测：
   一条普通 TCP 连接，发送 14 字节 Hello（`KTUB` + version + flags=0 + count=0），读取 11 字节 Ack；
   读到 `KTBA` 且版本匹配即判定为 Ktubeel 网关（无论 status；后端暂不可达也能识别）；
2. 识别为网关的结果缓存 10 分钟，期间该端点的连接走本地回环桥并按上面的握手协商记录层；
   到期后后台刷新；
3. 普通 Minecraft 服务器不会回答 Ktubeel Hello（或连接失败 / 超时 1500 ms），判定为普通服务器并
   缓存 60 秒；该端点的游戏连接**始终直接连往真实地址**，不经过桥接、不等待探测结果，
   因此原版 TCP 服务器看到的就是普通原版客户端；
4. 探测是异步的：如果在探测完成前玩家已经点加入，这次先按普通服务器直连（经过网关 TCP 时
   即原始字节透传），探测结果出来后的下一次连接再走桥接优化；
5. 探测只使用一条额外的短连接和一次 Hello/Ack 往返，不发送任何游戏数据，也不改变普通服务器的
   游戏连接。

## 2. 记录层（Record Layer）

Ack 之后双向都是若干条记录：

```
plainLen  u32 big-endian      记录明文长度（1 .. 16 MiB）
compLen   u32 big-endian      压缩后长度
data      compLen 字节        原始 DEFLATE（nowrap）压缩数据
```

- 每条记录的明文 = `type (1 字节) || body`。
- **字典历史**：每条方向的字典固定为「该方向最近 32768 字节明文」的滚动窗口（初始为空）。
  发送方用 `flate.NewWriterDict(..., level 6, hist)` / `Deflater(DEFAULT_COMPRESSION, nowrap=true)`
  并把 `hist` 作为 preset dictionary；接收方对称。历史只由明文派生，无需在线路上传输，
  两端永远一致。因此连续相同或相似的包第二次起压缩率极高（实测重复 32 KiB 区块包约
  20 字节）。
- **构建要求（Go 1.27+）**：Go 1.25 / 1.26 的 `compress/flate` 在 `NewWriterDict`
  第一个块走 stored（未压缩存储）分支时会把预设字典的字节一起写进输出，对端按字典解压
  出来的是「历史 + 记录」而不是记录本身（随机 / 不可压缩的记录必然触发，Go 1.27 重写
  flate 后已修复，Java 侧 zlib `Deflater.setDictionary` 无此问题）。因此
  `tunnel/go.mod` 声明 `go 1.27`，`ktubeeld` 必须用 Go 1.27 或更新版本编译；
  `record.go` 另外在进程启动时做一次确定性自检，若工具链仍有该缺陷则自动退化为不带字典
  的普通 DEFLATE 流（协议仍可互通，只是失去跨记录字典收益），并在网关日志打印 warning。
  互操作测试的 big 包特意使用不可压缩的 xorshift 数据以覆盖这条路径。
- 记录类型：

| type | 名称 | body |
| --- | --- | --- |
| `0x01` | `RecordRawPacket` | 一个**解压后的原版数据包负载**（包 id + 字段） |
| `0x02` | `RecordRef` | 16 字节内容哈希（仅网关 → 客户端） |
| `0x03` | `RecordRawSwitch` | 空（客户端 → 网关，见第 4 节） |
| `0x04` | `RecordBye` | 空（任一方 → 对方；干净关闭会话，不触发恢复等待） |
| `0x05` | `RecordBatch` | 若干入口：`[type u8][bodyLen u32 BE][body]…`（仅在协商了 flag bit 1 后出现） |
| `0x06` | `RecordServerStats` | `u64 big-endian`：网关本会话累计从 Minecraft 服务端读到的原版线缆字节（仅网关 → 客户端，仅在协商了 flag bit 2 后出现） |

- `RecordBatch`（0x05）：明文为 `0x05` 后跟 1 个或多个入口，每个入口 = `subType u8`（只允许
  `0x01` 原始包或 `0x02` 引用，不允许嵌套批） + `bodyLen u32 big-endian` + `body`。
  接收方按顺序把每个入口当作独立记录处理：原始包照常分帧写入游戏/后端并参与登录态观察，
  引用照常解析、计入统计与缓存。顺序、语义与逐包记录完全一致，只是多条小记录共享一个
  记录头与一次 DEFLATE 流（字典历史也按整条 batch 明文滚动）。网关在以下边界前先刷出
  待发 batch，再写普通记录：发送 `RecordRawSwitch`、`RecordBye`、Encryption Request，
  以及会话关闭/切换原始透传；批内不会出现 `RecordRawSwitch` / `RecordBye`。
- 批量策略（双方实现一致）：单个入口超过 16384 字节时立即按原记录类型单独发送；否则小包
  在 16384 字节明文上限内累积，达到上限立即发出。为避免给交互操作加延迟，只有同方向仍有
  已排队数据（对端读缓冲里还有未处理字节）时才继续合并；队列一空就立刻刷出当前 batch。
  4 ms 定时器仅作为“读缓冲里有半帧正在等待网络补齐”时的兜底，孤立小包不会等待定时器。
- `RecordServerStats`（0x06）：body 为 8 字节大端无符号整数，等于网关在该会话中从 Minecraft
  服务端 TCP 读到的原始字节累计值（含原版长度前缀与逐包 zlib 压缩后的 body，不含 TCP/IP 头）。
  网关在发送客户端下行帧之后、距上次上报满 1 秒（或会话首帧）时先刷出待发 batch，再单独发送
  该记录；客户端用它作为面板的「原版预估·下载」基线（与网关 `saved_wire` 同口径）。
- **manifest 有效期**：客户端在 hello 中声明的 manifest 哈希，在整个会话（含恢复）期间都必须能被解析；客户端实现应在会话期间固定（pin）这些缓存条目、阻止磁盘缓存淘汰它们，会话结束后再解除。网关视 manifest 为会话内始终已知，不感知客户端的缓存回收。
- 客户端不得发送 `RecordRef`；网关收到即以协议错误断开。
- 记录层不提供完整性校验（DEFLATE 本身没有 CRC）；UDP/KCP 通道的完整性由下层每个数据报的
  AES-GCM 保证；TCP 通道与原版直连一样依赖 TCP 校验和，不额外加密。

## 3. 原版分帧与登录态观察

网关与客户端双方都只实现原版 TCP 分帧：

- 未开启压缩：`VarInt(长度) || payload`
- 开启压缩后：`VarInt(长度) || VarInt(dataLen) || 数据`
  - `dataLen == 0`：后面直接是未压缩 payload（长度 = 长度字段 - VarInt(0) 的字节数）
  - `dataLen > 0`：后面是 payload 的 zlib 流，解压后长度必须等于 dataLen
- 压缩阈值由服务端的 `Set Compression` 指定：payload 长度 `>= threshold` 必须压缩。

**只识别 clientbound 登录阶段的三个包 id**（1.7 以来从未变过）：

| id | 包 | 作用 |
| --- | --- | --- |
| `0x01` | Encryption Request | 置 `encryptionRequested`，触发原始切换（第 4 节） |
| `0x02` | Login Success | 结束登录阶段（此后才允许缓存/引用） |
| `0x03` | Set Compression | 读取阈值并更新分帧模式 |

网关在把包**发给客户端之前**先更新分帧状态（客户端在把包**写入本机 socket 之前**先观察
自己的状态），所以客户端随后用新模式发出的第一帧在网关侧也按新模式解析，不存在竞态。
客户端的 serverbound 方向在**整帧读到之后**才读取当前分帧状态。

**区分查询状态与登录**：两端都会解析 serverbound 的第一个包（Handshake）里的 next-state 字段
（`1` = 服务器列表查询，`2` = 登录，`3` = transfer）。next-state 为 `1` 时进入 status 态，
此时 clientbound 的 `0x01`（Pong）不会被当作 Encryption Request；否则一次服务器列表 ping
就会触发原始切换等待并在 30 秒后超时（虽然查询本身仍能正常返回）。

play 阶段的数据包内容完全不解析，因此与游戏版本、插件、模组无关。

## 4. 在线模式 / 原始切换

若后端（插件服）处于在线模式或装着会发 `Encryption Request` 的代理：

1. 网关看到 `Encryption Request`（记录先发给客户端），暂停记录层的下行方向，等客户端。
2. 客户端把该帧写给本机 Minecraft；Minecraft 回应 `Encryption Response`（登录态 serverbound
   id `0x01`，各版本一致）。
3. 客户端把这一帧照常作为 `RecordRawPacket` 发出去，紧接着发一条 `RecordRawSwitch`。
   之后客户端两个方向都直接复制字节。
4. 网关转发完 `Encryption Response` 后读到 `RecordRawSwitch`，此后把 KCP 流与后端 TCP
   之间**纯字节双向管道**起来。

于是在线模式与任何端到端加密仍然原样工作，只是这一段连接没有 Ktubeel 优化。
离线模式（`online-mode=false`，多数插件服/私服）不会出现 `Encryption Request`，
优化对整条连接生效。

## 5. 缓存与引用规则（两端必须完全一致）

- **可缓存资格**：`登录阶段已结束 && 256 ≤ payload 长度 ≤ 4 MiB`。
- 网关对每个 clientbound payload：
  1. 计算 `h = SHA-256(payload)[0:16]`；
  2. 若 `h` 在客户端 Hello 的 manifest 里，或在本会话 ring 里 → 发 `RecordRef(h)`，**不**加入
     ring；
  3. 否则发 `RecordRawPacket(payload)`；若具备资格，把 `h` 加入会话 ring。
- 客户端对每个收到的 clientbound raw packet：若具备资格，把 `h` 加入会话 ring 并保存
  payload（内存 + 磁盘缓存 `ktubeel-cache/`）。
- 客户端收到 `RecordRef(h)` 时从会话 ring 的 payload 表或磁盘缓存取出 payload，再用当前
  分帧模式写回原版帧。取不到即协议错误（正常不会发生）。
- **会话 ring**（`SessionRing`，容量 8 MiB payload 字节）：FIFO，按 payload 字节数计容量；
  同哈希重复出现按次数计数；淘汰到总大小 ≤ 容量为止。Go（`ring.go`）与 Java
  （`SessionRing.java`）实现逐行对应，因为两端看到完全相同的 raw 序列。
- **磁盘缓存**（`PayloadCache`，Java 侧，默认 `<游戏目录>/ktubeel-cache/`，上限 64 MiB）：
  文件名 = 32 位十六进制哈希，内容 = payload；读取时重新校验哈希。下次连接的 Hello
  manifest 取最近使用的至多 2048 条，实现「回访」加速。

## 6. 会话恢复（Resume）

协商了 flag bit 0 的会话在两个方向都维护一份逻辑字节流（记录层的原始字节流）的可重放历史，物理传输
（KCP 通道或 TCP 连接）断开后不结束会话：

- **历史窗口**：每方向保留最近 2 MiB 逻辑字节（按大块分片、惰性增长）；单条记录大于 2 MiB 时至少
  保留该条记录。发送方等待物理传输的未发送字节超过 512 KiB 时写入方阻塞（背压），因此断线期间
  不会无限产生数据。
- **已解码偏移**：接收方只有在一条记录完整读入并解压成功后，才把「已完整解码字节数」提交为
  下一次恢复的续传起点（`RecordReader.BytesRead`）。中途失败的半条记录会被丢弃，恢复后从该
  偏移重读整条记录。
- **检测**：物理传输读写错误立即触发恢复；连续 20 秒没有任何入站字节（服务端约每 15 秒发
  KeepAlive）也判定链路中断。最长恢复窗口 15 秒。客户端从 250 ms 起、逐步退避到最长 1 秒重试。
- **恢复握手**（在一条全新的 KCP 通道或 TCP 连接上，位于记录层之外）：

```
客户端 → 网关： "KTUR" | version u16 | token[16] | attempt u64 | clientRecv u64
网关 → 客户端： "KTRA" | version u16 | status u8 | reserved u8 | serverRecv u64
```

  - `version = 1`；`token` 是首次握手 ack 里网关分配的 16 字节随机值；`attempt` 每次重试递增；
  - `clientRecv` 是客户端已完整解码的网关→客户端逻辑字节偏移；`serverRecv` 是网关已完整解码的
    客户端→网关逻辑字节偏移；
  - `status`：`0` 成功；`1` 无此会话/会话已结束；`2` 请求的偏移已超出保留历史；`3` 版本不符；
    `4` 过期的 attempt；`5` 内部错误。
- **重放**：网关把自身出站历史从 `clientRecv` 开始重放，然后把 `outSent` 设为 `clientRecv` 继续发送新
  数据；客户端把自身出站历史从 `serverRecv` 开始重放。新传输上的字节从该偏移对应的记录边界开始，
  接收方把读位置回退到最后提交偏移并重新读取被中断的记录。两端压缩字典、ring、manifest 与
  framing 状态全程保持不变。
- **乱序并发恢复**：有效的新 `attempt` 可替换仍在（或看似仍在）工作的旧传输；旧传输关闭后其
  读线程丢弃任何迟到字节。重放偏移不在保留历史内或 attempt 不递增都会被拒绝。
- **干净关闭**：正常结束通过 `RecordBye`（0x04）通知对方，并在超时内把已写数据刷到物理传输后
  关闭，双方不会进入恢复；只有物理层意外中断才会触发恢复。
- **回退限制**：进入第 4 节的原始字节透传（在线模式）时恢复关闭；旧网关（未协商 flag bit 0）、
  普通 Minecraft 服务端及旧版 `tuberld` 引起的原始透传没有会话恢复。

## 7. 为什么安全（语义不变）

- 优化只改变**传输编码**：发出去的永远是后端真实发送过的同一个 payload 字节序列。
- 登录阶段（凭据、密钥交换）不缓存、不引用；`Encryption Request` 之后直接回退原始透传。
- 引用只在「同一会话内网关确实发过该 raw payload」或「客户端 Hello 明确声明自己有」时使用，
  并且客户端会校验哈希与长度。

## 8. 互操作测试

- `tunnel/internal/ktubeel/*_test.go`：分帧、记录层字典压缩、ring、网关会话（含引用、
  Set Compression、加密切换、旧客户端透传、坏 Hello 拒绝、批量记录协商与编解码）。
- `transport/src/test/java/ktubeel/stream/*`：Java 侧同样的协议单测与会话级测试。
- CI `interop` 任务：真实的 `ktubeeld` + 脚本化假服务端 `ktubeel-mockmc` + Java 桥
  `BridgeMain --ktubeel` + `KtubeelClientTest`：
  - UDP/KCP 隧道：第一遍要求网关日志出现 `refs=2`，复用同一磁盘缓存的第二遍要求 `refs=4`（含 manifest 命中）；
  - TCP 监听（`-port-tcp`）：新缓存重复 `refs=2` → `refs=4`，断言 `tcp stats` 行；
  - TCP 自动回退：`BridgeMain --ktubeel --tcp` 直连普通 `ktubeel-mockmc`，桥日志出现
    `does not speak the Ktubeel protocol`，客户端仍 `ok=true`；
  - 会话恢复：`ktubeel-mockmc -pause-after 2` 暂停发送期间用 `tools/tcp-drop-proxy.py` 断开
    TCP 传输，客户端 `KtubeelClientTest` 仍在原连接上完成并 `ok=true`，桥日志出现
    `connection restored`，网关统计出现 `link resumed` 与 `resumes=1`。
- Go 单测 `resume_test.go` 覆盖历史窗口与一次真实的 TCP 断线重连（网关只拨号一次后端、双向续传）；
  Java 单测 `ResumableLinkTest` 覆盖双向偏移重放与恢复握手。
