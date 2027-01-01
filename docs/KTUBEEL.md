# Ktubeel 流协议（版本 1）

Ktubeel 在 Tuberl 的加密 KCP 隧道**之上**再加一层「通道内协议」，用于给原版 Minecraft
（含插件服）做类似 Keel 的带宽优化，同时**不改动服务端、不解析 play 阶段数据包**。

- 网关：`ktubeeld`（就是原来的 Tuberl 转发器，每条通道在 KCP 握手、AES-GCM 解密之后进入
  `internal/ktubeel.Serve`）。
- 客户端：Fabric 模组的回环桥（`LoopbackBridge` 的 Ktubeel 模式），经由
  `ktubeel.stream.KtubeelSession` 在「本机原版 TCP」与「隧道字节流」之间转码。

一句话：**网关理解原版分帧（长度 VarInt + 可选 zlib），把解压后的数据包负载用
「跨包字典的原始 DEFLATE 记录」重新压缩，并对内容相同的 clientbound 包直接发 16 字节
引用；其余一律字节透传。**

## 1. 通道建立与 Hello

每条隧道通道（KCP conv）建立后，客户端先发 4 字节魔数：

```
"KTUB"                                    4 字节
version  u16 big-endian                   2 字节（当前为 1）
flags    u32 big-endian                   4 字节（保留，0）
count    u32 big-endian                   4 字节（≤ 2048）
hashes   count × 16 字节                  SHA-256(payload) 的前 16 字节
```

- 服务端若读到的前 4 字节不是 `KTUB`，按旧版 Tuberl 客户端处理，原样字节桥接
  （`ktubeeld` 兼容未升级的客户端）。
- 否则回 11 字节 Ack：

```
"KTBA"                                    4 字节
version  u16 big-endian                   2 字节
flags    u32 big-endian                   4 字节
status   u8                               1 字节
```

  status：`0` 接受；`1` 版本不符（此 version 字段为网关支持的版本）；`2` manifest 过大。
- `hashes` 是客户端对同内容 payload 的缓存声明（来自本地 `ktubeel-cache/` 目录，最多 2048
  个，最近使用的优先）。网关只会在**登录阶段结束后**用这些哈希发引用，绝不会用于登录包。
- 客户端在收到 Ack 且 `status == 0`、`version == 1` 之后才开始原版 Minecraft 协议交互。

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

- 客户端不得发送 `RecordRef`；网关收到即以协议错误断开。
- 记录层不提供完整性校验（DEFLATE 本身没有 CRC）；完整性由下层隧道每个数据报的 AES-GCM
  保证。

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

## 6. 为什么安全（语义不变）

- 优化只改变**传输编码**：发出去的永远是后端真实发送过的同一个 payload 字节序列。
- 登录阶段（凭据、密钥交换）不缓存、不引用；`Encryption Request` 之后直接回退原始透传。
- 引用只在「同一会话内网关确实发过该 raw payload」或「客户端 Hello 明确声明自己有」时使用，
  并且客户端会校验哈希与长度。

## 7. 互操作测试

- `tunnel/internal/ktubeel/*_test.go`：分帧、记录层字典压缩、ring、网关会话（含引用、
  Set Compression、加密切换、旧客户端透传、坏 Hello 拒绝）。
- `transport/src/test/java/ktubeel/stream/*`：Java 侧同样的协议单测与会话级测试。
- CI `interop` 任务：真实的 `ktubeeld` + 脚本化假服务端 `ktubeel-mockmc` + Java 桥
  `BridgeMain --ktubeel` + `KtubeelClientTest`，第一遍要求网关日志出现 `refs=2`，
  复用同一磁盘缓存的第二遍要求 `refs=4`（含 manifest 命中）。
