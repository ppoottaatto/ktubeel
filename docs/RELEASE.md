# Ktubeel v1.2.0 更新日志

> 重要前提：Minecraft 服务端必须关闭在线模式（`server.properties` 里 `online-mode=false`）。开启在线模式时登录阶段会协商端到端加密，网关只能看到密文，Ktubeel 会自动回退为原始字节透传（能正常进服，但没有压缩/引用/缓存与会话恢复优化）。

1.2.0 同步了上游 Tuberl 1.2.0 的全部新功能：自建信令、服务器列表外置到配置文件、同名参数文件、平台工具压缩包与 Windows 程序图标；Ktubeel 自己的 Ktubeel 流协议、流量面板、TCP 网关识别与会话恢复全部保留。

## 新增功能

- **同步上游 1.2.0 更新**：本版把上游 Tuberl 1.2.0 的更新全部同步过来（自建信令、配置外置、同名参数文件、工具压缩包、Windows 图标、作者字段与 128×128 模组图标），并按 Ktubeel 的命名（`ktubeeld`、`ktubeel.cfg`、`ktubeel-signal-v1`）落地；上游的 FCLauncher 中转探测脚本只属于 Tuberl，没有同步。
- **自建信令（`ktubeeld -signal-port`）**：不想经过公共 MQTT / ntfy 交换地址时，可以让网关自己开一个信令端口：

  ```bash
  ktubeeld -port 26001 -port-mc 26000 -port-tcp 26001 -psk "换成随机串" -signal-port 7000
  ```

  - 该端口**只跑原始 TCP 帧**（4 字节大端长度前缀 + 单行 ASCII），全程没有 HTTP，可以穿过带 DPI 的 TCP 隧道；
  - 加了 `-signal-port` 就**不再连接**任何公共 MQTT / ntfy 服务；
  - 连接建立时先做一次 X25519 交换（`HELLO` / `WELCOME`），之后所有帧都用会话密钥做 AES-GCM 加密；信令帧内容是 `SUB <topic>` / `PUB <topic> <payload>` / `PING`，服务端回 `OK` / `MSG <payload>` / `PONG` / `ERR`；订阅空闲 3 分钟回收，客户端每 45 秒 `PING` 一次，单帧上限 64 KiB；
  - **自建信令不需要独立密码**：信令 channel 的 topic 与负载密钥用固定占位值派生（`ktubeel-signal-v1`，会话 KDF 标签 `ktubeel-signal-v2`），两端必须一致；信令里只有公网端点密文。`p2p:{主机:端口}` 地址不带密码，数据通道用匿名 X25519（ECDH）握手加密，所以网关不要加 `-psk-only`（需要 PSK 鉴权时用 `p2p:<密码>` 或 `udp:主机:端口#密码`）；
  - 客户端在地址里用大括号写上信令服务器地址，可以写多个，先响应的为准：`p2p:{1.2.3.4:7000}{example.com:7000}`；`p2p:<密码>` 的旧写法保留（仍走公共 MQTT / ntfy）；`udp:` / `tcp:` / 裸 `主机:端口` 写法不受影响。
- **服务器列表外置到配置文件**：服务器列表不再放在 jar 里的 `ktubeel.txt`，改为游戏目录下的 **`config/ktubeel.cfg`**。模组首次启动时把 jar 内的模板 `ktubeel.cfg` 复制到 config 目录，之后直接编辑该文件、重启游戏即可，**升级模组不再覆盖服务器列表，也不需要改 jar**。文件格式与原来一致（一行一个服务器、支持引号、前缀不区分大小写）。
- **网关同名参数文件**：`ktubeeld` 启动时会看它所在目录里和它同名的文本文件（忽略后缀，例如 `ktubeeld.txt`，排除 `.log` / `.exe` / `.dll` / `.sys` / `.old` / `.bak` / `.tmp` / `.syso`）。只有**恰好一个**匹配、且内容是 ≤ 64 KiB、不含 NUL 的合法 UTF-8 文本时，才会把内容按空白 / 单双引号拆成参数追加在命令行之后；数量不是 1、不是文本或参数写错时，行为和以前完全一样（不认识参数照常报错退出 2）。双击启动就能带上一整套参数。
- **平台工具压缩包**：release 新增四个 `ktubeel-tools-<os>-<arch>.zip`（Windows / Linux × amd64 / arm64），每个压缩包内是解压即用、不带平台后缀的干净文件名：`ktubeeld`、`ktubeel-client`、`ktubeel-ping`、`ktubeel-echo`、`ktubeel-rtt`、`ktubeel-probe`、`ktubeel-check`。
- **Windows 程序图标**：CI 用 `rsrc` 为 7 个命令行工具的 Windows amd64 / arm64 构建嵌入图标（`assets/ktubeel/icon.ico`）。
- **命令行工具文档**：新增 `docs/TOOLS.md`，说明七个工具的用途与 `ktubeeld` 常用参数（含 `-signal-port` 与同名参数文件）。

## 改进

- **模组图标改为 128×128**：按上游同样修正模组图标尺寸（仍是 Ktubeel 自己的图标），避免高分辨率图标在部分界面被放大发虚。
- **作者字段**：`fabric.mod.json` 的 `authors` 改为 `ppoottaatto`。
- **发布流程**：`tools/release.mjs` 支持当前版本 v1.2.0（上传 10 个资产：2 个模组 jar、4 个网关、4 个工具压缩包）并保留 `v1.0.0`、`v1.1.0` 两个历史 release；历史 release 只保留原来的 6 个资产，发布时需要 `--target <commit-sha>`。
- **文档**：README、`docs/ARCHITECTURE.md`、`docs/RENDEZVOUS.md`、`docs/NAT-TRAVERSAL.md` 补上自建信令、`config/ktubeel.cfg` 与同名参数文件；1.1.0 的更新日志另存为 `docs/RELEASE-1.1.0.md`。

## 修复

- **修复 `-psk` 为空时自建信令被关闭的问题**：上游 `tuberld` 在没有 `-psk` 时会把 rendezvous 整体置为 `off`，连带覆盖 `-signal-port` 开出来的信令。Ktubeel 改为只有在**既没 `-psk` 也没 `-signal-port`** 时才关闭 rendezvous，匿名 `udp:` 直连搭配自建信令可以同时使用。
- **信令两端密钥与数据通道修正**：上游在 1.2.0 开发过程中把信令改成用 PSK 派生（导致无密码信令两端对不上），最终方案是固定占位密钥 + 每连接 X25519。Ktubeel 的 Go 网关与 Java 客户端统一使用固定值 `ktubeel-signal-v1`（服务端不再用自己的 `-psk` 派生信令 topic），并用 Go 网关 ↔ Java 客户端实测信令互通；客户端 `p2p:{主机:端口}` 的数据通道改为匿名 X25519 握手（上游直接用占位密钥当隧道 PSK，网关带 `-psk` 时会因 `bad psk` 拒绝握手），已用真实 `ktubeeld -psk ... -signal-port ...` 验证可以正常建链。

## 兼容性

- 客户端模组：Fabric，Minecraft 26.3（Java 25 / Fabric Loader ≥ 0.20.1）与 Minecraft 1.21.11（Java 21 / Fabric Loader ≥ 0.16.14），不修改原版网络栈与数据包内容。
- 服务端仍然只是外置的 Go 网关 `ktubeeld`（**Go 1.27+** 编译），不需要给 Minecraft 服务端装任何模组或插件；在线模式后端自动回退纯字节透传。
- **升级注意**：1.2.0 的服务器列表读 `config/ktubeel.cfg`，不再读 jar 内文件；从 1.1.0 升级后请把原来的列表贴进 `config/ktubeel.cfg`（首次启动会自动生成模板）。
- 版本互操作：1.2.0 模组连 1.1.0 网关（或反之）仍可正常使用压缩、引用、缓存、`RecordBatch`、`RecordServerStats` 与会话恢复（按握手能力位自动协商）；自建信令地址 `p2p:{host:port}` 需要 1.2.0 的网关与模组两端都支持。
- 旧版 `tuberld` / 普通服务器、TCP 网关探测、在线模式回退与匿名 `udp:` 直连的行为与 1.1.0 相同。

## 下载

| 文件 | 说明 |
| --- | --- |
| `ktubeel-1.2.0+mc26.3fabric.jar` | Minecraft 26.3 客户端模组（Java 25） |
| `ktubeel-1.2.0+mc1.21.11fabric.jar` | Minecraft 1.21.11 客户端模组（Java 21） |
| `ktubeeld-windows-amd64.exe` | 服务端网关，Windows x64 |
| `ktubeeld-windows-arm64.exe` | 服务端网关，Windows ARM64 |
| `ktubeeld-linux-amd64` | 服务端网关，Linux x64 |
| `ktubeeld-linux-arm64` | 服务端网关，Linux ARM64 |
| `ktubeel-tools-windows-amd64.zip` | Windows x64 全部命令行工具（解压即用） |
| `ktubeel-tools-windows-arm64.zip` | Windows ARM64 全部命令行工具 |
| `ktubeel-tools-linux-amd64.zip` | Linux x64 全部命令行工具 |
| `ktubeel-tools-linux-arm64.zip` | Linux ARM64 全部命令行工具 |

升级方式：模组替换 `mods/` 里的旧 jar（服务器列表在 `config/ktubeel.cfg`，不会被覆盖）；服务端替换 `ktubeeld` 后按原参数重启，需要自建信令就加上 `-signal-port`。`v1.0.0` 与 `v1.1.0` 发布页保留历史版本。

## 文档与许可

- `README.md`：总览、地址说明（含 `p2p:{主机:端口}`）、自建信令、`config/ktubeel.cfg`、同名参数文件、F3+K 面板与构建/测试
- `docs/TOOLS.md`：七个命令行工具与 `ktubeeld` 参数说明
- `docs/KTUBEEL.md`：Ktubeel 流协议 v1 规范（含会话恢复、`RecordBatch`、`RecordServerStats` 与握手能力位）
- `docs/ARCHITECTURE.md`、`docs/NAT-TRAVERSAL.md`、`docs/RENDEZVOUS.md`：隧道、打洞与信令细节（含自建裸 TCP 信令）
- 许可：LGPL-3.0-only；Ktubeel 和 [Tuberl](https://github.com/ppoottaatto/tuberl) 都是我的项目，隧道/传输/模组基础来自 Tuberl（见 `NOTICE`），Ktubeel 新增部分同样以 LGPL-3.0-only 发布。
