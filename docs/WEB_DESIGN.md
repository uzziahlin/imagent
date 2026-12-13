# Web 平台设计（ECS 中继 + 浏览器驾驶舱）

> 状态：设计稿 v1（MVP 范围）。姊妹文档：[ARCHITECTURE.md](ARCHITECTURE.md)、[FEISHU_DESIGN.md](FEISHU_DESIGN.md)。
> 本文回答三个问题：① 为什么用 ECS 中继而不是直连/内网穿透；② 安全世界面怎么划；③ MVP 切多大、怎么落地。

## 1. 背景与目标

imagent 现有平台（ilink / wecom / feishu）都是 IM 通道，渲染被 IM 卡片格式约束（文本 + 按钮卡片）。本设计为 imagent 增加**第四个平台：Web**——浏览器里获得 IM 渠道的全部能力（审批闭环、会话、steering、队列、cron），外加 IM 给不了的富渲染（流式 Markdown、代码高亮、diff、工具卡片），形态对标 ZCode 的会话视图。

### 目标

- 手机/任意浏览器（含 PWA「添加到主屏幕」）远程驾驶 Mac 上的 agent：发消息、批权限、看流式输出、`/stop`、切会话
- Mac **零入站端口**：网关只发起出站连接
- 单用户自用，零注册零第三方依赖；部署到已有 ECS（复用现有 Caddy + 证书 + 安全组）

### 非目标（明确不做）

- 多用户 / 注册体系
- 端到端加密（MVP 为 TLS-only：自家服务器 + 全程 HTTPS，中继可见明文可接受；协议留演进位，见 D6）
- 替代 IM 通道（Web 与 IM 并存互补：Web 富渲染做驾驶舱，IM 做轻通知兜底）

## 2. 总体架构

```
浏览器（手机/桌面 PWA）
   │  WSS + HTTPS   https://relay.example.com:8443/imagent/*
   ▼
ECS 8443 Caddy（已有，TLS 终结）
   │  handle_path /imagent/* → 127.0.0.1:3010
   ▼
crates/relay（新增，Rust，~400 行）：无状态帧中继 + 双向有界缓冲
   ▲  WSS 出站（网关侧发起，Mac 零入站）
   │  wss://…/imagent/gateway + GATEWAY_TOKEN
Mac：imagent gateway
   └─ crates/web：impl Platform（recv ← WS 入站帧；send_text/send_card/update_card → WS 出站帧）
        └─ Dispatcher 全管线（审批 / 会话 / 队列 / steering / cron / delegate 全部继承）
```

要点：**两条连接都是出站/客户端模式**。Mac 上没有任何监听端口（`ss -tln` 可验证）；浏览器只认识 ECS 的公网地址。这与 Happy 的「CLI 出站连 relay、手机连 relay」同构，是本项目已验证可跑通大陆网络的模式。

### D1 为什么选 ECS 中继（决策记录）

| 备选 | 结论 | 理由 |
|---|---|---|
| **ECS 中继（选定）** | ✅ | 任意浏览器零客户端直用；Mac 零暴露；深圳节点延迟 10-30ms（实测链路已存在）；复用现有 Caddy/证书/安全组，零新增暴露面 |
| Tailscale 私网 | 备选保留 | 无公网中继、隐私最优；但每台设备装客户端、依赖家里网络可达、iOS 上 PWA 与 VPN 共存体验一般。适合作为「仅在私网使用」的降级形态，与中继不互斥 |
| 家宽端口转发 / DDNS | ❌ | 暴露家庭网络、运营商动态 IP/ NAT 不稳定、安全责任面大 |
| 复用 happy-server 中继 | ❌ | 协议语义不同（imagent 的 Platform 帧 ≠ happy 会话协议），硬塞会把两套系统耦合进对方的演进节奏 |

### D2 中继为独立小服务（`crates/relay`）

- 与 imagent 同仓同语言（axum 0.8 + tokio-tungstenite），单二进制，`rust-embed` 内嵌 SPA 静态资源 → ECS 上就是一个 systemd 服务
- 中继**不理解业务**：只做帧转发、认证、缓冲、限流。业务语义（会话、审批状态机）全部留在 gateway 侧的 core 管线——中继保持「笨」，两侧协议演进不受彼此牵制
- 绑定 `127.0.0.1:3010`，公网入口只有 Caddy

### D3 网关侧零监听

`crates/web` 不起任何本地服务：`Platform::recv()` 的实现是「WS 客户端任务 → mpsc channel」，`send_text/send_card/update_card` 是「出站帧队列」。断线重连、指数退避、心跳（30s ping/pong）全部封装在 WS 客户端任务内，对 Dispatcher 透明。

### D4 帧协议（JSON，一帧一 WS message）

信封：`{"v":1, "type": …}`。MVP 帧集：

**browser → gateway**（经 relay 转发）：

| type | 载荷 | 对接 |
|---|---|---|
| `message` | `{convId?, text}` | → `Platform::recv()` 的 `InboundMessage`（复用现有鉴权/审批/排队管线） |
| `approval_response` | `{convId, requestId, decision: allow\|deny\|always}` | → `PermissionRouter::route()`（等价于 IM 按钮点击 / y-n）。**convId 必填**——router 按 conv+request_id 路由，多平台并存时不可缺省（2026-10-28 评审修订） |
| `control` | `{cmd: stop\|resume\|switch, args}` | → 现有 `/stop` `/resume` `/switch` 同语义入口 |
| `ping` | — | 心跳 |

**gateway → browser**：

| type | 载荷 | 来源 |
|---|---|---|
| `card` / `card_patch` | `{convId, card, state}` | `send_card` / `update_card`（card_session 节流语义不变） |
| `text` | `{convId, text, hint}` | `send_text` 降级路径 |
| `approval_request` | `{convId, requestId, tool, inputSummary, waitedSecs}` | 审批 pending 时推送（UI 弹按钮） |
| `status` | `{convId, state: running\|done\|error\|awaiting_approval}` | 轮次状态 |
| `machine` | `{online, version, sandboxProfile}` | 网关能力/状态卡 |
| `pong` / `error` | — | 心跳应答 / 错误码 |

v1.43 追加的本地窗口帧（仅 `peer_enabled` 的网关应答；旧网关按未知类型忽略）：
浏览器 → 网关 `windows_query`、`window_watch {name, watch}`；网关 → 浏览器
`windows {hookInstalled, peerChannelHealth?, items[]}`——网关每隔 3 秒读一次
Claude Code 的会话注册表，快照有变化就推一帧。`peerChannelHealth` 是 v1.49
（I4 批3）的加性可选段 `{state, registryEntries, registryParseFail,
frameMalformed, hookReportTotal, hookMatched}`：peer 通道健康断面（`state` =
`ok / registry_parse_degraded / no_entries / hook_stale` 四值；启动首扫前的
不可判定窗口省略键）——「没开窗口」（items 空且 ok）与「注册表断链」（
degraded 态）从此可区分，旧 SPA 容忍未知字段（方案C fp 先例同款，零改动）。
字段与判定规则的唯一依据是帧契约，落在
`crates/core/src/peer/mod.rs` 的 `PeerState` 与 `crates/web/src/lib.rs` 的
`encode_windows_frame`，都有字节级单测钉住。

v1.44 追加（帧契约见 `crates/web/src/lib.rs` 的帧清单注释）：`message` 帧可带客户端生成的
`clientId`，网关回 `ack{clientId, convId, status: received | rejected}`——`received` 证明到达了
网关，`rejected` 带明确原因（未授权 / 排队溢出 / 目标窗口不在线 / 帧无效）；`gateway_info_query`
→ `gateway_info{version, caps}` 用于能力协商（旧网关不回）与版本透出；封在密文里的
`e2e_close` 让网关在标签页关闭时回收那把会话密钥。端到端会话模型自此是「每个登录会话多把
密钥」（同一浏览器的每个标签页一把），同会话上限 8 把、10 分钟不活跃回收——此前每个会话只留
最后一次握手的密钥，后开的标签页会把先开的顶成静默失效。

v1.45 追加（不新增帧类型，只扩展既有帧的可选字段）：Claude Code 的 `AskUserQuestion` 经权限
请求到达网关时，`approval_request` 与 `approvals` 快照条目带可选
`questions[{header, question, multiSelect, options[{label, description}]}]`——仅当工具是
`AskUserQuestion` 且入参可解析，缺席即通用审批；SPA 渲染成问题卡，以
`approval_response{decision: "answer", answers[{question, header?, answers}]}` 回答，网关回
`approval_resolved{decision: "answered"}`。答案经权限 socket 透传到 claude-cli 控制通道，改写为
`allow + updatedInput.answers`——对 Claude Code 的协议实验表明这是它识别「用户已回答」的形态
（只回 `allow` 得到「用户未回答」）。飞书问题卡在用的 `ask:` 文本通道多出一种 `ask:` + JSON 的
结构化形态；其它引擎通道继续走 `deny + message` 兜底。规则与编解码集中在
`crates/core/src/question.rs`（纯函数），帧编码在 `crates/web/src/lib.rs`。

协议演进位：`v` 字段 + `type` 枚举留扩展；phase2 若做 E2E，仅把 `body` 字段换成密文信封（NaCl box，浏览器与网关互持密钥），中继与帧路由完全不用改。

### D5 认证（双 token，无 cookie → 无 CSRF 面）

| 主体 | 凭证 | 存放 |
|---|---|---|
| gateway → relay | `GATEWAY_TOKEN`（`openssl rand -hex 32`） | ECS `/opt/imagent-relay/env`（0600）+ Mac 侧 config |
| browser → relay | `USER_TOKEN`（同强度） | 浏览器首次访问输入，存 localStorage；PWA 同理 |

- 校验用 constant-time 比较（`subtle` crate）；token 走 WS 首帧或 `Authorization` 头，**不进 URL**
- 轮换 = 改 env 重启 relay（秒级）；两端同步更新
- MVP 不做密码/JWT（单人场景静态 token 足够）；phase2 可换「口令 → 短时效 JWT + refresh」

### D6 状态与缓冲（故障语义）

| 场景 | 行为 |
|---|---|
| gateway 离线，browser 在线 | relay 缓冲 browser 帧（上限 200 帧 / 1MB，FIFO），并向 browser 持续发 `{type:"machine", online:false}`；溢出回 `error: gateway_offline`。恢复后按序重放 |
| browser 离线，gateway 在线 | gateway 的出站帧在 relay 侧丢弃（不缓存）——**会话历史不依赖中继**：重连后 UI 通过「拉取末页」恢复上下文（MVP 简化为 gateway 侧内存保留最近 N 条 + 网页刷新时 gateway 全量重发当前卡片终态） |
| relay 重启 | 双端 socket.io 风格自动重连（指数退避 1s→30s），无持久化状态可丢 |

为什么 browser 侧不缓存：MVP 单用户单会话，丢帧窗口 = 断线期间；agent 侧执行状态由 imagent 既有机制兜底（inflight 标记 + `/retry`），中继缓存反而引入重复投递问题。

## 3. 组件设计

### 3.1 `crates/relay`（ECS 侧）

- `GET /imagent/gateway`（Upgrade）：gateway WS；首帧 `hello` 校验 `GATEWAY_TOKEN`（失败延迟 1s 后 close 1008，防爆破）
- `GET /imagent/ws`（Upgrade）：browser WS；同上校验 `USER_TOKEN`
- `GET /imagent/`（及静态路径）：`rust-embed` 吐 SPA（`Cache-Control: no-store` 对 index，hash 资源长缓存）
- 中继逻辑：两端各一条 mpsc；按帧类型定向转发；限流（每连接 10s 滑动窗口，**按角色分档**（v1.42 分档；v1.44 多标签 E2E 模型下重估）：浏览器 60 帧、网关 800 帧——网关连接上跑的是流式卡片补丁（500ms 一帧 × E2E 密钥全表 16 把 = 单流式最坏 320 帧/10s，多并发流式线性叠加），档位下限 ≥ 密钥全表 × 流式帧率 × 2（relay 编译期断言钉死联动），套用浏览器档会在多设备/多标签同时在线时掐断网关连接（连锁：网关重连 → 全端 E2E 作废）；超限发 `error{rate_limited}` 后 close 1008）、单帧上限 8MB（v1.40 由 256KB 放宽，容纳 ASR 3.4MB E2E 帧与 media 大图，见 relay `MAX_WS_MESSAGE_BYTES` doc 的安全评估）、连接数上限（浏览器 8 条并存；网关 4 个槽位，同机重连顶替旧连接）
- 加固：仅绑 127.0.0.1；systemd `ProtectSystem=strict` + `PrivateTmp` + `NoNewPrivileges`；日志只记连接/断开/字节数，**不落帧内容**
- 部署：`cargo build --release`（Mac 交叉 `--target x86_64-unknown-linux-gnu` 或 ECS 本地构建）→ workbench 上传 → systemd；Caddy 现有 8443 site 增加 `handle_path /imagent/*` 反代 3010（不动 happy 路由）

### 3.2 `crates/web`（gateway 侧 Platform 实现）

- `WebPlatform::new(config)`：持有 WS 客户端任务句柄；`recv()` = channel 前端
- 帧映射：`message` → `InboundMessage`（convId 为空则落当前默认命名会话）；`approval_response` → 注入 `PermissionRouter`；`control` → 复用现有命令入口（与 `/stop` 等价路径，不走文本解析）
- 出站：`send_text`/`send_card`/`update_card` → 帧（`capabilities()` 声明 `CARDS | MEDIA`——MEDIA 的文件传输留 phase2，先声明不实现会与「覆写须置位」纪律冲突，故 MVP 只声明 `CARDS`）
- 重连与保活：30s ping；断线时 `recv()` 保持 pending（Dispatcher 天然阻塞等待，与 IM 平台断线行为一致）
- 配置：`config.toml` 新增 `[[platform.web]]`：`relay_url`、`gateway_token`、`user_token`、`default_session`

### 3.3 `web-ui/`（SPA，Vite + React + Tailwind）

- 页面：登录页（输 USER_TOKEN 一次）→ 会话页（消息流 / 流式卡片 / 审批弹层 / composer / 状态条）
- 渲染：react-markdown + 代码高亮（**必须过 DOMPurify**，防消息内容 XSS 偷 token）；工具调用渲染成可折叠卡片（MVP 只展示 name + 摘要，diff 视图 phase2）
- PWA：`manifest.json` + 「添加到主屏幕」（service worker 与离线缓存 phase2）
- 为什么直接上 Vite+React 而不是无构建单页：富渲染（diff/工具卡片）是本项目的核心增量，值得从 phase1 就用可演进的工程结构

## 4. 安全设计

### 威胁模型与缓解

| 威胁 | 面 | 缓解 |
|---|---|---|
| 公网扫描 / 未授权访问 WS | relay | 双 token + constant-time 比较 + 失败延迟；每 token 单连接、踢旧 |
| token 爆破 | relay | 32 字节随机（熵足够，爆破不可行）；失败限速 |
| DoS / 滥用 | relay | 帧率限制、帧大小上限、缓冲上限、连接数上限；Caddy 层再叠一层限速；异常可临时 SG 收紧 |
| 消息内容窃听 | 链路 | 全程 TLS（Caddy LE 证书）+ **E2E 盲化**（v1.41.x 落地、v1.45.4 方案C 指纹定向）：业务帧对 relay 全密文（XChaCha20-Poly1305，`crates/web/src/e2e.rs` 协议 v1.4），relay 仅见 type/machine/sid/fp 路由元数据；密钥协商端到端完成（X25519 + HKDF + ed25519 TOFU pin），relay 无法读改业务内容 |
| 中继被攻破 | relay | **内容机密性由 E2E 保障**（盲化仅防被动窃听；主动 relay——丢帧/断连/重放/流量形状与元数据收集——是可用性攻击面，**不在防护面**，它是传输方，恢复依赖其运维）；systemd 加固缩小二进制的可写面；ECS 本身是最小攻击面（仅 8443 + 22） |
| XSS → 偷 localStorage token | SPA | Markdown 渲染强制 sanitize；React 默认转义；CSP 头（`connect-src 'self'`） |
| CSRF | SPA | 无 cookie 认证（token 在 header/首帧），天然免疫 |
| Mac 侧暴露 | gateway | **零监听端口**（架构性消除）；出站仅 WSS 到自家 relay |
| agent 危险操作 | core | 审批闭环不变——Web 只是审批的另一个入口，且 MVP 审批按钮带过期语义（pending 超时沿用 core 现有规则） |

原则：**不新增信任假设**。所有缓解都在「已有 ECS + 已有 TLS + 新增两个随机 token」范围内，不引入第三方服务。E2E 落地（v1.41.x 起）后信任面收敛为「两端可信（Mac gateway 与用户浏览器），relay 与网络路径降为不可信传输方」——威胁模型其余行的 relay 缓解属纵深防御（认证/限速/DoS 面不因 E2E 减弱）；详见下方方案C（v1.45.4 已实施）与 `crates/web/src/e2e.rs` 模块头。

### 密钥指纹定向路由（方案C，v1.45.4 已实施）

> 状态：**已实施**（2026-12-03 拍板，v1.45.4 发布）——替代下文「会话组密钥（方案B）排期评估」草稿。保留每标签一把密钥模型与逐标签回收语义（零安全回归），新增指纹定向消除 N×M 广播浪费。

**机制**：每把 E2E 密钥 K 派生指纹 F = SHA-256(K) 截短前 8 字节（16 hex 小写；≤16 把密钥表下生日碰撞率 ~8e-18）。①SPA 在 E2E 握手完成后（active/confirming 两支）向 relay 直发明文管理帧 `e2e_fingerprint {"v":1,"type","machine","fp"}`（manage 帧族，fire-and-forget 无回执，重握手新 F 覆盖）；②relay 在 BrowserSlot 挂「machine → fp」绑定（replace 语义，随连接退出自动清理，畸形帧静默 no-op）；③网关 seal 的 enc 信封新增信封级可选字段 `fp`（box 内容零改动，指纹建入时缓存逐帧取用）；④relay 投递三级回退链：**定向 F**（fp 命中绑定连接）→ **定向 sid**（现状）→ **全广播**（兜底）。

**混布兼容矩阵**（四格均退化到现状行为）：新网关+旧 SPA（无指纹绑定 → 广播+试解；新 SPA 容忍信封 fp 字段）/ 旧网关+新 SPA（密文无 fp → 广播，新 SPA 照常试解）/ 双新（定向）/ 双旧（现状）。指纹帧 fire-and-forget 丢失 → 该连接回退广播，零正确性依赖。限流档位推导不变（网关→relay 入站帧数未变，仅 relay→browser 扇出 N×M→N）。

**已接受的代价**：gateway→relay 段每业务帧仍传 N 份密文（方案B 为 1 份；N≤8 且该段非瓶颈）；relay 学到「连接↔指纹」元数据（哈希截短不可逆推密钥，relay 本已可见 sid 与连接数）。

### 会话组密钥（方案B）排期评估（存档——已被方案C 替代）

> 状态：**已废弃（2026-12-03）**——方案C 以更低风险达成同等扇出收益（无隔离性下降、无批 3、混布兼容更简单），下文仅存档备查；若未来 gateway→relay 段 N 份密文带宽成为实际瓶颈、或对 relay 学到「连接↔指纹」元数据有顾虑，可重启评估。

**链路现状（N×M 平方扇出）**：v1.44 多标签模型下，同一登录会话（同 sid）的每个标签页独立握手各持一把临时密钥（`crates/web/src/e2e.rs` 模块头「多标签页」；表结构 `sid → Vec<密钥>` 追加不覆盖，同会话上限 8 把、全表上限 `MAX_KEYS_TOTAL` = 16）；网关出站对该 sid **每把密钥各密封一份** enc 帧（`crates/web/src/client.rs` 的 `seal_each`），relay 投给该会话全部 M 条浏览器连接、各连接只有密封自本连接密钥的那份能解开（`crates/relay/src/lib.rs` 的 `route_gateway_frame`）——同 sid N 份 × M 条连接 = N×M 条出口帧的平方扇出（8 标签 = 每业务帧 64 条出口）。这是已量化的已知代价（relay 注释与本设计 §3.1 限流档位推导均按密钥全表 16 把计）。

**根治目标**：per-sid 单份密封（1×M 投递），拆为三个可独立发版的小批（总量 3~5 天）：

| 批 | 内容 | 量级 | 风险 |
|---|---|---|---|
| 1 网关侧组密钥复用 | 同 sid 第二个标签页握手时网关不再新协商，将既有组密钥经本次握手的新 X25519 信封再包一层下发（每连接前向保密由信封层保持，密钥本体同 sid 唯一）；`seal_each` 同 sid 退化为 1 份。只动 `crates/web`（e2e.rs 握手/表结构 + client.rs 密封点） | ~2 天 | 中：① 握手协议语义变更——走 §D4 预留的协议 `v` 演进位；② **新旧混布双模**：新网关遇旧 SPA 的既有握手须保持 Vec 追加模型兼容，否则升级窗口内旧标签互相顶掉（即回退 v1.44 前的 bug）；③ 半开 60s 清理与逐把试解回退需联动 |
| 2 relay 收口 + 档位/文档联动 | `route_gateway_frame` 注释 N×M→1×M、本节与 §3.1 修订、`GATEWAY_RATE_MAX_FRAMES` 按新流量模型重估（扇出 N×M→1×M，800 档可保守不动或回退——须重推档位下限不变量）。只动 `crates/relay` + 文档 | ~0.5 天 | 低；**依赖批 1 先行**（扇出模型没变时改注释会撒谎），仅文档草稿部分可提前 |
| 3 SPA 组密钥生命周期 | 标签页关闭不再能按标签回收密钥（现 `e2e_close` 按标签回收）——需 sid 级引用计数或「最后标签退出才回收」；冻结标签恢复重握手不换钥。只动 web-ui SPA + 本文档安全章节 | ~1.5~2 天 | **最高**——见下「核心安全权衡」 |

**核心安全权衡（拍板点，方案B 成立与否的分水岭）**：

- 组密钥跨标签共享把「单标签泄漏」的爆炸半径从一把临时密钥（随标签关闭 / 10 分钟空闲即回收）扩大到**全组会话密钥**，且组密钥生命周期长于单标签临时密钥——以隔离性换扇出，必须显式接受；
- 不接受的备选缓解路线（不改协议，1 天内）：收紧同 sid 密钥数上限（如 8 → 4）并把 N×M 扇出与限流档位按新上限重估——治标不治本，扇出上界从 8×M 收到 4×M。

**结论**：若接受隔离性下降，方案成立，按「批 2 文档先行 → 批 1 → 批 3」排序执行；**排期编码前需显式拍板**（安全取舍记入决策记录）。

## 5. MVP 里程碑与验收

| 里程碑 | 内容 | 验收 |
|---|---|---|
| M1 relay ✅ | 双 WS 端点 + token + 帧中继 + 缓冲/限流 + 内嵌静态；部署 ECS + Caddy 路由（2026-10-28 完成 `e6d11ca`，Node 双端实测 + 未带 token close 1008） | ✅ |
| M2 gateway ✅ | `crates/web` Platform impl + WS 客户端 + 配置项（`eee5719`，26 测试含回环集成） | ✅ |
| **M2.5 MultiPlatform**（2026-10-28 评审新增，开工前已拍板） | 多平台组合器：自身实现 `Platform`——`recv()` select 合并子平台、`send_*` 按 conv 前缀路由（`feishu:` → feishu、`web:` → web）、capabilities 取交集；Dispatcher **零改动**。背景：现调度器为单 Platform（`Config.platform` 单值 → `build_platform` 单个 → Dispatcher 持一个），不补此件则选 web 即掉 feishu，与「IM 做轻通知兜底」自相矛盾。配置形态定为 `platforms = ["feishu", "web"]` 列表（与 `[[platform.web]]` 二选一，实现时定稿） | feishu + web 同时在线：web 驱动轮次、feishu 收审批加急/完成通知；单平台配置行为不变（回归） |
| M3a web-ui 基座 | 登录页 + 会话页（**文本流 + composer + 审批弹层**先行） | 手机 4G：网页发「列出目录」→ 审批按钮 → 批准 → 流式回显（M3 拆两步：渲染保真度是最大工作量风险，先闭环最短链路） |
| M3b web-ui 富渲染 | 流式卡片 / 工具折叠卡（对标 ZCode 渐进逼近；diff 视图仍 phase2） | 卡片流式节流与 IM 侧观感等价；长输出截断 + 补全文路径可用 |
| M4 端到端 | PWA 主屏 + 文档（book）+ 故障演练 + **`/resume` 接管本机会话**（2026-10-28 评审：从 §6 路线 4 提前——核心已存在，网页把 `/resume` 列表做成可点 UI 即「手机接管本地会话」的正解形态） | 断 Mac 网络→网页显示 offline→恢复自动重连；`ss -tln` 证明 Mac 无新增监听；终端 Ctrl-C 后网页 `/resume` 点选同一会话无缝续接 |

## 6. 迭代路线（MVP 之后）

1. **富渲染**（diff 视图、工具卡片细化）：core 事件模型加富负载通道（tool diff 事件），Web 平台独享——不动 IM 卡片格式
2. **通知**：审批请求双通道推送（Web Push 或复用已有 IM 通道发「去网页处理」提示）
3. **E2E 加密**：NaCl box（浏览器 ↔ 网关），中继盲化
4. **多会话 UI**：`/switch` 会话的网页列表化、`/resume` 接管电脑端 Claude Code 会话
5. **delegate UI**：网页 fan-out 子任务给 `[[delegate]]` 副后端、进度聚合视图
6. **PWA 完整化**：service worker、Web Push（iOS 需 PWA 安装）

## 7. 决策记录与遗留

- ✅ **会话模型（已定 2026-10-28）**：网页与 IM **共享同一个 `/switch` 命名会话池**。网页 composer 默认发往「当前活跃命名会话」，`/switch` `/resume` 命令与列表在 Web UI 可用；跨端接续（IM 聊一半、网页接着看）为一等场景。实现注意：Dispatcher 的 per-conv 会话绑定不变，Web 只是又一个 conv 来源
- ✅ **前置事项（已定 2026-10-28）**：delegate 批次 WIP 先收尾提交，再从干净基线开 `feat/web-platform`（已完成：v1.31 委托编排 + v1.32 OS 沙箱双批已提交 main——`3aea1d8` feat / `5546886` release，954 tests 全绿）
- ✅ **M2.5 MultiPlatform + 帧修订（已定 2026-10-28 评审）**：① 多平台并存经 MultiPlatform 组合器（Dispatcher 零改动）落地，M2 与 M3 之间执行；② `approval_response` 帧补必填 `convId`；③ `/resume` 接管本机会话提进 M4 验收、M3 拆 a/b。定位认知（防走偏）：Web 平台的增量是**驾驶舱体验 + 自有栈**，不是 takeover 实时性——「接管正在跑的本地会话」短期靠 Happy（已部署）+ `/resume` 手递手，终态是远期的本地前端（`imagent term`，同会话池双视图），均不进 MVP
- 审批超时：沿用 core 现有 pending 超时语义，Web 不新增（待实现时核对 waited_secs 审计字段是否透出）
- MEDIA_UPLOAD：MVP 不声明；文件传输（上传附件到 agent）放 phase2，届时走 relay 的二进制帧或独立 REST 上传口
