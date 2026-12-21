# Changelog

记录 imagent 所有显著变更。格式参照 [Keep a Changelog](https://keepachangelog.com/)，版本遵循 [Semantic Versioning](https://semver.org/)。

## [1.63.1] — 2026-12-21

> 卫生收口批（round-20261221-1 取证发现的三处 v1.60-1.63 快速迭代残留）+ CHANGELOG [1.63.0] 段重复块修正（v1.63.0 发版时的已知文档错误，GitHub Release 页同步修正）。

### Fixed（一致性收口三件：分址/双址/死代码清零）
- **委托排队兜底常量单源化**（缺陷 #2）：`src/delegate.rs` 排队兜底 3720 手抄「同值镜像」改为 const→const 编译期引用 `imagent_core::DELEGATE_SOCK_HARD_BUDGET_SECS`（lib.rs re-export 三常量——此前 config 模块对 bin 私有无法引用）——v8-H2「同一防线修旧漏新」分址形态清零，core 侧派生表达式改动直接传导 bin 侧，无需同步核对
- **WEB_DEFAULT_CONV 单源化**（缺陷 #3）：`commands/mod.rs` 定义可见性 pub + `dispatch/mod.rs` 一行网关 re-export + `lib.rs` 出根 + `web/platform/shared.rs` 本地副本改直接引用——跨 crate 双址同字面量漂移编译期即不可能；钉测试降级为 web-ui 协议头 DEFAULT_CONV 字面量钉（外部契约 SPA 硬编码）
- **HealthPushGate::mark_flushed 死代码修正**（缺陷 #1）：v1.63.0 P2-4 落地的调用点 `if health_push { mark_flushed }` 恒为 no-op（health_push==true 时 tick 已内部折叠 pending）——实际需要折叠的是 health_push==false 但快照/钩子帧已把当拍断面带给看板的情形；修正为**帧发出即无条件折叠**（去 health_push 门），注释同步实际语义与死代码成因；信任模型与 else if health_push 路径一致（入队 best-effort 即算发出，丢帧由 SPA 重连 windows_query/sync 重发兜底）；+1 钉测试「窗内快照帧并入后窗满零补推」

### Fixed（文档）
- **CHANGELOG [1.63.0] 段删除批 H 正文重复块**：v1.63.0 插段时未剔除旧引言+正文（与 v1.62.0 同日发版），段内携带上一版本批 H 全文与 [1.62.0] 段逐字重复（取证 diff 实测 exit 0）——GitHub Release 页同步修正


> CODE_REVIEW_v14 修复批 F 二段收官（P2-4/P2-5）+ 仓库卫生三件 + 批 G 文档档——v14 §二 P2 清单实质性清零（仅剩 P2-7/8/11/12 低优先观察项）。上轮有批 H 专项，本轮小改集合合规。

### Added（批 F 二段：健康断面主动推送，P2-4）
- **run_watch 每拍采样健康断面，状态变化经 HealthPushGate 补推一帧 windows**——无窗口机器（仅 sdk-ts 残留条目）的 HookStale 300s 到期 / entries 归零判定是纯时钟推进，快照恒不变此前 on_windows 永不触发，SPA 看板需手动 windows_query 才见断链（违背 health.rs 降级口径承诺）；现补推走既有 on_windows 链路，**下游回调与 SPA 消费面零改动即生效**（windows 帧 peerChannelHealth 段已存在，Sidebar 徽标自动更新）
- **HealthPushGate 节流口径**（~40 行小结构）：①只比 `PeerChannelHealthState` 枚举——整体结构含 registry_parse_fail 等单调计数（benign ~4.3 次/秒）比整体每拍必变会炸节流；②30s 节流**延后不丢弃**（变化窗内到达记 pending，窗满首拍送达最新态——健康断面无自然重放点，与 turn_end 可丢语义不同，丢一帧 degraded 看板即静默空转）；③Starting 透明（web 帧投影本就省略断面段，不进基线不记 pending——否则归零抖动一拍会推无用 Starting 帧再压 30s）；④首个可判定态建基线，非 ok 按断面建立补推（启动即断链不静默，每进程至多一帧）
- 测试 +6：闸门口径纯单测 ×4（基线不推/计数涨不推/变化即推/节流延后送达最新 pending/瞬时抖动零补推/Starting 透明）+ HookStale 补推集成 ×1 + 并发探活回归 ×1

### Changed（批 F 二段：探活并发化，P2-5）
- **live_entries 探活 8 路并发收口**（buffer_unordered + 下标回填）：50 条死 socket 最坏 12.5s（串行 250ms 帽×50 ≫ 3s 轮询间隔，MissedTickBehavior::Skip 下观测滞后放大）→ ~1.8s；签名与 retain/startedAt 倒序语义不变，**三调用方零适配**（list_windows/resolve_window/WindowWatcher::snapshot 只消费 Vec<PeerEntry>）
- **mtime 陈旧豁免不做**（三语义证伪：条目 mtime「=心跳」未真机验证、误判死致看板窗口消失；socket ENOENT connect 本就立即失败零收益；socket mtime=bind 时刻与死活无关）——并发化后已达标，豁免属过度设计

### Changed（仓库卫生三件）
- **rebind_delegate_run 上提 dispatch/mod.rs 单一实现**（消 v1.62.0 socket.rs E0603 镜像副本）——misc.rs/socket.rs 调用点收敛，重复测试收敛 dispatch/tests.rs 一处（净 -123 行）
- **PROXY_FAMILY_KEYS 上提 agent_process.rs 契约注释同址**（消 acp.rs 手抄清单——契约与清单分址正是 v1.61.0 fate-binding 缺口成因形态 v8-H2「同一防线修旧漏新」）；双侧钉测试看护漂移（清单 ⊆ AGENT_RUNTIME_ENV 代理段 + acp.rs 消费侧）
- **codex mock_script 脚本/日志名加进程内 AtomicU64 递增后缀**——消除并行测试「写-exec 同路径」的 Linux ETXTBSY 竞态类（v1.62.0 Release CI 实证：mock_script 写脚本后立即 spawn exec，同 dir 复用即触发 Text file busy），调用方零改动；「dir 命名纪律」从安全必要条件降级为卫生条件

### Changed（批 G：威胁模型文档对齐实现）
- WEB_DESIGN.md 威胁模型表刷新 E2E 实施后口径：「消息内容窃听」行补 TLS+E2E 盲化（XChaCha20-Poly1305，relay 仅见路由元数据，X25519+HKDF+ed25519 TOFU pin）；「中继被攻破」行补**主动 relay 不在防护面声明**（盲化仅防被动窃听；丢帧/断连/重放/流量形状是可用性攻击面，内容机密性由 E2E 保障）；原则段补 E2E 后信任面收敛声明（两端可信，relay 与网络路径降为不可信传输方，其余行属纵深防御）
- 文档口径对齐 crates/web/src/e2e.rs 实现现状（v1.41.x 落地、v1.45.4 方案C），消除「文档仍停实施前」的安全声明错位

## [1.63.0] — 2026-12-13

> CODE_REVIEW_v14 修复批 F 二段收官（P2-4/P2-5）+ 仓库卫生三件 + 批 G 文档档——v14 §二 P2 清单实质性清零（仅剩 P2-7/8/11/12 低优先观察项）。上轮有批 H 专项，本轮小改集合合规。

### Added（批 F 二段：健康断面主动推送，P2-4）
- **run_watch 每拍采样健康断面，状态变化经 HealthPushGate 补推一帧 windows**——无窗口机器（仅 sdk-ts 残留条目）的 HookStale 300s 到期 / entries 归零判定是纯时钟推进，快照恒不变此前 on_windows 永不触发，SPA 看板需手动 windows_query 才见断链（违背 health.rs 降级口径承诺）；现补推走既有 on_windows 链路，**下游回调与 SPA 消费面零改动即生效**（windows 帧 peerChannelHealth 段已存在，Sidebar 徽标自动更新）
- **HealthPushGate 节流口径**（~40 行小结构）：①只比 `PeerChannelHealthState` 枚举——整体结构含 registry_parse_fail 等单调计数（benign ~4.3 次/秒）比整体每拍必变会炸节流；②30s 节流**延后不丢弃**（变化窗内到达记 pending，窗满首拍送达最新态——健康断面无自然重放点，与 turn_end 可丢语义不同，丢一帧 degraded 看板即静默空转）；③Starting 透明（web 帧投影本就省略断面段，不进基线不记 pending——否则归零抖动一拍会推无用 Starting 帧再压 30s）；④首个可判定态建基线，非 ok 按断面建立补推（启动即断链不静默，每进程至多一帧）
- 测试 +6：闸门口径纯单测 ×4（基线不推/计数涨不推/变化即推/节流延后送达最新 pending/瞬时抖动零补推/Starting 透明）+ HookStale 补推集成 ×1 + 并发探活回归 ×1

### Changed（批 F 二段：探活并发化，P2-5）
- **live_entries 探活 8 路并发收口**（buffer_unordered + 下标回填）：50 条死 socket 最坏 12.5s（串行 250ms 帽×50 ≫ 3s 轮询间隔，MissedTickBehavior::Skip 下观测滞后放大）→ ~1.8s；签名与 retain/startedAt 倒序语义不变，**三调用方零适配**（list_windows/resolve_window/WindowWatcher::snapshot 只消费 Vec<PeerEntry>）
- **mtime 陈旧豁免不做**（三语义证伪：条目 mtime「=心跳」未真机验证、误判死致看板窗口消失；socket ENOENT connect 本就立即失败零收益；socket mtime=bind 时刻与死活无关）——并发化后已达标，豁免属过度设计

### Changed（仓库卫生三件）
- **rebind_delegate_run 上提 dispatch/mod.rs 单一实现**（消 v1.62.0 socket.rs E0603 镜像副本）——misc.rs/socket.rs 调用点收敛，重复测试收敛 dispatch/tests.rs 一处（净 -123 行）
- **PROXY_FAMILY_KEYS 上提 agent_process.rs 契约注释同址**（消 acp.rs 手抄清单——契约与清单分址正是 v1.61.0 fate-binding 缺口成因形态 v8-H2「同一防线修旧漏新」）；双侧钉测试看护漂移（清单 ⊆ AGENT_RUNTIME_ENV 代理段 + acp.rs 消费侧）
- **codex mock_script 脚本/日志名加进程内 AtomicU64 递增后缀**——消除并行测试「写-exec 同路径」的 Linux ETXTBSY 竞态类（v1.62.0 Release CI 实证：mock_script 写脚本后立即 spawn exec，同 dir 复用即触发 Text file busy），调用方零改动；「dir 命名纪律」从安全必要条件降级为卫生条件

### Changed（批 G：威胁模型文档对齐实现）
- WEB_DESIGN.md 威胁模型表刷新 E2E 实施后口径：「消息内容窃听」行补 TLS+E2E 盲化（XChaCha20-Poly1305，relay 仅见路由元数据，X25519+HKDF+ed25519 TOFU pin）；「中继被攻破」行补**主动 relay 不在防护面声明**（盲化仅防被动窃听；丢帧/断连/重放/流量形状是可用性攻击面，内容机密性由 E2E 保障）；原则段补 E2E 后信任面收敛声明（两端可信，relay 与网络路径降为不可信传输方，其余行属纵深防御）
- 文档口径对齐 crates/web/src/e2e.rs 实现现状（v1.41.x 落地、v1.45.4 方案C），消除「文档仍停实施前」的安全声明错位

## [1.62.0] — 2026-12-13

> CODE_REVIEW_v14 修复批 H（八批收官）+ 两件安全收口：platform.rs 6426 行单文件拆分为 platform/ 目录七文件（方案 A 纯移动零行为变化）+ ACP 代理族 fate-binding 落地（兑现 agent_process 既有契约，收口含空白 NO_PROXY 手写形态的半注入态残余路径）+ socket 侧委托注册竞态闭环（P2-10 遗留半边）。v14 §五 八批修复路线全部完成。

### Changed（批 H：platform.rs 拆分，方案 A 纯移动）
- **6426 行单文件按域拆为 platform/ 七文件**：mod.rs（WebPlatform + trait impl + re-export，1902 行）/ shared.rs（常量 27 + 共享类型 + 多泵共用工具，313）/ sync.rs（sync 泵 + 审批域，1267）/ workspace.rs（1229）/ history.rs（含 conv_delete 与 v1.59 字节护栏测试，790）/ media.rs（524）/ asr.rs（638）——单文件峰值 1902 行（原 6426）
- **纯移动零行为变化**：函数/类型/常量体逐 token 不变，仅私有项机械加 pub(crate)（27 常量 + CardCache/LoggedCardIds + 20 泵函数/工具）与测试夹具跨模块 pub(crate)；**逐行对账审计**（反向剥可见性前缀后新旧行多重集对比）确认零真实代码缺失
- **对外符号路径经 mod.rs re-export 保持不变**（client.rs/lib.rs 零改动硬约束）：SyncRequest/lock_or_recover/AsrContext/ApprovalSnapshotItem/PendingAsks
- 五泵零 self 耦合（8-12 参注入共享 Arc，v14 §四 12）是纯移动可行的基础；tests 3713 行按域分组跟随拆入，60 个测试与拆分前基线等量全绿
- PendingAsks 的 mod.rs re-export 使 lib.rs 文档链接由不可解析变为可解析（严格优于原状）

### Fixed（ACP 代理族 fate-binding）
- **消毒循环两阶段化**：代理族 8 键（HTTP_PROXY/HTTPS_PROXY/ALL_PROXY/NO_PROXY 及小写）同门同命——族内任一键值未过 `env_value_safe` 即**整族跳过并 warn**（点名族与被拒键，不落值防代理 URL 内嵌凭据泄漏），兑现 agent_process.rs:15-17 既有契约（「该 fate-binding 归调用方职责」）
- 收口 v1.61.0 host_list_shape 形态门的残余路径：含空白 NO_PROXY 手写形态（`"127.0.0.1, localhost"`，段内禁空白被拒）此前单键跳过而 https_proxy 照注——「有代理无排除」半注入态复发机制钉死
- 族外键（PATH/凭据等）语义逐字节不变；JSON spec 早退（P2-7 另案）未动
- 测试 +2（整族跳过回归钉 / 全族合法注入 + AGENT_RUNTIME_ENV 代理段清单漂移钉）

### Fixed（socket 侧委托注册竞态闭环，P2-10 遗留半边）
- agent 侧 kind=delegate 路径时序对调（镜像 v1.61.0 命令路径形态）：先注册占位句柄（pending AbortHandle）再 spawn，`rebind_delegate_run` 原子回填，stop_won 则立即补中止 spawn 结果——/stop 窗口期副轮不再逃逸跑满预算（kill_on_drop 收口）
- 测试 +1（镜像 misc.rs 竞态断言形态：正常回填后 abort 命中真实 task / 窗口期 take 后补中止）
- 遗留收敛点：rebind_delegate_run 因宿主 mod misc 私有（E0603）以镜像副本落地（~12 行，注释锚定语义同源），上提 dispatch/mod.rs 单点收敛留下批

## [1.61.0] — 2026-12-12

> CODE_REVIEW_v14 修复批 D-ACP + 批 E + 批 F 三批并行（docs/CODE_REVIEW_v14.md §五）：ACP 自动放行恒选 AllowOnce（真机探针取证，消除 /perm ask 热收紧被会话级放权穿透）+ env 消毒放行 NO_PROXY 逗号列表（修 ACP 回环 gateway 稳定 502 的生产级 bug，探针带外发现）+ webui history 合并时序归位（P1-8 用户级可见故障）+ CardView 词表前向容忍 + 批 F 观测面四件（sync 分批/委托注册竞态/排队兜底/心跳轰炸）。四文件面零重叠并行交付。

### Fixed（批 D-ACP：P1-6 + env 消毒，crates/claude + crates/core）
- **ACP 自动放行恒选 AllowOnce**：`permission_outcome` 的 Allow/Off 档改走 `ask_allow_outcome`（与 Ask 档三档同源），options 缺 AllowOnce 时 Cancelled fail-closed；删除死代码 `allow_outcome`（「取首个 Allow*」逻辑退场）——**真机探针取证（claude-agent-acp 0.70.0）**：Bash 写/Write/Edit 序 `[reject_once, allow_once, allow_always]`，plan 退出序 Always 居首（"bypass permissions"）——旧逻辑把单次放行静默升级为会话级放权，且 permission_mode 跨轮共享、/perm ask 热收紧对 agent 进程内已记忆的 always 放权不可达
- **env_value_safe 放行逗号分隔 host/IP 列表**：NO_PROXY 原生形态含逗号（`127.0.0.1,localhost,::1`）被白名单拒绝而 https_proxy 照注（半注入态）→ agent 对回环 gateway 的请求被强推进本地代理断流（ACP 真机探针 502×4 带外确诊）——新增 `host_list_shape` 形态门（段内仅 argv 惰性字符：主机名/IPv4/IPv6/端口/CIDR/通配符），唯一新放行字符为逗号与 `*`，元字符照拒
- 新增 `#[ignore]` 真机探针 `acp_e2e_permission_probe`（Off 档 Write 闭环落盘断言，可抓未来 agent options 序漂移）；测试 +6（Allow/Off 档 AllowOnce 重写 + fail-closed 回归 + env 形态门 3 例）

### Fixed（批 E + P2-14：webui，web-ui only）
- **P1-8 history 合并时序归位**：mergeHistory 去重后按 `at` 升序稳定归位（`orderByAt`）——旧历史不再滞留在今天新消息之后；无 at 条目（本地 user 回显/card）锚定其前邻带 at 条目随块归位、相对邻序不动；孤立无 at 条目不劣于改动前
- **P2-13 CardView 词表前向容忍统一**：PHASE_META/TERMINAL_META/TODO_* 直索引补成员守卫——未知字面量降级不崩（装饰槽跳过 / 结构槽中性降级，对齐 v1.57 bgMark 先例）
- **P2-14 离线机心跳轰炸**：probeOnce 离线机器（含当前机）一律停发 ping——中继对带 machine 的离线帧先行拒绝（MachineOffline），ping 无收益；保命线以 `machinesSeen` 区分「状态未知照发」（v1.1 字节级兼容）/「已知离线跳过」；全部掉线代价改为静默轻量重连循环，恢复由 machines 快照推送感知
- 测试 +11（归位 5/CardView 4/心跳 2），vitest 1118 绿

### Fixed（批 F：观测面四件，crates/web + crates/core + src）
- **P2-3 sync 全量重发分批让出**：16 条/批、批间 `sleep(0)` 让出（tokio 1.54.1 `Sleep::poll` 首轮必 Pending 论证）——大快照不再连续占住执行器挤占 inbound 通道；重发序与队列满整轮放弃语义不变
- **P2-10 委托副轮注册竞态闭环**：/delegate 命令路径先注册占位句柄（pending AbortHandle）再 spawn，spawn 后单锁内原子回填真实句柄（`rebind_delegate_run`）；/stop 窗口期抢先 take 时对 spawn 结果立即补中止——副轮不再逃逸跑满预算（agent 侧 socket 路径同类竞态留下一批，复用同辅助函数）
- **P2-9 委托排队兜底**：命令路径 `gate.acquire()` 包 3720s 超时（与 socket 硬预算同值镜像，注释注明同步义务）——第 5 条委托不再在 4 个满预算副轮期间无限排队；回执文案区分「排队超时（副轮未启动）」与「运行超时（已中止）」，排队超时不计 calls/errors/duration；更正「预算超时兜底防永挂」误导注释
- 测试 +3（批间让出/竞态闭环/排队超时恢复）

## [1.60.0] — 2026-12-12

> CODE_REVIEW_v14 修复批 C + 批 D 方案 B 双批并行（docs/CODE_REVIEW_v14.md §五）：history 帧级字节护栏（消除唯一可超 relay 8MB 单帧上限的出站帧族——断连风暴根因）+ text 落盘三方同文化（修复长文本重放重复显示的既有缺口）+ 委托客户端读预算与 socket 硬预算同源化（消除长预算条目下副轮被客户端早断白烧 token 的失败链）。批 C=crates/web，批 D-B=crates/core，文件面零重叠并行交付。

### Added（批 C：history 帧级字节护栏）
- **组帧前逐条计量**（`build_history_entries`）：自新到旧逐条精确计量（serde_json 实测字节数 + 逗号保守计入），超 `HISTORY_FRAME_MAX_BYTES`（6MB = relay 8MB ÷ 4/3 base64 膨胀 − 信封余量 512B）停止追加置 `trimmed=true`——**保最新连续尾部**（SPA 水位恒以 lastSeq 推进，前缀截断会让未发出的最新条目被水位永久跳过；自新到旧恰好对齐 trimmed「丢弃本地缓存以返回集重建」契约，不引发重拉循环）；单条超限 text 截断后可放入仍放入、card 跳过置 trimmed；畸形行照旧静默跳过不占预算
- 逐条量完即弃（峰值内存 = 最大单条），不发生「整帧编码后才知道超限」的内存尖峰
- 连接稳定性换数据面完整性的显式取舍：被护栏跳过的条目在 SPA 重放视图中缺失（水位已过不重拉），换连接不再被 8MB 单帧击穿

### Fixed（批 C：text 三方同文化）
- **落盘/重放对齐实时帧实发正文**：`send_text`/`send_user_text`/`handle_conv_delete` 落盘改存 `frame_text_of`（从发出的那帧解析 text——帧 ≤ 软限即原文，超限即截断文），`history_entry_from_row` 按同一软限分支复刻兜底存量库旧行——实时帧=落盘行=重放条目三方同文，修复 >180KB 文本重放 `(text,at)` 精确去重 miss（同一条消息显示两次）
- **中间带保原文防回归**：截断是帧级分支（整帧 >180KB 才截），无条件截断会把「整帧未超软限但文本 >24k 字节」的中间带从三方原文变两文——实发正文口径使全部频段同文，且 encode 路径日后调阈值自动跟随
- 顺车：帧软限注释刷新 relay 8MB 现实口径（原「256KB」依据已过期）

### Fixed（批 D 方案 B：委托客户端读预算同源化）
- **客户端读等待 = `min(请求 timeout_secs 或上限缺省, DELEGATE_TIMEOUT_MAX_SECS) + DELEGATE_REPLY_MARGIN_SECS`**——与 runner 生效预算 `min(请求或条目缺省, 条目上限)` 同构：任何配置下 runner 先到期回错误回执，客户端超时仅剩 bug 兜底（此前缺省 600+120=720s：条目配长预算如 1800s 且 agent 不带 timeout_secs 时客户端先烧断 → stream drop → socket EOF 级联 abort 副轮——长任务 token 白烧、结果丢弃）
- **预算三常量收口 config.rs 单一事实源**：`DELEGATE_TIMEOUT_MAX_SECS=3600`（原 load 校验块局部 const 迁模块级 pub）/ `DELEGATE_REPLY_MARGIN_SECS=120` / `DELEGATE_SOCK_HARD_BUDGET_SECS=3720`（派生表达式杜绝漂移）；socket.rs 硬预算常量改引用同源（行为零变化）
- 显式短超时语义保留：agent 显式带 timeout_secs 时等待仍为请求值+余量（快速失败语义不变），仅缺省与封顶对齐硬预算
- 测试：新增 2 个 paused 钟用例（freeze_clock + spawn_blocking park 收割、禁 yield_now——2026-12-12 CI 教训形态）：①不带 timeout_secs 长预算（1800s mock 回包）不再 720s 早断、回执先到 ②超 3720 被兜底封顶；回归抓红验证（还原旧实现复跑即红）实证用例有效性

## [1.59.0] — 2026-12-12


> CODE_REVIEW_v14 修复批 A+B 双批并行（docs/CODE_REVIEW_v14.md §一/§五，P1 级四项用户级可见故障）：web 连接韧性三件套（建连无超时/Pong 失活/退避滞留）+ hook_stale 反向误报时序更正 + bg-Active 无界收口。批 A=crates/web，批 B=crates/core+feishu+web-ui，文件面零重叠并行交付。

### Added（批 A：web 连接韧性三件套）
- **建连超时三段覆盖**（client.rs）：直连路径 `connect_direct` 包 10s timeout；SOCKS5 隧道段 `SOCKS5_CONNECT_TIMEOUT`；TLS+WS 握手段 `WS_HANDSHAKE_TIMEOUT`——此前三段均无超时，代理不通/网络黑洞时 web 会话永久卡在建连；错误文案点名具体建连段（直连/SOCKS5 隧道/TLS 握手），排查不再盲猜
- **入站失活检测**：`last_inbound` 锚点，心跳 tick 判 `elapsed > INBOUND_STALE_LIMIT`（90s）主动 Err 走重连——TCP 半开/对端假死时不再无限等 Pong（心跳照发、回包永不上报的死局面）

### Fixed（批 A）
- **退避只升不降**：`authenticated` 局部标志于 hello_ack 置位，Err 分支退避成功后归位 1s——此前置位代码在不可达的 Ok 分支，指数退避永不重置，一次网络抖动后重连间隔永久滞留高位
- 测试 +6（start_paused 形态：三段超时各自触发/退避归位/失活判定；blocking-task inhibit 冻结自动拨钟避免 kqueue 拨钟竞态）

### Fixed（批 B：hook_stale 反向误报，P1-2）
- **hook 墙钟配对时序更正**：真实事件序是 TurnEnd 先观测、matched 报告后到——判据改 `matched + HOOK_OBSERVATION_GRACE`（10s）`>= turn_end`，消除把「正常的迟到 matched」判成断链的反向误报
- **HealthBook per-window 化**：matched 锚点从全局单值改 per-window 独立（`observe_matched_report(&window, now)`）——A 窗断链不再被 B 窗 matched 掩盖；测试夹具按真实事件序更正

### Fixed（批 B：bg-Active 无界收口，P1-5）
- **Active 态 keepalive**：5min 空 Thought 喂狗（biased select 竞速 fill_buf——防 `read_line_capped` 非 cancel-safe 丢半行），静默后台任务不再被看门狗误杀
- **`BackgroundTaskIssue::ActiveTimeout` 第六变体**：Active 超 `BG_ACTIVE_MAX`（默认 2h）主动收尾走既定判定面——此前该态唯一无界，生命周期由不知情的看门狗裁决；serde `bg_active_timeout`，metrics `bg_task_issue` label 五→六值
- **词表三端口径同步**：feishu 卡面 + Sidebar 徽标（短形「后台活跃等待超上限」amber——Sidebar.tsx 直索引不再命中 undefined）+ CardView 🌙 全形「后台任务活跃等待超上限（主动收尾）」amber；protocol.ts `BackgroundTaskState` 补第六值、两处 Record 穷举编译锁定 + 测试词表穷举锁定（条目数=6）
- **stderr task 生命周期信号**（P2-6 裁决）：自持 run 生命周期信号（oneshot 随 run future drop 闭合）替代 60s 死帽——stderr 早停不再有固定 60s 窗口的两态风险


## [1.58.0] — 2026-12-11

> 委托编排批 2——副轮取消传播：用户 /stop 后副轮秒级收口（此前最长再烧 1h 预算）、/delegate 副轮获得取消入口与 /status 在飞可见性。v1.56.0 立项批 1 的既定批 2（CHANGELOG.md 唯一显式遗留）。

### Added
- **agent 侧 EOF 级联 abort**：handle_delegate_socket 改 select! 三分支（连接 EOF / 副轮完成 / 硬预算兜底）——EOF（调用方死亡级联：/stop 杀主轮子进程 → mcp server stdin EOF → socket 断连）显式 abort 副轮 task，api.run future drop → 既有 kill_on_drop 杀副子进程；**副轮不再跑满 1h 预算（秒级收口）**，硬预算保留为第二道兜底（实现侧超时未生效的 bug 防线）；副轮 task panic 按失败回执不吞
- **副轮注册与 /stop 取消入口**：ConvState 增 `delegate_run: Vec<DelegateRunHandle>`（进程内单调 id 并发注册/精确摘除防 ABA；**LRU 驱逐豁免 ④**——句柄丢失 = /stop 失效）——/delegate 命令与 agent 侧 socket 路径统一注册；/stop 在飞时全量 take + 立即 abort + 回「🛑 已停止委托副轮（N 个：…）」（对齐 v1.37 立即 abort 先例；/stop all 同样中止）；排队期取消覆盖（Semaphore acquire 等待中取消即终止，无闸位泄漏）
- **/status 在飞可见性**：本会话任务在跑判定计入副轮；全局明细加副轮行（非 admin 只见本会话条目）
- 数据通路：DelegateRequest 增 conv_id（parse 不再丢弃报文字段；缺失/空白 = None 兼容旧报文；**trait 签名不动**，RoundContext.conv_id 保持 "delegate" 隔离语义——Off 档审批行为零变化）
- 测试：+6 用例（EOF 级联 abort / /stop×副轮 socket 回包 / 命令路径中止 / 排队期取消 / SIGHUP 重建回归 / LRU 驱逐豁免）——workspace 1602 绿

### Changed
- 被中止副轮不计 delegate_errors（/stats 失败率口径=不含用户主动中止；系统失败照计——有意取舍，单列 cancelled 指标可后续迭代）


## [1.57.0] — 2026-12-11

> SPA per-run 后台未完成 mark 消费——驾驶舱现在能看出「哪一条具体回复带了后台未完成」（v1.54.0 侧栏徽标是进程级最近值断面；本批补齐 v1.55.0 CHANGELOG 自述的「SPA 渲染消费可选后补」）。

### Added
- **卡片终态 footer 🌙 五变体标识**（web-ui only，网关侧零改动）：`CardPayload.backgroundIssue`（v1.55.0 已透传）落表净化——`cardBgIssueOk` 谓词 + `sanitizeCardBgIssue`（畸形/未知变体整段丢弃按缺席、**不拒帧**，对齐 peerChannelHealth/bgTask 先例）+ CardView Footer 渲染（五变体人话短语与 /status 词表逐字对齐、配色对齐 Sidebar：超时类 amber/退出异常类 rose；缺席不渲染）+ 渲染侧词表成员兜底（history sync 重放/IndexedDB 恢复等宽松路径不经落表净化，与 ToolTimeline 纪律一致）——vitest 1107 绿（+8）
- 语义差注记：侧栏徽标=进程级最近值断面；卡片 mark=per-run 精确判定（用户可定位具体回复）


## [1.56.0] — 2026-12-11

> 委托编排消费面批 1（与 bg 批同构的缺口补齐）：副轮 usage/成本入账 + delegate 三指标 + /stats 委托行——委托 fan-out 的 token 与美元从成本面完全不可见变为可观测。顺车仓库卫生（文档三处刷新 + 20 条陈旧分支清扫）。

### Added
- **副轮 usage 入账**：`Ok(Ok(o))` 分支的 token_usage（input/output/cached）+ cost_usd 按 backend.name() 维度入账（主轮 record_run_usage 同款布点形态）——空输出的失败轮 token 已消耗照记
- **metrics 三指标**：`imagent_delegate_calls_total` / `imagent_delegate_errors_total` / `imagent_delegate_duration_seconds`（bucket 对齐 backend_duration）；三态布点单点化——calls 于过闸启动 inc（**口径：errors/calls = 已启动副轮失败占比**，未配置名/闸关闭早退不计），errors 全函数唯一出口（对齐 card_patch_fail 纪律），duration 于收尾观察（超时路径如实入大桶——频发堆积本身是信号）
- **/stats 委托运行期累计行**：副轮不落 run_stats 无存储面，走运行期累计（calls>0 才输出防 0 值噪音，「暂无运行记录」早退分支同透出——委托-only 实例的唯一可见出口）；三种分支形态集成测试覆盖
- 取消传播缺口（/stop 后副轮最长可再烧 1h 预算）**留批 2**（DelegateApi trait 签名改动 + socket 路由取消语义，风险面不同不混批）

### Changed
- **文档三处刷新**：CLAUDE.md 进度句去版本化（防漂移）；ARCHITECTURE.md §8 可观测节从 v13 时代 4 组指标刷新为 27 项分族现状 + /health 实况（outbox_pending/webhook_listening/peerChannel 段）；HANDOFF.md 加【已归档 · 历史文档】标注（phase2 待办已全部消化，隧道路线已被 v1.53.0 SOCKS5 取代）
- **本地 20 条陈旧分支清扫**（2 条零独有提交 + 18 条已被 main 依赖树超越的 2026-07~09 旧 dependabot bump，全部经 `git rev-list main..branch` 验证）；保留 worktree 占用 2 条与无远端备份的 fix/ci-rustfmt-components（4 独有提交保守保留）


## [1.55.0] — 2026-12-10

> bg 消费面批 3：飞书卡片终态 mark——后台任务未完成告警从正文尾部文本行升级为卡片结构化终态区标识（`✅ 已完成 · 30m · $0.012 · 14:23 · 🌙 后台收尾超时…`），三端出口（metrics//status/SPA）之外补齐 IM 卡片面。

### Added
- **飞书卡片终态 footer 追加 `🌙 {人话短语}` 段**：managed 真流式 Done 分支与降级整卡路径两路同源（同一 `terminal_done_footer`）；五变体人话短语穷举（词表与 /status bg_issue_text 逐字对齐，加变体即编译错）；**最小卡兜底缺 mark 可接受**（正文告警经 P5-11 纯文本兜底不丢，R8 截断头尾窗保尾——结构化 mark 是动机为鲁棒性与一眼可见性，非文本行会丢）
- **数据通路**（Platform trait 零改动）：`OutboundCard` 加性可选字段 `background_incomplete`（全部 30 处构造点补齐）→ `CardState.mark_bg_incomplete()`（**不扩 finalize 签名**——16 处调用点 11 处测试，round.rs finalize 前与 set_usage_display 同款时序写入）
- **web `CardPayload` 加性可选透传 `backgroundIssue`**（skip_serializing_if None，键名 camelCase 照 windows 帧 backgroundTask 先例；**语义差注记**：SPA 徽标是进程级最近值断面，卡片 mark 是 per-run 精确值——SPA 渲染消费可选后补）
- 边界不变式：bg issue 存在 ⟺ 终态必为 Done——Error/已中断 footer 不收此参（恒 None 为死代码噪音，已文档注明）；wecom/ilink 无卡片位零影响
- 测试：mark 随终态透出/无 mark 恒 None/footer 带与不带段/CardPayload 两形态字节级（+4 用例，workspace 1599 绿）


## [1.54.0] — 2026-12-10

> 后台任务判定消费面收敛（批 1+2）：v1.52.1 的 bg 三态信号从纯文本流出升级为三端结构化出口——metrics 分桶计数（运维看增速）、/status 人话行（会话内可见）、windows 帧 backgroundTask 段 + 驾驶舱告警徽标（看板显式化）。

### Added
- **metrics `imagent_bg_task_issue_total`**（按五变体分桶）+ **/status「🌙 后台任务」行**（人话短语 + 变体名 + 相对时间；无记录显示「正常」，行恒在场可脚本探测）——判定出口（spawn_cli_backend 收尾唯一汇聚点）单点布点，消费侧零重复计数
- **windows 帧加性可选段 `backgroundTask`**（state 五变体 snake_case + at epoch 秒；peerChannelHealth 之后 items 之前，None 省键，字节级键序测试钉死）——进程级断面语义（多机场景下最近值，重启清零），照抄 peerChannelHealth 先例形态
- **SPA 消费**：protocol.ts `BackgroundTaskState`/`BackgroundTaskInfo` 类型 + bgTaskOk 落表净化（畸形整段丢弃按缺席不拒帧，未知 state 前向容忍）+ sameBgTask 幂等 + Sidebar 五变体告警徽标（超时类 amber / 退出异常类 rose，缺席不渲染，title 附判定相对时间）——vitest 1099 绿（+6）
- 测试：帧段字节级键序契约 + 单槽读写连通 + 判定路径计数 + config 层契约（新增 10 用例；workspace 1595 绿）

### Changed
- 删除根 Cargo.toml 未使用的 serial_test dev-dep（crates/claude 自有引用不受影响）

## [1.53.0] — 2026-12-09

> 网关出站 WS 支持 SOCKS5 代理（`web_socks5_proxy`）——DPI RST 场景的「产品化正解」（HANDOFF 遗留项落地），替代手动 ssh 隧道；顺带 gemini ACP 护栏 `-y` 别名收紧。

### Added
- **网关出站 WS 支持 SOCKS5 代理**（crates/web + config）：`web_socks5_proxy = "host:port"`（RFC1928 no-auth）配置时，出站 WS 经 SOCKS5 CONNECT 隧道建连——`Socks5Stream` 建隧道（relay 域名由代理侧解析，本地不发起直连 TCP），TLS + WS 握手经 `client_async_tls` 在隧道流上完成；**未配置走 connect_async 直连原路径，字节级不变（既有用户零感知）**。实现：`WsStream` 泛化为 `Either<Direct, Proxied>`（futures-util 对 Either 的 Stream/Sink 组合 impl 使 5 处收发签名与循环零改动）；建连失败走既有指数退避重连（代理故障表现与 relay 不可达一致）；config load 期校验形态（缺端口/端口非法/带凭据段→启动期报错点名 `web_socks5_proxy`——诚实于 no-auth 实现面）；测试内 RFC1928 no-auth mock server（CONNECT 隧道字节转发）+ WS 帧经代理回环 + 不可达代理进退避断言；tokio-socks 0.5.3（纯 Rust 无 C 依赖，audit/deny 闸门兜底）
- **真机人工清单（5 步）**：①确认未配代理时一切如旧 ②config 加 `web_socks5_proxy` 重启，日志见「经 SOCKS5 代理连接 relay」+「relay 已连接」③代理侧确认 CONNECT 目标=relay host:port 且无直连 TCP ④驾驶舱正常收发（含图/审批卡），wss 时 TLS 握手在隧道上完成 ⑤断代理确认指数退避重连、恢复后自动回连

### Fixed
- **gemini ACP 护栏 `-y` 别名收紧**：gemini-cli 的 `-y` 是 `--yolo` 短别名（全自动放权）——`acp_command` 护栏新增 gemini 上下文判定（plain 首 token / JSON spec command 首 token 精确等于 "gemini"），gemini 上下文的 `-y` 同拦；npx/bunx/env 前导与其余 agent 的 `-y` 良性放行，`-ya`/`-y=…` 精确口径不拦；已知漏报 `npx gemini --acp -y` 注释接受（需完整 shell 语义，与 SECURITY.md env 边界同性质）

## [1.52.2] — 2026-12-09

> `v1.52.1` 收尾补丁：读循环退出后显式释放 stdout 读端 fd + 加固 macOS CI 时序回归测试，补齐 Linux + macOS 全平台绿灯产物。

### Fixed
- **收尾阶段显式释放 stdout 读端**：`crates/core/src/backend_common.rs` 在 stdout 读循环退出后、`child.wait()` 之前显式 `drop(reader)`，避免子进程收尾期间向 stdout 写满 64KB 缓冲导致写阻塞错过 stdin EOF
- **macOS CI 时序测试加固**：`bg_post_zero_skip_does_not_refresh_deadline_but_progress_does` 子用例 `(a)` 增加 stdin EOF 退出监控并拉长循环对比基线，同步放宽慢 runner 上的调度余量

## [1.52.1] — 2026-12-09

> `claude-cli` 后台任务生命周期三态修复：区分「快照未确认」与「已确认无活跃后台任务」，晚到活跃快照不再触发提前关 stdin；补齐清零后有界收尾等待与主回复/后台异常分离上报。

### Fixed
- **`claude-cli` 后台任务快照晚于主轮 `result` 时提前关闭 stdin**：`crates/claude/src/stream.rs` 与 `backend.rs` 新增 `BgTaskHint`，精准识别 `system/task_started`（`is_backgrounded == true && awaited != true`）与 `system/task_updated`（`patch.is_backgrounded == true`），不误伤前台阻塞子任务；`system/background_tasks_changed` 校验 `tasks` 为合法数组并保留 `session_id`（畸形帧不误清零）
- **状态机三态 + 双有界等待窗口**：`crates/core/src/backend_common.rs` 抽离纯状态机 `BgTaskTracker`（`Idle` / `Unconfirmed` / `Active(usize)`）。主轮 `result` 到达时若处于 `Unconfirmed`，保持 stdin 打开并继续读 stdout（生产默认 5s 有界窗口 `BG_UNCONFIRMED_WAIT`），无后台迹象或仅前台子任务零额外等待；活跃数清零后进入 15s 收尾等待窗（`BG_POST_ZERO_WAIT`），等待最后一轮通知轮 `result` 或自然 EOF，通知轮实质进展事件（含审批结束后）刷新窗口，重复 `active == 0` 与高频 `Skip` 噪声不续命、不绕过超时边界
- **主回复完成与后台任务未完成分离上报**：`crates/core/src/types.rs` 新增 `BackgroundTaskIssue`（5 变体）与 `RunOutcome.background_incomplete`（与 `terminal` 正交）；主轮完成后若后台仍未确认/未完成时子进程退出、被杀或等待超时，`dispatch/round.rs` 与 `src/delegate.rs` 保留完整主回复（卡片保持 `CardTerminal::Done`，纯文本流式去重与委托截断后均不丢告警）并明确提示「⚠️ 后台任务未完成或状态未确认」；诊断日志仅记结果类型、状态/活跃数、收尾原因及退出码/信号，不记正文
- 回归测试 +24（含真实 stream-json 350ms 晚到快照 + `ControlIo` stdin EOF 监控、exit 23、高频 `Skip` 洪流边界、流式去重与卡片终态集成用例）

## [1.52.0] — 2026-12-08

> dalek 三链升级批（RUSTSEC-2026-0620 还债）：curve25519-dalek 5.1.0 + ed25519/x25519-dalek 3.0.0——编译零适配，audit ignore 2→1。

### Changed
- **dalek 三链收敛 curve25519-dalek 5.1.0**（含 RUSTSEC-2026-0620 修复）：ed25519-dalek / x25519-dalek 版本 req "2"→"3"，`signature` 3.0 兼容确认——`SigningKey::from_bytes`/`Signature::from_bytes`/`Signer`/`Verifier`/`StaticSecret::from`/`diffie_hellman` 全部原样编译通过，源码零改动；relay/web 定向回归（relay_e2e 44 + web_loopback 25 + e2e/client/key 系）+ workspace 1586 测试全绿
- **audit ignore 2→1**：ci.yml 摘 `--ignore RUSTSEC-2026-0620`，留痕改写"已解除"+ 复查条件（依赖树中 curve25519-dalek 回退 <5.1 时加回）；0387（crypto-bigint，等 jwt-simple 0.15 上游迁移 p256 0.14）仍留痕

### Security
- lock 卫生顺车：serde_json 1.0.157（清 RUSTSEC-2026-0649/0650/0659）+ pin-project-lite 0.2.19（清 yanked 版本）

## [1.51.0] — 2026-12-07

> gemini ACP 审批闭环（批 1）：四后端全闭环 + ACP 泛化 N 后端闭环——gemini 经 `agent="acp"` 装配获得与 claude-acp 同款 FullLoop；真机探针五点全通（gemini 0.42.0）。

### Added
- **gemini 经 `agent="acp"` 装配的审批闭环**：env 消毒白名单增补 `GEMINI_API_KEY`/`GOOGLE_API_KEY`（与 gemini headless 路径凭据清单同源，键集改动需两侧同步）；**Ask 档 IM 审批放行恒选 AllowOnce**——gemini 的权限选项序把 allow_always（"Allow for this session"）排首位（真机实测），沿用「取首个 Allow\*」会把每一次 IM 批准静默升级为会话级自动放权；无 AllowOnce 选项时 Cancelled fail-closed（宁可作废单次放行，不越权放权）。Allow/Off 自动放行档行为不变
- **`acp_command` 启动护栏**：argv 按 token 精确判定 `yolo`/`--yolo`/`-s`/`--sandbox`（含 `--approval-mode=yolo` 与 `--sandbox=<非false>` 连写形态，绝不子串匹配防 `--resume` 类误伤）——对齐 gemini headless never_yolo 语义 + 规避上游 bug #30398（sandbox 下 stdin 被当 piped prompt 吞掉，initialize 永不应答）
- 测试：gemini 形态审批往返（mock transport，选项序 allow_always 在前 + 断言应答 allow_once）+ env 白名单 + 护栏拒绝/放行组 + 能力矩阵钉住（+7 用例，workspace 1562 绿）；真机探针五点（initialize/new/load/request_permission 回环/resume）gemini 0.42.0 全通——版本下限 0.42.0 记录在案

### Changed
- 能力矩阵固定文案补 gemini-acp FullLoop 口径（headless 维持「仅原生 --approval-mode」）；示例旗标 `--experimental-acp` → `--acp`（上游 2026-03 改名后已废弃，config doc/校验文案/模板/测试夹具四处同步）

## [1.50.4] — 2026-12-07

> 输入区两行布局（闲时任务池任务 3 方案 1，用户拍板落点）：输入框独占整行，宽度不再被按钮挤占。

### Changed

- **Composer 底部工具栏两行布局**：上行 textarea 独占整行（`flex-1`→`w-full`，390px 视口下宽度 134→约 350px），下行工具栏行（`role="toolbar"`：📷 🎤 靠左、发送 停止 靠右）。标准 IM 形态，桌面 max-w-3xl 下同样受益。命令面板、待发图片预览、interim/错误行的位置与浮出行为不变；自适应高度（3 行起步、上限 10 行、键盘态 0.4 上限）、键盘处理、草稿、语音逻辑零改动。空态键位提示按指针形态分流（触屏「回车键换行 · 点发送键发送」/ 桌面原文案，共享 `isCoarsePointer()`）。测试 +6（结构钉 + 发送不回归 + 面板浮出 + 提示分流 + isCoarsePointer）；vitest 1087 → 1093。

## [1.50.3] — 2026-12-06

> 输入区体验批（闲时任务池 P1 A/B 部分）：键盘顶起留白修复 + 输入框加高；结构性重排方案另行决策。

### Fixed

- **键盘弹起时输入框被顶出、原位留白（间歇性）**：视口跟踪自 main.tsx 抽出为 lib/viewport.ts 并加固——原实现只监听 `resize`，而 iOS 聚焦底部输入框时先平移文档（scrollY>0）让输入框「入视」、键盘动画期 Safari 还会在处理器的 `scrollTo(0,0)` 之后再次自动平移、键盘已开着再点时高度不变根本没有 resize 事件——三个时序缺口叠加，滚动残留无人清理即留白。修复：`resize`/`scroll`/`focusin` 三触发 + 12 帧 rAF settle 压制窗（帧内检出 scrollY/offsetTop 残留即跨帧归零，新触发 cancel 旧窗不叠窗，帧尽即停）。测试 +6（jsdom 注入 fake visualViewport/rAF/scrollTo）。

### Changed

- **输入框加高**：自适应上限 164→260px（6→10 行）、默认 1→3 行；高度上限随键盘收缩 `min(260, visualViewport.height×0.4)`——键盘弹起时 ≈132px，消息区保留 60% 不被输入框吃光；桌面恒 260px。单行按钮布局（📷 🎤 输入框 发送 停止）本版未动，结构性重排（输入框独占整行 + 底部工具栏等）按池协议另行决策。测试 +2（rows=3 与 max-h 类钉）。

## [1.50.2] — 2026-12-06

> 手机端回车换行（闲时任务池 P1）：触屏软键盘回车 = 输入框换行，发送只认「发送」按钮；桌面键位零变化。

### Added

- **触屏回车换行**（web-ui Composer）：`pointer: coarse`（主指针为触摸——手机/平板软键盘；mount 时探测一次，matchMedia 缺席按桌面计）形态下 Enter 一律不拦截——不 preventDefault、不 submit、不 fill，浏览器原生往输入框插换行；软键盘没有 Shift+Enter，IME 组词中的 Enter 原生提交组词不受影响。发送只认「发送」按钮。命令面板打开时回车同样换行，候选条目点击选择（方向键/Esc/Tab 保留给外接硬键盘）；`/stop` 这类命令尾部带回车时经 `submit()` 既有的 `text.trim()` 剔除，网关收到干净命令（协议零变化）。触屏 ready 占位文案改「点发送键发送」（不再暗示回车发送），桌面文案原样。桌面（fine/none）回车发送、Shift+Enter 换行、命令面板 v1.43 完整命令名直发语义逐字节零变化。iPad 触屏（coarse）按触屏规则走（外接硬键盘的方向键/Tab 仍可操作面板）。测试 +8：触屏 5 条（createEvent + preventDefault spy 钉拦截面，jsdom 不执行默认动作）+ 桌面回归钉 3 条；vitest 1071 → 1079。

## [1.50.1] — 2026-12-06

> 修复 iOS 驾驶舱语音输入第二次起静默失效（闲时任务池 P0）：AudioContext 全生命周期复用 + 0 采样分级反馈。

### Fixed

- **语音输入第二次起静默失效（iOS Safari / 主屏 PWA）**：原实现每次录音新建 AudioContext、停止即 close——iOS WebKit 对 close 后新建的 context 停在 suspended 且 resume 只在同步于用户手势的调用下生效，原 resume 又发生在 `await getUserMedia` 之后（手势激活窗口已过，权限已授权后不再有新鲜手势），第二次起 context 进不了 running、采到 0 采样，且 0 采样被「空录音静默归位」吞掉，用户看不到任何提示。修复：① context 全生命周期复用（start 手势内同步建/复用并 resume，先于 `await gum`；停止/错误/竞态路径不再 close，仅 unmount 收尾 close，closed 重建兜底）；② worklet 模块注册 per-ctx 持久，复用会话跳过重复 `addModule`，ctx 重建时加载标记随实例复位；③ 0 采样分级——图已建立但 0 采样（⇔ 渲染量子从未跑过，可靠反常信号）改为 error 态 + onError 提示，图未建立被 stop（取消语义）保持静默归位。回归组：WebKit 第二次录音杀手用例、手势顺序钉（建 ctx → resume → gum）、错误后复用；vitest 1067 → 1071。Web Speech 降级路径（无 asr 能力网关）不受此修复影响，其连续会话限制为 WebKit 系统层已知问题（v1.39.1/1.39.2 缓解仍在）。
- 注记：v1.50.0 发版漏 bump web-ui/package.json（停在 1.49.1），本版两处版本号一并对齐。

## [1.50.0] — 2026-12-05

> I4 收官——健康断面走完「指标→判定→帧→看板」最后一公里：SPA 看板消费 peerChannelHealth 徽标（断链从"网关日志可见"升级为"用户看板直接可见"）+ 卡片 patch 失败聚合计数（持久故障期可观测）。

### Added
- **SPA 看板 peer 通道健康徽标**（web-ui）：消费 windows 帧加性可选段 `peerChannelHealth`——protocol.ts 类型与网关 serde 契约逐字对齐（state 四值 snake_case + 五指标 camelCase）；落表净化对齐 backends 先例（纯 UI 段畸形整段丢弃按缺席，**不拒帧**——窗口条目不受牵连）；Sidebar「本地窗口」区块新增徽标（正常 绿 / 注册表断链 黄 / 注册表空断、上报断链 红；starting 态网关省键 → 缺席即不渲染，不挂常灰噪音）；`Record` 穷举四值——网关加新状态即 TS 编译错强制同步。测试：parse 兼容/畸形段降级 + reducer 落表幂等 + 徽标四态/缺席渲染（+6 用例，web-ui 全量 1067 绿）
- **卡片 patch 失败聚合计数 `imagent_card_patch_fail_total`**（core）：`dispatch_patch` 唯一失败出口单点布点（send_card 建卡失败、句柄丢失重发失败、update_card 失败的汇聚点——一次失败恰好 +1）；持久故障（平台 token 失效）期间卡片滞留「生成中」原仅逐条 warn 可见、兜底 `sweep_live_cards` 只在启动扫描跑，本计数补故障期聚合可观测信号（看增速）。测试：create_fail / 普通 update 失败两路径各恰好 +1 + 成功路径不变（+3 用例，重试抗全局计数器并行干扰）

## [1.49.0] — 2026-12-05

> I4 批3——断链判定闭环 + 观测出口：peer 通道健康五态可从 windows 帧与 /health 消费，Claude Code 升级断链从"指标可见"升级为"看板显式 degraded"。

### Added
- **peer 通道健康断面**（core/peer/health.rs）：批1/批2 指标闭环成判定——五态（ok / registry_parse_degraded / no_entries / hook_stale / starting）；benign 基线规避设计（entries 归零为主信号——网关自注册条目恒在场，归零≠没开窗口；parse_fail 突增仅区分形态；hook 对账走 TurnEnd-vs-matched 时序锚定 300s 窗）
- **windows 帧 `peerChannelHealth` 加性可选段**（starting 态省键；旧 SPA 容忍未知字段零改动——方案C fp 先例同款）；**/health JSON `peerChannel` 段**（含 registryDir 供运维）
- **降级口径**：断链 episode 一次性 warn（恢复后重新武装，防日志风暴）+ 看板显式 degraded，不静默空转
- 断链阈值判定 ×12 单测（两形态触发/正常基线不触发/120 轮 benign 噪声不误报/瞬时归零自愈/warn 每 episode 一次/hook stale 触发与解除/优先级/帧投影收敛/serde 字面量钉死）

### Changed
- `spawn_metrics_server` 装配型函数 8 参数 `#[allow(clippy::too_many_arguments)]`（peerChannel 段接线引入，拆 struct 收益低于调用点成本——注释说明）

## [1.48.1] — 2026-12-04

> codex 问题卡功能正确性修复（真机探针实测驱动）——v1.47 的答案回执被 codex **静默丢弃**（模型收到"未提供答案"，无 error 帧），且 requestUserInput 工具默认关、问题卡链路在默认安装上不可达。本版两处修齐。

### Fixed
- **requestUserInput 回执对齐 0.166 官方 schema**：值形态从裸字符串/裸数组改为恒为嵌套对象 `{"answers": [string...]}`（单选也包数组；键=id 优先、题面回退不变）。真机探针实测（codex app-server 0.166.0 + cc-switch GLM 代理三回合往返）：schema 形态被接受（答案送达模型）、v1.47 裸形态**无 error 帧但静默当未答**——比崩溃更隐蔽的功能失效
- **app-server spawn 注入解门开关**：`-c features.default_mode_request_user_input=true`（探针实测该工具默认关——`tools.experimental_request_user_input` 是 struct 配置不翻转 feature，不注入则模型调用被 router 拒、问题卡链路真机不可达）；键未来漂移的降级 = codex 告警后按默认关（等同 v1.47 现状，无额外回归面）
- codex 服务端真实 params 形态实测归档（isOther/isSecret 未知键被 core `parse_questions` 自然忽略——core/SPA/飞书侧零改动确认）

### Changed
- check_docs.sh 网关档帧率换算从 relay `RATE_WINDOW` 事实源提取（消除脚本自身 10000ms 硬编码盲区；sed 限定单文件避开 webauthn.rs 同名常量），正反两路验证

### 已知边界
- codex answers 键语义已在三份探针下钉死；多选题（answers 多元素）语义由 schema（required array 无上界）+ 单测承载，未真机多选实测（依赖模型行为）；本机 app-server-daemon 0.174.0 常驻与 PATH 0.166.0 的版本差后续校准需留意

## [1.48.0] — 2026-12-04

> I4 Claude Code 升级兼容探测与降级遥测（批1+批2）——peer/hook/契约解析链路从"四个静默点零观测"升级为指标可见，Claude Code 升级导致的静默打断从此可被发现。

### Added
- **peer 协议兼容探测计数与版本 gauge**：六个新指标——
  - `imagent_peer_registry_parse_fail_total`：注册表 JSON 畸形 / 缺 messagingSocketPath 的跳过计数（原两处静默 continue 点）
  - `imagent_peer_registry_entries`（gauge）：最近一次 scan 的成功解析条目数——**Claude Code 升级断链的主信号**（条目规则变化 → gauge 归零）
  - `imagent_peer_frame_malformed_total`：UDS 畸形行跳行计数
  - `imagent_peer_hook_report_total` / `imagent_peer_hook_report_unmatched_total`：钩子上报对账基准（matched = total − unmatched，断链判定用差量）
  - `imagent_peer_claude_version_info{version,peer_protocol}`（info gauge）：启动时注册表版本值域一次性写入——**升级发生即信号**
- 启动契约探测 `probe_registry_compat`（挂在 PeerServer::start 注册前，避免被本网关条目遮蔽）：版本值域 info gauge + 「有 .json 文件但 0 条解析」warn（升级断链第一信号）
- 行为零变化：全部计数落在既有静默 continue/debug 点，原分支逻辑逐字节保留

### Changed
- `PeerEntry` 契约投影新增 `version` / `peer_protocol` 字段（加性——原网关从不读取，属 R9 盲区修复）
- peer/mod.rs 模块头校准注记更新：2026-12-04 对本机 2.1.332 复核结论（安装包静态取证 + 注册表实测条目；C1 注释补实机新字段 peerFeatures/pidDomain/nameSince 与 `<pid>.<64hex>.key` 文件类型）

### 背景
- Claude Code 上游 4 天 4 版（本机 2.1.332，上游 2.1.336），近期版本动过 hooks/stream-json/权限应答——peer 协议校准锚点 2.1.310 已落后 22 个小版本，本批提供升级静默打断的发现机制；批 3（windows 帧 peerChannelHealth + /health peer 段 + 断链阈值判定）留下轮

## [1.47.0] — 2026-12-03

> 问题卡跨后端泛化（方案C 切片 1）——codex 后端的用户提问首次接入驾驶舱问题卡；附 D2 超长题面匹配修复。

### Added
- **codex `requestUserInput` 接入问题卡**：codex app-server 的 `item/tool/requestUserInput` 请求在 questions 可解析为 AUQ 形态时合成问题卡出站（复用 core `parse_questions` 协议，SPA/飞书零改动），用户提交的答案回填 `{"answers": {...}}` 给 codex 的 await 点；解析失败/超限（合成后 >8000 字符判负而非截断出非法 JSON）降级既有审批卡路径（v1.46 行为）
- **答案通道**：`ImPermissionHook` 返回类型 bool → 完整 `PermissionReply`——结构化答案（问题卡提交）仅提问类请求有语义，后端适配层（codex）据此回填
- codex 单测 ×7（端到端问答回环/answers 容错解析六种畸形/fail-safe 降级/hook 未注入 fail-closed/超限判负）+ core dispatch 护栏端到端 ×3 + D2 单测 ×1

### Fixed
- **D2：超长题面"已回答"静默降级"拒绝+文本"**——出站对题面截断渲染而入站按原文匹配必失；`updated_input_answers` 匹配口径改为截断后比较、键仍写原文（claude-cli socket 路径同样受益）

### 安全
- **问题卡护栏（三层纵深）**：①双条件绑定——仅 `tool_name=="AskUserQuestion" && questions.is_some()` 绕过审批集过滤与会话 allow-set（`questions` 载荷仅 codex requestUserInput 分支可填充，权限类请求无借道面）；②提问类请求不消费 allow-set；③权限类 pending 收到结构化答案时 fail-closed——Answered 收敛为 deny 且剥掉 answers 载荷（后端只读 `allow`，无需自行防御）。提问类 pending 保留全部既有闭环设施（占位/发起者锚定/泄漏防护/催办/超时预算/撤卡审计）

### 兼容性
- `ImPermissionHook` 签名变更（bool → PermissionReply）：仅影响自定义 hook 的嵌入方——ACP 侧机械适配后行为逐字节不变（权限类只读 allow，Answered→deny 收敛在 dispatcher 完成）
- codex answers 键语义（id 优先、题面回退）与 options 形状待真机校准——不可解析形态已全部 fail-safe 降级，零回归风险

## [1.46.0] — 2026-12-03

> MSRV 升级 1.88→1.100（还清安全债）：4 条 audit ignore 减至 2 条（2 条解除、2 条带完整留痕），11 crate 全量在新工具链下测试通过。

### Changed
- **MSRV 1.88→1.100**：rust-toolchain.toml pin、Cargo.toml rust-version、CI 六处 toolchain 同步（pin==MSRV==rust-version 哲学延续；msrv job 按新口径调整）。14 处 clippy 机械修复（is_multiple_of / values_mut / sort_by_key / cloned_ref_to_slice_refs 等，1.100 新 lint）
- **audit ignore 4 条 → 2 条**：
  - ✅ 解除 **RUSTSEC-2026-0459**（libsqlite3-sys bundled SQLite）：rusqlite 0.40→0.43（libsqlite3-sys 0.40.0 ≥ 0.39；store 无 API 适配成本）
  - ✅ 解除 **RUSTSEC-2023-0071**（rsa Marvin Attack）：superboring 0.1.13→0.1.18（rsa 链更新至 0.10.0）
  - 📌 保留 **RUSTSEC-2026-0387**（crypto-bigint timing）：superboring 0.1.18 已使 crypto-bigint 0.7.11 进树，但残余 0.5.5 仍经 p256 0.13 ← jwt-simple 0.12 ← web-push 0.11.0（上游未放宽约束，crates.io 2026-12-03 实查）；VAPID 为本机 ES256 签名，计时面极小——web-push 出新版即解
  - 📌 保留 **RUSTSEC-2026-0620**（curve25519-dalek AVX-512）：只影响 nightly+CPU 探测启用 AVX-512 后端的构建，本仓全部产物 stable 构建不受影响；彻底修复需 dalek 链跨大版本（curve25519-dalek 5.1 + ed25519-dalek 3 + x25519-dalek 3，触端到端加密与签名验签代码），单独批次
- ilink：ecb crate 依赖移除（零引用残留清理），AES-128-ECB 手写逐块实现不变（仅分块惯用法现代化）
- 文档：CLAUDE.md crate 计数漂移修正（8→11）、README 版本口径同步

### 兼容性
- MSRV 1.100：从源码编译本仓需要 rustc ≥1.100（precompiled Release 产物用户不受影响）；依赖树 rsa/libsqlite3-sys 版本变更见上

## [1.45.4] — 2026-12-03

> 方案C 密钥指纹定向路由——驾驶舱多标签 E2E 投递从「会话内广播 + 逐把试解」升级为「按密钥指纹定向」，N×M 平方扇出收敛为 N×1，每标签恰好收到自己的密文。

### Added
- **方案C 密钥指纹定向路由**：每把 E2E 密钥 K 派生指纹 F = SHA-256(K) 截短前 8 字节（16 hex 小写；64-bit 截断在 ≤16 把密钥表下生日碰撞率 ~8e-18）。①SPA 在 E2E 握手完成后（active/confirming 两支）向 relay 直发明文控制帧 `e2e_fingerprint`（manage 帧族，fire-and-forget 无回执，重握手新 F 覆盖）；②relay 建立「连接 ↔ (machine, fp)」绑定（replace 语义，随连接退出自动清理，畸形帧静默 no-op 不回执）；③网关 seal 的 enc 信封新增信封级可选字段 `fp`（**box 内容零改动**，建入时缓存指纹逐帧取用）；④relay 投递走三级回退链：**定向 F**（fp 命中绑定的在线连接）→ **定向 sid**（现状逻辑）→ **全广播**（兜底）——N×M 扇出收敛 N×1，每标签恰好收到自己的密文，对方密文不再到达本连接
- **混布兼容**（四格均退化到现状行为，双向安全）：新网关+旧 SPA（旧连接无指纹绑定 → 广播+试解，新 SPA 容忍信封 fp 字段）/ 旧网关+新 SPA（密文无 fp → 广播，新 SPA 照常试解）/ 双新（定向）/ 双旧（现状）；指纹帧 fire-and-forget 丢失时该连接回退广播——零正确性依赖，纯优化
- **测试**：relay 单测 +2（指纹提取值域/定向路由与回退/replace/跨会话不串）；web_loopback 回环 +5（定向投递双方排空反断言/混布回退/e2e_close 绑定清理/新标签加入/指纹不匹配回退，重复 3 次无时序脆弱）；SPA vitest +12（固定向量锚定/onAck 双支登记/重握手重发/BUSINESS_TYPES 白名单回归钉/enc fp 兼容钉）；既有回环用例（不发指纹帧）零改动通过——自动成为混布回退回归钉
- WEB_DESIGN.md 收口：方案C 设计节（替代「会话组密钥（方案B）排期评估」草稿——方案B 三批拆解保留存档，被方案C 替代原因：无隔离性下降、无批 3 生命周期改造、混布兼容更简单）

### 兼容性
- 只新增可选字段与不回执的管理帧：旧 SPA 对 enc 信封多余 fp 字段放行（parseFrame 只校验 machine/box）；旧 relay 收到 e2e_fingerprint 帧透传给网关被 Ignore 静默兜底。新旧任意组合均不破坏 E2E 解密，仅未定向的连接回退广播（性能回到现状）

## [1.45.3] — 2026-12-02

> 防漂移批：卡片 ID 撞号修复（闲时任务池 P0）上车 + 档位不变量升格为机读强制。

### Fixed
- **驾驶舱卡片 messageId 加时间锚，防网关重启后重号覆盖老卡片**：生成点改为 `web-card-{boot_ms}-{n}`（构造期取一次 unix 毫秒时间锚 + 既有进程内序号）。messageId 是 SPA 同 conv 卡片的幂等键（整卡替换 / 重放去重），纯进程自增 `web-card-N` 重启归零必与 outbound_log 存量行撞号——热缓存顶掉老卡、冷缓存重放吞掉新结果卡（真实库 `web:default` 曾三行同 `web-card-1`）。前缀保留，SPA/relay 视其为不透明串，零协议变更。含跨代回环回归用例（变异验证：还原旧格式后用例精确复现报障形态）与同代格式/单调单测
  - **存量脏数据注记**：修复不追溯已损坏的历史行——库里已有的同 ID 多行无法区分归属，冷缓存重放仍会展示 seq 最小的旧行，不可恢复

### Changed
- **网关档位不变量升格为机读强制**：check_docs.sh 新增规则 4——relay `GATEWAY_RATE_MAX_FRAMES` 及其 const 断言乘数与 web `MAX_KEYS_TOTAL`、core `CARD_THROTTLE` 三处数值联动断言，漂移即红（v1.42 掐断网关 / v1.44 漏重估同型两犯的根因防护，从「字面量巧合一致」升为「机读强制一致」）
- relay `rate_limit_for_role` / `Role` pub 化：限流集成测试直连真实档位，消灭 `GATEWAY_TIER=800` / 浏览器 60 两处测试镜像，调档时集成测试零改动
- WEB_DESIGN.md 新增「会话组密钥（方案B）排期评估」草稿节：三批拆解与核心安全权衡显式化——**排期编码前需显式拍板**（组密钥共享扩大单标签泄漏爆炸半径 vs 收紧同 sid 密钥上限的缓解路线）

## [1.45.2] — 2026-12-02

> 网关限流档重估（v1.44 多标签 E2E 模型补漏）——修复双并发流式必掐网关的回归隐患。

### Fixed
- **网关限流档 400→800**：v1.44 同浏览器多标签页落地（每标签一把 E2E 密钥、全表 16 把）时漏重估档位——单流式最坏 320 帧/10s（余量 2.5×→1.25×），**双并发流式 640 > 400 必掐**，可复发 v1.42.0 已修的「限流掐断网关 → 全端 E2E 作废」连锁。800 档恢复单流式 2.5× 余量
- **档位下限不变量以编译期 const 断言 + 单测双保险钉死**（`≥ E2E 全表密钥 × 流式帧率 × 双并发 2`）——历史同型两犯（v1.42 掐断、v1.44 漏重估），流量模型再变时 `cargo check` 即拦

### Changed
- `route_gateway_frame` 注释与 WEB_DESIGN.md §3.1 从 v1.43 心智模型更新为 v1.44 多密钥事实（补记同 sid N×M 平方扇出已知代价：8 标签 = 每业务帧 64 条 relay 出口，不触发限流，根治待会话组密钥方案）
- relay 集成测试改档位无关表述（`GATEWAY_TIER` 镜像常量），下次调档只改一处
- Cargo.toml / ci.yml / fuzz.yml 的 P3-e/P3-f 注释补 v14 轮溯源注记（报告未归档，追认 v13——与 check_docs.sh 机读断言兼容）；CLAUDE.md 进度句更新

## [1.45.1] — 2026-12-01

> 无产品行为变更的工程健康版本：注释引用治理 + 前端测试进 CI。

### Changed
- **web-ui 测试进 CI**：新增 `web-ui` job——`npm ci` → tsc 类型检查 → vitest（node 24 LTS）。此前前端 26 个测试文件 / 1049 条用例只有本地手跑，CI 零覆盖
- **注释轮次引用治理**：根 Cargo.toml、ci.yml、fuzz.yml 注释里悬空的 `code-review v14` 引用改指 v13（v14 修复批真实存在过，但 `CODE_REVIEW_v14.md` 从未落盘归档；归档后子 crate 注释与 CHANGELOG 的历史指称再统一回 v14，见下「已知遗留」）
- **check_docs.sh 新增断言**：Cargo.toml 注释中 `code[-_ ]review` 形态的轮次引用编号不得超过 docs/ 下最大编号（历史指称允许 ≤）——文档漏归档类的漂移从静默过 CI 变为显式拦截

### 已知遗留
- 子 crate（feishu/wecom/ilink）Cargo.toml 注释仍是 v14 历史指称、CHANGELOG 历史条目含 v14 记载：待 `CODE_REVIEW_v14.md` 正式归档后统一，本轮不改历史记录

## [1.45.0] — 2026-11-30

> 驾驶舱现在能回答 agent 的提问了。Claude Code 调 `AskUserQuestion` 时，网页驾驶舱此前把它当成
> 一次普通审批：只有「允许 / 拒绝 / 始终允许」三个按钮和一截原始 JSON，直接打字回答则被提示
> 「请回复 y / n」——问题没法答；点「允许」之后 Claude Code 得到的是「用户未回答」。

### Added
- **驾驶舱问题卡**：agent 提问时，顶部出现「❓ agent 在等你回答」——每个选项一个按钮（带说明），
  多题、多选都支持，也可以自己输入回答。单题单选点选项即提交，多题选完点「提交回答」。答案经
  网关回填给 Claude Code，对它来说这次提问是「已回答」，而不是「被拒绝」或「未回答」。对话里
  留下一条「已回答：<答案>」的记录，换设备也能看到
- **直接打字就是回答**：当前会话只有一个单题问题待答时，输入框里发的文字直接作为答案
  （以 `/` 开头的照旧是命令；带图片、多题或有多个待答时照旧是普通消息）
- 待回答的问题随待审批快照一起恢复（重连、刷新、换设备）；手机推送的标题是第一道题的题面
  （此前是工具名 `AskUserQuestion`）
- 审计明细里问题卡的回答记为 `answered`，不再混进「拒绝」

### Fixed
- **驾驶舱切回前台时补查待审批 / 待回答**：手机 PWA 退到后台不读数据时，中继发给它的帧会在
  队列打满后丢弃，而回到前台时只补拉了卡片和历史——期间到达的审批 / 提问再也回不来。现在
  回到前台时一并补查
- 问题卡超时或被 `/stop` 中断时的提示改为「提问已取消」（此前是「审批已取消」）

### 兼容性
- 只扩展了既有帧的可选字段，不新增帧类型。新网关 + 旧页面：仍是通用审批面板（行为同升级前）；
  旧网关 + 新页面：不显示问题卡，也不会发出回答
- 其它引擎通道（`claude-acp`、`codex-app`、legacy MCP 审批通道）本版未扩展：问题卡照出，答案
  以「拒绝 + 用户选择」的既有方式回给 agent（与飞书问题卡相同）

## [1.44.0] — 2026-11-28

> 第三批：两处「界面看着正常、其实坏了」的问题——同一个浏览器开两个驾驶舱标签页会互相顶掉，
> 以及消息发出去之后到没到电脑上无从得知。

### Added
- **消息送达回执**：发出的消息到没到网关，界面说得清。到了：与现在完全一样，不加任何标记；
  网关明确拒绝（发送者未授权 / 排队消息过多 / 目标窗口不在线）：气泡下写明原因，可一键重发；
  一直没确认（电脑离线、中继丢弃、连接中途失效）：15 秒后标「未确认送达」，可重发，之后若
  确认到了会自动翻回正常。旧版网关不支持时不显示任何状态
- 管理页的机器列表显示每台电脑上网关的版本（此前任何帧都不带，排查「发版后没更新」只能上
  机器看）

### Fixed
- **同一浏览器开两个驾驶舱标签页会互相顶掉**：所有标签页共用同一个登录会话，而网关对每个
  会话只保留最后一次握手的密钥——后开的标签页让先开的那个从此收不到也发不出，界面上却照常
  显示「已连接 / 已加密」。现在网关为每个标签页各保留一把密钥（同一会话最多 8 把，10 分钟
  不活跃自动回收，关闭标签页时即时回收）。这是纯网关侧的修复：升级网关后，还没升级的页面
  也不再互顶

## [1.43.0] — 2026-11-28

> 遥控本地 Claude Code 窗口的第二批：驾驶舱侧栏多一块「本地窗口」看板——每个在线窗口的
> 状态、关注与推送；可选的 Stop 钩子让每个窗口每一轮的结论自动同步进对话。

### Added
- **驾驶舱「本地窗口」看板**（`peer_enabled = true` 时）：电脑上每个开着的 Claude Code 窗口一行——
  运行中 / 空闲 / 等待确认（附原因），点一行进入和它的对话。状态由网关每隔 3 秒读一次
  Claude Code 的会话注册表，不用配置。有窗口卡住等你确认时，顶部状态条出现提示
- **两种新推送**：关注的窗口跑完一轮（「🏁 窗口完成一轮」）；任何窗口开始等你确认
  （「⏸ 窗口在等你」）。点开直达对应窗口的对话。网关重启后的第一份快照只建基线、不推送
- **关注**：窗口行右侧的星标。关注是跨设备的全局状态，存在网关本地数据库里，重启、换设备
  都保留
- **每轮结论自动同步（可选）**：`imagent peer hook install` 给 Claude Code 装一个官方 Stop
  钩子（`uninstall` 撤销、`status` 查看，`--scope project` 装到项目级配置）。装好后每个窗口
  每一轮的结论以「📋 本轮结束（自动同步）」出现在驾驶舱里对应的对话中；侧栏「结论自动上报」
  一行显示是否已开启。与窗口经 peer 通道发来的同一段回信只保留一份；网关自己跑的会话、
  后台作业、别的工具调的 `claude -p` 不在此列
- 窗口会话第一次打开时给一句使用说明，替代通用的示例提问
- 注册表目录可用环境变量 `IMAGENT_PEER_REGISTRY_DIR` 覆盖（集成测试隔离用，生产不设）

### Changed
- **`/peers` 与 `/to` 只认终端里的交互窗口**：无头的 `claude -p` 会话在运行期间同样登记注册表
  且带活套接字，此前网关用 `claude-cli` 引擎跑的每一轮都会被列成一个「窗口」；Claude Code 的
  后台作业同理。现在两者都不列出、也不能派活

### Fixed
- **完整敲出命令名再按回车只补全、不发送**：命令面板打开时回车一律走补全——`/stop`、`/peers`
  这类命令要按两次回车才发得出去。现在输入恰好等于高亮的那条命令时回车直接发送；只敲了
  前缀、或需要参数的命令，回车与 Tab 照旧补全
- 首个 SIGTERM 后的日志「再次收到 SIGTERM 立即强制退出」读起来像已经发生，改为预告语气；
  codex 引擎一条 mock 用例的等待预算对齐同类用例（CI 的 2 核机器全量并行时偶发超时）

## [1.42.1] — 2026-11-28

> 小补丁，针对 v1.42.0 上线后指出的两处不协调：驾驶舱每轮长任务结束后多出的一条
> 「✅ 任务完成」文本，以及飞书里这条提醒的纯文本形态。

### Changed
- **驾驶舱不再出现「✅ 任务完成 · 33m32s · $2.0008」**：完成强提醒只对「能振铃」的平台
  有意义，但 web 与飞书并存时能力位取并集，驾驶舱会话的强提醒也过了能力门、再经 trait
  默认实现降级成一条普通文本落到驾驶舱——而终态卡片的页脚已经写着同样的时长与成本。
  新增专用协作钩子 `Platform::notify_task_done`（按会话归属路由、不镜像，未覆写的平台
  不发）。审批过半催办走的 `send_urgent_text` 及其纯文本降级一字未动
- **飞书的完成提醒只对卡片加急**：会话有最新卡片时发应用内加急（卡片弹通知，不产生新
  消息）；加急接口失败或确定不了接收人时记日志，不再回退成一条纯文本。没有卡片的纯文本
  会话仍发一条加急文本；免打扰时段不对卡片加急，纯文本会话降级为不加急的普通文本
  （此前一律降级成一条普通文本）

### Fixed
- **话题群里的完成提醒永远是纯文本**：话题群分支发出卡片后没有登记卡片消息 id，完成提醒
  一直走「无卡片」回退。现在话题群同样是对卡片加急
- **任务在别的会话里跑完时侧栏毫无反应**：一轮里有工具调用时最终回复折在卡片里，没有独立
  的文本条目，而卡片补丁此前不计未读。现在卡片由运行中变为终态（完成 / 出错 / 中断）时
  给该会话计一次未读——已有未读的会话不叠加，当前会话不计，刷新 / 重连的重放不计

## [1.42.0] — 2026-11-27

> 驾驶舱核心交互修复批：六处「按钮不工作 / 界面正常但消息到不了」的问题，外加一处实测
> 确认的连接层缺陷（多设备同时在线时网关连接被中继限流掐断）。前端、网关、中继三端都
> 有改动。每项修复都在本地真实环境用旧版本产物做过对照。

### Fixed
- **停止按钮停不掉当前任务**：停止按钮发出的控制帧不带会话号，网关把它落到默认会话——
  在 `web:s-xxxx` 这类会话里点停止，任务照跑，默认会话里反而多出「当前没有运行中的
  任务」。控制帧新增可选 `convId`，停止按钮带上当前会话（旧网关忽略该字段，行为同升级前）
- **离开期间到达的审批批不了、过期审批一直挂着**：审批请求只在发起那一刻发一帧。浏览器
  离线期间（iOS 切后台、断网）到达的审批错过就没有按钮，只能手打 y/n；离开期间已超时或
  已解决的审批因错过解决帧一直挂到刷新。新增待审批查询帧 `approvals_query` 与应答
  `approvals`（该机器当前全部待审批的权威集合，带剩余时限）；连接就绪与加密会话建立后各
  查询一次，按「查询发出时刻」对齐——错过的补回、网关侧已没有的移除、查询之后才到达的
  实时审批不误删。旧网关不认识该查询、不回帧
- **被中继限流即静默登出**：中继限流时以 1008 关闭连接，前端此前把任何 1008 都当认证
  失败——清会话、回登录页且不提示。实测快速切换会话十余次即可触发。现在限流等瞬态原因
  走指数退避重连；另补「登录会话数达上限」「配对码已过期」「配对请求过多」三条明确提示
- **多设备同时在线时网关连接被中继限流掐断**：中继对网关连接套用了与浏览器相同的
  20 帧/10 秒上限，而流式卡片每个在线浏览器会话就要占 20 帧/10 秒（端到端加密下逐会话
  各发一份）。两台设备同时在线且有任务在输出时，网关连接在数秒内被掐断，连锁导致全部
  加密会话作废、浏览器重连时再被登出。限流改为按角色分档：浏览器 60 帧/10 秒、网关
  400 帧/10 秒
- **窗口回信不推送**：本地 Claude 窗口经 peer 通道回给驾驶舱的消息是纯文本帧，而推送只在
  回合结束与审批时触发——出门等窗口回信，手机不会响。网关在窗口回信投递后发出
  `push_notify`（新 kind `peer_reply`），通知标题「💬 窗口回复」；推送深链同时接受 `peer:`
  会话，点通知能定位到窗口会话
- **表格、任务列表、删除线不渲染**：Markdown 渲染接入 GFM，此前 agent 输出的表格显示成
  竖线原文。表格在窄屏内横向滚动，任务列表复选框保持勾选状态；并修正 GFM 自动链接把
  网址后的中文标点连同后文吞进链接的问题
- **输入草稿不保存且会串会话**：输入框是单实例、纯内存——刷新即丢，切换会话时草稿（文字
  和已选图片）原样带到另一个会话，容易发错会话。草稿改为按「机器 + 会话」隔离；文字草稿
  写入 localStorage（刷新、iOS 杀进程后可恢复），待发图片只在内存里隔离（刷新不保留）；
  登出与删除会话时一并清除

### Changed
- 中继限流上限按角色分档（见上），设计文档同步
- 前端样式扫描排除测试文件：测试里的字符串不再被当成工具类生成无用样式

## [1.41.9] — 2026-11-25

> 驾驶舱两处「界面看着正常、消息却发不出去 / 多弹一次提示」的修复。纯前端改动，
> Rust 侧只有一处注释。

### Fixed
- **发版后首次打开不再多弹一次「新版本已就绪，点击刷新」**：首页文档改为
  network-first（1.41.7）后，发版后第一次打开的页面已经是新版，但 `sw.js`
  构建戳变化仍会装上新 SW 并触发提示，点了刷新也不会有任何变化。现在提示前
  先比对「等待中的新 SW 预缓存的首页」是否就是本页面正在加载的构建（入口脚本
  与样式表的内容哈希引用逐项一致）——一致则不提示；不一致或无法判定照常提示。
  不驱动新 SW 接管（接管会让同一浏览器里其它旧版标签页被自动重载、丢失未发送
  的草稿），新 SW 在全部窗口关闭后的下次冷启动自然激活
- **E2E 加密会话在网关侧失效后不再静默丢消息**：
  - 「信任并启用加密」指纹确认后，不再沿用确认弹层期间那把会话密钥，而是先
    落 pin、再以 pin 身份重新握手（在途期间出站阻断，不留明文窗口）。此前
    用户在确认弹层停留超过 60 秒（新设备核对指纹的常态）时，网关已把该会话
    当半开残留清掉，之后所有消息网关都解不开、只打日志丢弃，界面却显示已发送
  - 收到机器列表快照（网关每次连上中继都会广播）后，对已加密的机器发一次加密
    心跳探测；数秒内等不到可解密的回包即判定会话失效并立即重连重建。覆盖
    网关重启、网关与中继重连（会话表随连接清空）而浏览器连接仍存活的情形
  - 心跳改为对全部在线的已加密机器各发一帧（此前只发给当前选中的机器）：网关
    只保留「收到过可解密入站帧」的会话，否则 60 秒后被清理，多机器下切换过去
    会静默失效

## [1.41.8] — 2026-11-24

> peer 通道真机联调发现的两处缺陷。

### Fixed
- **窗口回信被误报失败（致重发）**：网关 `PeerServer` 收到本地 Claude 窗口的
  `SendMessage` 后在入站连接上回写了一行 receipt；Claude Code 发送方写帧并半
  关闭后只等对端不回数据并关闭，对端回了数据即判 `Failed to send`（消息其实
  已送达）。窗口的 claude 因此重发，并认定回程不通。现收帧后不回写任何字节、
  读到对端 EOF 后关闭（真实 `claude --bg` 作发送方的单变量对照实验钉住）
- **用户自发消息显示错位**：text 帧新增可选 `self: true`（网关镜像用户发给
  窗口的文本时携带，outbound_log payload 同带）；SPA 按 user 条目渲染、不计
  未读，并与本机回显去重。`Platform` 新增 `send_user_text`（default 委托
  `send_text`），`WebPlatform` 覆写

### Changed
- `url` 2.5.8 → 2.5.9（RUSTSEC-2026-0592）；CI `cargo audit` 忽略三条上游暂无
  兼容修复的 advisory

## [1.41.7] — 2026-11-23

> 修复「发版后驾驶舱永远不更新」。

### Fixed
- **Service Worker 构建期打戳**：`public/sw.js` 被 Vite 原样拷贝、字节长期
  不变，浏览器只在脚本字节不同时才安装新 SW——新 SW 永不安装，首页文档被
  旧 SW 的 cache-first 永久冻结在旧版（此前依赖「新 SW 安装」的更新提示与
  运行中检查都结构上不可能触发）。vite 插件 `stampServiceWorker` 把产物
  `sw.js` 的 `BUILD` 替换为 `index.html` 的 sha256 前 16 位（内容寻址）；
  源文件缺占位符则构建失败；单测校验已提交产物的戳与同目录 `index.html`
  一致
- **首页文档 network-first**：`/imagent/` 导航请求在线必取最新文档并回填缓存，
  网络失败或非 2xx 回退缓存。`SHELL_CACHE` 名保持不变——新 SW 的 install 覆写
  旧 SW 的同名 cache，用户点「点击刷新」时一步拿到新版本
- 更新提示常驻（sticky，此前 4 秒自动消退，真机上闪一下就没）；文案去掉
  版本号（此前显示的是正在跑的旧版本号），当前版本改由侧栏底部版本行显示

## [1.41.6] — 2026-11-23

### Changed
- SW 更新提示带版本号：vite `define` 注入 `__APP_VERSION__`，`package.json`
  版本与 Cargo 对齐（文案中的版本号已在 1.41.7 去掉）

## [1.41.5] — 2026-11-23

### Added
- SW 运行中版本检查：10 分钟定时 + 切回前台即时 `registration.update()`，
  长开页面自动感知新版（提示与自动重载链路复用）

## [1.41.4] — 2026-11-23

### Changed
- 侧边栏会话删除改左滑交互：跟手露出删除按钮 + 吸附 + 方向判定，桌面 hover
  显示删除图标兜底；移除长按触发

## [1.41.3] — 2026-11-23

> 驾驶舱会话删除（真机需求）：peer 通道联调误触发的幽灵会话（`web:s-aa94` /
> `web:peer:xxx`）此前无法清理——网关不清（sessions / outbound_log / 卡片缓存）
> SPA 删了下次 sync 又被快照带回来。本版打通「网关三处删除 + SPA 长按删除 +
> /rm 命令」全链路。

### Added
- **协议帧 `conv_delete`**（SPA → 网关，业务帧族：E2E 加密 + machine 路由同
  message 族）：网关 workspace 泵处理——活跃轮探测拒绝（新 error code
  `conv_busy`，SPA toast 引导先 /stop；判定源 = dispatcher 在飞轮，经
  `WebPlatform::set_round_probe` 装配回调注入）；放行则三处删除（sessions 行 +
  outbound_log 全部行 + 卡片缓存条目）后回 workspaces 快照（SPA 侧栏权威收敛）
  + 回执文本「已删除会话 <conv>」（恒落 `web:default`——落回被删会话会被 text
  帧处理复活成幽灵条目）。`peer:` 会话同样可删：只删驾驶舱视图与网关记录，
  **不影响窗口侧 claude 实例**
- **`/rm <conv>` 命令**（飞书/终端可用，同批）：同上删除语义；省略 `web:` 前缀
  自动补全（`/rm s-aa94`），`peer:`/`local:` 透传；有进行中的轮次拒绝（判定同
  /stop 在飞句柄）+ conv_busy error 帧（web）；删除后经新协作钩子
  `Platform::on_conv_deleted`（default no-op，web 覆写）清平台侧缓存并推快照；
  删除目标=发起会话时回执改落 `web:default`（防 SPA 复活）
- **SPA 侧边栏长按删除**：会话项长按 500ms 弹确认（滚动手势/提前松手取消；
  触发后吞 click 不切会话）；确认后发 `conv_delete` + 本地先行移除（reducer
  `delete_conv`：条目/未读清、当前会话删除切回 default、IndexedDB 缓存同步清）
  ——本地体验 + 快照权威收敛双保险；命令面板补 `/rm` 词条

### Changed
- store 新增 `delete_outbound_conv`（清 outbound_log 该 conv 全部行 + 内存 seq
  计数器条目——同名校验删除后重建 seq 从 1 重新分配）


> 真机 bug 修复：驾驶舱 `peer:` 会话里发消息被拼成 `web:peer:xxx` 绕过 peer 拦截臂
> 直进 agent（误触发轮次 + 落 card 裂出幽灵会话）。

### Fixed
- **normalize_conv 透传 `peer:` 前缀**（crates/web）：SPA 消息 convId 的归一白名单
  （`local:` / `web:`）补上 `peer:` 原样透传——dispatch 的 peer: 拦截臂恢复生效，
  peer 会话文本正确投递本地窗口；裸名 `peer` 仍补 `web:` 前缀（防误透传）

## [1.41.1] — 2026-11-22

> peer 通道真机首验后的 UX 修复：`/peers` 提示的「进入 peer:<名字> 会话」在首次使用前
> 无处可进（会话列表只显示有过消息的 conv），真机用户无处下手。

### Changed
- **`/to <窗口名>`（无正文）= 仅建立会话**：向 `peer:<窗口名>` 落一条系统欢迎文本
  （含窗口名与 cwd），会话即出现在驾驶舱侧边栏，之后直接对话；带正文行为不变
  （投递 + 镜像 + 回执）。`/peers` 尾部提示同步改为可执行路径
- peer 按名解析提取 `resolve_window()`（`/to` 无正文路径只解析不投递复用）

## [1.41.0] — 2026-11-22

> **网关伪装 Claude Code peer（驾驶舱⇄本地窗口双向通道）**：网关伪装成 Claude Code
> 实例注册为本机 peer（`~/.claude/sessions/<pid>.json` + cc-socks socket），本地
> claude 窗口可用原生 `SendMessage` 语义给网关发消息（推驾驶舱），用户在驾驶舱
> 回复（网关投回窗口，空闲自动开新轮——claude 原生行为）。出门用驾驶舱看进展/
> 派活，无需改动任何本地窗口。协议对 Claude Code 2.1.310 双向实测验证（wire
> protocol 为逆向 port，参考 pi-claude-link；claude 升级若变格式由薄适配层跟进）。
> **缺省关闭**（`peer_enabled = false`）——零痕迹，不改既有部署行为。

### Added
- **peer 协议层**（crates/core/src/peer）：注册表扫描/探活/注册注销/孤儿清理
  （只动 `entrypoint=="imagent"` 家族）、UDS server（JSON 行帧 1MiB 上限、收帧
  回 `peer_message_status` receipt、对端半关闭跟随关闭——claude 发送方 5s 预算）、
  envelope 构造/剥离/转义纯函数、出站 `PeerSender`（按窗口名解析，唯一前缀匹配，
  失败文案附在线名单）。注册表与 socket 路径全注入（测试 tempdir，不硬编码
  `$HOME`）；socket 目录 0700 + sock 0600（本机同 uid 即凭证）
- **dispatch 路由**：`peer:<窗口名>` 会话文本**不进 agent backend**——先经既有
  send_text 链路落 outbound_log（历史重放/未读/推送复用），再按窗口名投递窗口；
  投递失败回 SPA error 帧（新 code `peer_unreachable`）。窗口→网关入站帧经
  回调直投 `peer:<窗口名>` 会话（正文即 envelope 剥离结果，不走鉴权管线——
  本机 socket 即凭证）
- **`/peers` 命令**：列出在线窗口（名字 + kind + status，探活过滤，排除网关
  自身），附「进入 peer:<名字> 会话回复」提示
- **`/to` 命令**：`/to <窗口名> <文本…>` 跨平台派活入口（飞书/终端用户经
  /peers + /to 完成全部 peer 交互）；成功回执落当前会话 + 派活正文镜像进
  `peer:<窗口名>` 会话（驾驶舱历史完整）；失败回执附在线名单
- **配置**：`peer_enabled`（缺省 false）/ `peer_name`（缺省 "imagent"），EXAMPLE
  模板顶层键区同步
- **装配**（src/main.rs）：peer_enabled 时启动 PeerServer（孤儿清理 → 注册 →
  listen → accept 循环），优雅停机注销（删注册条目 + unlink socket，先于
  process::exit）；平台列表不含 web 时装配期 warn（peer: 会话出站主路由需要
  web 平台）

### Changed
- **MultiPlatform**：`peer:` 前缀 conv 的出站投递主路由 web 子平台（驾驶舱是
  peer 会话的实时主视图；不镜像 feishu 防刷屏，对齐 local: 的既有判断；web 不
  在 children 时维持 Err）；模块文档补 peer: 路由说明
- **Platform trait**：新增 `send_error_note`（default no-op，web 覆写为 error
  帧推送——复用既有 encode_error_frame 出站形态，SPA lastError toast 展示）
- **未知命令模糊建议 tie-break**：距离并列时优先更长（更具体）的命令名——
  `/to` 加入后 `/sto` 对 `/stop` 与 `/to` 距离同为 1，长度倒序裁决并列
- **SPA**：命令面板补 `/peers` `/to` 词条；`peer:` 会话标题剥前缀直接显示窗口名；
  ERROR_HINTS 补 `peer_unreachable` 词条

## [1.40.1] — 2026-11-21

> **前后台切换消息恢复**：iOS 挂起把 WS 掐成半开（UI 显示已连接、数据通道已死），
> 切回前台最长 25~60s「收不到消息」；且切回前台只探活不补数据、重连后补齐可能撞
> E2E 握手窗口被 fail-closed 静默拒发且永不重试。三修复全在前端，协议零变化。

### Fixed
- **visible 兜底补拉**（web-ui App）：切回前台且 ready 时对当前会话补一对
  `sync`（卡片终态）+ `queryHistory`（文本增量，按本地高水位幂等）——与 ws 层
  探活独立双保险，连接「看着健康」时错过的帧也有数据面兜底
- **探活 3s 快速判死**（web-ui ws）：visible 探活 ping 发出后 3s 内无任何入站帧
  → 判死链路立即重连（`visibleProbeMs` 可注入），不再等下个心跳 tick（25s 间隔
  + 60s 僵死阈值）的慢恢复；探活定时器随 `stopTimers` 统一清理
- **queryHistory 失败退避重试**（web-ui App）：重连 ready 落在 E2E 握手窗口
  （confirming → active）时补拉被 fail-closed 拒发（静默 false）且 effect 依赖
  不再变化永不重试 → 指数退避（800ms·n）至多 3 次，覆盖 e2e_ack 窗口

### Fixed（遗留批，随版补提交）
- **machine id 规范化**（crates/web）：截断后补一轮剥尾——截断点恰落在中间连
  字符上时产出会重新以 `-` 结尾（超长 runner hostname 场景）
- **deny.toml**：BSL-1.0 豁免（clipboard-win/error-code Windows 剪贴板链传递依赖）

## [1.40.0] — 2026-11-07

> **语音转写 whisper 方案**：iOS Web Speech 三版修复未根治（standalone 限制→重试→撤拦），
> 拍板切 **Mac 本地 whisper**——手机只录音，识别计算放 Mac（imagent「手机驾驶舱 /
> Mac 算力舱」定位同构）。SPA Web Audio 录 16k mono 16-bit WAV → `asr_request` 业务帧
> （b64 ≤ 8MB，E2E seal）→ 网关第 7 条 channel 泵 spawn `whisper-cli` 转写 →
> `asr_result` 回帧填输入框。不常驻、按次拉起，临时 WAV finally 全路径删除（0600 原子建）。

### Added
- **网关 ASR 链路**（crates/web）：`whisper_bin` + `whisper_model` **双配置才启用**——
  workspaces 快照随带 `asr: true`（SPA 据此显示 🎤 入口）；任一未配置 = ASR 关闭
  （快照不带 asr 段，SPA 隐藏入口，Web Speech 老路零变化）。错误帧四码
  `asr_unconfigured` / `failed` / `too_large` / `invalid`；改动需重启
- **SPA 录音主路径**（web-ui）：Web Audio 录 16k mono 16-bit WAV（纯前端编码，不走
  MediaRecorder 免网关解码依赖；AudioWorklet 主路径 + ScriptProcessor 兜底）→
  `asr_request` → 结果回填输入框；**Web Speech 降级为桌面 fallback**（快照无 asr
  段时走老路零变化）
- **relay 单帧上限 256KB → 8MB**（`MAX_WS_MESSAGE_BYTES`）：60s 录音 E2E 后 ~3.4MB
  必断连的前置。安全评估随行：两端皆认证主体无匿名面 + 每连接限流（20 帧/10s）独立
  兜底 + 协议卫生语义保留；media 解码上限顺带从实际 192KB 解放至 ~5.9MB

### 已知限制
- iOS 后台切换打断录音流无恢复（表现 = 错误可重试）；whisper 对静音 / 非语音会幻觉
  出词（Whisper 典型行为，真实语音不影响）

## [1.39.2] — 2026-11-07

### Changed
- 撤除 iOS 主屏模式语音**抢先拦截**（v1.39 收尾批的入口拦截改为不阻断：保持可点、
  识别发起后失败再提示）+ 重试耗尽兜底提示（Web Speech 路径）

## [1.39.1] — 2026-11-07

### Fixed
- 语音连续会话静默失败自动重试：WebKit 音频会话释放 bug——首次录音后后续会话无声，
  检测零结果自动重试一轮
- iOS 主屏模式语音提示：standalone（添加到主屏）下系统不支持语音识别，静默失败
  用户可见化（Composer 🎤 行内提示改用 Safari 打开）

## [1.39.0] — 2026-11-05

> **diff 视图 + 语音输入 + 更新即点即刷**：agent 改了哪些文件第一次真正可见。

### Added
- **执行链 diff 视图**（双引擎）：claude-cli（Edit/Write 工具结果）与 codex-app
  （file-change 事件）的文件修改渲染为增删行着色 + `+n/−m` 徽标——执行链时间线里
  文件级改动直接可见，不用翻终端
- **语音输入（Web Speech API）**：Composer 麦克风入口（zh-CN），移动端快捷说话
- SW 新版本提示**可点击立即刷新**：toast 带按钮 + controllerchange 自动重载
  （updateSeen / reloading 双守卫防连环重载）

## [1.38.0] — 2026-11-04

> **会话级模型 / 思考深度 + codex-app 审批档映射**（P1-a+b）：`/model` `/effort`
> 从「全局切」收敛到「本会话切」，多引擎并行不再互相牵动。

### Added
- **`/effort` 会话级思考深度**：查看/设置本会话档（`default` = 清覆盖回引擎默认档）；
  仅受支持引擎（codex-app）生效、其余如实报错；管理员门槛；web-ui 命令词条 +
  REQUIRED 覆盖扩 17 条
- **`/model` 会话级覆盖**：模型选择落 per-conv KV（RoundContext 收敛承载），引擎
  解析与官方回退表按会话生效
- **codex-app 审批档按会话映射**：`/perm` 会话级权限档对 codex-app 生效（approval
  档随会话引擎现算），能力矩阵文案同步

### Changed
- core `RoundContext` 收敛 + extras 实例补全（会话级 KV 的统一载体）

## [1.37.0] — 2026-11-03

> **P0 体验批**：/stop 从「杀进程」升级为「优雅中断」，驾驶舱补齐运行态感知五件套。

### Added
- **`/stop` 优雅中断**：`Backend` trait 增 `interrupt_run` + `supports_graceful_interrupt`
  能力位配对；codex-app 覆写（per-conv watch 信号 → `turn/interrupt` → interrupted
  终态自然返回）；无能力位引擎（claude-cli 等）保持立即 abort 语义不变（回归钉住）——
  能力位分流防 8s 白等
- **审批帧可选 `timeoutSecs`**（= `permission_ask_timeout_secs`），SPA 倒计时事实源
- **驾驶舱五项**：侧栏运行中呼吸点（streaming 卡派生）、推送深链携 machine（先切
  机器再切会话）、系统未读徽标（App badge + 标题计数，feature-detect）、审批卡
  「前往会话」+ 本地倒计时（0 封底「即将超时」）、粘贴图（复用选图压缩管道）

## [1.36.0] — 2026-11-01

### Fixed
- **文本消息历史重放重复**（v1.8 缺口）：网关侧 text 帧与落盘行**同源取 at**；
  SPA 侧 `mergeHistory` 按 `(text, at)` 精确匹配去重（`\u0000` 分隔防拼接歧义；
  同文本异 at 不算重复——两次 /help 都保留；无 at 旧条目退化放行）

### Added
- **上次视图记忆**：localStorage 记住 machine + conv，重开驾驶舱不再落回默认视图；
  恢复视图指向离线机器时沿用既有校正逻辑切首个在线机器
- **新会话引擎选择**：快照 backends 段（`{current, options}`）→ 新会话弹窗引擎
  chips（「默认（current）」+ 可选引擎），创建即补发 `/backend` 到新会话

## [1.35.0] — 2026-10-31

> **多引擎 Dispatcher**：同一网关同时注册多个 agent 引擎，按会话切换。

### Added
- **会话级 `/backend` 切换**：per-conv 覆盖 KV（`backend:<conv>`）；`/backend` 无参
  查看当前引擎与可用名单，`/backend <name>` 下一条消息生效（切换后上下文不延续，
  原引擎会话 `/resume` 找回）；权限档位按会话引擎现算
- **`imagent codex <会话>`**：终端视图子命令薄包装——与 `imagent claude` 同一视图
  实现，连接后自动代发 `/backend codex-app`（仅首连一次，幂等）

### Fixed
- `imagent join`：机器名交互预填 hostname 可改；重名拒绝文案给出解法

## [1.34.0] — 2026-10-31

> **codex 平级批**：codex-app 从「exec 一次性调用」升级为 app-server **双工协议**
> 平级后端；PWA 推送 + 主题上线。

### Added
- **codex-app 后端**（批 1/2）：`codex app-server` 双工协议客户端 + Backend 骨架 →
  装配接线（`agent = "codex-app"`）；**auto 档保留**（审批档缺省 on-request，分类器
  筛 + 高危进 IM——唯一 resolve 后仍返 Auto 的路径）；**模型三层链**（live
  model/list → `~/.codex/config.toml` catalog → `official_models.codex` 回退表）；
  reasoning 上卡（💭 思考折叠区对齐 claude）
- **PWA + Web Push**：添加到主屏 + service worker；任务完成 / 审批到达推送手机
  （VAPID，推送深链直达会话）
- **主题三态开关**：跟随系统 / 浅色 / 深色，默认跟随系统

### Changed
- 开源前基础设施指纹脱敏：真实域名 / 实例信息 → 通用示例值（docs 与配置示例）

## [1.33.0] — 2026-10-30

> **Web 驾驶舱平台全量批**（M1–M4 + 十一批迭代，帧协议 v1.1 → v1.9）：第四/五平台
> **web**（浏览器驾驶舱）与 **local**（本地终端薄视图）上线。设计见
> [docs/WEB_DESIGN.md](docs/WEB_DESIGN.md)。

### Added
- **crates/relay**（M1）：ECS 侧无状态 WS 帧中继（axum，绑 127.0.0.1:3010，Caddy
  TLS 终结反代；SPA 静态产物内嵌；healthz）——不理解业务语义，只做认证 / 转发 /
  离线缓冲（200 帧 / 1MB）/ 每连接限流（20 帧/10s）
- **crates/web**（M2）：网关侧 WebPlatform——出站 WS 客户端（Mac **零入站端口**）
  + `impl Platform` 全量接线
- **MultiPlatform 组合器**（M2.5）：`platforms = ["feishu", "web"]` 多平台并存
  （conv 前缀路由，Dispatcher 零改动；非空时优先于 `platform` 单值）
- **web-ui SPA**（M3a/M3b）：Vite + React + Tailwind——执行链时间线、流式渲染、
  消息气泡 / 代码高亮、响应式布局、会话侧栏、命令面板（斜杠菜单）
- **安全四层**（帧协议 v1.1–v1.4）：
  ① v1.1 **多终端管理**——多台 Mac 网关接同一 relay，machine 槽位（每机单连接，
  同机重连顶替旧连接；被顶替 close 4001 不自动重连，防互踢死循环）；浏览器侧多
  连接并存 + 广播（上限 8）
  ② v1.2 **L2 会话凭证层**——USER_TOKEN 仅登录一次性换发 30 天 sessionToken
  （浏览器不长持）；设备列表 / 吊销；token-machine 绑定（每机独立 token，泄露只能
  扮演本机）
  ③ v1.3 **passkey（WebAuthn）登录** + **网关 ed25519 挑战应答**（一次性 nonce，
  relay 只存公钥——ECS 被攻破不泄露网关身份；token 路径保留为回退）
  ④ v1.4 **E2E 中继盲化**——业务帧对 relay 全密文（`enc{sid,box}`），内容层信任
  链闭环
- **管理面**（帧协议 v1.5）：网页管理页（机器登记 / 用户管理）+ re-auth + 新设备
  配对
- **Workspace**（帧协议 v1.6）：新会话选目录、会话目录常驻可见、与终端 `/ws` `/cd`
  同源互通（store KV 共享，MultiPlatform 广播 workdir 变更）
- **媒体上行 + 会话持久化**（帧协议 v1.7）：手机发图给 agent（≤ 8MB，mime 白名单，
  落盘 0600）；workspaces 快照 sessions 段（手动名优先 / 首条消息摘要 24 码点）
- **会话历史网关落盘**（帧协议 v1.8）：打开会话增量重放——刷新 / 掉线窗口消息不丢
- **会话语义标题**（帧协议 v1.9）：headless CLI 懒生成，机械摘要自动升级
- **模型菜单动态化**：CLI 配置映射优先（ccswitch 第三方供应商场景）+ 网关官方列表
  回退 + 快照下发
- **crates/localterm**：`imagent claude <会话>` 本地终端**薄视图**——会话从网关
  出生（conv `local:<名>`），Ctrl-C / exit 只退视图、会话继续跑（重入续看 / 网页侧
  实时镜像 + 完全干预）；peer uid 校验
- **`imagent join` 接入向导**：新 Mac 零 token 接入——幂等装配 ed25519 身份（复用
  既有身份绝不重建）→ 合并写 config 四键 → 打印公钥 + 指纹供管理页登记；全参数
  可脚本化零交互
- **消息本地缓存 + iOS 前台探活**：刷新 / 切回内容不再丢
- CSP 安全响应头全量覆盖

### Changed
- 部署事实：ECS relay 经 systemd（DynamicUser 加固）常驻；SPA 产物经 rust-embed
  内嵌 relay 二进制（升级 relay 即升级前端）

## [1.32.0] — 2026-10-22

> **OS 级沙箱批**：把 SECURITY.md 威胁模型的「进程面」约束下沉到内核层。
> `agent_sandbox`（默认 `auto`，仅 claude-cli 系——主后端 + delegate 的 claude
> 副后端）经 macOS Seatbelt / Linux bwrap 包装 agent 子进程：状态目录
> `~/.imagent` 读+写全 deny（例外仅审批 sock/token/每轮 mcp json——审批闭环、
> 数据面、委托工具不 break），持久化热点（`~/.ssh`、shell rc、LaunchAgents）
> 写 deny。Bash/任意子进程对 `imagent.db` 的间接读取自 v1.28 的
> `hide_state_dir_from_agent`（CLI 层、挡不住子进程）起首次被内核层拦下。
> SBPL 规则序（后规则覆盖前规则）与路径 canonical 形态已真机校准
> （2026-10-22，darwin 25.6.0）并固化为 `#[ignore]` 回归测试。

### Added
- **`agent_sandbox` 配置**：`auto`（缺省，Guarded 档——定点 deny 零破坏面，
  正常开发读写不受影响）/ `strict`（再收敛写面到 workdir/临时目录/
  `~/.claude`/`agent_sandbox_extra_write`）/ `off`；load 期值域校验 +
  extra_write 绝对路径过滤；SIGHUP 热改（下一轮 spawn 生效）
- **core `sandbox` 模块**：Seatbelt profile / bwrap args 生成（纯函数 + 单测）、
  平台计划解析（Linux 探测 bwrap，缺则降级 off + warn）、`wrap_command`
  包装器；路径一律字面 + canonicalize 双形态（真机校准：`/var` 系 symlink
  字面规则会落空）
- **claude-cli spawn 接线**：每 run 现读计划重建 wrapper 命令（cwd 带走；
  env/stdio/进程组仍由 `spawn_cli_backend` 统一加——包装进程进组后 `killpg`
  整组收割，与 B5 守卫的杀进程语义一致）
- **`/doctor` 安全分组第 ⑦ 项**：沙箱档位展示（seatbelt/bwrap + 档位；无
  接线后端如实展示裸跑态与原因）
- **真机校准回归测试 ×2**（`#[ignore]`，本地 `-- --ignored sandbox_real`）：
  规则优先级/例外/热点写语义 + 真实生成 profile 跑真机负载（git 零影响 +
  真实 `imagent.db` 读被内核层拦）

### Changed
- **SECURITY.md 威胁模型升级**：新增「进程面缓解」段（威胁向量 ①③ 与持久化
  驻留已内核层收敛；残余 ②environ 读取 ④socket 同 uid ⑤keyring 仍靠专用
  运行用户，如实声明）；加固清单 + 已知限制同步（ACP/codex/gemini 不覆盖
  原因、`sandbox-exec` 弃用状态与降级路径、Linux strict 实验性）
- delegate 的 claude 副后端与主后端同注沙箱计划（codex/gemini 副后端不叠
  加——各自原生沙箱，双层冲突）

### 已知限制
- 仅 claude-cli 系覆盖（理由见上）；macOS `sandbox-exec` 为系统弃用 API（仍
  随系统分发且已真机校准生效，移除时降级 `off`）；Linux `strict` 档实验性
  （ro 基座可能挡 dbus 类 socket 连接，遇阻回 `auto` + extra_write）

## [1.31.0] — 2026-10-22

> **委托编排批**（对齐 Happy v2「多模型 fan-out」方向）：`[[delegate]]` 配置
> 把命名副后端（codex / gemini / claude-cli）接入两条暴露面——agent 侧
> `delegate_run` MCP 工具（一轮内自行委托，如 Claude 写完叫 codex 审）与用户
> 侧 `/delegate` 命令。副轮 one-shot（无会话续接、无 IM 审批闭环）、工具面
> 缺省只读三件套、预算 agent 只能调低、全局并发闸 4、输出头尾窗截断。socket
> 第三条 kind 通路（`kind=delegate`），与审批 / ask / bitable 同一握手 token。

### Added
- **`[[delegate]]` 配置**（可多条）：`name`（唯一）+ `agent`（one-shot 系
  codex | gemini | claude-cli）+ `allowed_tools`（**缺省只读三件套**
  Read/Grep/Glob——codex 映射 read-only 沙箱、claude-cli 映射 `--allowedTools`
  且 Off 档下危险工具被 CLI 直接拒绝）+ `model`（可选）+ `timeout_secs`
  （缺省 600，上限 3600）；load 期校验（重名 / 非法后端 / 越界拒启）；
  SIGHUP 热改（整体重建委托表）
- **`delegate_run` MCP 工具**：仅 claude-cli 主后端挂载（经 `imagent mcp`
  server 的 `--delegate 1 --delegate-names` 条件参数，与 bitable 工具面同构）；
  工具描述点名可用委托，名单过期时 socket 侧错误带新名单自愈
- **`/delegate` 命令**：`/delegate [list]` 列委托（名 / 副后端 / 工具面）；
  `/delegate <name> <子任务>` one-shot 执行，结果带【委托·name】前缀回传
  （不占主会话轮次与上下文）；白名单可用（与普通轮次同级）
- **core `DelegateApi` 契约 + socket `kind=delegate` 路由**：与 BitableApi
  同构的依赖倒置（main 装配 `MainDelegateRunner` 注入 Dispatcher）；MCP 侧
  读超时 = 预算 + 120s，主进程侧硬预算 3720s 兜底防连接永挂
- 安全缺省：副 claude 后端 = Off 档 + legacy `-p` 通道 + 空 RuntimeOpts——
  无审批接线、不碰共享 permission.sock、**看不到 delegate_run**（防递归委托）
  与主轮用户 MCP 工具面；生效预算 = min(工具请求, 条目上限)
- 委托配置了而主后端非 claude-cli 时启动 warn（工具面不挂载，命令仍可用）

### 已知限制（MVP）
- 副轮用量不计入 `/stats`（RunOutcome.usage 丢弃）；claude 系副轮会在
  `~/.claude/projects`（codex 在 `~/.codex/sessions`）留下一次性会话，
  `/resume` 💻 本机段可见（无标记可过滤——CLI 未提供会话打标机制）
- 委托审批路由（副轮权限请求进 IM 卡片，带【委托】标注）留待下一批
  （`approval = "im"` 字段位）；ACP 系长驻后端不适配 one-shot 副轮语义

## [1.30.0] — 2026-10-02

> **还债批**（code-review v14 结构债五件套）：main.rs 拆分、feishu per-card
> 单表化 + 渲染等价性测试、Platform 能力协商（PlatformCaps）、deploy 合流 +
> 文档单一事实源 CI 断言、出站可靠性收敛（core OutboxDriver）。行为保持为
> 主，wecom 断连期回复不再丢失。全仓 934 tests / clippy / fmt / docs 断言
> 全绿。另核实 rusqlite 升级债已于 2026-09-27 还清（0.40.2 / SQLite 3.53.2）。

### Added
- **`imagent service print`**：幂等打印 launchd/systemd 单元文件（`--format
  --exe --platform --log-path --with-env`，不安装不动文件不需 root）——
  deploy/ 模板改由生成器刷新，`--platform` 缺失的历史分叉消除
- **PlatformCaps 能力协商**：Platform trait 十能力位（手写 bitflags 零依赖），
  feishu 全亮 / wecom / ilink 如实声明；`/doctor` 新增平台能力节 +
  `reply_mode=card`×非卡片平台警告；启动日志打出能力矩阵
- **core OutboxDriver**：store 持久化出站队列泛化（退避/超限丢弃/停机/
  per-conv 序）；**wecom 接入**——断连（channel 关闭）期间回复剩余分片转存
  outbox、恢复后自动送达（「宁丢勿重」：超时类可能已送达故不入队，防止
  重复）；feishu 泵完整迁移至共享 driver（幂等 uuid 透传保留，行为不变）
- **文档单一事实源 CI 断言**：`scripts/check_docs.sh` + CI `docs` job——
  schema 版本 / CODE_REVIEW 轮次 / 工作区版本三处漂移自动拦截（当前指称
  校准 schema v16）

### Changed
- **main.rs 拆分**：3717 → 1484 行，webhook/backup/ops 三模块（纯搬移，
  CLI / 行为 / tracing target 不变）；六段「config ∪ store」并集样板与
  SIGHUP/Start 装配收敛为共享函数——双清单漂移（历史 bug 温床）结构性消除
- **feishu per-card 状态单表化**：三张平行 map → CardState 单表，终态清理
  6 处收敛到 release_card 单点，cap 整体 clear 改 LRU 驱逐（活跃卡不再被
  误伤）；300317 CAS 守卫不再跨网络调用存活
- **渲染层等价性测试**：22 个渲染入口 × 5 条不变量（裸 `<at>` 只许合法
  构造点 / 掩码一致 / 截断标记恰一次 / 无双转义 / 面板有界）——防「同一
  不变量多路径口径漂移」回归（历史每个注入洞的成因）
- wecom crate 新增 imagent-store 依赖（outbox 接入）

### Fixed
- resolved 卡族（permission/question）多行 tool_name 双重转义 `\<` 伪影
  （等价性测试钉出：sanitize_inline 预转义 + md_element 再转义）
- 时序脆弱测试加固（tarpaulin 插桩变慢曾致 coverage 两连红）：ilink
  ratelimit 冷却断言改时钟边界补偿；store busy_backoff 退避参数化（测试
  注入 1.5s）+ 10ms 容差改秒级余量

## [1.29.0] — 2026-10-01

> **code-review v14 修复批**（第 14 轮全量对抗审查，3 P1 + 13 P2 + 30+ P3
> 全数修复）：`<at>` 注入第 5 洞收口、off × claude-acp 权限语义统一、排队
> 孤儿队列竞态、引用回复审批词守卫、SIGHUP 双清单收敛、webhook 防重放
> SQLite 持久化（schema v16）。全仓 966 tests / clippy / fmt 全绿。

### Security
- **`<at>` 注入第 5 洞**（card.rs）：`escape_lt_inline` 的「奇数段=code span
  免转义」假设可被未配对反引号翻转——问题卡自由输入/恶意 MCP 工具名里的
  `<at id=…>` 以 bot 名义 @ 任意租户用户。三处收口：未配对反引号整行回退
  全量转义（fail-safe）；未闭合围栏同理；choice 回显剥反引号、resolved 卡
  tool_name 过 `sanitize_inline`；`panel_header` 内建转义
- **off/auto × claude-acp 语义反转**：同为 FullLoop 的两个后端在
  `permission_mode=off`（及 auto 默认解析）下行为相反——cli 经 canUseTool
  闸门 deny、acp 自动放行全部权限请求。统一为「Off = 网关不代答，交 agent
  自身策略」：cli Control 通道 off 档不再附加 `--permission-prompt-tool`
  （headless 自拒未批工具）；ACP `Auto` 防御分支从 fail-open 改 fail-closed
  拒绝；能力矩阵新增 off × acp 象限告警（启动/SIGHUP//perm 三点），修正
  `resolve()` 过时注释
- **`/status` 跨会话信息泄露**：非 admin 不再看到其它会话的在飞任务
  prompt 摘要（本 conv 明细 + 全局计数保留）

### Fixed
- **排队孤儿队列竞态**（dispatch）：QueuePending 回写与 runner 取空交还
  身份非原子——persist 窗口内 runner 退出后回写重建无 runner 的队列，会话
  永久停摆且超限消息丢失（旧注释「等下一条消息激活」断言不成立）。回写
  临界区发现 `queue=None` 时本条接棒成为 runner
- **/stop 在并发闸门排队期间失效**：permit 等待窗口内设置的停止标记被
  水位基线吞掉、轮次照常起跑——拿到 permit 后补无条件拦截
- **引用回复审批词被引文污染**：守卫 `len()>4` 按字节，中文审批词
  （允许/没问题）与 always 漏拦，引文前置后全字匹配失败 → 批准变拒绝。
  改为审批词表 + `ask:`/斜杠前缀命中即跳过注入
- **raw 卡路径长任务流式全灭**：工具/思考面板无字节上限，约 40 个工具
  逼近 30KB 卡上限，话题群/降级部署整轮流式更新被 200860 拒收。面板加
  10KB 折叠预算（「前面还有 M 个已折叠」）
- **话题群上下文击穿话题隔离**：群上下文注入按整群拉取，话题 B 的消息
  进话题 A 的 agent prompt——按 root_id 过滤，字段缺失跳过注入（宁缺
  毋跨话题）+ 15s 拉取去抖
- **wecom 发送无限挂起**：出站 channel 满且 client 停止消费时 send 永久
  await——5s 超时返回用户可见错误
- **ilink 媒体下载阻塞所有会话**：批内顺序 45s×N 改并发下载（4 并发
  限流）+ 单消息 60s 总预算；登录轮询补 2s 节流下限（风控红线）
- **SIGHUP 静默降级三链**：权限档位改按**运行中后端**解析（agent 改动
  未重启不再把 cli 从审批闭环跌到 off）；12 个不可热载键变更打 error
  「需重启生效」；config 字段文档补标注
- **webhook/metrics bind fail-open**：webhook 端口占用改为拒绝启动
  （fail-closed）；`/health` 新增 `webhook_listening`/`metrics_listening`
- **`require_keyring=true` 对 login 失效**：`imagent login` 现加载 config
  并生效该开关（headless 明文落盘拦截回到承诺行为）
- **webhook 防重放重启失忆**：签名去重持久化 SQLite（schema v16），429
  被拒不再占用签名（GitHub 同 delivery 重试不再吃 409）
- **ACP/CLI 子进程收尾**：stdin_writer 无超时可挂到看门狗（补 5s）；stdout
  正文 16MB 总量帽（stderr 64KB 同款）；claude 系 /resume 扫描下放
  blocking 池
- **feishu 批**：群上下文缺时间条目 0 沉底；引用合并转发 1500 截断补标记
  + 嵌套展开按需开关；空 items 走 Fallback 不再「共 0 条」；`@_user_N`
  前缀碰撞；转录基座超预算；选项 label 补邮箱掩码；双重转义伪影；提示
  双显；`\|` 表格转义；footer 失败回滚；心跳驱动重建卡片；outbox 未知
  kind 推后告警 + 重发幂等 uuid 持久化；429 尊重 Retry-After；URL path id
  白名单校验；create 路径入回复即定向账本；ASR 90s 超时；媒体/转录/上下文
  作业 8 并发信号量
- **store/入口批**：并发首开迁移竞态收事务（BEGIN IMMEDIATE 内读
  user_version）；PBKDF2 派生缓存（键含 passphrase）；service install env
  快照补 PASSPHRASE/HTTP_TOKEN/ACP_COMMAND + enc 凭据缺 passphrase 拦截；
  setup 向导 TOML 转义 + secret 关回显（rpassword）；异常退出先清理
  permission.sock/token；outbox 同秒到期按 id 决胜
- **ilink/wecom 批**：SessionExpired 改 typed 判定（不靠 Display 子串）；
  发送重试收口共用 helper（补 media 路径熔断日志）；退避 sleep 移出锁外
  （peer A 重试不再卡 peer B）；wecom 补 CancellationToken 停机通路

### Added
- `imagent login wecom`：secret 入 store 凭据通道（keyring/加密回退），
  config 明文作兼容回退
- 能力矩阵 off × claude-acp 告警；`/health` 监听状态字段；fuzz CI 补
  `wecom_frame_parse` target

### Changed
- **off 档语义统一**（行为变更）：cli Control 通道 off 不再挂审批通道
  （headless claude 按自身策略拒绝未批工具，与「网关不代答」一致）；
  ACP `Auto` 防御分支 fail-closed
- **schema v15 → v16**：新增 `webhook_seen` 防重放去重表（线性迁移，
  老库自动升级）
- 依赖清理：删除三平台 crate 共 9 个未使用依赖（anyhow/thiserror/ecb/
  dirs）；新增 rpassword（setup secret 回显）
- ACP 子进程树收割的已知限制如实记档（SDK 无注入点，孙进程可能存活，
  见 SECURITY.md 已知限制节——修正原先「无泄漏」的错误断言）

## [1.28.4] — 2026-09-29

> **转录真机批**（agent 转录盲区清单四连修）：嵌套合并转发有界展开、卡片
> 原始 JSON 抓取、时间序排序、系统/撤回消息渲染。feishu 185 tests 全绿。

### Added
- **嵌套合并转发有界展开**：子消息里的 merge_forward 再拉一次同接口展开为
  「展开头 + 子条目」（预算 ≤5 条，子条目时间继承嵌套父保整块不散；更深
  仍留占位）——「转发套转发」从纯标签变为可读
- **system 群事件渲染**：建群/改名/邀请等系统消息按模板变量填充渲染
  （`[系统消息] 林昱在 started the group chat`），此前落「未知类型消息」

### Fixed
- **卡片消息正文（引用/聊天记录里的 bot 回复卡）**：`card_msg_content_type=
  user_card_content` 抓取原始卡片 JSON——不带该参数时 CardKit 卡抓回的是
  「请升级客户端」降级占位卡（真机对照实测），引用卡片追问整链此前只能
  出 [卡片消息] 标签
- **转录时间序**：客户端合并转发的 items 是用户勾选序非时间序（实测
  交错），渲染按 create_time 稳定升序、缺失沉底
- **撤回消息**：字面量 "This message was recalled" 此前落「[文本消息]」
  占位，改「[已撤回的消息]」

## [1.28.3] — 2026-09-29

> **群上下文注入整链修复**（真机验证反馈追补）：agent 收到的群最近上下文
> 只有类型占位标签、无正文——与 1.28.1/1.28.2 同族的「离线建模字段名未
> 真机校准」欠账。feishu 181 tests 全绿。

### Fixed
- **群上下文内容提取**：`parse_group_context_items` 此前读顶层 `content`，
  真机「获取会话历史消息」的内容在 `body.content`（sender 亦无 name
  字段）——改 body.content 优先 + 顶层回退，与合并转发子消息提取对齐
- **可观测性**：群上下文两处失败日志 debug → warn（附 im:message.group_msg
  权限指引）；新增退化转录检测（text 条目正文为空 → warn 附每条形状，
  与合并转发同款）

## [1.28.2] — 2026-09-29

> **合并转发类型串单复数错位修复**（v1.28.1 追补）：飞书 API 与事件侧的
> msg_type 命名不一致（`merge_forward` / `merged_forward`），代码只认复数。
> feishu 181 tests 全绿。

### Fixed
- **引用合并转发分支错位**：拉取 API 返回单数 `merge_forward`，引用路径
  按复数匹配 → 分支永不进入、引用上下文整体缺省。双形态匹配修复
  （真机双向校准：API 单数 + 事件 fixture 复数）
- **嵌套合并转发占位错位**：转录里嵌套子消息（单数）全落「未知类型
  消息」→ 双形态映射「合并转发消息（嵌套）」
- **退化转录检测**：text 子消息正文为空（`[文本消息]` 占位签名）时 warn
  附每条形状（类型/正文长度）——客户端「聊天记录」形态如与已知 schema
  有差，日志直接可见，不再盲排

## [1.28.1] — 2026-09-29

> **合并转发整链修复（真机校准批）**：引用/直发合并转发自 v1.25.2 上线起
> 每次拉取必失败且静默——根因是所调端点不存在（真机 token 实测裸 404）。
> 全仓 797 tests / 0 failed、clippy 零警告。

### Fixed
- **合并转发子消息拉取整链修复**：`list_merge_forward` 此前调
  `GET /im/v1/messages/{id}/merge_forward`——该端点不存在（真机 404 page
  not found），fail-soft 吞掉后引用合并转发上下文永远缺省、直发合并转发
  恒回「无法读取」。改用官方机制：GET /im/v1/messages/{id} 查 merged_forward
  消息时响应 `items[]` 一次带回 1 父 + N 子消息（`upper_message_id` 非空
  即子消息）。解析按真机 schema（`body.content`、sender 无名、毫秒时间戳）
  + 字段漂移防御回退；删除不存在的分页逻辑
- **排障性**：引用上下文三处失败日志 debug → warn（默认 INFO 级可见——
  本次根因排查难即难在静默）；/doctor 对照表补「群聊消息另需
  im:message.group_msg」

## [1.28.0] — 2026-09-27

> **v13 路线收官批**（docs/CODE_REVIEW_v13.md 迭代路线全部交付）：安全模型
> 深化 + 产品跃迁（ACP 泛化/群上下文/Bitable）+ 运维故事（backup/日志轮转/
> 供应链）+ 结构还债（ConvState/platform 拆分）。全仓 812 tests / 0 failed、
> clippy 零警告。

### Added
- **agent 状态目录最小权限化（默认开）**：claude-cli per-run 注入
  `--settings` deny 规则（Read/Edit/Write/Glob/Grep × 状态目录，双斜杠
  绝对路径 + 字面/canonicalize 双形态 + profile 双根）——提示注入后的
  agent 不再能直接读 `~/.imagent/imagent.db`（威胁模型第一层技术缓解，
  SECURITY.md 已实现化）
- **ACP 生态泛化（最大架构杠杆）**：`agent = "acp"` + `acp_command` 接入
  任意 ACP agent（三处 claude 存储假设抽 AcpStorage trait——ghost 预检/
  本机扫描/导出）——IM 审批闭环覆盖面 2 → N 后端；claude-acp 逐字节不变
- **群聊上下文注入**：群 @bot 自动带最近 N 条群消息（缺省 10）作前置
  上下文——群协作场景 agent 获得群记忆（Slack 线程上下文的飞书等价物）
- **Bitable 数据面**：`bitable_list_fields` / `bitable_append_row` 两 MCP
  工具（复用 imagent mcp server + socket 新 kind）——巡检结果/台账等结构化
  产出直写多维表格
- **/doctor 安全自检六项**：凭据形态/webhook 暴露面/共享工作区/权限×能力
  错配/护栏水位/DB·媒体体积——部署风险一条命令可见
- **/tasks 轮次面板 + 消费侧三指标**：channel_depth gauge / patch 时延 /
  合帧字节 histogram（消费端背压的先行信号，v13 P1 整类问题的观测面）
- **imagent backup**：VACUUM INTO 一致性快照 + config 副本 + MANIFEST
  （sha256/恢复步骤/keyring 提示），保留 10 份自动清理，允许运行中备份
- **macOS 日志轮转**：daemon.log copytruncate（50MB 阈值/保留 5 份，
  env 可调）——launchd 持 fd 的机制约束与丢日志窗口如实文档化
- **云文档评论链路**：回复锚定评论者本人（此前锚最后评论者，答非所问线程）
  + 划词引用片段注入（agent 知道用户在评论文档哪一段）

### Fixed
- **ACP 审批阻塞 dispatch loop**：审批等待（最长 900s）经 cx.spawn 移出
  SDK dispatch loop——通知不再积压；同轮多审批由串行变并行
- **codex 每轮消息全目录扫描**：rollout 文件名内嵌 thread uuid，O(1)
  定位（数月使用后轮次启动延迟线性劣化的问题消除）；两扫描器同 mtime
  排序加决胜键（/resume 列表不再漂移）
- **gemini delta:true 碎化**：final_text 不再按碎片空行分隔
- **read_line_capped 双副本 + 存量 bug**：抽 core::lineio 单一来源；超长行
  「读到换行再丢」（残段不再被当新行误解析）；顺带修「单块内含换行的整行
  绕过上限」的原有 bug；mcp.rs 两处 stdin 裸读行补 8MB 上限（64KB 会误杀
  大工具入参的合法审批请求）

### Changed
- **rusqlite 0.31 → 0.40.2（供应链）**：bundled SQLite 3.45.0 → 3.53.2，
  业务 API 零变更；dependabot（weekly）承接版本提醒，季度人工核对
  libsqlite3-sys；/doctor 增 SQLite 版本行
- **feishu platform.rs 拆分**：4890 行 → platform/ 六模块（drain/ask/
  outbox/state/testutil）；drain 单事件解析最坏 14 次 → 恒 2 次
  （event_type 精确分派）；12 处错误码提取收编结构化 FeishuApiError
  （SDK Display 串匹配降为兜底）
- **Dispatcher ConvState 单表收敛**：10 个 per-conv 独立 map 合一
  （LRU cap 512 + running/排队/挂审批豁免矩阵）——锁序注释纪律与话题群
  map 慢泄漏（P3-5）随之消除；10 步迁移每步全量测试

## [1.27.0] — 2026-09-27

> **v13 深度审查修复批**（docs/CODE_REVIEW_v13.md：四路对抗深审，4 P1 +
> 9 P2）：吞吐面/威胁模型补审发现的系统性问题集中修复 + 威胁模型文档。
> 全仓 739 tests / 0 failed、clippy 零警告。

### ⚠️ 行为变更
- **自动压缩默认关闭**：`model_context_window_tokens` 与
  `auto_compact_threshold_tokens` 缺省均改为 0（此前 1M/120k）——网关
  token 口径与 CLI 估算存在偏差，误压缩丢上下文细节的代价高于收益；
  80k 水位提示卡一并移除。需要者显式声明开启（比例/绝对双档保留）
- **max_concurrent_rounds = 4（新缺省）**：全局并发护栏（0=不限）——多群
  /cron 齐点/webhook 风暴下 N 个 agent 子进程无上限并发的时代结束
- **webhook 非 loopback 无 secret 拒绝启动**（对齐 metrics 端点口径）

### Fixed
- **P1 卡片节流钉死消费速率**：500ms 节流睡眠此前发生在 chunk 消费路径，
  claude-acp 的 delta 级流被钉死 ~2 条/秒，长轮可拖到 agent_timeout 报废
  ——CardSession 重构为常驻 patcher 任务（消费方只置脏+唤醒，零阻塞）
- **P1 `<at>` 注入第 4 洞**：`md_element_anchored` 绕过 v1.26 转义收口
  （managed 流式卡初始帧 md_body 承载用户原始 prompt 前 60 字）——收口
  补齐，`sender_anchor_line` 声明为唯一合法 `<at>` 构造点
- **P1 ACP 忽略 allowed_tools 静默分叉**：`Backend` trait 新增
  `supports_tool_allowlist` 能力位，启动/SIGHUP//perm 三点位告警（此前
  两个 FullLoop 后端间安全配置静默失效，仅 debug log）
- **P1 webhook 无重放防护**：两层防护——签名去重 LRU（默认启用，同字节
  重放必命中 409）+ opt-in 时间戳协议（`X-Imagent-Timestamp` + 签名覆盖
  `ts.body`）；配 `replay_window_secs` 未配 secret 直接拒启
- **P2 命令按钮私聊免检 sender**：卡片转发 = 跨会话注入（B 点击即可在
  A 的私聊会话执行 /stop /new /again）——改全形态校验对齐询问类
- **P2 cancel 文案伪装用户回答**：ask_via_im 终端提问在被 /stop 波及时
  收到「cancelled（…）」当作用户答复继续推理——cancelled 哨兵 + 终端侧
  回 Err
- **P2 recv 主循环内联平台调用**：审批收尾（审计/卡片收敛/提示）spawn
  化——飞书 429/token 刷新期间全平台入站停摆 30s+ 的队头阻塞残余
- **P2 审批发起者锚定贯通文本路径**：群内白名单成员打 "y" 代批他人
  触发的危险操作——PendingAsk 存发起者，非发起者拒绝（admin 可代批）
- **P2 正常完成路径 stderr 挂起**：孙进程持有 stderr 写端时 run 挂到
  空闲看门狗（20min）+ fd 泄漏——5s 超时 abort 读取端（cancel/超时路径
  本有 killpg 兜底，本项补齐唯一漏网的 happy path）
- **P2 非卡片平台 ACP delta 刷屏**：逐条 send_text 打爆 QPS——400ms
  合帧缓冲（中断路径缓冲文本必达）
- P3 批：/stop 拦截批次表情恒挂 👀、/compact 中断裸泄 JoinError、
  降级卡终止按钮无发起者编码、撤回双缺形态伪造非法 conv、卡片回调日志
  全量落盘（截断 400）、deny/allow × 非闭环后端无执行点提示

### Added
- **威胁模型与边界文档**（SECURITY.md）：「agent = 同 uid 宿主用户」定位
  为显式信任边界——提示注入场景 5 条残留路径、单人 vs 多人群部署风险
  分级、缓解清单
- **飞书群聊上下文注入**：群 @bot 自动拉最近 N 条群消息（缺省 10）作
  前置上下文（跳 bot/截断/正序；fail-soft）——群协作场景 agent 获得
  群记忆
- **云文档评论链路补全**：回复锚定评论者本人（此前锚「最后评论者」，
  回答落错线程）+ 划词引用片段注入（agent 知道用户在评论文档哪一段）
- **引用卡片转录**：引用/合并转发聊天记录里的 bot 回复卡可追问
  （card_text_transcript 抽卡片文本正文）
- **消费侧可观测**：`imagent_running_rounds` / `imagent_round_queue_depth`
  gauge（Drop guard 防取消泄漏）；/status 在飞明细含全局上限
- **能力面告警贯通**：/perm 回执与启动日志可见「该档位在此后端无执行点
  / 不支持 allowed_tools 收敛」——能力协商矩阵补齐反向象限

### Changed
- ACP UsageUpdate 语义勘误（used = 轮末最后一次请求的完整上下文规模，
  真机双调用探针验证）
- 文档单一事实源修缮：ARCHITECTURE 补 cron/webhook/outbox/排队持久化/
  崩溃恢复/housekeeping 六子系统（schema v9→v15）、README/CLAUDE.md
  版本漂移修正、删误提交垃圾文件

## [1.26.0] — 2026-09-14

> **可诊断性 + 能力面 + 质量护城河批次**：/doctor 权限自检、/mcp 热管理、
> 命令排队回执、/status 明细、md_element 收口、事件回放测试基建。
> 全仓 693 tests / 0 failed、clippy 零警告。

### Added
- **/doctor 平台权限自检**：tenant token → bot 能力 → 消息读权限三级探测，
  错误形态翻译成可行动指引（含「开通后须发布版本」提醒）+ 功能↔权限
  对照表——权限类静默失败（引用/合并转发收不到）一次 /doctor 定位
- **/mcp 热管理**：`/mcp add <名> <url> · list · rm`——agent 的 MCP
  servers IM 内一句话扩展（store 持久化 + backend 热更，下一轮生效、
  重启不丢；与 config 文件源合并；admin 门槛）——加数据库/浏览器等
  tool server 不必手编 JSON 重启
- **命令排队回执**：任务在飞时 /new //resume //switch //compact 先回
  「已排队」提示——此前无回执静默等锁
- **/status 在飞明细**：每个会话的任务摘要 + 运行时长 + 本会话标记
- **事件回放测试基建**：真实事件 fixture（引用回复/合并转发/私聊文本）
  → 解析管线断言——字段形态假设前移到 CI（v1.25.2 教训的护城河）

### Changed
- md_element/sized/anchored 构造收口：markdown 元素唯一出口（转义+掩码
  内建），24 处裸构造迁移——`<at>` 注入防线三次人肉审出遗漏的结构性根治

## [1.25.2] — 2026-09-13

> **引用会话记录修复**（真机反馈）：引用合并转发消息（聊天记录卡片）
> 整链失效 + 私聊引用未覆盖。

### Fixed
- **引用合并转发消息时 agent 收不到会话记录**：被引用对象是
  merged_forward 类型（本体 content 为占位符）——此前该类型直接放弃
  （quoted_context_text 只认 text/post），现补全链路：再调子消息接口
  拉全量 → 复用合并转发转录 → 作为引用上下文注入（截 1500 字）
- **私聊引用回复未覆盖**：peek 只认群消息（chat_type == group）——新增
  peek_reply_parent 不限会话形态，群「回复即定向」语义保持不变
- 引用图片/文件/卡片等类型时给类型占位（`[图片]`/`[interactive]`——
  agent 至少知道引用的是什么，不再静默放弃）

## [1.25.1] — 2026-09-09

> **真机修复**：两处用户可见缺陷（水位提示失效 + webhook 轮整卡拒收）。

### Fixed
- **水位提示在比例档下每轮误报**：80k 硬阈是 120k 窗口时代遗留，「80k~
  阈值之间提示」的条件在 1M×0.8 比例档下 86k 也触发（每轮噪音）。改为
  **仅自动压缩关闭档**提醒；且从污染 agent 回复正文改为独立命令卡（带
  /compact 按钮），per-conv 1h 去重
- **webhook/cron 合成消息轮次整卡被飞书拒收**（降级纯文本）：发起者
  `<at>` 标注未校验 sender 形态，`webhook:ci` 等非 open_id 直接拼进 at
  标签触发 100290 "invalid user resource"——sender_anchor_line 只对
  `ou_` 前缀渲染，合成来源跳过标注行

## [1.25.0] — 2026-09-09

> **交互深化批次**（竞品对标后聚焦飞书-Claude Code 链路）：引用消息作
> 上下文、/cron //queue 卡片化带按钮、/last 回看、/help 折叠分组、工具
> 类型图标。全仓 687 tests / 0 failed、clippy 零警告。

### Added
- **引用消息作上下文**：群聊「回复引用 + @bot 追问」时拉被引用消息正文
  进 prompt（前置引用块，截 500 字）——Slack 线程上下文的飞书等价物；
  短文本守卫防破坏 y/n 审批路由；fail-soft（需 im:message:readonly）
- **/last 回看上一轮**：最近成功轮的任务摘要+结论+耗时/成本（附再跑/
  导出按钮）——长会话翻旧结论不再滚屏或全量 /export
- **/cron list 卡片化**：每行「暂停/恢复」toggle + 「删除」危险钮（自带
  二次确认）——enable/disable/rm 命令终于有按钮入口
- **/queue 卡片化**：前 9 条各带「丢弃」按钮（配对行布局）
- **/help 折叠面板分组**：30+ 命令收纳为 🚀 常用（展开）+ 六组折叠面板
  （collapsible_panel 复用；纯文本平台平铺紧凑形态）
- 终态 footer 补完成时刻（✅ 已完成 · 30m · $0.012 · 14:32）

### Changed
- 工具行加类型图标：📖 Read / ✏️ Edit / ⚡ Bash / 🔍 Grep / 🌐 WebFetch /
  📋 Task*·Todo / 🔌 mcp__* / 🔧 其他（卡片/文本两形态）
- 配对行按钮约定泛化：一行可配多枚（使用/删除/暂停/恢复/丢弃）

## [1.24.0] — 2026-09-08

> **飞书卡片交互与美化批次**（三批 12 项）：成功终态快捷动作、审批到达
> 即加急、任务摘要可辨认、移动端适配。全仓 686 tests / 0 failed。
> 能力边界内实现（managed 卡 element PATCH 只能动 markdown；note/action/
> tag 组件 V2 已废弃——真机校准约束均在注释留档）。

### Added
- **成功终态卡快捷动作**：「🔁 再跑一次」（/again）+「📄 导出会话」按钮
  行——完成后的自然动作此前只能手打命令（失败卡早有三键）
- **审批/问题卡到达即加急**（urgent_app 弹通知，`feishu_urgent_on_ask`
  缺省开，免打扰时段跳过）——长任务挂后台时第一时间看到审批请求，而非
  等 permission_ask_timeout 超时 auto-deny
- **任务摘要可辨认**：OutboundCard.task_digest（首条 prompt 摘要）——
  Running 首帧与卡片 summary 显示「🧠 处理中：修复登录页…」，聊天列表
  预览/回到旧卡一眼认出是哪个任务
- **进群欢迎命令卡**：按钮可点（📖 命令帮助 / ✅ 放行本群），替代一段
  纯文本墙（卡片失败回落文本→outbox 兜底）
- **终态 config.summary**：Done 带结论首行（截 50 字）——会话列表/通知
  预览可辨认完成的是什么（此前显示默认文本）
- **/sessions 切换按钮**：前 9 条各带「切换 <名称>」——配对行双列布局
  （与 /resume 接管按钮同款），手机端告别四列表格
- checklist 进度条：`📋 计划 ▓▓▓░░░░░░░ 1/3`

### Changed
- /retry /again /doctor /export /help 按钮有效期 24h→7 天（value 带
  ttl；带状态上下文的 /ws use 等维持 24h）——失败卡重试按钮隔天不再
  「已过期」白丢一次重试
- /audit 卡片平台从四列表格统一为逐条列表（窄屏挤压修复）
- 截断标注从字节改行数（「中间约 N 行已省略」）

## [1.23.0] — 2026-09-08

> **交互体验批次**（v12 复审产品方向 Top5 全落地）：会话记忆可辨认、
> allow-set 可见性、指令复用、审批等待可视化、说话人归属贯通。
> 全仓 684 tests / 0 failed、clippy 零警告。

### Added
- **会话记忆可辨认**（store v15）：session_history 增 first_prompt 列
  （COALESCE 语义：已有值不覆盖、NULL 回填）——纯 IM 使用的会话在
  /resume 列表此前只剩 id 前缀无法辨认，现在全量有摘要；`/export [n]`
  按序号导任意历史会话；`/sessions` 表格化（名称/时间/内容）
- **allow-set 可见性**：`/perm list` 展示本会话「始终允许」清单 +
  `/perm revoke <工具>` 单项撤销（持续授权不再黑箱）；「♾️ 本次会话
  始终允许」按钮挂二次确认
- **指令复用**：成功轮 prompt 落 `last_success_prompt`（与失败轮分键），
  `/again` 再跑最近成功指令——巡检/日报类不必手打全文；/help 与未知
  命令提示动态列出已配置的 shortcuts
- **审批等待可视化**：CardPhase 增 WaitingApproval（footer「⏳ 等待审批
  中」）；chunk 循环 30s 心跳节拍——静默期 footer 时长持续走动，卡片
  不再冻结成「卡死」假象（空闲判定语义不变，D3 审批豁免保持）
- **说话人归属贯通**：InboundMessage 增 sender_name（飞书 contact API
  懒解析缓存，缺权限 fail-soft 回退 open_id 短版）；群 conv steering
  注入带【名字】（此前排队有归属、转向没有）；merge_batch 标注从裸
  open_id 换可解析名字；发起者锚定轮次首条消息（Platform 增
  note_round_initiator）——A 发起任务后 B 插话不再连坐审批按钮点击权

## [1.22.1] — 2026-09-08

> **v12 复审修复批次**（docs/CODE_REVIEW_v12.md）：v1.21/v1.22 新代码对抗
> 复审 + 盲区补审，24 项修复（含 1 项 v1.21 引入的方向性回归）。
> 全仓 680 tests / 0 failed、clippy 零警告。

### Fixed
- **P1 崩溃恢复 last_prompt 保护方向反了**（v1.21 引入）：实现成「存在即
  不覆盖」从未比时间戳——轮次串行下崩溃轮必然更新，常见场景整体禁用
  崩溃恢复且 /retry 指向更旧 prompt（副作用指令重跑风险）；真比较 at +
  回归锚测试
- **P1 card.rs `<at>` 注入收口遗漏**（第三次同类）：多题卡题面、/resume
  「内容」列（用户原文）、未配对行、heading、已记录选择回显、tool_name
  六出口全部补 escape_lt/mask_emails
- **撤 WS 无事件看门狗**（v1.22 引入的有害冗余）：核实 openlark SDK 自带
  120s 心跳超时已覆盖静默黑洞，看门狗判据是业务 payload——低流量部署的
  健康连接曾被每 30min 误杀
- /cron enable 重置 next_run（停用期陈旧值曾致立即补跑）+ 权限判任务
  归属；/resume 接管清 session allow-set（「始终允许」不再跨会话延续）
- token_refresh_waiters 指标 Drop guard 化（future 取消泄漏）；GitHub
  事件必要字段缺失即 Skip；wecom subscribe ack 必须携带 errcode；ilink
  游标读失败即停（空游标可触发大批重放）；setup EOF 优雅退出 + 覆盖前
  备份；service plist/unit 模板转义
- P3 批：outbox 失败事务化、/health 接 outbox_pending、ACP SessionStarted
  超时 warn、inject 锁后复查、令牌桶补 send_media/send_command_card、
  permission 计数清理、ilink persist_media 原子 0600 + 出站媒体上限等

## [1.22.0] — 2026-09-04

> **运维托付批次**（v11 复审路线图五连）：webhook 防护套件 + GitHub 原生
> 事件、发送侧 outbox 持久化重试、/model 全后端覆盖 + codex 任务面板、
> 入站管道四指标、conv_states 精确 LRU。产品从「能用」推向「可托付」。
> 全仓 679 tests / 0 failed、clippy 零警告。

### Added
- **webhook 防护套件**：`[[webhook]]` 增可选 `secret`（HMAC-SHA256 验签，
  GitHub `X-Hub-Signature-256` 协议同款，常数时间比较，不符 401）与 `rps`
  （令牌桶限速，缺省 10/s，超限 429）——公网/隧道部署下 token 泄漏不再
  等于可伪造事件
- **GitHub 原生事件**：带 `X-GitHub-Event` 头的请求自动解析为可读摘要注入
  （workflow_run 终态 / push 提交列表 / issues / 评论 / PR 含 merged 🎉 /
  ping）；中间态与未识别事件 202+ignored（raw JSON 不再灌给 agent）
- **发送侧 outbox 持久化重试**（store v14）：drain 提示类消息（deny/过期/
  欢迎/不支持类型）发送失败落盘，后台泵 10s tick 指数退避重发（15s→1h，
  上限 16 次）——HTTP 分区期间被扣下的提示恢复后仍可见
- **per-conv 发送令牌桶**（`feishu_send_rps`，缺省 5/s）：send_text/send_card
  创建路径先取名额（等待上限 2s）——把「挨 429 再被动退避」翻转为「主动
  不触发 429」
- **/model 全后端覆盖**：codex（`exec -m`）/ gemini（`-m`）实现模型选择，
  与 claude 系同走 `/model [名称|default]`（切换需管理员）
- **codex 任务面板**：`todo_list` 事件解析 items[]{id,text,status} 映射
  TodoList——流式卡获得与 claude 同款任务清单展示
- **入站管道四指标**：`imagent_feishu_drain_event_seconds`（单事件时延
  histogram）/ `ws_payload_backlog`（channel 积压）/ `pump_pending`（泵深度，
  inc/dec 配对）/ `token_refresh_waiters`（刷新等待人数）——v11 复审确认的
  三类停摆（drain 队头阻塞/媒体队头阻塞/token 故障）的先行信号

### Changed
- conv_states 精确 LRU：增 `last_touched`，housekeeping 超上限按活跃时刻
  排序驱逐（评论会话/挂起审批豁免不变）——活跃会话锚点不再被粗上限驱逐
  误伤
- `/cron` 失权自动停用配套新增 `/cron enable|disable <id>`；停用任务列表
  标注恢复指引

## [1.21.0] — 2026-09-04

> **v1.20 复审修复批次**（docs/CODE_REVIEW_v11.md）：新功能（webhook/cron/
> ACP 窗口学习/崩溃恢复）与既有机制的集成缝隙集中修复——4 类 P1 全清，
> 共 26 项。全仓 672 tests / 0 failed、clippy 零警告。

### Fixed
- **P1 /stop 死队列**：批窗口期 /stop 拦截批次后空队列 entry 悬挂，本会话
  后续消息永久滞留（只入队不执行）直到重启——改走自然退出路径并加回归
  测试
- **P1 cron/webhook 被 steering 劫持**：合成消息此前被 `try_send` 灌进在飞
  无关轮次的 stdin（独立轮次语义破坏 + 注入无持久化、轮收尾即丢）；
  `InboundMessage` 增 `no_steer` 标记，cron/webhook 一律独立轮次
- **P1 ACP 永久毒化**：initialize 握手 / LoadSession / NewSession /
  SessionStarted 阶段无超时——agent 子进程僵死时连接永久挂起、8 槽位占满
  即全局拒绝服务；各阶段超时（60s/30s）后自愈断连并回真实错误
- **P1 store 成本双计**：run_stats/audit 的 INSERT+轮转 DELETE 非幂等 +
  BUSY 重放双记——per-sender 日预算虚高误拒；包单事务后重放幂等
- **feishu P1 三连**：send_media 读前无大小预检（OOM 风险）；drain 循环
  内联 await 提示发送（HTTP 分区时全平台入站队头阻塞 30s+）；WS 连接
  静默黑洞永不重连（新增 30min 无事件看门狗）
- webhook 启动时序：replay/recover 前置到 accept 之前（启动窗口双执行/
  崩溃轮误判归零）；停机期注入改 503 + server 随停机优雅关停（假 202 修复）
- cron 失权治理：会话 deny 后任务自动停用 + 一次性通知（此前 p2p 每分钟
  任务 = 每天 1440 条引导 DM）；新增 `/cron enable|disable` 手动启停
- 窗口自学习护栏（区间外学习值丢弃）；自动压缩失败 1h 退避；排队上限
  告警 per-conv 去重；崩溃恢复不覆盖更近的 last_prompt；inflight 清除
  失败留痕
- ACP try_lock 失败静默丢文本/UsageUpdate（cost 基线 + 窗口学习丢失）
- token 刷新失败 5s 负缓存；WS Ok() 快速返回不再重置退避（重连循环）；
  housekeeping 驱逐兜底 clear；card_seqs/card_footers 上限；BOT_SENT
  锁中毒恢复
- prompt argv 100KB 预检（E2BIG 可读化）；非 control 路径 child.wait
  10s 超时

### Changed
- env 白名单：`ANTHROPIC_AUTH_TOKEN` + 代理/证书 9 键（HTTP(S)_PROXY/
  NO_PROXY/SSL_CERT_*）；CLI 另增 `GH_TOKEN`/`GITHUB_TOKEN` 透传
  （/cron 拉 gh 查 CI 场景）
- store v13 迁移：run_stats `(sender, ts)` 索引（日限额闸门免全表扫）

## [1.20.0] — 2026-09-06

> **事件驱动跃迁**：Webhook 入站（头牌）+ ACP 窗口自学习 + 崩溃轮次恢复
> + compact 卡片化 + /cron 停机补跑。产品从「你打字时刻」延伸到「你不打字
> 的时刻」——CI 失败、监控告警等外部事件直接进会话驱动 agent。全仓 670
> tests / 0 failed、clippy 零警告。

### Added
- **Webhook 入站**：`webhook_addr` + `[[webhook]]`（token/conv/name），
  `POST /hook/<token>` 注入指定会话——与手打消息同权走鉴权/审批管线
  （token ≥16 字符校验 + 会话白名单门，无旁路）；body ≤64KB，JSON
  text 字段优先；消息带【name】来源前缀
- **ACP 窗口自学习**：`UsageUpdate.size`（真实模型窗口）经
  RunOutcome.usage.context_window 上抛，比例档阈值动态重算——200k 模型
  零配置防溢出；绝对值档/关闭尊重显式配置不覆盖；SIGHUP 重置回 config
- **崩溃轮次恢复**：轮首落 `inflight_prompt` 标记、正常收尾清除；重启
  扫描残留转 `/retry` 数据源并通知会话一键续跑
- **/cron 停机补跑**：`cron_catchup = one(缺省)|off|all`——all 逐周期
  补跑上限 3 条（标注 i/n，DST 正确计数），off 陈旧到期只重排

### Changed
- 自动/手动 compact 通知与摘要改命令卡（+/stats 快捷按钮；纯文本平台
  trait 降级）——消除 400 字纯文本突兀（冒烟实测反馈）

## [1.19.2] — 2026-09-06

> **CI 修复 + 依赖批次**。v1.19.1 的 CI（非 Release 产物）因 clippy 平台
> 差异红：`local_offset_secs` 的 `c_long as i64` 在 CI 64 位 unix 被判
> `unnecessary_cast`（本地 macOS 同版本 clippy 不报，无法本地拦截）——
> 函数级定点豁免修复；顺带收口 5 项 dependabot 依赖升级（每步本地全量
> 验证：clippy 零警告 + 664 tests 全绿）。

### Fixed
- CI clippy：`local_offset_secs` 的 c_long 转换定点豁免（显式 cast 保留
  32 位平台正确性；表达式属性未稳定，豁免上移函数级）。

### Changed
- 依赖升级：async-trait 0.1.92、dirs 6.0、base64 0.23（树内传递依赖暂存
  双版本）、ecb 0.2（block-padding 0.4 + hybrid-array；ilink AES-ECB
  往返测试全过）、toml 1.1（spec 1.1.0；config 解析测试全过）。
- CI workflow：actions/checkout v4 → v7（9 处）。

## [1.19.1] — 2026-09-06

> **README 全量重写**（对齐 v1.19 现状）。无代码变更；二进制与 v1.19.0
> 行为一致，仅随版本号重编。

### Changed
- **README 重写**：特性清单补齐 /cron、排队持久化（崩溃不丢）、自动压缩
  比例档（窗口 80%）、群媒体回复即定向、/queue 与 /cron 命令表、
  「始终允许」会话级 allow-set、超长输出补发语义；配置示例新增用量护栏
  三键（含 200k 模型显式声明提示）；路线表从 v1.0.0 时代更新至 v1.19
  （v1.8-v1.10 四轮 review / v1.18 / v1.19 各阶段）；service 章节标注
  v1.19.0 起的 0600/退出码/诚实报错改进；文档索引指向 ARCHITECTURE /
  FEISHU_DESIGN / CODE_REVIEW_v10。

## [1.19.0] — 2026-09-06

> **深度 review 双批修复（30 + 12 项）+ intake 结构性解耦 + 排队消息持久化
> + 两项大重构（update_card 状态机化 / ConvState 收敛）+ 自动压缩比例档**。
> 真机冒烟 A1-A6 通过（流式卡/审批/下沉/超长补发/GC/重连）；store 线性迁移
> v12；全仓 664 tests / 0 failed、clippy 零警告。复审记录见
> `docs/CODE_REVIEW_v10.md`（含功能挖掘路线图）。

### Added
- **自动压缩比例档**：`model_context_window_tokens`（缺省 1M）×
  `auto_compact_window_ratio`（缺省 0.8）——水位达模型窗口 80% 才压缩，
  替代按 200k 窗口校准的 120k 绝对默认（大窗模型过早压缩丢细节）；
  阈值 SIGHUP 热改；`/status` 水位百分比随生效阈值动态。
- **排队消息持久化**（store v12 `queued_messages`）：入队先落行、取批/撤回/
  `/queue drop`/`/stop all` 按 rowid 精确删行、崩溃重启经 handle() 重放——
  批处理 + steering 队列不再无声丢失；`/cron list` 显示已停用任务；cron
  表达式无解自动停用时通知会话。
- **housekeeping 后台巡检**（24h）：媒体目录 7 天 GC + per-conv 状态表
  选择性上限驱逐（评论会话/挂起审批豁免）。

### Changed
- **事件 intake 与媒体 IO 解耦**（feishu）：媒体下载/语音转写/合并转发拉取
  spawn 出 drain 串行循环，per-conv 顺序泵保序——单 conv 慢媒体不再阻塞其它
  会话的消息与审批回调。
- **update_card 状态机化**：四层自愈收敛为显式 `PatchOutcome` 管线
  （Delivered/HandleLost/Minimized/Failed），300317 序列重置改 CAS。
- **ConvState 收敛**：9 张 per-conv 表（发起者/评论锚/回复锚/最近入站/话题
  活跃/卡片尾巴/审批 note/复用槽/下沉标记）合为单表单结构，锁纪律与淘汰
  只做一次。
- **agent 子进程策略统一**：CLI/ACP env 白名单与值校验单一事实来源
  （`core::agent_process`）。
- **ACP cost 基线提升 backend 级**（空闲回收不丢，per-sender 预算不误拒）；
  幽灵会话预检降级 NewSession；连接错误不再吞（真实原因入错误消息）。

### Fixed
- v9 遗留全清（R1-R15）：终态最小卡不吞错（触发纯文本补发）、热切 deny 后
  审批卡不可绕、淘汰哨兵三路径收敛、`escape_lt` 跳过代码块、JSON 形态
  ACP 命令等。
- /stop 双竞态（启动空窗水位复查 + 收尾期三态回执）、引用回复不再劫持审批、
  看门狗豁免预算化、事件去重 24h 窗（防断连重投重复跑 agent）、飞书
  token single-flight、媒体下载/ffmpeg/上传超时与上限、`switch_named_session`
  丢 task_todos 列、cron DST 漏跑、dispatcher 异常退出码非 0（systemd
  `Restart=on-failure` 生效）、service 单元 0600 + 安装失败不谎报、SIGHUP
  热载 admin_senders、SIGTERM 二次强退等——完整清单见
  `docs/CODE_REVIEW_v10.md` §一。

## [1.18.0] — 2026-09-03

> **/cron 定时任务（头牌）+ 群媒体回复即定向 + 转向回执上卡**。全仓 653
> tests / 0 failed、clippy 零警告；store 线性迁移 v11（真库升级验证通过）。

### Added
- **`/cron` 定时任务**：`/cron add <分 时 日 月 周> <指令>`（本地时区，支持
  `*` / `*/n` / 范围 / 列表，Vixie dom/dow OR 语义）、`/cron list`、
  `/cron rm <id>`（限创建者或管理员；每会话上限 20 条）。纯 rust cron 引擎
  （civil 日期算法 + libc 本地时区/DST，零新增依赖）；store v11 `cron_jobs`
  表持久化；调度器 30s tick，**触发前先重排** next_run（防长轮次执行期重复
  入队），停机期间错过的到期首个 tick 触发一次后顺延、不补跑。到期消息经
  正常 handle 管线注入——白名单/会话域/审批链与手打消息完全同权。
- **群媒体「回复即定向」**：群里回复（引用）bot 消息发出的图片/文件视为
  显式定向，豁免 require_mention——手机端纯图片无法携带 @（此前群媒体实际
  不可达）。实现：client 层 bot 已发消息账本（256 条 FIFO，三个发送函数
  成功时零侵入记账）+ 群回复 parent 命中判定。白名单/会话域门禁不变，
  与 @ 等权。
- **转向回执上卡**：steering 注入后流式卡 footer 显示「📥 已注入 N 条运行
  中消息」（轮次结束清零，与排队提示同框）——消除 👀 表情回执过于隐蔽导致
  的「消息丢了」误判（真机两次复现）。

## [1.17.2] — 2026-09-03

> **AUQ 自由输入（对齐 CLI 自定义回答）+ steering 时代口径修正 + 上下文水位
> 修复**。真机三轮验证（四问混合表单 / 运行中转向被动复验 / 快捷命令展开）。

### Added
- **AskUserQuestion 每题自由输入框**：多题单卡的每题下拉/多选下附输入框
  （CardKit 2.0 input，name=`ask_opt_{i}_free`），填写则**优先于**选项、原文
  进入用户选择消息（对齐 CLI 原生自定义回答）。真机载荷校准三点：free 值为
  普通字符串、未填回空串、未选的 select 键整体缺席。
- **card.action.trigger 原始载荷 debug 日志**：卡片回调排障入口（形态已用
  真机载荷校准，debug 级零生产成本）。

### Fixed
- **AUQ 自由输入整题漏传**：回调侧题号只从选项键收集，用户**只用自由输入**
  作答的题（选项键缺席 form_value）整题被跳过——真机四问混合测试只回传两
  题。修复：题号从 `ask_opt_{i}` 与 `ask_opt_{i}_free` 两类键并集收集，仅有
  free 的题照样入列；真机载荷原样固化为回归用例。
- **上下文水位严重低估**：CLI 的 `usage.input_tokens` 缓存命中时只计非缓存
  部分（真机：多轮 resume 会话仅 182 tok）——水位改为 `input + cache_read`，
  /status 展示与 W2-5 自动压缩阈值距离双双恢复准确。
- **转向与排队回执同打 ⏳ 无法区分**：steering 注入消息回执改 👀（处理中），
  真排队才 ⏳；/help 尾注同步 steering 时代口径（文字实时转入当轮、媒体走
  排队）。

## [1.17.1] — 2026-09-02

### Fixed
- **话题/评论线程内的 AskUserQuestion 仍降级审批卡**（v1.17.0 真机验证发现）：
  问题卡渲染判定只存在于主时间线分支，话题分支（reply API 路径）与评论/文本
  降级仍走审批卡裸显 JSON——真机复现：话题内 4 问测试收到"回复 y 允许"审批
  文本。修复：`is_question` 判定前移至分支之前，话题分支复用问题卡；文本降级
  新增 `questions_as_text` 人读列表（`回复 ask:题=答案`）。附真机输入回归测试。

## [1.17.0] — 2026-09-02

> **steering 运行中转向（头牌）+ 审计修复七项 + AskUserQuestion 多问题单卡 +
> /queue + 快捷命令**。全部协议行为经本地 CLI 实测校准（转向交付时序/审批
> 优先/多消息合并/多答案回传四项实验）。640 tests / 0 failed。

### Added
- **steering（运行中转向）**：agent 运行期间到达的文本消息不再排队等下一轮
  ——经 stdin（stream-json user 行）**注入当轮**，CLI 在下个工具边界交付并
  改道（实验校准：不打断轮次、审批挂起期间扣住不插队、连发多条自动合并，
  无需自家防抖）。架构：stdin 重构为专职写入 task（控制响应+转向两路汇合），
  `Backend::run` 新增 steer 通道参数 + `supports_steering` 能力声明（claude-cli
  control 通道支持；MCP 通道/ACP/其他后端回落排队旧行为）；running 注册表从
  裸 AbortHandle 扩为 `{abort, steer}`。媒体消息仍排队。
- **AskUserQuestion 多问题单卡一次提交**：原只渲染第一问（"依次询问"假设
  错——CLI 一次 control 交互=整个工具调用，无逐题机制）。现在全部问题渲染
  进一张表单卡（每题 select/checkbox + 选项描述小字），一次提交经
  deny+message 回传全部选择（`用户选择：题=答案；…`，多答案格式已校准）。
- **/queue [drop n]**：排队消息从黑盒变可观测/可操控——列出内容+发送者+
  摘要；选择性丢弃（仅自己的或 admin）。
- **快捷命令（config `shortcuts`）**：`/name` → prompt 模板（`$args` 占位），
  例 `deploy = "跑 ./deploy.sh 并汇报 $args"`。走完整 agent 分派路径
  （鉴权/批处理/steering），SIGHUP 热重载。
- **上下文水位可视化**：每轮落库 `usage.input_tokens` 水位，/status 展示
  「上下文 X tok（阈值 Y，Z%）」——距自动压缩的余量一目了然。

### Fixed
- **后台通知轮 Final 覆盖主答案**（P0-1）：`origin.kind=task-notification` 的
  result 不再整体覆盖 `final_text`（其内容经 Text chunk 已按 B9 追加；覆盖
  会让裸通知文本成为最终回复）。
- **ACP 成本记账虚高**（P0-2）：UsageUpdate 是会话累计水位，原每轮整段落库
  → run_stats 求和严重虚高（per-sender 日上限失效）。现按基线差值记**本轮
  增量**（换会话/重连首轮保守整段）。CLI 路径「取最后非 None」经实测证明
  正确（total_cost_usd 本就是会话累计），不动。
- **成本上限绕过**（P0-3）：检查从轮首（只查批次首 sender——超限用户把消息
  排进他人批次即可绕过）挪到入队闸门**逐消息**检查，覆盖 handle//retry/排队
  全部入口。
- **/stop 生效窗口**（P0-4）：批窗口等待与 take_batch→注册间隙（typing/store/
  转录推导多段 await）内查无在飞句柄、拦不住即将起跑的轮。runner 持 conv 锁
  贯穿全程——try_lock 失败即设停止标记，runner 循环起跑前拦截（60s 过期防
  stray /stop 误杀后续轮）。
- **/retry 数据源重做**（P0-5）：内存 map（重启丢、每轮覆盖——失败卡按钮
  点按时重放的可能已是新一批）→ store 持久化，**仅失败轮写入**：重启不丢、
  成功轮不覆盖、失败卡永远指向失败那轮。
- **/stop 与 steering 语义冲突**（P0-6）：缺省 /stop 是「中断+自动续跑」，
  却仍清「始终允许」→ 续跑轮重复弹审批。现仅 `/stop all`（硬停）收回授权；
  顺带修参数大小写敏感。
- **session id 字节切片 panic**（P0-7）：三处 `&id[..n]` 遇多字节字符边界
  直接 panic，改 `chars().take()`。
- **AskUserQuestion 截断降级**：多题+描述 JSON 超 2000 字符被截断且 `…`
  后缀破坏 JSON → 问题卡解析失败降级成审批卡裸显 JSON。问题路径上限放大
  到 8000。
- **转录回放阻塞 async 线程**：TaskList 预热冷启动的 jsonl 回放下放
  spawn_blocking。

## [1.16.0] — 2026-09-02

> **TaskList 预热 + 体验收尾**：会话级任务快照持久化 + 轮首播种 + 转录冷启动
> 兜底，待办面板从「轮内」升级为「会话级」；审批等待放宽至 15 分钟；平台
> 日志分流与话题域提示。真机验证：跨轮播种翻转、/resume 转录推导（部署后
> 零 TaskCreate 而新群快照含完整历史任务——回放指纹）。634 tests / 0 failed。

### Added
- **TaskList 预热（会话级任务快照持久化 + 轮首播种）**：Task\* 待办面板此前
  是轮内的——新一轮不显示历史任务、跨轮 TaskUpdate 按真实 id 匹配不到，
  除非 agent 碰巧调 TaskList。现在：①`sessions` 新列 `task_todos`
  （SCHEMA_V10）存每会话最近一份全量快照（含真实任务 id），轮末随会话行
  落库；②轮首经 `Backend::run` 新参数 `initial_todos` 播种给读循环累积器
  ——卡片开局即显示遗留任务、跨轮 Update 命中种子 id；③冷启动兜底（快照
  为 NULL：/resume 的电脑端会话 / 升级首轮 / 上轮中断）回放
  `~/.claude/projects` 转录推导终态并回写，此后永远走 DB 快路径；④任务
  语义收敛为 `TaskTodosState` 状态机——在线读循环与转录回放同一实现，
  杜绝两处漂移。/new 删行连带清快照；换绑会话（/resume、/switch）置空走
  冷启动。TodoWrite/ACP 无 id 路径不受影响（TodoItem.id 可选）。

### Changed
- **审批等待默认放宽**：`permission_ask_timeout_secs` 300 → **900（15 分钟）**
  ——/stats 真机实测审批 timeout 占 16%（25 次里 4 次），IM 异步场景 5 分钟
  常来不及批。900 < 总超时 3600，D8 校验天然满足。

### Fixed
- **平台事件兜底日志分流**：策略过滤的正常群消息（未@）与表情回执此前记
  WARN「无法解析/非目标事件」——大量正常流量误导排障视线。现按事件类型
  分流：receive_v1（未过准入）与 reaction 回执降 DEBUG，真正未知类型才
  保留 WARN。
- **入群欢迎语 / /help 补会话规则提示**：点消息「回复」进话题 = 开独立
  会话（不共享上下文/待办）；群主时间线直接 @ = 续同一会话——真机踩过
  （话题里找不到主会话的任务库）。

## [1.15.1] — 2026-09-01

> **真机校准第四轮收口**：后台子任务通知看门狗 keepalive、Task\* 待办面板
> 双死路修复、默认超时预算放宽、出站文件上传 234001。全部经飞书真机逐项
> 验证（V1/V2/V3/P2 四组，含边界与回归）。631 tests / 0 failed。

### Added
- **后台子任务完成通知（不中断等待）**：claude 2.x 派后台子 agent 后，主
  agent 输出结论时任务未完——旧实现此刻终止进程组，后台任务被连坐杀掉、
  结果永远丢失。现在读循环检测 `background_tasks_changed` 的活跃计数：
  Final 到达但仍有活跃后台任务时不终止，继续在同一 stdout 上接收每个任务
  的完成通知轮（`origin.kind=task-notification`），全部完成才收尾。前台子
  agent 不进计数、不触发等待（V3 真机验证：Agent 工具 0 次误判）。

### Fixed
  可能长时间无输出（系统事件不产 chunk），dispatch 层看门狗会在
  agent_idle_timeout 后终止本轮——通知永远等不到。现在在
  background_tasks_changed 与带活跃任务的 Final 到达时发空 Thought chunk
  喂狗（不进正文/卡片，仅重置 idle 计时）。V2 真机双路验证：存活侧
  （180s 窗口 + 100s 静默）存活收通知；终止侧（60s 窗口）精确 61s 超时。
- **`/export`（及 `/file` 出站文件）上传必败 234001**：上传接口 `file_type`
  合法枚举仅 opus/mp4/pdf/doc/xls/ppt/**stream**，通用文件应用 stream；原值
  `"file"` 不在枚举内，飞书报 Invalid request param（P2 真机首测即中）。
- **Task\* 面板支持 `status=deleted` 删行（真机实测语义）**：TaskUpdate 的
  `status: "deleted"` 会把任务从 CLI 权威视图移除（实测 TaskList 不再列出），
  增量映射原先把未知状态回落 Pending——现在同步删行；删除不存在的 id 为
  no-op。模型可据此清理会话内历史任务（如「把 #1–#3 删掉」）。
- **Task\* 待办面板状态永不翻转（V3 真机发现，双重死路）**：① claude 流式
  tool_result 事件**不带工具名**（解析层恒产出空串），而读循环的 TaskCreate
  结果回填臂 / TaskList 权威快照臂按 `tool == "..."` 匹配——永不命中，真实
  任务 id 永不回填，TaskUpdate 按 id 匹配不到（面板 0/N 卡死）；②
  `pending_task_lists` 记账写在 `apply_task_tool(...)` 返回真值的分支内，而
  该函数对 TaskList 恒返回假——记账不可达，整表替换也永不触发。修复：两臂
  改按 tool_use id 配对（map 键本就源自对应 ToolUse，无歧义）；TaskList
  记账独立于 applied。新增走真实读循环的回归测试（结果事件空工具名形态，
  旧代码下必红——此前单测直接构造带工具名的事件绕过了解析层，漏检根因）。

### Changed
- **默认超时预算放宽（适配长程任务）**：`agent_timeout_secs` 默认 0（关闭）→
  **3600（1 小时）**——单轮硬上限；`agent_idle_timeout_secs` 默认 300 →
  **1200（20 分钟）**。动机：单次长工具执行（大构建/全量测试）与后台子任务
  静默等待都是合法的 >5 分钟静默场景，旧默认会误杀（后台任务被进程组连坐）。
  会话级 `/timeout`、全局 `/config agent_idle_timeout_secs` 逃生通道不变。
  ⚠️ 升级注意：默认总超时非 0 后 D8 校验随之生效——存量配置若显式设
  `permission_ask_timeout_secs ≥ 3600` 且未配 `agent_timeout_secs`，启动会被拒
  （按提示调大总超时或显式 `agent_timeout_secs = 0` 关闭）。

## [1.14.0] — 2026-08-29

> **飞书 × Claude 交互通道深度迭代（v3）+ 真机校准第一轮**：对照业界实现
> （Claude Code 原生 steering/Slack 集成/OpenClaw/claude-code-telegram）review
> 后的四波 18 项，随后真机冒烟校准 9 项修复（下「Fixed（真机校准）」）。
> 616 tests / 0 failed。

### Added（W1 快赢）
- **steering（对齐 Claude Code Esc 语义）**：`/stop` 缺省**保留排队消息**并自动
  转入下一轮——运行中发的补充/纠正消息不再被丢弃；`/stop all` 保持旧硬停语义。
- **`/model` 命令**：查看（白名单可用）/ 热切模型（admin 门槛，落审计）；
  claude-cli 附加 `--model`/`--fallback-model`，claude-acp 经 `ANTHROPIC_MODEL`
  env 注入；config `claude_model`/`claude_fallback_model`（SIGHUP 重载回基准）。
- **`--disallowedTools` 黑名单**（config `disallowed_tools`，与 allowed 独立）与
  **`--append-system-prompt` 人设注入**（config `append_system_prompt`）。
- **用户 MCP servers 合并**：config `mcp_config_path`（标准 .mcp.json）——生成
  的 mcp 配置并入用户 servers（给 agent 挂飞书工具等）；保留名 `imagent` 跳过；
  Off 档纯用户工具路径（无审批条目）。
- **batch_window 静默判停自适应**：连发未停继续等（3× 窗口、封顶 10s），单人
  单条消息路径与旧语义等价；`/audit` 收进命令分组与 /help。

### Added（W2 协议扩展）
- **thinking 透出**：`AgentChunk::Thought`（与正文分离）——CLI 解析 thinking 块、
  ACP `AgentThoughtChunk` 不再混正文；飞书卡片 Running 态底显最近 1 条、终态
  「💭 思考过程」段（最近 5 条）、整卡路径折叠面板；cot off 档不显。
- **任务清单（todo）**：`AgentChunk::TodoList`——CLI 特判 TodoWrite 工具入参、
  ACP `Plan` 通知映射；飞书卡片 checklist（`- [x]`/`- [ ]`/⏳ + 进度计数）置
  正文上方；纯文本平台最终回复附「📋 计划进度 n/m」。
- **tool_use_id 精确配对**：`AgentChunk` 的 ToolUse/ToolResult 带 id；并行同名
  调用不错配（无 id 后端回退按名配对）；ACP 的 ToolResult 工具名改回 title 首
  token（此前用 id 冒充，CLI/ACP 语义不一致）。
- **ACP 补齐**：`UsageUpdate`（会话累计水位/成本）并入 RunOutcome——ACP 恢复
  成本统计；`stopReason` → `stop_reason`（max_tokens/refusal 等给用户可读提示）；
  连接上限/空闲回收接 config（`acp_max_connections`/`acp_idle_recycle_secs`，
  清掉 acp.rs 遗留 TODO）。
- **自动 compact**：config `auto_compact_threshold_tokens`（默认 120k，0=关）——
  成功轮次水位超阈值自动走 /compact 管道（对齐 Claude Code auto-compact）；
  80k 文字提示在自动区间内不再重复。

### Added（W3 飞书特色）
- **语音输入（ASR）**：audio 消息经 message-resource 下载后走
  `speech_to_text/v1/file_recognize` 转写（60s 内语音条），文本以【语音】前缀
  进 prompt；config `feishu_asr_enabled`（默认 true；失败回退提示 fail-soft）。
  需后台申请语音识别权限；ogg 编码参数待真机校准。
- **表情回应快速审批**：订阅 `im.message.reaction.created_v1`——审批卡上回
  👍=允许 / 👎=拒绝；反查 pending 卡片锚定询问，群内校验操作者为发起者（防
  代批）；非审批卡 emoji 静默忽略。
- **失败快捷操作卡 + `/retry`**：失败/中断终态后（卡片平台）补发操作卡
  （🔁 重试本轮 / 🩺 自检 / 🆕 新会话）；`/retry` 重发最近一轮 prompt。
- **bot 进群欢迎**：`im.chat.member.bot.added_v1` → 欢迎语（含 /chat allow
  放行指引与 @ 用法）。
- **回复锚点精确化**：`send_typing`（core 每轮开始调用）作「轮次锚定」信号——
  本轮流式卡/回复锚定轮次发起消息，运行中他人新消息不再抢走 reply 锚。

### Added（W4 运营）
- **per-sender 成本上限**：store schema **v9**（run_stats 加 sender 列）；config
  `sender_daily_cost_limit_usd`（滚动 24h 窗口）——超限新轮次直接回执拒绝。
- **`/export` 会话导出**：当前会话 → 人读 Markdown 转录（claude 系；
  user/assistant 文本块成段）经文件消息回传。
- **媒体同名防覆盖**：同名文件落盘加序号后缀（-1、-2…）。

### Changed
- `/stop` 语义变更（见 steering）；`stream_body_md`/`stream_body_final` 改收
  `OutboundCard`（含 thoughts/todos 渲染）。
- `enqueue` 队列满回执经核对本就存在（上限分支回复丢弃说明），无行为变更。

### 事件订阅增量（飞书后台，均可选）
`im.message.reaction.created_v1`（表情审批）、`im.chat.member.bot.added_v1`
（进群欢迎）。

### Fixed（真机校准 2026-08-29）
- **语音转写三处错**：file_recognize 实为 JSON body（非 multipart）+ 路径少
  `/speech/` 段（旧路径 404 网关纯文本，resp.json 报无信息错误——改为先取
  原文再解析）+ format 仅收 pcm（语音条 ogg 经 ffmpeg 转 16k s16le；缺
  ffmpeg 报安装指引）；非 JSON 响应报状态码+片段。
- **审批卡 note 组件**：schema 2.0 已移除（230099/200861 整卡拒收降级纯文
  本）——改 markdown+notation 小字。
- **审批卡视觉**：Bash 代码块直出命令原文（去 pretty JSON 信封的转义噪声）；
  按钮三轮校准——允许 `primary_filled`/拒绝 `danger_filled` 等宽主行 + 始终
  允许独立整宽次级行（CardKit `primary` 实为蓝字描边）。
- **终态卡 tag 组件**：裸 `tag` 被 200621 拒收（结果下沉降级纯文本）——工具
  统计改 markdown 文本行；/resume 来源徽章同修。
- **审批卡跨轮复用隐形**：复用槽无时效，新询问 patch 到被顶离视口的历史卡
  （用户「卡住」直到催办）——收敛 60s 内才可复用。
- **表情回应事件字段全错**：离线按文档猜的 `operator_id`/`reaction.emoji_key`
  与实测 payload（`user_id.open_id`/`reaction_type.emoji_type` 顶层
  `message_id`）不符——点 👍 无反应。按实测重写 + 回归测试。
- **强提醒迁移卡片加急**：⏰ 催办/✅ 完成不再发 buzz 文本——`urgent_app`
  对会话最新卡发应用内加急（query 参数 snake_case `user_id_type`，实测），
  失败回退文本；催办同步 patch 审批卡倒计时行。
- **完成推送降噪**：含审批短轮次（<1min）不推；刚批准过（60s 内有决定）
  不推——用户显然在线，终态卡已含信息。
- **引用回复锚点兜底**：对非询问卡消息（如催办文本）引用回 OK 此前失效——
  单 pending 无歧义时兜底命中。
- **/stop 回执命令卡**：中断时「卡+文本+卡」三连割裂——回执改命令卡。

### 真机校准确认的租户侧前置（非代码）
语音识别 `speech_to_text:speech` 需后台开通并发版（免费版企业不支持，未开通
报 99991400 HTTP 400 形态）；`im.message.reaction.created_v1` 事件订阅已验
证生效；bot.added 事件 payload 待群场景校准。

## [1.15.0] — 2026-08-30

> canUseTool 控制通道（审批传输机制迁移，config 可切）+ code-review v8 全量修复（27 项）+ 真机校准第三轮。626 tests / 0 failed。

### Fixed（code-review v8）
- **H1** control 通道不感知 permission_mode（deny 可被审批卡绕过 / allow 退化 deny）——socket 侧 mode 闸门 + FullLoop 后端恒 bind。
- **H2** ACP 子进程全量继承环境（S-2 缺口）——`env -i` + 白名单前导。
- **H3** wecom 分片 `message_max_len≤3` 零前进死循环——clamp ≥4 + 启动校验。
- **M1/M6** 飞书 13 处裸 HTTP client（无超时、每请求新建）——共享 client（API 30s / 流式仅连接超时）+ SDK req_timeout。
- **M4** ACP 无 title 权限请求 fail-open——哨兵恒过审。
- **M5** WS 退避不因健康断连重置（例行踢连累计 30s 封顶）——存活 ≥60s 重置 1s。
- **M7** ACP 用户消息回显污染流式卡——忽略 UserMessageChunk。
- **L1-L17**（择要）：patch_managed 终态 map 泄漏 / pending 淘汰不收敛平台侧 / 排队⏳竞态残留 / 排队提示守卫写反 / /timeout 溢出与 batch_window 热改无上限 / ask 污染审批审计 / /cd 在 ACP 空闲窗不生效 / 卡片 `<at>` 注入 / md_body 无截断 O(n²) / instance.lock truncate 顺序 / export 无 0600 / ilink 下载 URL 未编码 / /model 注入 ACP 命令串 / metrics 非恒定时间比较 / socket_spawned CAS / always 死代码 / 询问卡 note 竞态。
- **M2**（评估未修）：ACP IO 无上限——SDK 无注入点，文档化 + follow-up。

### Fixed（真机校准第三轮 2026-08-30）
- **canUseTool 协议三处实测修正**：`--permission-prompt-tool stdio` 接线（缺省
  不传则 claude 直接拒绝未批工具、不发 control_request）；请求 payload 嵌套在
  `request` 键下；响应 request_id/决定嵌套在 `response` 内层。真机闭环验证通过。
- **control 通道终态悬挂两连修**：终态事件 break 只跳内层 for（外层读循环等
  EOF 而 stream-input 模式 claude 不退出）+ 超时 kill 只杀直接子进程（孙进程
  持 stderr 管道使收尾悬挂 3 分钟看门狗兜底）——假 claude 脚本本地复现定位。
- **取消审批卡复用**（每次询问发新卡）：跨轮复用曾致隐形审批、残留旧卡致点错。
- **卡片字节上限三连修**：卡片限制按字节计（字符截断形同虚设，24K 字符被
  200860 拒）——字节制头尾窗口（4KB+4KB）三渲染路径统一；终态 patch 超限
  失败时最小化终态卡兜底收敛（不再停「思考中」孤儿卡）。

### Added
- **`claude_permission_channel = "control" | "mcp"`（缺省 control）**：claude 审批
  传输通道切换。control = canUseTool 双工协议（Agent SDK 现行标准——prompt 经
  stdin user 消息投递、审批经 stdout `control_request` / stdin `control_response`，
  免 MCP 子进程/permission.sock 监听/每轮临时 mcp 配置三层机械件；决策经既有
  permission.sock 路由复用 IM 审批卡/👍/always/超时全套语义）；mcp = 旧
  `--permission-prompt-tool` legacy 机制（回退通道）。SIGHUP 热切，下一轮 agent
  即走新通道。未知 control_request subtype 回 error 响应防挂起；denial 带
  message 回传模型。注：stdin user 消息与 control_request 字段形态按 SDK 公开
  协议建模，待真机校准（有问题 config 切回 mcp 即可，零风险回退）。

## [1.14.1] — 2026-08-29

> 真机校准第二轮：bot 消息表情 + 流式卡终态折叠统一 + 修复。

### Added
- **bot 对用户消息发表情**：轮次开始打 OnIt（在做了）→ 终态翻 DONE（搞定）/
  CrossMark（失败/中断）——反馈直接落在用户的消息上，零新增消息（业界标配
  轻反馈闭环）。命令消息不打；emoji key 真机校准（OnIt/DONE/CrossMark，大小
  写敏感），现有 im:message 权限即可调用。

### Fixed
- **流式卡终态统一折叠布局**：此前 managed 流式卡终态把工具轨迹/思考过程
  内联展开（长卡），而结果下沉新卡是折叠面板——「有审批折叠、无审批长展开」
  的随机观感。终态统一整卡 patch 成折叠面板布局。
- **react_to_message 误落 inherent impl**：经 trait 对象调用到默认 no-op，
  表情全程静默不生效（no-op 无告警）。移入 Platform trait impl。

## [1.13.0] — 2026-08-28

### Added
- **合并转发聊天记录转录**：用户把聊天记录合并转发给 bot，网关自动调「查询合并转发消息列表」API 拉取子消息，转录为 `[发送者 时间] 内容` 文本块（前缀「（以下为用户转发的聊天记录）」）注入 agent——text 原文、post 复用既有转文本、image/sticker/emotion/media/interactive 给占位、嵌套合并转发标注不展开；8000 字符截断保护（尾部标注共 N 条中前 M 条）；拉取失败（权限/网络/过期）回可读提示不进 agent。此前该类消息只回「暂不支持」。注：依赖 im:message 读权限调 merge_forward 接口，字段形态待真机校准。

## [1.12.0] — 2026-08-28

> **飞书交互两波（v2）**：Wave A bug/代批安全/快赢/事件接入 12 项；Wave B 触达/群协作身份/恢复引导/运营数据 11 项 + 1 个表单 admin 门槛安全修复。585 tests / 0 failed。

### Fixed
- **post 富文本链接丢失**：`a` 节点渲染为 `[text](href)`、media/emotion 给占位——「帮我总结这个链接」不再答非所问。
- **审批卡倒计时硬编码**：接真实 `permission_ask_timeout_secs`（≥90s 显示分钟、否则秒），改配置后提示不再错误。
- **`message_max_len` 死配置**：飞书/企微分片上限与该配置取 min，三平台生效。

### Security
- **卡片转发代批封堵**：审批/问题按钮 value 补发起者 sender + ts，发起者校验**全形态生效**（原私聊 conv 跳过——私聊审批卡转发到任意群后，白名单成员可代批高危工具）；过期拒绝（24h）；deny/过期提示同时私聊回点击者（转发群内点击不再无反馈）。存量卡兼容放行。
- **`/config form` 表单绕过 admin 门槛**：表单提交路径原在 admin 校验之前，白名单用户可热改全局配置（reply_mode/cot_detail/require_mention）——移入门槛之后，非 admin 提交被拒且配置不变。

### Added
- **触达**：审批等待过半 buzz 加急提醒（只提醒一次，文案带剩余时间与工具名）；长任务（>5min 或发生过询问）完成 buzz 短通知（`✅ 任务完成 · 12m30s · $0.012`）；`quiet_hours` 免打扰时段（时段内加急降级普通消息）；终态 footer 带总时长。
- **事件接入**：消息撤回 `recalled_v1`（排队消息按 id 移除，在飞任务提示可 /stop）；bot 被移出群 `bot.deleted_v1`（自动摘会话白名单 + 通知管理员）；机器人菜单 `menu_v6` → /help（后台可配「使用说明」菜单）。
- **群协作身份**：群回复 @ 发起者（初始卡/下沉卡锚点行）；群最终回复引用发起消息（reply API，失败回退新消息）；`/config cot <off|brief|detailed|default>` per-conv COT 档位（白名单可用，无需 admin）；话题免 @ 窗口可配（`feishu_thread_active_window_secs`）。
- **恢复引导**：「继续」类短指令在无可续接会话时前置提示（/resume 引导）；input>80k 完成回复追加 /compact 建议；workdir 失效启动 warn + 轮次前预检（不存在直接回指引，不启动 agent）；失败终态卡附 /doctor 自检引导。
- **运营数据**：审批决定审计带等待时长（waited_secs）与超时事件；`/stats` 新增审批分组（近 7 天 N 次 · allow/deny/timeout/always 占比 · 平均响应时长）。
- **onboarding**：`stranger_p2p_hint`（默认开）——私聊未授权回引导（含 sender id 与 /allow 用法），不再纯静默。

### Changed
- 合并转发/表情包/视频消息回「暂不支持」提示（原静默丢弃）。
- 全角斜杠命令容错（`／help` 归一为 `/help`，中文输入法高频误输入不再白烧一轮 agent 调用）。

## [1.11.1] — 2026-08-28

### Security
- **移除传递依赖 protobuf 2.28（RUSTSEC-2024-0437，递归崩溃漏洞）**：`prometheus` 关闭默认 protobuf 导出器特性（我们只用文本格式指标），漏洞依赖整体移出依赖树；`cargo audit` 漏洞清零（剩余 1 条为配置中已放行的 event-listener unsound 告警，与本次无关）。

## [1.11.0] — 2026-08-28

> **飞书专项两波**：Wave A 功能 bug 修复 + 群聊安全隔离 + 交互流 13 项；Wave B 卡片视觉美化 10 项（CardKit 2.0 组件升级）。544 tests / 0 failed。

### Fixed
- **云文档评论线程发图**：`send_media` 补评论分支——图片走评论回复 img 实体（文件暂明确报错），此前评论 conv 错把 comment 当 chat_id 发送必失败。
- **卡片被删除/撤回后自愈**：识别卡片不存在类错误码 → 清缓存、摘 live_cards 登记（终止 sweep 无限重试）、Running 期重发新卡（句柄换新），不再全程黑屏到终态。
- **流式 200850 超时二级兜底**：重开流式仍超时则关流式 + 全量 raw patch 继续更新。

### Security
- **审批/终止按钮校验点击者**：群 conv 下审批「允许/拒绝/始终允许」与「⏹ 终止」仅发起者本人可点，他人点击回「由 X 发起，仅其本人可答复」；私聊不校验。
- **命令按钮过期窗口**：所有命令按钮 value 带 24h 时间戳，过期点击拒绝；conv 强制 `feishu:` 前缀校验（旧卡残留/转发按钮不再可执行）。

### Changed
- **评论交互补全**：审批降级文案明确「回复 @bot y / @bot n」（此前照提示回 y 会因未 @ 被静默丢弃）；评论回复独立 3000 字节分片 +「（共 N 段）」；会话锚放宽到 file_token（同一文档后续评论延续上下文，comment_id 仅作回复目标，存量内嵌形态兼容）。
- **话题群近期活跃免 @**：话题 conv 30 分钟内有消息则豁免 require_mention（追问忘 @ 不再静默丢弃；普通群不豁免）。
- **入站文件原名落盘**：解析 file_name 按原名+原扩展名保存（路径穿越净化），图片不再硬编码 .jpg。
- **语音/分享名片反馈**：不再静默丢弃，回「暂不支持」提示。
- **流式 patch 429 丢帧策略**：Running 期限流丢弃本帧下个节流窗再发（不再原地重试阻塞主循环），footer 丢帧回滚缓存；终态 429 仍走文本兜底。
- **footer 预填缓存**：初始「🧠 思考中…」预填去重缓存，省一次重复 patch。

### Added（视觉美化，CardKit 2.0）
- **终态 header 主题色**：成功绿 / 失败红 / 中断灰——回滚会话时成败一眼可辨（整卡路径）。
- **note 提示条**：审批倒计时、排队提示、掩码警示改原生 note 组件（浅底色分层，不再被正文淹没）。
- **tag 胶囊墙**：终态工具统计 `Bash×5 · Read×3` 胶囊化；/resume 来源徽章（💻/📱）tag 化。
- **markdown 表格**：/resume /ws /stats /audit 列表表格化（列对齐可扫读；纯文本平台不受影响）。
- **column_set 双列**：/resume /ws 每行「信息 | 操作按钮」4:1 对齐，压缩纵向高度。
- **长正文分段**：正文与工具统计间 `---` + 「工具轨迹」小标题；面板边框随终态着色（Running 蓝 / 完成 灰 / 出错 红）。
- **图标与按钮精修**：☕ 改 ⋯、superseded 改 🔁、始终允许改 ♾️；primary「允许」去 emoji（蓝底已高亮）；/help 分组元素化（组名 heading 独立，不再一整块 400 字符）。
- 注：note/tag/表格等 CardKit 字段未真机验证，均保留 markdown 降级并标注「待真机校准」。

## [1.10.0] — 2026-08-27

> **三波合批**：安全/正确性修复（SIGHUP 绕过、ACP fail-open、P10 锁内 await 等）+ 交互体验全面优化（错误文案、命令容错、卡片信息架构）+ 产品功能（token 成本统计、notify_via_im、审批记忆、/stats /audit）。523 tests / 0 failed。

### Security
- **SIGHUP 热重载补能力校验**：`reload_permission_mode` 与启动期 /perm 同口径——闭环档 × 非 FullLoop 后端拒绝热切，堵住 v1.9.0 启动 fail-closed 的旁路。
- **ACP 审批集 fail-open 修复**：tool_name 改取 ACP title 首词（`"Bash git status"` → `"Bash"`），`approval_tools` 在 ACP 后端恢复命中，不再全部自动放行。
- **启动期 socket bind 失败 fail-closed**：闭环档位下审批 socket bind 失败拒绝启动（原为静默继续、闭环死亡）。
- **凭据加密升级 `enc:v2:`**：PBKDF2 100k→600k 且迭代数嵌入 payload（后续调参无需换格式）；GCM 加 AAD 绑定 `platform:account_id`（防密文挪行错配）；v1 兼容读取；惰性迁移 CAS 化（防并发 lost-update）。
- **ACP hook pending 泄漏**：Drop guard 自动 cancel，run 被 cancel/超时不再残留误导性 pending。

### Added
- **token 成本统计**：三 backend 的 usage/cost 数据不再丢弃——`CliEvent::Usage` 事件层 + `RunOutcome.usage` + store `run_stats` 表（轮转 10000 条）+ `/stats [today|7d|all]` 命令（轮次/tokens/成本，全局+本会话）+ 成功终态 footer 附成本（`✅ 已完成 · $0.012`）+ Prometheus token/cost 指标。
- **notify_via_im MCP 工具**：单向通知（不占 pending、不等回复）——终端 agent「跑完了叫一声」场景补全；socket 协议新增 `kind:"notify"`。
- **审批记忆（会话级始终允许）**：审批卡新增「🔓 本次会话始终允许」按钮 / 文本回复 `always`——同会话同工具不再重复询问；/new /stop 清空；审批决定（allow/deny/always）落 audit_log。
- **`/audit [n]` 命令**：消费既有 audit_log，默认最近 10 条（admin 门槛）。
- **ACP 连接上限可配**：`with_conn_limits(max, idle)` builder（默认 8/10min 不变，待接 config）。

### Changed
- **失败文案人可读化**：backend 失败统一模板（摘要 + 可否续接 + 建议），`(done, session=xxx)` 改「（任务已完成，未返回文本）」，空闲超时时长人可读（「3 分钟」），审批超时明确告知「已自动拒绝，任务将被中断」。
- **未知命令模糊匹配**：编辑距离 ≤2 建议（「未知命令 /halp，你是想找 /help 吗」）+ 分组竖排命令表。
- **飞书卡片信息架构**：终态附完整工具明细（managed 正文全量引用行 + 降级/下沉卡折叠面板全量罗列）；审批卡 note 显示具体超时（「将在 5 分钟后自动拒绝」）、过期按钮点击回「已过期」反馈、详情截断加提示；问题卡 >4 选项走表单下拉、多选走 checkbox 表单；流式节流尾帧 flush（末个 ⏳ 必翻 ✅）；Running footer 附运行时长；下沉 stub 正文加终态状态词；danger 命令按钮二次确认弹窗；邮箱掩码处加「原命令可直接执行」提示。
- **wecom 交互诚实化**：媒体发送明确报错（原「✅ 已发送」实为 no-op）；长文本 4000 字节分片（`(i/n)` 编号，UTF-8 边界安全）。
- **store 加固**：事务 BUSY 重试前防御性 rollback（修复重试失效与连接毒化）；退避 sleep 不再持锁；`set_passphrase` 过滤空口令；keyring 迁移回写失败降级返回明文。
- **杂项 UX**：`/resume` 序号选中不再错位、`/switch` 空参列已有会话、`/sessions` 出错有回复、/stop 后纯文本平台补「⏹ 本轮已被中断」、发现模式引导按 admin 实际状态、排队摘要按 40 字符截断、超 7 天相对时间不再回退裸时间戳。
- **架构债清理**：A1 `/switch` 接 store 原子事务 API；A3 `ReplyHint::ILink` 泛化为 `ContextToken`；`Backend` trait 增默认 `shutdown()`，main 退出时显式调用（ACP 子进程即时回收）。

### Fixed
- **P10 锁内 await 网络 IO**：`enqueue_or_become_runner` 在 queues 锁内调飞书 API 造成跨会话队头阻塞——hint 推送移出临界区；取批/停止的 hint 清理移进同一临界区（防提示丢失）。
- **ACP LoadSession/NewSession 错误不再被吞**：真实原因写回 run 响应；持锁跨 30s await 修复；僵尸连接防御性即时清理。
- **send_text 最终失败重试一次**（原完全静默、消息石沉大海）。

### Engineering
- **CI 补 tag 触发 + release 前置 test job**（原 tag 发布全程不跑测试）。
- **fuzz 新增 wecom_frame_parse target**（入站帧解析攻击面）。
- **CLAUDE.md 重写**（修正 P3 时代漂移）、README 披露平台能力边界（wecom 无群聊/媒体、卡片仅飞书）、SECURITY.md 补加密与鉴权机制说明。

## [1.9.1] — 2026-08-27

> agent 总超时语义修正：默认关闭墙钟总预算，防挂死完全由空闲看门狗承担——持续流式输出的长任务不再在 600s 被硬杀。

### Changed
- **`agent_timeout_secs` 默认 0（关闭）**：原默认 600s 的总超时是墙钟预算，与 agent 是否活跃无关，长任务（重构、大量工具调用、慢模型）即使持续输出也会被误杀终止。防挂死职责已由空闲看门狗（`agent_idle_timeout_secs`，默认 300s 连续无输出才杀）更准确地覆盖，总超时降级为可选硬上限（设正数即启用）。涉及主轮 runner 与 `/compact` 两条路径；`/config` 展示文案同步。存量部署若 config.toml 显式写了 `agent_timeout_secs = 600` 仍按原值生效（重启后生效）。
- **D8 校验条件化**：`permission_ask_timeout_secs < agent_timeout_secs` 约束仅在总超时非 0 时生效；`agent_timeout_secs = 0` 由非法值变为合法的「关闭」语义。

## [1.9.0] — 2026-08-27

> **CODE_REVIEW v7 迭代批**（详见 `docs/CODE_REVIEW_v7.md` 第四节）：权限审批闭环跨后端统一、ACP per-conv 连接（P5-14）、凭据应用层加密等 12 项，新增约 25 个单测。

### Added
- **权限能力协商（B3）**：`Backend` trait 新增 `PermissionCapability`（FullLoop/NativeOnly/Unsupported）；闭环类档位（ask/auto-claude）× 非 FullLoop 后端**启动 fail-closed 拒绝**（不再静默忽略权限模式）；`/perm` 热切同口径校验；codex=Unsupported（exec 模式无原生 approval，注释附依据）、gemini=NativeOnly，日志输出能力矩阵。
- **ACP 完整 IM 审批闭环（B3）**：`session/request_permission` 接入 PermissionRouter——审批卡进 IM、y/n/超时 deny，与 claude-cli 同体验；`allowed_tools` 以能力矩阵显式呈现。
- **Ask 档热切补起 socket（D12）**：`/perm ask`/auto 热切换后惰性 spawn 审批 socket（幂等，bind 失败可重试），不再要求重启。
- **ACP per-conv 连接（B2，P5-14）**：单条全局连接重构为按会话连接 map——多会话并发不再互相阻塞（head-of-line blocking 消除），单会话取消/超时不再殃及其他会话；并发上限 8、空闲 10 分钟回收、shutdown 全量清理；含 in-process 假 agent 的并发/隔离测试。
- **凭据应用层加密（S3）**：设置 `IMAGENT_PASSPHRASE` 后，keyring 不可用时凭据以 AES-256-GCM + PBKDF2-SHA256(100k 迭代) 加密落盘（`enc:v1:` 版本化格式，随机 salt+nonce）；读取兼容 keyring/加密/明文三形态，存量明文惰性迁移为加密形态；未设 passphrase 的明文回退日志升级为 error（headless 不阻断）。

### Security
- **`/metrics` `/health` 鉴权（S7）**：新增 `IMAGENT_HTTP_TOKEN` Bearer 鉴权（不匹配 401）；**非 loopback 绑定且未配 token 时拒绝启动**（fail-closed）。

### Changed
- **ilink 熔断器修复（P1）**：双锁合单锁；reset 语义改为衰减（连续 threshold 次成功才清窗）——「限流一次→成功一次」的锯齿模式下熔断可正常触发。
- **WS 重连退避加 jitter（P1）**：feishu/wecom 重连退避 ±20% 随机抖动，防多实例同步重连风暴。
- **SQLite 写路径 busy 重试（P4）**：20 个写路径统一 `blocking_with_retry` 指数退避（50ms×2 至 2s、最多 5 次），高并发写不再直接 SQLITE_BUSY 报错。

### Fixed
- **codex 幽灵会话预检（B11）**：resume 前校验 `~/.codex/sessions` 存在性，失效 thread id 弃用续接、按新会话处理，不再反复 resume 失败毒化循环（gemini 无本机存储，维持纯 IM 历史）。
- **gemini 超长 prompt fail-fast（B13）**：>64KB prompt 启动前即拒绝并给可读错误（此前撞 ARG_MAX 得到不可理解的 spawn 失败）。
- **飞书 card_action 去重回退 key 改内容哈希（P3）**：与 v1.7.1 消息/评论回退同语义，前缀相同的不同按钮不再误判/漏判。

## [1.8.0] — 2026-08-27

> P10 排队可见性：设计原则「状态上卡，不上消息流」——运行中入队的消息不再静默，排队状态实时显示在流式卡 footer 与审批卡上，会话消息流保持干净（只有用户消息与 agent 产出）。

### Added
- **排队状态上流式卡 footer（P10-①②）**：任务运行中收到新消息，footer 实时变为 `🧰 正在调用工具… · 📥 排队 2 条，最新：「别用 npm…」`——计数随入队跳动（随 chunk 节流刷新），最新一条内容 40 字截断预览（纯媒体给「（图片/文件）」占位）。入队即被看见，不再需要单独的确认消息；取批转入处理后归零；/stop 一并清零。核心为 `OutboundCard.queued_hint`（平台无关，仅卡平台渲染；wecom/ilink/text 模式维持现状——它们已有 typing/流式文本体现活跃）。
- **审批等待 × 排队联动（P10-③）**：当前轮卡在等审批、又有新消息排队时（流式卡最静默的窗口——无 chunk、footer 不动），审批卡的 note 行**推送重渲染**为 `⏳ 等待你审批 · 后面还排着 N 条消息`（按 AskRender 记录的原渲染输入重画整卡，按钮 value 不变；note 缓存去重，计数不变不重画）。直接命中「没注意到审批卡导致消息堆积」的场景。
- **合并保留说话人（P10-④）**：批内出现多个不同发送者（群聊多人）时，合并 prompt 各段加 `【sender】` 标注——agent 能区分谁说了哪句，修复群聊多人合并不再丢失归属；单人连发不加标注（零噪音）。纯文本平台同样生效。


## [1.7.1] — 2026-08-27

> **CODE_REVIEW v7 缺陷修复批**（详见 `docs/CODE_REVIEW_v7.md`）：安全收紧 6 项 + 调度正确性 11 项 + backend 正确性 8 项，含新增约 12 个针对性单测。

### Security
- **审批回复鉴权收紧（S1）**：`can_route_permission_reply` 由「sender 白名单 OR 会话白名单」收紧为「sender 白名单 OR admin」——群被 `/chat` 放行后，普通群成员不再能以 "y" 批准高危工具请求。
- **空管理员不再放权（S2，行为变更）**：`admin_senders` 为空时不再「全员管理员」，IM 内管理命令一律拒绝并附配置引导；启动期 warn 提示。**依赖旧「空=全员可」语义的部署需显式配置 `admin_senders`。**
- **飞书去重回退 key 改内容哈希（S4）**：事件缺 id 时不再用 `receive_id + 文本长度`——等长不同消息不再被误判重复吞掉，重放窗口同步消除；评论事件同理。
- **飞书发送幂等（S5）**：所有出站消息在重试循环外生成 uuid 作飞书幂等键，429/超时重试不再产生重复消息。
- **workdir 黑名单补齐（S6）**：新增 `/private`、`/var/tmp`、`/private/tmp`、`/private/var/tmp` 等 canonicalize 等价敏感根，堵住 `/cd /private` 类绕过。
- **wecom 探针 URL 校验（S8）**：`probe_credentials` 复用 `validate_ws_url`（wss 任意 host、ws 仅 loopback），secret 不再可能发往明文非预期地址。

### Fixed
- **backend 失败路径清理权限 pending（D1）**：backend 出错 / 取消 / 空闲超时 / panic 均会 cancel 本会话全部 pending 并收敛卡片——「agent 已死但 pending 挂满、期间消息持续被吞成 deny」消除。
- **审批等待期不再吞自由文本（D2）**：自由文本仅明确命中 y/n 词表且无多 pending 歧义时才作为审批决定消费；否则走正常消息路径，并 60s 去重提示「存在待审批项」。
- **看门狗豁免收窄（D3）**：pending 区分 Permission/Ask 来源，终端 ask_via_im（超时可至 24h）不再无限豁免 IM 会话空闲看门狗。
- **shutdown 改 `CancellationToken`（D4）**：消除 `notify_waiters` 非持久信号的丢失窗口。
- **审批卡竞态（D5）**：先 register 占位、发卡后回填 card_msg_id，极早点按钮不再把按钮消息当 prompt 跑 agent。
- **`/stop` 原子 cancel（D6）/ `/resume` 缓存按 (conv, sender) 隔离 + 600s TTL（D7）/ `permission_ask_timeout < agent_timeout` 启动强制校验（D8）** 及卡片节流、指标污染、非 unix 锁报错四个小项（D9-D11）。
- **读行忙循环（B1）**：区分「单行超长跳行」与真实 IO 错误（后者终止读取），ACP/各 backend 不再可能无限空转。
- **ACP 不丢事件（B4）**：`try_send` 改 `timeout(30s, send().await)`，通道满不再静默丢文本/工具事件。
- **进程组清理（B5）**：unix 下 `process_group(0)` + killpg，孙进程（MCP server / 长跑 shell）不再泄漏。
- **mcp json 随 profile 隔离（B6）**：目录改用 `imagent_home()`，多 profile 不再互删配置。
- **并行工具调用全量收集（B7）/ claude 中间文本推流（B8）/ final_text 多消息拼接（B9）/ codex 顶层 error 透出（B10）**。

## [1.7.0] — 2026-08-27

> P9 交互第二批（一二档快赢 + /config 表单卡）：流式卡终止按钮、邮箱掩码防租户审计 400、hr/flow 视觉细化、/ws 删除钮、空产出占位、`/config` 下拉表单卡。

### Added
- **流式卡 ⏹ 终止按钮**：Running 卡底部常驻 danger「⏹ 终止」，点击回调注入 `/stop`（imagent_cmd 机制，与手打命令同鉴权/分派）。managed 卡按钮不随终态移除（element PATCH 只能动 markdown，点击回「当前没有运行中的任务」，无害）；降级/话题路径整卡重渲染，终态自然消失。
- **`/config` 表单卡（P9-2）**：飞书 `/config` 无参时渲染 CardKit 表单——`form` + `select_static` 下拉（回复形态 / 工具过程展示 / 群消息须 @bot）+ 提交按钮；提交值经 `card.action.trigger` 的 `action.form_value` 回传（不在 `value`，lcab 同款校准），proto 侧按**键白名单**合成 `/config form k=v …` 走既有分派（admin 门槛不豁免）。不支持表单的平台 trait 默认降级纯文本（原当前值 + 用法）。`/config form k=v k=v` 文本命令也可直接用（多键一次应用、逐键回报）。
- **/ws 删除按钮**：每个命名工作空间「使用」（primary）+「删除」（danger）两钮（对标 lcab workspacesCard）。

### Changed
- **邮箱掩码防租户审计 400（P9-1）**：飞书租户开消息审计后，含裸邮箱的出站内容回 400（"contain sensitive data: EMAIL_ADDRESS"），流式卡**静默失败**（典型触发：git commit 的 Co-Authored-By 尾注）。渲染边界统一把 `@` 改写为 `[at]`（lcab mask-email 同款；刻意不用全角＠/零宽字符——中文审计归一化还原后会再次触发；点分 TLD 要求避开 npm scope/版本号/裸句柄）。覆盖：流式 body/终态、降级卡正文与工具面板、审批卡详情、问题卡、命令卡、全部出站文本（send_text）。
- **hr 分割线 + flow 按钮布局**：V2 卡片的 `hr`（lcab 生产验证）用于审批卡/问题卡/命令卡正文与按钮分隔；按钮组改 `flex_mode: "flow"` + `width: auto` 自适应布局（按内容宽度自动换行），替代此前每行 3 个等宽列。
- **空产出占位**：agent 零文本零工具时终态正文给「（未返回内容）」（空串 patch 组件可能被拒/显示空白）。


## [1.6.0] — 2026-08-27

> 卡片交互改版两连：**P8-1 视觉**（对标 lark-coding-agent-bridge）——工具行「裸 JSON 截断」→「状态图标 + 人可读摘要」、流式卡分阶段 footer、审批/问题/命令卡标题栏、命令文案分组；**P8-2 交互**——审批卡复用（顺序询问不再刷屏顶卡）+ 终态结果下沉（多轮审批后结论落在会话最下面，不再埋在第一张卡）；**P8-4 权限**——auto 档映射 Claude 原生 auto 权限模式（分类器自动放行 + 高危走 IM），新增 `backend_permission_mode` 通用透传配置。视觉层为对方项目生产验证过的 CardKit 2.0 字段集。

### Changed
- **工具调用智能摘要**：`tool_summary 把工具 input JSON 压成人可读单行（Bash 取 command、Read/Write/Edit 取 file_path、Grep 取 pattern in path、WebFetch 取 url、TodoWrite 计数；覆盖 codex 的 shell/read_file/apply_patch 命名；截断 JSON 解析失败回退压平原文）。所有展示面共用：流式卡片工具行、审批卡签名行、纯文本工具摘要（`🔧 工具调用：Bash — git status）。COT 截断档随之 Brief 40→80 / Detailed 200→240 字符。
- **工具状态跟踪（⏳/✅）**：`ToolResult` 不再被丢弃——同名最早未完成的调用翻成 ✅，卡片工具行实时反馈执行进度（工具结果内容仍不进 IM，防大段输出刷屏）。
- **流式卡分阶段 footer**：🧠 思考中… / 🧰 正在调用工具… / ✍️ 输出中…（按最近一次 chunk 类型翻转，patch 经 per-card 缓存去重，内容不变不发）；终态收敛 ✅ 已完成 / ❌ 出错 / ⏹ 已中断（/stop 单列，不再显示为出错）。
- **降级路径工具面板**（managed 创建失败/话题群）：lcab 同款折叠面板——蓝边框 + 圆角 + 内边距 + notation 小字号 + 展开箭头图标，正文为状态图标工具行列表；超 7 条只保留最近 5 行 + 「☕ … 前面还有 N 个」计数。
- **审批卡改版**：卡片级标题栏（🔐 权限审批，橙色主题）；正文 = 工具签名行（`**Bash** — git status）+ 参数代码块（Bash 用 bash 语言高亮，其余 pretty JSON）+ 超时提示 note 行；不再裸贴 JSON。文本降级路径同步用智能摘要。
- **问题卡/命令卡加标题栏**：❓ 需要你的输入（蓝）/ 命令卡标题进 header（蓝）；命令按钮支持 primary/danger 分层（`CardButton.style：/help 的 状态=primary、中断=danger，/ws 使用=primary，/resume 首个接管=primary，问题卡首选项=primary）。
- **命令文案重排**：/help 按 会话/目录与文件/权限与运行/状态与诊断/白名单与管理 五组 bullets（此前 26 条命令挤一段无分隔）；/status 字段行加图标（🤖 后端/💬 本会话/🔗 会话/📁 工作目录/🏃 全局在飞/⏱️ 运行时长）；/sessions 列表 bullets + 活动项「（当前）」标记（原 `*）。
- **流式终态工具统计**：`🔧 工具 N 次：Bash×2 · Read×3（含总次数，× 计数分隔）。

- **`permission_mode = "auto"` 映射 Claude 原生 auto 模式（P8-4）**：claude-cli 下 auto 不再解析为 `ask`（每个提示都进 IM），而是新运行时档 **auto-claude**——照挂 IM 审批闭环（高危提示进 IM），另透传 claude 2026 新出的 `--permission-mode auto`（独立分类器逐动作审查：安全操作自动放行，`curl|bash`/外发敏感数据/强推等高危动作才拦下）。零配置默认姿态 =「分类器自动放行 + 高危过审」，与 Claude Code 官方 auto 模式一致；显式 `ask` 仍全量进 IM。旧版 claude CLI（<2.1.228）不认 auto 静默回退 default（≈ask 档，降级安全）。
- **运行时适配（P8-4）**：auto-claude 为运行时专属档（配置面 serde 拒绝直写，仅由 auto 在 claude-cli 解析产生）；`needs_socket()` 统一 Ask 闭环类判定（dispatcher socket spawn / mcp 子进程 roundtrip / `/perm` 热切提示）；`/perm` 查看显示档位与说明；ACP 防御臂 fail-closed。

### Added
- **审批卡复用（P8-2）**：同一会话内**顺序到达**的询问（审批/AskUserQuestion）不再每条新发一张卡把流式卡顶离视口——收敛后的询问卡（已批准/已拒绝/已中断）保留为该会话的复用槽，下一个询问**原地 patch 成新询问**（按钮换绑新 request_id）。挂着未决询问时（并发审批）不认领槽、照旧另发新卡，多 pending 语义不变；复用 patch 失败自动降级发新卡；同卡重登记不再误判为「被新询问取代」。
- **终态结果下沉（P8-2）**：本轮发过询问卡（流式卡已被顶离阅读位置）时，终态把流式卡正文收成一行指针（`✅ 已完成 · 🔧 工具 N 次\n⬇️ 完整结果见下方消息），**完整结果另发一张新卡**落在会话最下面——多轮审批后结论不再埋在第一张卡里。managed/降级/话题群三路径均支持；重发失败上抛，由 core 的 P5-11 纯文本兜底补发全文（结论不丢）。未触发询问的普通轮次行为不变（结果仍在原流式卡）。

- **新配置 `backend_permission_mode`（后端原生权限模式透传，P8-4）**：claude-cli 映射 `--permission-mode`（default/manual | acceptEdits | plan | auto | dontAsk | bypassPermissions；manual 归一 default；未知值启动期报错）。缺省不写 = auto 档透传 `auto`、ask 档不透传；显式设置则两档都遵从。**通用键设计**：codex/gemini 后续接各自原生档（approval-policy / approval-mode）复用本键；暂不支持的后端启动 warn 并忽略（`Backend::supports_native_permission_mode`）。SIGHUP 热重载支持。

### Fixed
- **终态「完成」双行**（真机反馈）：managed 流式卡终态正文末尾与 md_footer 各渲染一次 `✅ 完成（v1.5.4 起即存在）。修正为**状态行统一由 footer 承载**：正文只保留内容（文本 + 工具统计 / 错误详情 / 中断说明），不再拼终态行；结果下沉的 stub 正文同样只留统计 + 指针。中断的错误前缀单列（`⏹ 已中断，不再套「❌ 出错：」）；降级路径 stub 卡补 footer 元素（与 managed 路径的 footer patch 等价）。

### 迁移与注意
- **auto 档语义变更（需重启进程）**：claude-cli 下 `permission_mode = "auto"` 从「同 ask（每个提示进 IM）」变为「透传 Claude 原生 auto 模式（分类器自动放行，高危进 IM）」——升级后审批卡会明显变少，属预期；要回到全量过审显式配 `permission_mode = "ask"`。需 claude CLI ≥ 2.1.228（旧版静默回退 default ≈ ask 档）。
- 卡片改版为纯展示层，无配置变更；重启即生效（install.sh 覆盖 + `imagent service install` 重启）。
- 真机待验证项：header/title 模板色、折叠面板 border/padding 字段、notation 字号在自建应用上的渲染（字段集与 lcab 生产一致，理论无风险；若审批卡发送失败会自动降级纯文本，不影响审批闭环）。

## [1.5.4] — 2026-08-26

### Added
- **`approval_tools` 审批集**：ask/auto→ask 模式下**只有**清单内工具走 IM 审批，其余权限请求直接放行（记日志 + 指标）——解决「全放开不安全、逐个配白名单太麻烦」：工具保持缺省全量，只点名需要过审的（如 `["Bash", "WebFetch", "mcp__*"]`，尾部 `*` 前缀匹配）。空 = 既有语义（全部过审）。SIGHUP 热重载支持；仅 claude-cli 生效（claude 自身默认放行的工具如 Read 不发起权限请求，不受影响）。

## [1.5.3] — 2026-08-25

> 缺省安全姿态重构：不写 `allowed_tools` = 全部工具；不写 `permission_mode` = `auto`（claude-cli 自动起 IM 审批闭环）——零配置即「能力全开 + 危险操作过审」。**两项均为缺省值语义变更，需重启进程生效（SIGHUP 不足以重算缺省）。**

### Changed
- **`allowed_tools` 缺省改为全部工具**（不指定 = 不收敛）：缺省值由「读/检索/联网/编辑类白名单」改为 `["*"]`——claude 不附加 `--allowedTools`（CLI 默认全量）、codex 收敛 `workspace-write`、gemini 收敛 `auto_edit`（均不进各自最高危档）；`[]` 与 `["*"]` 同义。要收敛能力边界仍可显式列白名单。危险操作建议配合 `permission_mode = "ask"` 走 IM 审批（全量≠免审）。install.sh 不再写入限制性缺省列表。

- **`permission_mode` 缺省改为 `auto`（按后端自动选档）**：claude-cli（支持 IM 审批闭环）→ 自动按 `ask` 起 `--permission-prompt-tool` 全闭环；claude-acp / codex / gemini（闭环未接）→ `off`（靠各自 sandbox / approval-mode 兜底）。启动 / SIGHUP 热重载 / `/perm auto` 均先 `resolve` 成具体档再入运行时（未解析的 `Auto` 按未接线处理，防半接状态）。与「缺省全量工具」组合成默认安全姿态：能力全开 + 危险操作过审。install.sh 不再显式写 `ask`（继承缺省）。

## [1.5.2] — 2026-08-25

### Added
- **`imagent setup --platform feishu|wecom|ilink`**：直达对应平台引导（免菜单）；菜单默认值自动取现有 config 的平台（重配场景直达在用平台）；ilink 纯指引分支支持非交互运行；非法平台名无论 tty 与否先报明确错误；「覆盖已有 config」确认移入真正写 config 的 feishu/wecom 分支。

### Docs
- install.sh：升级场景提示（覆盖旧版本后需重启在跑实例：前台 Ctrl-C 重跑 / 后台 `imagent service install` 重装即重启）；启动提示修正为 `imagent start`。

## [1.5.1] — 2026-08-24

### Fixed
- **飞书/企微用户 `service install` 后守护进程误走 ilink**：`start` 的 `--platform` 由硬默认 ilink 改为缺省读 `config.platform`（CLI 显式优先）；`service install` 把平台显式写进 launchd plist / systemd unit 的启动参数；platform=feishu 且未 `export IMAGENT_FEISHU_APP_SECRET` 时安装期即报错（守护进程取不到交互 shell 环境变量，安装时快照是唯一注入点）。

### Docs
- README 新增「后台常驻（imagent service）」章节：安装 / 状态 / 卸载、macOS 与 Linux 差异表（日志位置 / enable-linger）、secret 快照与二进制路径注意点、多 profile 用法。
- README 命令表同步 P6/P7 新命令（`/file`、`/timeout`、`/admin`、`/chat allow-all`、`/config` 新键 require_mention / reply_mode、`/allow @名字`）；修正飞书启动示例为 `imagent start`（缺省读 config.platform）。

## [1.5.0] — 2026-08-24

> allowed_tools 缺省放宽 + 飞书接入文档（本次发版未及记录，回填）。

### Changed
- **allowed_tools 缺省放宽**：未配置时默认放开读 / 检索 / 联网 / 编辑类全套工具，执行类（Bash 等）仍需显式 opt-in；README 补能力边界与「ask 仍走审批」语义说明。

### Docs
- README 新增「接入飞书（完整流程）」章节（自建应用 / 长连接事件订阅 / 权限清单 / 凭据配置 / 首条消息授权，约 10 分钟）；install.sh 升级为一键安装 + 配置 + MCP 挂载。

## [1.4.0] — 2026-08-24

> P7：对标收尾（A1-A5）——管理员管理、批量放行、陌生人提示、回复偏好、profile 迁移。

（见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) P7 实现纪要。）

### Added
- **`/admin [list|add|remove]`**：管理员 IM 内动态管理（store schema v7 `admin_senders` 表，config 种子 ∪ 动态条目，即时生效 + 审计）；首位管理员设立时操作者自动一并加入（防自锁）；不可移除自己。
- **`/chat allow-all`**：批量放行 bot 已加入的全部群（`Platform::list_joined_chats`，飞书分页聚合，200 群上限）。
- **陌生人被 @ 提示**（config `stranger_mention_hint`，默认关 = 完全静默防探测）：未放行群里 @bot 回一句 `/chat allow` 引导；`InboundMessage.mentioned_bot` 据群消息 mentions 元数据判定（弱过滤不误发）。
- **`/config reply_mode card|text`**：回复形态偏好热切换（text = 不建卡走纯文本流；config `reply_mode` 种子）。
- **`imagent profile export|import`**：JSON 导出/导入（config 行级脱敏 `wecom_secret`，`--include-secrets --yes` 才带明文；白名单/管理员/命名空间随迁；keyring/环境变量凭据不随导出并明示）。

## [1.3.0] — 2026-08-24

> ask_via_im：终端 agent 反向接入——电脑终端上的任意 agent 需要用户决策时，把问题转发到飞书，用户在手机点按钮/回文字作答，答案按 request_id 精确分发回发起方。多 agent 并发与 IM 会话审批共存。

### Added
- **`ask_via_im` MCP 工具 + `imagent mcp-ask` 子命令**：供任意终端 agent（Claude Code / ZCode / Codex…）挂载的 stdio MCP server；工具参数 `question`（多行 markdown 补充说明）/ `options`（≤8 选项按钮）/ `source`（提问方标记，多 agent 并发区分「谁在问」，卡片标题渲染「💻（终端 agent · \<source\>）」）/ `timeout_secs`。config `ask_via_im_conv`（设了才启用）+ `ask_via_im_timeout_secs`（默认 1800，可被调用覆盖）。
- **`imagent mcp-ask --print-config`**：输出 mcpServers JSON（command 自动填当前二进制绝对路径），一键贴进任意 MCP client。
- **install.sh 一键脚本**：二进制（sha256 强校验；release 缺 mcp-ask 时 cargo 源码构建兜底）→ 首次生成 config（交互填 workdir/飞书凭据，secret 写 shell rc 防重复，已有 config 绝不覆盖）→ MCP 自动挂载（有 `claude` CLI 直接 `claude mcp add`，否则打印 JSON）。支持 `--workdir/--app-id/--secret/--yes/--mcp-only/--version/--bin`。
- README「终端 agent 接入」章节 + 一键脚本「方式零」。

### Changed
- **`PermissionRouter` 多 pending（conv × request_id）**：同 conv 下终端提问与 IM 会话审批并存互不顶替（per-conv 上限 8，超限最旧收敛）；回复路由三级——按钮回调带 `req` 精确匹配 → 自由文本引用回复（`parent_id` 命中询问卡）→ 最新 pending 兜底；hint 未命中不劫持别的 pending。`PermissionReply` 新增 `raw_text`（ask 路径以原文回传）。
- **socket 协议加 `kind`/`request_id`**（缺省 `permission`/`legacy`，向后兼容旧 MCP 子进程）；ask 分支独立超时预算，超时回 error（非 fail-closed deny），agent 可自行重试。
- **`Platform` trait 询问三方法带 `request_id`**，`send_permission_ask` 返回卡片消息 id（引用回复路由锚点）；新增 `cancel_all_permission_asks`（/stop 按 conv 全量收敛）。
- 飞书：审批/问题卡按钮 value 带 `req`；`parse_message_event` 解析 `parent_id`；`pending_asks` 多卡登记、cancel/resolve 精确到单卡；同 request_id 异常重发时旧卡 patch superseded。
- MCP 审批路径（claude headless）每次调用生成 `p-` 前缀 request_id。

## [1.2.0] — 2026-08-22

> P6：第二轮对标 lark-coding-agent-bridge——mention 基础设施、命令按钮卡、话题群、开箱体验。（见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) P6 实现纪要。）

### Added
- **mention 基础设施**：群消息客户端 @bot 过滤（config `feishu_require_mention_in_group`，默认 true；bot id 未知退化弱过滤）；正文 `@_user_N` 占位清洗（@bot 剥离、@他人转 `@名字`，text/post 双路径）；`InboundMessage.mentions` 元数据；`/allow @名字` `/disallow @名字` 直接 @ 对方授权（名字精确匹配 + 唯一性兜底 + 歧义提示），免手打 open_id。
- **命令交互卡片**：`Platform::send_command_card`（默认纯文本降级）；`/help`（六个常用命令按钮）、`/ws list`（每空间「使用」）、`/resume`（前 9 条「接管」）返回按钮卡（V2 column_set→button，每行 3 列）；按钮回调 `imagent_cmd` 映射为命令文本，走与手打命令完全相同的鉴权/admin 门槛（仅接受 `/` 开头，防伪造普通文本）。
- **话题群（thread）会话隔离**：群消息带 root_id 时 conv 升级 `feishu:<chat>:<root>`，每个话题独立 session/批处理；文本/图片/文件回复走 `im/v1/messages/{root}/reply` 落回原话题；话题 conv 继承所属群白名单授权。
- **`imagent setup` 首次运行向导**：飞书应用配置六步清单引导 → 凭据录入 + tenant_access_token 连通性校验 → 工作目录安全校验 → 写 config（0600）；WeCom 分支同构（WS subscribe ack 探针，配错/吊销安装期即暴露）；iLink 指引 login。
- **`imagent service install|uninstall|status`**：程序化安装 launchd（macOS）/ systemd 用户单元（Linux），注册当前二进制与 `--profile`，凭据环境变量快照进服务定义。
- **出站文件发送**：`upload_file`（im/v1/files）+ file 消息；`send_media` 按 kind 分流 image/file；`/file <path>` 命令（workdir 限定）。
- **`/timeout [N|off|default]`**：会话级空闲看门狗覆盖（分钟粒度），`round.rs` 消费点接入 per-conv 值。
- **require_mention IM 内热切换**：`Platform` trait 新增查询/设置；`/config require_mention on|off` 对下一消息生效（重启回 config 值）；`/config` 展示当前值。
- **话题群流式卡片**：话题内走「reply 发 raw 卡 + `msg:` 句柄整卡 patch」，审批卡与命令卡在话题内同样发卡；managed 打字机流式仍限普通会话（卡片实体无法在话题内引用）。

### Changed
- **`/cd` 与 `/ws use` 安全校验**：拒绝 `/`、home 根、系统目录等过宽工作目录（黑名单与输入双侧 canonicalize，macOS symlink 归一），存量宽泛目录同样拦截。
- fuzz target `feishu_event_parse` 扩展：MentionPolicy × bot_open_id 四组合 + `is_group_message_event`。

## [1.1.0] — 2026-08-22

> v1.0.0（2026-07-29）以来的全部变更：P4/P5 六波迭代 + 依赖治理 + 文档站 + 真机校准七修 + AskUserQuestion 透传。store schema v1→v6（线性迁移，旧库自动升级）。

## [1.1.0] 波次 — P5 第七波（维护）：dependabot 八连清零、feishu fuzz、文档站同步

（见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) P5 第七批纪要。）

### Changed
- **依赖升级**（dependabot 积压 8 个 PR 全部落地）：GitHub Actions（deploy-pages v5 / upload-pages-artifact v5 / codecov-action v7 / upload-artifact v7 / action-gh-release v3）；tokio-tungstenite 0.24→0.29（`Message::Text` 载荷改 Utf8Bytes，wecom 客户端适配 `Message::text()`；与 openlark SDK 统一在 0.29 避免双版本栈）；aes 0.8→0.9（cipher 0.5 trait 改名 + `from_mut_slice` 弃用迁移）；clap →4.6.6。三个 cargo PR 的 CI 失败根因是过期分支（fmt 漂移 + lock 漂移），当前 main 重放全绿。
- **飞书事件解析 fuzz target**：消息/审批按钮/云文档评论三类 payload 全解析路径（`feishu_event_parse`），并入每周 fuzz 任务；本地冒烟 162 万次执行零崩溃。
- **mdBook 文档站同步**：新增 `ARCHITECTURE.md` 现状架构（文档站首页内容）；`SUMMARY.md` 补上此前遗漏的 FEISHU_DESIGN；DESIGN/FEISHU_DESIGN 状态头改为历史快照指向新文档；`.gitignore` 补 book/ 与 fuzz 本地产物。

## [1.1.0] 波次 — P5 第六波：路线图三大项——dispatch 拆模块、孤儿卡片关流（schema v6）、feishu token 自愈

（见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) P5 第六批纪要。）

### Changed
- **dispatch.rs 巨石拆分**：5238 行单文件拆为 `dispatch/` 目录模块——`mod.rs`（Dispatcher 生命周期/主循环/批处理 runner）、`commands/{mod,admin,session,misc}.rs`（21 个斜杠命令按主题分组，`handle()` 只留鉴权门 + 分派）、`round.rs`（单轮 agent 状态机）、`socket.rs`（权限审批 socket）、`tests.rs`。内容零转录搬运 + 子模块 `use super::*`，`lib.rs` 导出路径不变，行为等价由全量测试背书。
- **store schema v6**：新增 `live_cards` 表（在飞流式卡片登记，per-conv 至多一张，含 v5→v6 迁移）。

### Fixed
- **进程重启后飞书流式卡片不再永远停在「生成中」**：卡片首帧发出即句柄落库（`live_cards`），终态 patch 成功摘除；崩溃/被 kill 后下次启动按登记扫描，把孤儿卡片 patch 成「⏸️ imagent 已重启，本次生成被中断」终态（P5-11 的纯文本降级路径登记保留，同样由扫描收尾）；平台已切换的旧登记作废删除。
- **feishu 缓存 token 被服务端提前吊销后 2 小时内无法自愈**：识别 token 失效错误码（99991661-64/68/79 及 "invalid access token" 文案），清缓存强制刷新后重试一次——覆盖文本/评论分片、媒体上传、流式卡片创建/更新、审批卡片与撤卡、入站媒体下载。
- **feishu SDK 路径无 429 重试**：`send_text_msg`/`send_card_msg`/`patch_card`/`send_card_ref_msg`/`upload_image`/`send_image_msg` 六个 SDK 函数补齐 500ms→1s→2s 退避重试（识别串扩展到 SDK ApiError Display 形态）。
- workspace 测试 351 passed（新增 6：live_cards 生命周期 ×3、v5→v6 迁移回环、token/限流识别 ×2）；clippy 0 warning；fmt clean。

## [1.1.0] 波次 — P5 第五波：push 后自审——修复三处自引入回归 + 六处次级问题

（对 P5 前四波 diff 的二次审查结论，见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) P5 章节。）

### Fixed
- **（回归）ilink 游标推进失败不再丢消息**：P5-13 的「致命化」版本在 set_sync_buf 失败时丢弃整批——但 dedup 键已插入，重拉同批被去重吸收 = 静默丢消息。现改为原地重试 3 次，仍失败则照常投递本批 + error 告警（宁可 5 分钟后可能重复，不可丢用户消息）。
- **（回归）`imagent --profile <p> status` 读不到凭据**：status 漏设 keyring scope（读不到 scoped 键会报误导性错误或显示迁移前旧凭据）；同时改为按 config 平台判定——wecom/feishu 打印 config/env 配置指引而非误查 ilink。
- **（回归）/health 的 wecom logged_in 恒 false**：wecom 凭据在 config（store 查不到），启动时按 `wecom_bot_id`/`wecom_secret` 存在性预判定。
- **单实例锁改 flock**：内核随 fd 持锁到进程退出——消除「排他创建+事后写 PID」在两实例毫秒级并发启动时的删锁重建竞态（恰是要防的场景），也消除 PID 复用误判；锁文件内容降级为诊断信息。
- **流式去重不再吞推送失败的段落**：只累积发送成功的前缀（`reply_ok`），失败段落留给最终全量兜底（此前中间推送失败后该段两处皆失）。
- **feishu 429 重试在卡片/评论路径生效**：`cardkit_resp`/`reply_comment` 先判 HTTP 状态并把 429 归一为可识别标记（此前 429 的非 JSON 体解析错误不含标记，重试从不触发）。

### Changed
- `/ws use` 切目录后失效 /resume 列表缓存（同 /cd）；codex 本机会话扫描移入 `spawn_blocking`（防卡 tokio worker）；`/stop` 仅在确有 pending 审批时撤回询问卡（防误把已回答的旧卡 patch 成「已中断」）。
- workspace 测试 345 passed（新增 5 用例：flock 三场景、/stop 中断 /compact、Err 路径 session 持久化）；clippy 0 warning；fmt clean。

## [1.1.0] 波次 — P5 第四波：设计债务收敛（store 事务/轮转、keyring 隔离、metrics、媒体 TTL、feishu 限流、codex 扫描）

（发现与排期见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) 的 P5 章节。）

### Fixed
- **store**：`upsert_session` 主表 + `session_history` 两条语句包进同一事务（中间崩溃不再漏历史行）；`session_history` per-conv 轮转保留最近 50 条（此前只增不删，长生命周期部署无限增长）。
- **keyring profile 隔离**：username 改 `{profile}:{platform}:{account}`（无 profile 时保持旧格式，存量部署零迁移）；scoped 键 miss 回退旧键（过渡期老凭据可用，下次 login 写入新键）；删除时双键清理。多 profile 同机同平台不再互删凭据。
- **/health**：`logged_in` 按实际平台判定（ilink/wecom 查 store 凭据、feishu 查 `IMAGENT_FEISHU_APP_SECRET`）——此前固定查 ilink，feishu/wecom 下恒 false 有误导。
- **feishu token 读取**：读锁快路径 + 写锁双检——此前每次取写锁且跨网络调用（最坏 30s），刷新期间所有发送/媒体下载被串行阻塞。
- **feishu 限流**：手写 HTTP 路径（卡片实体/PATCH/评论回复/媒体下载）识别 HTTP 429 / code=230020，500ms→1s→2s 退避重试；`send_text` 分片失败标注「第 N/M 片发送失败（回复可能被截断）」。

### Added
- **metrics**：`imagent_permission_decisions_total{result=allow|deny|timeout|dropped}`（审批决策分类）+ `imagent_agent_timeouts_total{kind=idle|total}`（空闲看门狗与总预算超时分开计数）。
- **媒体 TTL 清理**：`<imagent_home>/media` 下 7 天前的入站媒体文件自动删除（启动清一次 + 每日循环，best-effort）。
- **codex 本机会话扫描**：`Backend::list_local_sessions` 的 codex 实现（扫 `~/.codex/sessions/**/rollout-*.jsonl`，session_meta 的 id + cwd 判定归属）——`/resume` 在 codex 后端不再退化为纯 IM 历史，💻 接管 + cwd 校验同样生效。

### Changed
- workspace 测试 343 passed（新增 7 用例）；clippy 0 warning；fmt clean。

## [1.1.0] 波次 — P5 第三波：单实例锁 / 握手 token / 游标致命化 / 编码校准 / /stop 收尾 + 六项快赢

（发现与排期见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) 的 P5 章节。）

### Fixed
- **P5-9（安全）单实例锁 + 权限 socket 握手 token**：`<imagent_home>/instance.lock`（排他创建 + PID 存活探测，陈旧自动接管；仅 `imagent start` 获取）防双实例互劫持 permission.sock 使 Ask 审批闭环静默失效；socket 连接首行须回传随机握手 token（`permission.token`，0600），同 uid 裸 connect 伪造审批请求的门槛从零提高到需读到 token。**注意：mcp 子命令与主进程须同版本部署（握手协议变为两行）。**
- **P5-13 ilink 游标推进失败升级为致命**：此前仅 warn 继续，服务端每轮重推同批消息、dedup 窗口（5min）过期后同批消息会**重复驱动一轮 agent**；现在返回 Err 走退避重试（at-least-once 语义不变）。
- **P5-15 本机会话扫描候选编码联合 + 接管 cwd 校验**：目录编码改为多候选（`/`、`/._`、非字母数字三种规则）联合扫描去重——不再漏扫含 `.`/`_` 的 workdir；`/resume` 接管本机会话前校验 jsonl 记录的 cwd 与当前 workdir 一致，编码冲突（`/a/b-c` vs `/a/b/c`）也不会串项目接管，不符时引导 `/cd`。
- **P5-16 /stop 收尾三件**：① `PermissionRouter::cancel` 先投递 fail-closed deny 再移除——审批等待方立即收到结果（此前挂满 300s）；② 新增 `Platform::cancel_permission_ask`，飞书把滞留的询问卡片 patch 成「已中断」终态（移除按钮，防对已死任务审批）；③ `/compact` 注册进在飞表，可被 `/stop` 中断。
- **快赢六项**：`Config::load` 数值边界校验（超时 ≥1、batch_window ≤10s，0 值超时启动期即报错）；配置加载失败改非零退出码（此前 0，systemd 视为成功）；二次 Ctrl-C 立即强退（130）；`/cd` 失效 `/resume` 列表缓存；ilink 媒体目录改走 `imagent_home()`（多 profile 隔离）；飞书媒体下载改手写实现带 Content-Length 预检 + 流式 50MB 上限（此前 SDK 版无上限）。

### Changed
- workspace 测试 337 passed（新增 8 用例）；clippy 0 warning；fmt clean。P5-14（ACP per-conv 连接）留待真机验证后实施。

## [1.1.0] 波次 — P5 第二波：深度 Review 安全 + 正确性修复（五项）

（发现与排期见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) 的 P5 章节。）

### Fixed
- **P5-7（安全）群放行 + 空管理员组合的启动硬告警**：`allowed_chats` 非空且 `admin_senders` 为空时，被授权群的所有成员都是事实管理员（/allow 扩权、/chat 扩群、/config /perm）。新增 `Config::admin_gap_with_chat_allowlist()` 探测 + main 启动期 error 级告警（含收紧指引）；不拒启以兼容单用户语义。
- **P5-8（安全）飞书云文档评论须 @bot 才触发**：此前任何带文字的评论都驱动一轮 agent 并回复到别人评论下。`parse_comment_event` 增加 bot id 参数——已知时要求 at 节点命中 bot 且 sender 非 bot 自身（防自回复循环）；bot open_id 经 `GET /bot/v3/info` 懒取缓存（取不到退化为「须含 @」弱过滤）。**行为变化：文档评论现在必须 @bot**。
- **P5-10 非卡片平台流式回复不再推两遍**：codex/gemini/ACP（中间 Text 流式 + Final 全量）此前在 ilink/wecom/飞书评论线程上整段重发；现累积已推前缀、最终只补差量，流式推完且无差量不发空消息。
- **P5-11 流式卡片终态失败降级纯文本**：终态 patch（Done/Error）失败时以 `send_text` 补发完整结论——卡片可以停在「生成中」，结论不能丢。残余：进程崩溃后的孤儿卡片（需启动扫描，待排期）。
- **P5-12 wecom 三处保守修复**：群消息显式拒收（此前被当单聊处理、回复错发到与发言者的私聊）；入站回调满由即丢改为 1s 有界背压（短暂消费抖动不再丢消息，仍护住心跳）；出站 ack errcode≠0 从 debug 升级为 warn（含 req_id，限流/非法 chatid 可查）。

### Changed
- workspace 测试 329 passed（新增 5 用例）；clippy 0 warning；fmt clean。wecom ack 完整等待闭环未做（需真机验证回执语义）；飞书 @bot 过滤含一次 /bot/v3/info 调用。

## [1.1.0] 波次 — P5 第一波：深度 Review 安全 + 正确性修复（六项）

（全量 review 发现与后续排期见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md) 的 P5 章节。）

### Fixed
- **P5-1（安全·严重）审批回复路由绕过白名单**：审批回复的消费发生在 `handle()` 鉴权之前——群聊里非白名单成员发一条 "y" 即可批准 Bash 等高危工具、发任意文本被当 deny 吞掉。route 前增加 `can_route_permission_reply` 门槛（sender OR 会话白名单，与 handle() 完全一致）；飞书审批按钮回调携带 operator open_id 作 sender，同一门槛覆盖。
- **P5-2（安全）/perm 补管理员校验**：此前任何过门用户可把全局权限模式热切成 `off` 拆掉 IM 审批闭环；现与 `/config` 同级须管理员（查看仍开放）。
- **P5-3（安全）/disallow 补管理员校验**：此前任何过门用户可把管理员本人踢出白名单（DoS）；现与 `/allow` 对称。
- **P5-4 ACP 会话选择以 req.session 为权威**：删除 per-conv sessions 缓存（命中即用、无视外部传入，导致 `/new` `/resume` `/switch` 在 claude-acp 后端全部失效——以为切了会话实际跑在旧上下文），改为连接级 `loaded` 跟踪（同 sid 连续轮次免重复 LoadSession 的纯优化）。
- **P5-5 中断/失败路径不再丢 session id（「失忆」修复）**：新增 `AgentChunk::SessionStarted`——backend 一经学到 session id 即通知（CLI 五个学习点 + ACP 建会话后）；`/stop`、空闲超时、backend Err、panic 等拿不到 RunOutcome 的路径，只要学到过非空且与传入不同的 session id 就落库，下条消息续接本轮进度而非静默开新会话（与 Claude Code 自身中断语义一致；显式 `/new` 才重开）。空闲超时文案同步改为「进度已保留，下条消息续接」。顺带修正：落库 workdir 改记 `resolve_workdir` 实际值（原写 default_workdir，`/cd` 后记错）。
- **P5-6 ACP 每轮回复拖满空闲超时**：长驻 task turn 结束不清共享 `current`（StreamState 持 chunks sender 克隆），dispatch 的 chunk 循环等不到通道关闭、挂到空闲看门狗才退出；现在 turn 结束即清。

### Changed
- workspace 测试 324 passed（新增 4 用例：审批回复门×1、/perm 管理员×1、/disallow 管理员×1、/stop 中断保 session×1）；clippy 0 warning；fmt clean。ACP 改动需真机冒烟（`cargo test -p imagent-claude -- --ignored acp_e2e`）。

## [1.1.0] 波次 — P4 第三波：统一 /resume——无感接管电脑端 Claude Code 会话

### Added
- **统一恢复列表（P4-11）**：`/resume` 列表 = IM 会话历史（📱）∪ 本机同项目 agent 会话（💻）——用户按序号选择即接管，全程无需知道 session id。本机会话按 conv 当前 workdir 扫描（`/cd` 切换列表随之变化，workdir 对齐由扫描天然保证），首条用户消息摘要 + 相对时间展示。
- **`Backend::list_local_sessions(workdir)`** trait 方法（默认空，依赖方向不变）：claude-cli / claude-acp 扫 `~/.claude/projects/<workdir编码>/*.jsonl`（session id = 文件名；摘要取头部首条非元数据 user 消息，cap 64KiB 容错解析；排序按 mtime 原始精度防同秒并列）；codex/gemini 无本机存储概念，`/resume` 自动退化为纯 IM 历史。
- **接管语义**：选中 💻 会话 = 写 sessions 表自动绑定，回复附分叉提示（「续接将从此处分叉；若终端仍开着请先退出」）；列表 per-conv 缓存，序号选择取缓存防两次调用间 mtime 变化错位（选中即消费）。

### Changed
- workspace 测试 320 passed（新增：扫描器 7 用例 + 统一列表/接管/序号引导 3 用例 + 既有 resume 用例适配新文案）；clippy 0 warning；fmt clean；真机冒烟（imagent 项目 9 个本机会话列出、摘要/排序/截断正确）。
- 含默认 ignore 的真机冒烟测试（`IMAGENT_RESUME_SMOKE_WD=<proj> cargo test -p imagent-claude --lib smoke_real_dir -- --ignored`）。

## [1.1.0] 波次 — P4 第二波：对标差距 7 项全落地

（第一波见下方「P4 功能迭代」；路线与实现纪要见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md)。）

### Added
- **P4-4 权限审批卡片按钮**：`Platform::send_permission_ask`（默认纯文本）+ feishu 覆写为 CardKit 2.0 按钮卡片（✅ 允许 / ⛔ 拒绝，callback value 编码 conv + 动作）；点击推 `card.action.trigger` 事件 → 解析成 `text="y"/"n"` 入站消息复用既有审批回复路由，core 零感知；卡片失败降级纯文本。需事件订阅 `card.action.trigger`。
- **P4-5 会话（群）白名单**：store v4 `allowed_chats` 表；鉴权改为「sender 放行 OR chat 放行」；`/chat allow|deny|list`（管理员门槛、缺省作用于当前会话）+ CLI `imagent allow-chat` + config `allowed_chats` 种子 + SIGHUP 热重载；发现态引导同时提示 sender/conv id。
- **P4-6 COT 三档 + `/config`**：`cot_detail = off|brief(默认)|detailed`（off 不收集工具过程；brief 40 字符/5 工具，detailed 200 字符/10 工具）；`/config` 查看/热改 `cot_detail`、`batch_window_ms`、`agent_idle_timeout_secs`（管理员）。
- **P4-7 IM 内诊断**：`/status`（平台/后端、本会话在跑与排队、会话、workdir、全局在飞、uptime）；`/doctor`（workdir / store 读写回环 / 会话数 / 在飞自检）；`/reconnect`（`Platform::reconnect`——feishu/wecom 经共享 Notify 断开当前长连接立即重连，其它平台回不支持提示）。
- **P4-8 `/resume` 历史会话**：store v5 `session_history` 表（session 变化时自动记录）；`/resume` 列最近 10 条（当前带 *），`/resume <序号|session_id>` 恢复（跨后端校验，恢复后回未命名）。
- **P4-9 云文档评论触发（MVP）**：订阅 `drive.file.comment.created_v1`（需 `drive:comment` 权限）→ 每条评论独立线程会话（conv `feishu:comment:<file>:<comment>`），回复走 `drive/v1/.../replies`（手写 HTTP）。评论线程不支持流式卡片与媒体回传（纯文本）；纯 @/纯图片不触发。
- **P4-10 Profile 多实例（MVP）**：`imagent_core::paths::imagent_home()`（env `IMAGENT_HOME`）统一锚定 config/db/sock/媒体（MCP 子进程 env 继承）；CLI `--profile <name>` + `profile create|list|remove`。已知限制：keyring 凭据键未按 profile 隔离。
- `supports_streaming_card` 改为 per-conv（评论线程走纯文本流）；`CotDetail`/`TaskBudgets` 导出；store 导出 `SessionHistoryRow`。

### Changed
- schema v3 → v5（`allowed_chats` + `session_history`，线性迁移幂等）。
- workspace 测试 311 passed（新增：会话白名单×3、cot/config×2、诊断命令、/resume、store chats/history、proto 按钮/评论解析×4、paths/config 单测）；clippy 0 warning；fmt clean；profile CLI 冒烟通过。

## [1.1.0] 波次 — P4 功能迭代（任务控制 / 批处理 / 看门狗）

对标 [lark-coding-agent-bridge](https://github.com/zarazhangrui/lark-coding-agent-bridge) 的差距分析（见 [P4_ROADMAP](docs/internal/P4_ROADMAP.md)）落地高优先级三项；其余 7 项待排期已记入路线。

### Added
- **P4-1 `/stop` 中断在飞任务**：per-conv 在飞注册表（conv_id → AbortHandle），IM 内随时中止跑偏/卡死的 agent——abort → `backend.run` future drop → 杀子进程（CLI 后端 kill_on_drop；ACP 后端既有 P1-E cancel 分支杀连接）。等 IM 权限审批时 `/stop` 先 `router.cancel`（MCP 收 deny，fail-closed）再中断；同时清空批处理排队消息并回报丢弃条数。被中断轮次：流式卡片 finalize 成 Error 终态（防停在「生成中」）、不落 session（保留上次成功映射）。
- **P4-2 运行中消息合并批处理**：runner 在飞期间到达的消息入 per-conv 队列（上限 100 条，超限回告警丢弃），当前轮结束后合并为下一轮单次执行（非空文本 `\n\n` 拼接、media 拼接）；批处理窗口 `batch_window_ms`（默认 1500，0 关闭）把连发消息并进同一轮 prompt。入队/取批共用一把 queues 锁原子判定，杜绝 lost-wakeup。会话续接不受影响（第二轮 resume 第一轮 session）。
- **P4-3 空闲看门狗 `agent_idle_timeout_secs`**（默认 300，0 关闭）：agent 连续无任何输出（chunk）该时长则终止本轮并杀子进程，防 stream 僵死干等 `agent_timeout` 总预算；core 收集循环单点实现，四个 backend 零改动；等待 IM 权限审批期间自动暂停（审批有独立预算）。触发后回「空闲超时，本轮输出未保存，会话保持上次成功状态」。
- **权限回复路由守卫**：等待 approve/deny 期间，斜杠命令（`/stop` 等）与空文本（纯媒体）不再被误当审批回复消费——`/stop` 在等审批时也可执行（此前会被吞成 deny，导致无法中断）。
- `Dispatcher` 构造参数聚合为 `TaskBudgets`（agent_timeout / permission_ask_timeout / shutdown_grace / agent_idle_timeout / batch_window），参数表 11 → 9。

### Changed
- conv 串行锁的获取/释放从单轮 agent 执行移到批处理 runner 循环外层（跨轮持有；P1-7 防泄漏语义不变，失败/panic/中断路径由循环统一释放）。
- workspace 测试全绿（新增 9 个用例：/stop 三态、排队丢弃、运行中合并、窗口合并、空闲看门狗、队列上限、合并纯函数、路由守卫分类）；clippy 0 warning；fmt clean。
- `cargo fmt` 顺带修复了此前提交未格式化的 `types.rs` / `crates/feishu/*`（纯重排，无逻辑变更）。

## [1.1.0] 波次 — 安全审查 v2/v3/v4/v5 修复

深度 Review v2/v3/v4/v5（见 [v2](docs/internal/CODE_REVIEW_v2.md) / [v3](docs/internal/CODE_REVIEW_v3.md) / [v4](docs/CODE_REVIEW_v4.md) / [v5](docs/CODE_REVIEW_v5.md)）的修复。

### Fixed
- **P0（阻塞）**：ACP 权限 fail-open→fail-closed（P0-A）、权限 socket 对端 uid 鉴权 + chmod 0600（P0-B）、login baseurl 域名白名单（P0-C）。
- **P1（凭据 / 安全姿态）**：WAL/SHM chmod 0600 + 凭据写入审计（P1-A/B）、keyring fail-closed 选项 `require_keyring` + metric（P1-C）、workdir「cwd（非沙箱）」措辞（P1-D）。
- **P1（健壮性）**：ilink 媒体解密 fail-closed + 流式下载防 OOM + login 禁 redirect（P1-H/J/L）、WeCom msgid 去重（`Dedup` 提到 core，P1-I）、compact_summary 删除推迟到 run 成功后（P1-K）、权限 socket 回复 `agent_timeout` 超时（P1-G）、`/new`/`/switch`/`/compact` 取 conv 串行锁（P1-F）。
- **工程化**：各 crate `#![forbid/deny(unsafe_code)]`（E-2）、MSRV 统一继承 workspace（E-1，由 1.80 抬至 1.88：`clap 4.6.1` 等声明 `edition2024` 需 cargo 1.85+，且 `agent-client-protocol-schema`/`serde_with` 等核心依赖声明 `rust-version 1.88`）、项目根 CLAUDE.md onboarding 更新（D-1）。
- **v3 P1（9 条，第三轮 review 新发现，见 [v3](docs/internal/CODE_REVIEW_v3.md)）：codex sandbox flag 错位（`-s` 移到 `--` 前）、CDN 下载强制 https scheme、send_text 失败不挂 pending、SIGTERM 优雅退出、in-flight task drain（JoinSet + shutdown Notify）、mcp read_line 超时、conv_locks 失败路径统一释放、PermissionRouter cancel API、permission socket read_line cap + write 超时。
- **v3 P2（10 条）**：权限回复 route 原子化（防 has_pending/route 间隙 race）、ACP sessions 有界 insert（防 clear 丢活跃）、backend panic 保留 final、peer_uid 威胁模型文档、macOS LOCAL_PEERCRED 比对 geteuid、wecom ws_url host 精确比较、明文→keyring 迁移审计、parse_reply 补中文确认词、upload_cdn percent-encode、~/.imagent chmod 0700。
- **v3 工程化**：CI lint-and-test 加 macOS 矩阵（peer_uid/SIGHUP/keychain 分支此前零覆盖）、clippy --all-features、book.toml owner 统一、文档漂移对齐（README 测试数/crate 列表、main 头注释、login 错误、SECURITY workdir 措辞）。
- **v4 第一波（开源基础设施 + 安全边界，见 [`docs/CODE_REVIEW_v4.md`](docs/CODE_REVIEW_v4.md)）**：
  - **S-2（安全）**：`spawn_cli_backend` 加 `env_clear()` + 运行时必需变量白名单（PATH/HOME/USER/LANG/...）+ per-backend 最小授权 API key 透传（claude `ANTHROPIC_API_KEY`、codex `OPENAI_API_KEY`、gemini `GEMINI_API_KEY`），防 agent 子进程继承父进程全部 env（`DATABASE_URL`/CI secret 等可经 `Bash env` 读取并经 tool_result 泄漏）。
  - **S-1（安全语义）**：`agent="claude-acp"` 且 `allowed_tools` 非空时启动 warn——ACP 无 `--allowedTools` 等价机制，工具收敛需靠 `permission_mode=ask/deny` 兜底。
  - **B2/B3/B4/B5（开源基础设施）**：README「双 license」→「MIT license」（事实错误）；`<owner>` 占位符 → `uzziah`（README clone 命令 + systemd Documentation，v3 E-2 漏修）；README 徽章改 pre-release + 路线表注明安全审查未发版；systemd `User=%i`（非模板单元开箱即坏）改注释 + 放开 `NoNewPrivileges`/`ProtectSystem`/`ReadWritePaths` 安全加固。
  - **文档/部署**：`docs/SUMMARY.md` 侧栏补 v2/v3/v4 review；launchd 日志 `/tmp` → `/usr/local/var/log`（原重启即丢）。
- **v4 第二波 A（低风险）**：S-5 `spawn_cli_backend` stdout 单行 8MiB 上限 + stderr 64KiB 截断（防 OOM，对称补齐 v3 P1-9 只给 permission socket 加的 cap）；S-6 MCP 配置 symlink 防护 + run 后清理（P3-2）；R-5 WeCom subscribe 认证失败改 return Err 触发重连（原空转发心跳致消息静默丢失）；R-6 WeCom channel 满改 warn 可观测 + Closed 退出；CI 新增 `fuzz.yml`（每周 cron）+ audit 回到 PR 阻塞。
- **v4 第二波 B（架构）**：S-3 新增 `permission_ask_timeout_secs`（默认 300s），审批等待独立预算不再挤占 `agent_timeout`；R-1 drain 宽限 `shutdown_grace_secs`（默认 60s，原硬编码 30s）；R-2 socket accept task 监听 shutdown + `handle_permission_socket` 纳入 JoinSet drain；R-3 main 退出清理 `permission.sock`（P1-5 计划③原未落地）；S-4 WeCom secret 明文限制文档化（完整 keyring 流程后续）。
- **v4 第三波（打磨）**：P2-10 新增 `Store::delete_credential`（删 SQLite + keyring + 审计，凭据轮换/吊销清理路径）+ `delete_from_keyring`；P2-R `append_audit` 轮转改 `max(id)` 范围删除（O(N)→O(logN)）；P3-N3 WeCom 收到 Ping 显式回 Pong；N18 metrics 命名 `imagent_claude_*`→`imagent_backend_*`（计所有 backend，避免误导）；CLI `--version` + `Cmd::Mcp` hide + `Stop` doc 对齐。

- **v5（开源首发就绪 + v4 半修复核，见 [v5](docs/CODE_REVIEW_v5.md)）**：
  - **F1 fuzz 编译**：`ilink/lib.rs` `mod proto/media` → `pub mod`；proto target 改调真实 `UpdatesResp` 反序列化 + `extract_text`；`cd fuzz && cargo +nightly check` 通过（原编译失败，README/CI 宣称的 fuzz 实际零覆盖）。
  - **F2 cargo-audit**：`ci.yml` audit step 加 `--ignore RUSTSEC-2024-0437`（protobuf 经 prometheus 引入，imagent 仅 exposition 不解析不可信 protobuf）+ 删死文件 cargo-audit.toml（cargo-audit 不读项目级 config）。
  - **F4 CI deny**：deny job 删 `if: push to main`，license/source/ban 现阻塞 PR（与 audit 一致）。
  - **F5 文档治理**：CODEOWNERS `@imagent/maintainers` → `@uzziah`；v1/v2/v3 review + P1/P2/P3/PARALLEL ROADMAP 移 `docs/internal/`（不进 SUMMARY）；根 CLAUDE.md + v4/v5/README/源码注释清理内部工作流措辞 + 进度更新到 P3。
  - **F7/F8 deploy**：`deploy/README.md` 日志路径 `/tmp` → `/usr/local/var/log`（对齐 plist）+ metrics_addr 默认值纠正（默认关闭）；systemd `ReadWritePaths` 注释强调必须加 `default_workdir`。
  - **N8 崩溃当成功**：final_text 非空但未由终止事件产出 + exit 非 0 → warn 标注（不静默当成功），仍返回部分文本；`dispatch.rs` 落库判空 session_id（崩溃未及分配时不入库，防 `--resume ""` 失败）。
  - **S-5 stderr 单行 cap**（v4 半修的补齐）：`read_stderr_to_string` 改 `read_line_capped` + `MAX_STDERR_LINE_BYTES=1MiB`，对称 stdout；防 prompt injection 写无 `\n` 超长流 OOM。
  - **S-3 mcp 超时对齐**（v4 半修的补齐）：MCP server 超时从硬编码 1200s 改经 `--ask-timeout` argv 传入（= `permission_ask_timeout_secs`），跨 mcp.rs/claude/main 传递。
  - **S-6 MCP 配置原子写**（v4 半修的补齐）：`write_mcp_config` 的 check-then-write TOCTOU 改 temp+rename（`create_new` + rename 不跟随 symlink）。

- **v6（开源首发收尾 + v5 诚信核实 + 新发现，见 [v6](docs/CODE_REVIEW_v6.md)）**：
  - **核实**：逐行复核 + 实跑 `cargo test`/`clippy`/`fmt`/`fuzz check`/`audit`，v5 的 F1/F2/F4/F5/F7/F8/N8/S-5/S-3/S-6 全部真修无谎报（241 passed）。
  - **R1 崩溃语义结构化**：`RunOutcome` 加 `terminal` 字段，dispatch 在非正常终止时回复前置「⚠️ agent 异常退出」告警（N8 的 warn 升级为用户可见）。测试 241→242。
  - **R2 metrics 默认安全**：`metrics_addr` 绑非 loopback 时 warn（/metrics + /health 无鉴权，防公网信息泄漏；不含凭据）。
  - **P1 ilink 游标 at-least-once**：`fetch_updates` 游标前进移到消息处理后，crash 不再丢整批消息（重复由 dedup 吸收）。
  - **P2/P3 wecom 日志卫生**：`WsFrame` redacting Debug（subscribe secret 不落日志）；`ws_url` 日志只记 host。
  - **P4 ilink post_json 上限**：响应体 16MiB 双重校验（Content-Length 头 + 实际 bytes），防异常/恶意超大响应 OOM。
  - **P6 mcp async**：`run_mcp_server` stdin 改 tokio async（消除 async fn 内同步阻塞反模式）。
  - **文档（D1-D5/R3，见 `0d5b935`）**：README 去写死测试数 / Cargo.toml 过时注释清理 / P2_COMPLETE 移 internal / 主 README 加 macOS 撞名警告 / SECURITY 补 wecom_secret 明文 + ACP allowed_tools 无效·Off 全放行。
  - **P5/P7 文档化（不做强制代码改动）**：WeCom markdown 渲染是平台特性（现有 `proto.rs` 注释覆盖，强制转义会破坏 agent 有意格式）；ACP `IMAGENT_ACP_COMMAND` env 替换威胁有限（不加硬白名单避免误伤合法切版本用法）。

### Changed
- workspace 测试 241 passed（2 ignored）；clippy 0 warning；fmt clean；macOS + ubuntu CI 矩阵。

## [1.0.0] — 待发布（pending git tag；见 [v5](docs/CODE_REVIEW_v5.md) F3）— P3 全部完成

首个稳定版本（功能完整，待打 tag 正式发布）。P3（开源化 + 多平台 + 多后端 + 运维）全部交付。

### Added
- **平台（Platform）**：iLink（个人微信私聊）+ **WeCom**（企业微信智能机器人 WebSocket 长连接）双 Platform adapter。
- **后端（Backend）**：Claude（CLI `claude -p` + **ACP** 长驻子进程，agent-client-protocol SDK）+ **Codex**（`codex exec --json`）+ **Gemini**（`gemini -p -o stream-json`）多 Backend。
- **运维**：Prometheus 指标 + `/health` + `/metrics` + `SIGHUP` 热重载 + daemon 部署（systemd/launchd 单元）。
- **消息**：iLink `send_text` 超长自动分片（`split_message` 纯函数，不切断 UTF-8）。
- **安全**：发送者白名单、workdir 锁定、**凭据加密落盘**（OS keyring）、IM 权限审批闭环（claude CLI `--permission-prompt-tool`）。
- **会话**：SQLite 持久化、`/new` `/switch` `/sessions` `/compact`、重启续接（`--resume`）。
- **工程**：MIT license、CI（test/fmt/clippy/coverage/release/MSRV）、mdBook 文档站。

### Changed
- workspace 测试 214 passed（2 ignored）；clippy 0 warning。
- 版本 0.1.0 → 1.0.0（workspace.package 一处生效，全 crate 跟随）。

## [0.2.0] — 2026-06-30 — P2

### Added
- **A1** `sendmessage` 限流熔断：解析 ret/errcode + 滑动窗口熔断（30s/1/30s）+ 限流退避（3s≤4 次）+ 网络线性退避 + 出站串行 + session 过期透传。
- **C1** `/allow` `/disallow` `/list` `/whoami` 动态白名单 + 审计日志 + 发现态引导 + CLI `imagent allow`。
- **A2** 错误恢复：session_expired 优雅停止 + send 失败分级 + 重新 login 提示。
- **B1+B2** `/switch <name>` 多命名 session + `/sessions`（`named_sessions` 侧表 + `active_name` config KV，sessions 表不动）。
- **B3** `/compact` 软上下文压缩（claude -p 无原生 compact flag → 摘要+重置+延续）。
- **E1** 中间事件推流：stream-json `tool_use`/`tool_result` → IM「🔧 工具」摘要（聚合不刷屏）。
- **E2** typing 指示：`sendtyping`（无 msg 包装）+ `getconfig` typing_ticket 缓存（500s TTL）。
- **D1** IM 内权限审批闭环（**杀手锉**）：`--permission-prompt-tool` MCP → IM approve/deny（PermissionMode Off/Allow/Deny/Ask）。
- **F1** 媒体收发：AES-128-ECB+PKCS7 + CDN download/upload + SSRF 白名单 + key 编码不对称（入站接收 + 出站发送）。
- store v2（`allowed_senders` + `audit_log`）+ v3（`named_sessions` + config KV）。

### Changed
- workspace 测试 129 passed；clippy 0 warning。

## [0.1.0] — 2026-06-29 — P1 MVP

### Added
- iLink ↔ Claude Code 闭环网关：扫码登录 → 收私聊（文字+语音转写）→ 白名单鉴权 → `claude -p --allowedTools Read,Edit` → 捕获 session_id → 回传 → `--resume` 续接。
- 四 crate：`core`（`Platform`/`Backend` trait + `Dispatcher` + `Auth` + session 路由）、`ilink`（登录/收发文本）、`claude`（CLI backend，stream-json 解析）、`store`（sessions/sync_buf/context_tokens/credentials）。
- `/new` 命令；per-conv 串行；store 文件 0600 / 目录 0700。
