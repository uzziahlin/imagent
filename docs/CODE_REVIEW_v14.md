# Code Review v14 — 深审报告（v13 基线后全量新增面）

> **审查基线**：v13 深审对象为 v1.26.0（2026-09-19）。本轮覆盖 v13 之后**全部新增未深审面**：v1.27→v1.58 共 29 个 minor、205 个提交、Rust 侧 107 文件 +90,809 行（workspace 总量翻约 2.5 倍）。
> **方法**：四路并行深读（对齐 v13 的多路形态），每路从调用链路与业务场景出发、追上下游链路；两处上轮预埋缺陷复核。四路全文见夜间迭代归档 `round-20261212-1/review-{web,peer-bg,acp-delegate,webui}.md`。
> **总体结论**：v13 后加性演进质量整体很高（bg 三态已钉边界复核无回归、SOCKS5/E2E/gemini ACP 加性段实现与文档一致、帧契约字节级纪律保持）；本轮发现集中在四类——**连接韧性无界段**（web 建连/失活/退避重置）、**时序锚定方向**（peer hook_stale 反向误报、bg-Active 无界被误杀）、**预算/边界护栏缺口**（delegate 三入口不对称、history 帧无字节上限）、**E2E 威胁模型错位**（主动 relay 不在防护面且未声明）。P1 共 8 项，其中 5 项为用户级可见故障（误报徽标/误杀后台任务/断连风暴/消息时序错乱/资金浪费）。
> **修复路线**：见第五节五批迭代路线（P1 集中在前三批）。

## 一、P1（8 项）

| # | 面 | 缺陷 | 位置 | 失败场景 | 修复方向 |
|---|---|---|---|---|---|
| 1 | web | **SOCKS5 建连无超时黑洞挂起**（预埋缺陷复核成立，影响面修正） | client.rs:947（Socks5Stream::connect 裸 await）× :955（client_async_tls 同裸奔）× :308（直连同族）；对照 :93 HANDSHAKE_STEP_TIMEOUT=10s 只盖认证两步 | 代理 TCP 可达但 SOCKS5 应用层握手挂起（黑洞/半开/DPI 静默吞包——恰是 v1.53 所治 DPI RST 的邻居故障）→ connect future 永不 Err → 无退避重试、零日志，online 恒 false 而 doctor 口径「重连中」误导运维；/reconnect 与停机通路不受阻（影响面比预估轻一处） | tokio::time::timeout 包装 connect_via_socks5 两步（10s 与握手同档）；同批直连 connect_async 与 client_async_tls 也加建连超时 |
| 2 | web | **history 帧无字节上限——唯一可超 relay 8MB 单帧上限的出站帧族，断连风暴循环** | platform.rs:1144-1188（组帧）× lib.rs:1222-1263（text/card 原文透传）× lib.rs:1283-1302（自注「无截断面：条数由 GC 封顶 500」——只封条数不封字节）× relay lib.rs:174,194 MAX_WS_MESSAGE_BYTES=8MB 超限 1009 断开 | 长会话 500 条 × 数十~上百 KB → history 帧数十 MB（E2E 活跃时 seal_each ×N 再放大）→ relay 1009 断网关 → SPA 重连重发 history_query → 再断连：**断连风暴直到行被 GC**；伴随网关百 MB 级组帧内存尖峰 | history_entry 级 text/diff 截断（复用 truncate_text 头尾窗）+ 帧级累计字节上限（超限置 trimmed=true，SPA 已消费该语义） |
| 3 | web | **E2E 盲化对主动 relay 整体失效且未声明** | e2e.rs:515-586（e2e_hello 无浏览器侧凭证，machine 缺席连形状检查都跳过）× :85-88 已知残留只声明丢帧降级 | 恶意 relay 自构造 e2e_hello{machine=网关名, sid 任意, ek=攻击者公钥} → 网关派生 k 并回 e2e_ack（对攻击者 ek 的真实签名，浏览器 TOFU 不报警）→ seal_each 全部出站帧逐密钥加密 → relay 解密全部会话；配合 LRU 淘汰可挤掉活跃密钥逼回明文 | ①底线（必做）：WEB_DESIGN/SECURITY 显式声明「盲化=仅防被动窃听与事后取证，主动 relay 不在防护面」；②进阶：hello 绑定 relay 会话票据；③machine 字段必填校验 |
| 4 | peer | **hook_stale 五态判定时序锚定方向与真实事件序相反——正常链路规律性误报** | peer/health.rs:201-212（判据 matched >= turn_end）× peer/mod.rs:1387-1389（TurnEnd 由 3s 轮询观测）× dispatch/peer.rs:167（matched 在 UDS 即时到达） | Stop 钩子经 UDS 亚秒级到达、TurnEnd 等下一次 3s 轮询观测——正常轮 matched 大概率早于 TurnEnd 落账；判据要求 matched >= turn_end → 「跑完一轮→人离开」这一最常见形态 300s 后误报「上报断链」（SPA 徽标红 + /health 同报）；health.rs:393 测试按错误顺序夹具通过，钉住错的方向 | matched + GRACE(≥2×轮询间隔，如 10s) >= turn_end 即视为覆盖；配套 HealthBook per-window 化 |
| 5 | peer | **bg-Active 态生命周期无界：静默后台任务 >20min 被看门狗误杀** | backend_common.rs:814-817（Active → wait_phase=None「由 dispatch 看门狗兜底」）× round.rs:737-766（idle 时钟只由 chunk 重置）× round.rs:908-979（abort → RunOutcome 丢弃） | 主轮 result 到达确认 Active 后，后台任务静默跑 25 分钟（无 background_tasks_changed）：Final 后无 chunk → idle_timeout(1200s) → 看门狗 abort → GroupKillGuard 组杀后台任务；AgentChunk::Final 权威文本永不发送，卡片「空闲超时」Error 收场；usage 不入账、bg 判定面全部缺席——三态唯一「无界」的态 | state==Active 期间定时发空 Thought keepalive（或新增 AgentChunk::BgActive 让空闲时钟感知）；Active 态显式有界上限，超限产出 active_timeout 变体走既定判定面 |
| 6 | acp | **Off/Allow 档在 gemini 选项序下产生 agent 会话级放权记忆——/perm ask 收紧对存量工具静默失效** | acp.rs:1410（Allow/Off => allow_outcome）× acp.rs:1482-1497（取首个 Allow*）× gemini 序 allow_always 首位 | 缺省 auto 下 ACP resolve 为 Off → 每次权限请求选中 allow_always（"Allow for this session"）→ gemini 进程内记住放行；/perm ask 收紧（共享档位句柄热写，长驻连接不重建）→ 已记忆工具不再发 request_permission 直接执行；活跃会话每轮重置 idle 窗连接永不回收，穿透无上界。v1.51「恒 AllowOnce」纪律只立给 Ask 档 | Off/Allow 档也恒选 AllowOnce（Off 语义=自动放行每次请求，选 AllowOnce 等价零损失）；或升档热切时断开 ACP 长驻连接 |
| 7 | delegate | **MCP 侧 delegate 预算与条目缺省脱节——条目 timeout>600 时 agent 调用被提前截断** | mcp.rs:481（unwrap_or(600)+120）× delegate.rs:167-171（生效预算=min(请求或条目, 上限)）× config.rs:320-323 | 条目配 1800s、agent 调用不带 timeout_secs → MCP 侧 720s 超时 → stream drop → socket EOF → abort 副轮——长任务被杀 token 白烧；同条委托 /delegate 命令路径预算正常——**两个入口行为分叉** | MCP 启动参数扩传预算表（--delegate-budgets）；或统一抬到 3600+120 对齐 socket 硬预算 |
| 8 | webui | **mergeHistory 增量重放一律 append 本地尾部，不按时间归位——消息流时序错乱** | protocol.ts:2854-2914（merged=local.slice() 后逐条 push 无排序）× App.tsx:1003-1028（since 水位只被 history 帧推进，实时 text 帧不推进） | 「会话有网关侧历史 + 本会话收到过实时消息 + 用户首次点开」这一常见序列：全量重放靠去重跳过实时条目后，其余全部旧历史 append 在今天新消息之后——阅读顺序整体颠倒；relay try_send 满即丢的局部丢帧变体同样错排队尾 | merged 按 at 稳定排序归位（无 at 条目保持锚序） |

## 二、P2（14 项）

| # | 面 | 缺陷 | 位置 | 要点 |
|---|---|---|---|---|
| 1 | web | 已建连接无失活检测（只发 Ping 不查 Pong） | client.rs:486-492 × :419-441 | NAT 超时/静默丢包致半开：读侧永挂、online 恒 true、出站排满后 send 开始 Err。修复：跟踪最近入站时刻，>90s 无入站主动 Err 走既有重连 |
| 2 | web | 重连退避不随成功建连重置（与两处文档声明相反） | client.rs:243-290（Ok 分支实际不可达）vs :12-13、lib.rs:7-8 | 连败几轮后 backoff 钉 30s 上限，此后健康运行数小时再断仍等 30s，进程生命周期只升不降。修复：hello_ack 处置位共享标志 |
| 3 | web | sync 全量重发一次性挤占出站通道 | platform.rs:498-514 × :91 × client.rs:450-461 | ≤32 帧 ~5.7MB 占满队列独占发送循环（E2E ×N），实时审批帧滞后。修复：分批让出或低优先级通道 |
| 4 | peer | peerChannelHealth 断面无主动推送：闲时成熟状态冻结在旧帧 | peer/mod.rs:2200-2204 × web/platform.rs:2269-2290 | 断链/恢复在闲置期发生时 SPA 收不到帧，/health 与看板长期不一致。修复：健康态变化触发 on_windows 回调（节流 30s） |
| 5 | peer | 注册表轮询无界增长 + 逐条串行探活 | peer/mod.rs:703-785 × :789-797（250ms/条串行） | 每 3s 一拍 2 次 read_dir + M 次串行 connect；残留条目随月增长，单条挂起阻塞整拍（与 P1-4 叠加）。修复：mtime 跳过/并发探活限流 8/陈旧豁免 |
| 6 | peer | run future 取消路径 stderr 读取任务无超时兜底（v1.52.2 残留面） | backend_common.rs:1131-1133 vs :1684-1697（仅 happy path 有 5s 帽） | 取消路径（/stop/看门狗/v1.58 EOF 级联）run future drop 后 stderr task 存活；逃逸进程组孙进程持写端时每取消轮泄 1 fd + 1 task。修复：task 自持 60s deadline |
| 7 | acp | JSON spec 形态静默绕过 env 消毒（S-2 完全回归）且零披露 | acp.rs:440-441 | config acp_command 为 JSON spec（护栏覆盖的合法形态）时 /usr/bin/env -i 不发生——子进程继承宿主全部 env 可读 secrets；IMAGENT_ACP_COMMAND 组合 = 无消毒+无护栏双裸奔 |
| 8 | acp | 泛化 acp session/load 失败无降级 + NoStorage 预检恒 true → 重复毒化循环 | acp.rs:812-833 × :126-128 | load 失败不降级 NewSession：失效 sid 每条消息重建连接→load→再失败直到手动 /new；gemini 无预检挡层，600s idle 回收后首条消息即试金石 |
| 9 | delegate | /delegate 命令路径排队等待无预算计时无兜底 | src/delegate.rs:176-180（acquire 无限期，计时起点在过闸后） | 4 在飞各跑满 3600s 时第 5 条无限排队——回执已发结果永不回；socket 路径有 3720s 兜底，命令路径零兜底 |
| 10 | delegate | /delegate 注册窗口竞态逃逸 /stop | misc.rs:2360-2375（spawn 先于 register）× session.rs:861-862 | /stop 恰在 spawn 与 register 之间到达 → take 空表 → 副轮逃逸跑满预算。修复：先注册占位句柄再 spawn |
| 11 | webui | machines 帧自动切机不改 currentConv | protocol.ts:2720-2739 vs 3442-3451 | A 掉线自动切 B 后 UI 停在 A 的 conv，用户打字即把消息发到 B 凭空创建同名会话。修复：切机回默认会话语义对齐 select_machine |
| 12 | webui | 删除会话与在途 approvals/history 响应竞态：复活空壳会话 + 幽灵审批卡 | protocol.ts:2684-2688/2851 × App.tsx:1766-1786 | applyApprovalsSnapshot/mergeHistory 对快照 conv 无条件 ensureConv，无收敛路径驻留到刷新。修复：删除会话的在途响应丢弃或收敛 |
| 13 | webui | CardView 深层字段无前向容忍 → ErrorBoundary 整树崩 + IndexedDB 复原坏条目崩溃循环 | CardView.tsx:462/426/437/492-495 × main.tsx:28-31 | PHASE_META[card.phase]/TERMINAL_META[terminal] 穷举索引无兜底、tool_calls/thoughts/todos 非数组直用——网关加枚举变体或 IndexedDB 畸形载荷即整树崩。修复：cardPayloadOk 统一三条进路 + 渲染侧降级 |
| 14 | webui | 全部网关离线时心跳对离线当前机器发 enc ping → relay machine_offline 红色 toast 周期性轰炸 | ws.ts:896-904 × relay lib.rs:1489-1497/2732-2735 × App.tsx:131 | 网关 Mac 睡眠过夜 + PWA 常驻场景每 25s 轰炸。修复：离线机器跳过 enc ping 或 machine_offline 降噪 |

## 三、P3（摘要，按面分组）

- **web**：FRAME_SOFT_LIMIT_BYTES=180KB 依据过期（relay v1.40 已放宽 8MB）；入站 message.text 无长度上限（8MB 直进 agent prompt）；e2e 空 sid 广播跨会话可见（单用户自泄）；cancel_all 中途 enqueue 失败即退出；collect_session_entries O(N×3) 每快照；titles.rs spawn 真实 claude -p 无开关；e2e_hello 洪水挤 LRU；IPv6 字面量/出站帧即丢/machine 帧翻 online——记录在案不修。
- **peer**：claude_parse request_id 无内层回退（审批 fail-closed）；bg 词表四口漂移（misc/feishu/web-ui/user_notice 泛化双措辞）；LAST_BG_ISSUE 单槽只增不清；evaluate_issue 保守误报残余（5s 窗 break 优先于读管道）；register 非原子写 torn-read；from-name 兜底可伪造（同 uid 边界）；sanitize_filename 碰撞；收尾 fd 复查：v1.52.2 后 happy path 三向闭环无遗漏，残留仅 P2-6 取消路径 stderr 形态。
- **acp/delegate**：Ask 档无 AllowOnce 时 Cancelled 零反馈；run() 竞态重建副作用重复面；AutoClaude × extras ACP 全量审批；env 白名单双份维护无一致性测试；超时路径 usage 丢失；排队期 abort 零计数；DELEGATE_MAX_CONCURRENT=4 硬编码；报文 conv_id 可建任意 ConvState 条目（同 uid 无实害）。
- **webui**：h: 前缀随刷新无限累积 + 旧网关无 at 条目去重失效；过时注释两处（ws.ts 多密钥/Sidebar 内存保留）；多标签草稿互覆；通知点击聚焦任意标签；push 无前台判定；text 帧 convId 空串口径不一致；MAX_BROWSERS 槽满 4001 语义误导。

## 四、系统性设计问题

1. **E2E 威胁模型缺「主动 relay」一章**（web P1-3 同根）：协议无消息级源认证，主动对手=全知；文档需「被动盲化/主动无防护」两档显式声明。
2. **web 面超时纪律覆盖不完整**：认证步 10s、泵背压 1s、ASR 30s 全有界，唯独建连段与失活检测无界——缺统一 connection deadline 机制（connect timeout + pong/idle deadline + 退避重置三件套）。
3. **出站帧族无「字节上限」强制项**：text/card 180KB 软限、history 零上限——帧族演进契约应把「每帧必须过字节闸」列为硬约束。
4. **八条 channel 矩阵无优先级**：sync 重发/快照类与实时审批类共用 outbound 通道。
5. **健康断面「时刻锚定」未建模观测源滞后差**：HealthBook 墙钟配对（TurnEnd=3s 轮询、matched=UDS 即时、hook_installed=30s 重算）靠隐式假设——peer P1-4 根因；方向=业务事件序配对或显式滞后上界 + per-window 化。
6. **bg 三态「有界性」只闭合三分之二**：Active 态无等待策略无 keepalive 节律，生命周期由不知情的看门狗裁决——peer P1-5 根因；BgWaitPolicy 增加 Active 阶段 keepalive 与总上限（超限产出第六变体）。
7. **ACP 选型纪律只覆盖 Ask 档**（acp P1-6 根因）：不变量应是「agent 放权记忆生命周期 ⊆ 档位生命周期」。
8. **delegate 预算/超时五数两组来源无单一事实源**（delegate P1-7 根因）：工具请求值/条目值/MCP 侧/socket 硬预算/实现侧 min——MCP 客户端不知道条目缺省。
9. **副轮取消传播三入口不对称**：socket 双路径（注册表 abort + EOF 级联）互补，命令路径单路径无兜底；EOF 级联依赖隐式进程级联而非显式取消协议（kind=delegate-cancel 报文方向）。
10. **webui 净化纪律新旧双标 + 消息流缺统一时间轴**：新段三层防护、旧 card 深层靠口头契约；四种时间口径 × 四条合并进路各自为政（webui P1-8 根因）。
11. **webui 连接恢复补拉是「三触发点 × 每机 × 五查询」手工接线**：漏接线修复史已四次（v1.40.1/v1.42/v1.43/v1.44）→ recovery scheduler。
12. **platform.rs 5996 行单体未拆**（v13 还债批既定方向未落地）：六泵 8-12 参注入表，v1.54/55/57 加性段被迫绕开装配签名——拆分应优先于下一个大段。
13. **peer 注册表是「别人的目录」上的无界共享状态**：全量轮询+逐条探活，无变更通知/增量/陈旧界——I4 系列「升级静默打断」观测面的根因。

## 五、迭代路线批次（按价值/工作量排序）

| 批次 | 内容 | 价值 / 工作量 |
|---|---|---|
| **批 A：web 连接韧性三件套** | web P1-1 + P2-1 + P2-2（建连超时双路径 + Pong 失活检测 + 退避成功重置） | web 面从「依赖人工 /reconnect」变自愈；client.rs 单文件；小（~1 天） |
| **批 B：bg-Active 有界化 + hook_stale 修复** | peer P1-5 + P1-4 + P2-6（keepalive 节律 + 第六变体 / GRACE 容忍窗 + per-window 化 / stderr deadline） | 三态状态机收口 + 五态判定可辩护；守住后台任务旗舰场景；1-2 天 |
| **批 C：history 帧字节护栏** | web P1-2（entry 级截断 + 帧级累计上限 + trimmed 续拉） | 消除唯一已知断连风暴触发器；小-中 |
| **批 D：ACP 选型统一 + 预算统一** | acp P1-6 + delegate P1-7（恒 AllowOnce 三档统一 / delegate-budgets 或预算抬升） | 安全价值 + 两入口行为统一；各约 1 天 |
| **批 E：webui 时序统一 + cardPayloadOk 双防线** | webui P1-8 + P2-13（merged 按 at 归位 + 渲染侧降级统一） | 消息流可辩护 + 崩溃循环消除；中 |
| **批 F：观测/推送小件合集** | peer P2-3/P2-5 + web P2-3 + webui P2-14（健康态变化推送 / 探活并发化 / sync 分批 / 心跳降噪） | 小件合集各 ~0.5 天 |
| **批 G：E2E 威胁模型文档化 + hello 加固** | web P1-3 底线档 + machine 必填（relay 签名票据为独立后续批） | 消除安全声明错位；小 |
| **批 H：platform.rs 拆分还债** | 系统性 12（按泵/trait/装配拆 3-4 文件 + 参数表对象化） | v13 既定；中；优先于下一个大段 |
| **深审轮遗留** | v14 预埋缺陷表述修正（codex-app/ACP 主轮 bg 缺失非副轮）；CODE_REVIEW_v14 文档入库 | 本轮交付 |

## 六、遗留表（记档不修）

- web：IPv6 字面量不支持；出站帧发送失败即丢（无 outbox）；machine 帧可翻转 online；空 sid 广播跨会话可见（单用户自泄）；cancel_all 中途退出；collect_session_entries O(N×3)；titles.rs spawn 无开关；e2e_hello 洪水挤 LRU（有 warn）。
- peer：request_id 无内层回退（审批 fail-closed 边界）；LAST_BG_ISSUE 不清零（断面自洽）；evaluate_issue 保守误报（350ms 晚到测试钉住）；register 非原子写（防抖兜住）；from-name 可伪造（同 uid 边界）；sanitize_filename 碰撞（概率低）。
- acp/delegate：Cancelled 零反馈（fail-closed UX）；run() 竞态重建副作用重复；AutoClaude × extras 全量审批；env 白名单双份维护；超时 usage 丢失；排队 abort 零计数；MAX_CONCURRENT=4 硬编码；报文 conv_id 建任意条目（同 uid）。
- webui：h: 前缀累积；两处过时注释；多标签草稿互覆/通知聚焦/push 前台判定（多标签最小集批次候选）；convId 空串口径；4001 语义。
- 环境注记：本轮首跑 web_loopback 单例失败（loopback_asr_request_result_e2e_encrypted 等帧超时）为并行 cargo 实例互踩 flaky，单例与整组重跑均绿。

