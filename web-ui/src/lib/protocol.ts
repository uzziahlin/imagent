// 帧协议 v1.2（事实源：crates/web/src/lib.rs + crates/relay/src/lib.rs）。
// 信封 `{"v":1,"type":...}`，全部 JSON 文本帧。TS 类型与 Rust 侧逐字段对齐：
// - convId 恒为完整 conv 形态（`web:<session>`）；裸 session 名仅网关侧兼容输入，
//   SPA 回执帧（message / approval_response）一律原样回传收到的 convId。
//   例外即透传：`local:<会话名>` 是网关侧本地终端会话（crates/localterm）的
//   既有 conv 形态——MultiPlatform 镜像路由把 local 会话出站同步给 web 平台，
//   SPA 收到即收集为侧栏会话；对 local 会话的干预消息/审批回执原样携带
//   local: convId（web 出生才缺省 web: 前缀，网关 normalize_conv 对 local:
//   前缀透传放行），SPA 侧不对其做任何前缀改写。
// - CardPayload 可选字段对齐 Rust `skip_serializing_if = "Option::is_none"`
//   （缺席即未序列化）。
// - v1.1 多终端：浏览器→网关帧可选带 `machine`（目标机器）；网关→浏览器帧
//   可选带 `machine`（来源机器，旧网关缺席 → SPA 归 DEFAULT_MACHINE 单机兼容）；
//   relay→浏览器新增 `machines` 帧（全量在线机器快照）。
// - v1.2 会话层：首次登录 hello 带 `token`+可选 `device` → hello_ack 携带
//   `session:{id,token,expiresAt}`（USER_TOKEN 一次性，之后重连 hello 带
//   `session`）；设备管理 `device_list`/`device_revoke` ↔ `devices` 帧。
//   hello_ack 无 session 字段 = 旧 relay → SPA 回退现行 USER_TOKEN 直连模式。
// - v1.3 passkey：HTTP 端点 `/webauthn/{register,login}/{begin,complete}`
//   （lib/webauthn.ts，不走 WS）；凭证管理 `cred_list`/`cred_revoke` ↔
//   `creds` 帧（transport 管理帧，同 devices 族）。
// - v1.4 E2E 中继盲化：浏览器 ↔ 网关逐机器握手（e2e_hello/e2e_ack，X25519 +
//   HKDF-SHA256 + 网关 ed25519 签名，密码学与状态机在 lib/e2e.ts）；握手完成
//   的机器业务帧（message/approval_response/control/sync/ping）包成 enc 帧
//   （XChaCha20-Poly1305，box 内含原帧 JSON，无需 sid）。relay 自产管理帧
//   （hello_ack/machines/machine/devices/creds/error/pong）恒明文。
// - v1.5 准入与管理：re-auth（HTTP /webauthn/reauth/*，adminToken 5 分钟，
//   lib/webauthn.ts + lib/admin.ts）；管理帧（machine_list/machine_add/
//   machine_remove/user_token_rotate ↔ machines_cfg/machine_invalid/
//   user_token_rotated，全部带 adminToken，relay 自产自消恒明文）；新设备
//   配对（hello{pairing} → pairing_pending；已登录侧收 pairing_request →
//   pairing_approve/pairing_deny{adminToken,code}）。
// - v1.6 工作空间：工作目录升格为一等公民。出站 workspace_list /
//   workspace_save / workspace_remove / conv_workdir_set（网关消费的业务
//   帧，恒 e2e 加密）；入站 workspaces 全量快照（default + items + convs，
//   网关处理完任一 workspace 帧必回——SPA 以快照为唯一事实源，乐观更新一律
//   不做）与 conv_workdir 增量（conv_workdir_set 成功后随快照一起回）。
//   失败复用 error 帧（code="workspace_invalid"）。
// - v1.7 媒体上行 + 会话持久化：message 帧可选 media{name,mime,b64}（随帧
//   自动加密，网关落盘 media/up-*，超 8MB 回 error{media_too_large}）；入站
//   workspaces 帧新增可选 sessions[{id,title,updatedAt}] 段（历史会话恢复，
//   旧端三段不动——见 reducer mergePersistedSessions）。
// - v1.8 模型菜单动态化：workspaces 帧新增可选 models{current, cliDefault,
//   options[{label, target}]} 段（网关汇聚：CLI ~/.claude/settings.json 的
//   env.ANTHROPIC_DEFAULT_* 映射优先，config official_models 官方列表回退；
//   空 options 整段缺席）。reducer 落 workspaces[machine].models，命令面板
//   /model chips 与当前模型文本据此渲染（lib/commands modelChips）。
// - v1.8 会话历史重放：网关为每 conv 落盘出站消息日志（outbound_log，per
//   conv 单调 seq），浏览器出站 history_query{convId, since, machine}（业务
//   帧，E2E 加密）按本地高水位增量拉取；网关回 history{machine, convId,
//   entries, lastSeq, trimmed}——entries 元素与 StreamEntry 对齐（key 前缀
//   `h:` 与实时条目键空间区分，card 恒 state="done" 终态快照）。合并语义见
//   mergeHistory：重放不计未读、概要仅空 conv 刷新、card 同 messageId 本地
//   优先；高水位（lastSeq）由 App 层维护（historyStore 随缓存落盘）。
// - v1.36 重放去重 + 引擎选择：text 帧可选 at（unix 毫秒，与该消息 outbound_log
//   落盘行同源同值；旧网关缺席）——实时条目保留原值（appendEntry 不盖本地
//   时间），mergeHistory 按 (text, at) 精确匹配去重重放条目；workspaces 快照
//   可选 backends{current, options}（网关默认引擎 + 全注册表引擎名，新会话
//   弹窗引擎 chips，畸形整段丢弃按缺席）。
// - v1.37 审批倒计时：approval_request 帧新增可选 timeoutSecs（number，秒——
//   该次审批的超时预算，非剩余时间；网关批并行实现，缺席 = 旧网关不渲染
//   倒计时）。SPA 以本地收到时刻（PendingApproval.at）起倒数，超时自动拒绝
//   由网关兜底，前端纯提示。
// - v1.39 执行链 diff：ToolCallPayload 新增可选 diff（unified 风格纯文本，
//   每行以 +/-/空格 开头，末行可能为「…（已截断）」——Rust 侧超长截断）；
//   claude Edit/MultiEdit/Write 与 codex fileChange（tool 名 fileChange，
//   summary=path）完成条目携带。缺席 = 无 diff 内容（codex fileChange 仅
//   通知场景，条目照旧渲染）。card/card_patch 帧校验：diff 缺席放行，存在
//   须为 string（超长容忍——渲染层截断 400 行，校验不拒）；history 深层
//   校验沿用宽松策略（整帧快照不因深层字段丢弃），渲染层对非 string 防御。
// - v1.40 语音转写 whisper 主路径（网关批并行，字段名契约不得偏离）：出站
//   asr_request{audio:<b64>, mime:"audio/wav", durationMs}（SPA Web Audio 录
//   16k/mono/16bit WAV 纯前端编码，解码后 ≤8MB、录音上限 60s 截停）；入站
//   asr_result{text, durationMs}——它是 Composer UI 服务的回包，**不进消息
//   流**（不落 entries）：ws 连接层拦截后经 onAsrResult 回调直达 App→Composer
//   （同 pairing_pending 的非消息帧模式），reducer 侧仅防御性忽略（上游漏拦
//   时静默丢弃）。失败复用既有 error 帧 code：asr_unconfigured/asr_failed/
//   asr_too_large/asr_invalid（走 lastError 既有管道）。能力通告：workspaces
//   快照新增可选 asr: boolean（缺席=false=旧网关/未配置 → 🎤 走 Web Speech
//   既有路径）。
// - v1.41.3 会话删除：出站 conv_delete{convId, machine}（业务帧，E2E 加密，
//   machine 同 message 族路由）——侧边栏长按删除（本地先行移除 + 快照权威
//   收敛双保险）；网关删 sessions/outbound_log/卡片缓存三处后回 workspaces
//   快照 + 回执 text 帧「已删除会话 <conv>」（恒落 DEFAULT_CONV——落回被删
//   会话会被 text 帧处理复活成幽灵条目）。该 conv 有进行中的轮次时网关拒删
//   回 error{code:"conv_busy"}（SPA toast 引导先 /stop），快照照回把本地先行
//   移除的条目带回归位。旧网关忽略未知帧 type（前向兼容），删除仅本地生效。
// - v1.41.8 用户自发文本镜像：text 帧可选 self（boolean）——true = 该文本是
//   **本用户自己发出**的消息镜像而非 agent 回复（网关把驾驶舱发给本地窗口
//   的文本回投 `peer:<窗口名>` 会话：驾驶舱在该会话直接打的字、`/to` 的派活
//   正文）。reducer 按 user 条目入会话（右侧气泡、不计未读），与本机回显同文
//   则丢弃（消除双显）；缺席/false/非布尔 = 既有 agent 文本语义（旧网关不发
//   该键、旧 SPA 忽略未知键，双向兼容）。history 条目同名可选 self（落盘
//   payload 透传）：重放补回为 user 条目，与本机回显按文本计数吸收。
// - v1.42 停止按钮落到当前会话：control 帧新增可选 convId（完整 conv 形态）。
//   此前 stop 不带会话号、网关落默认会话——在 web:s-xxxx 里点停止停不掉当前
//   任务。缺省 = 网关落默认会话（旧 SPA 字节不变）；旧网关忽略该字段。
// - v1.42 待审批快照：approval_request 只在网关发起审批那一刻发一帧，浏览器
//   离线期间到达的审批错过即无按钮；离开期间已超时 / 已解决的审批因错过
//   approval_resolved 一直挂到刷新。出站 approvals_query{machine}（业务帧，
//   E2E 加密）→ 网关回 approvals{machine, items}（业务帧）：items 是该机器
//   **全部**待审批的权威集合（可空），timeoutSecs 为**剩余**秒数（正整数，
//   区别于 approval_request 的超时预算）。旧网关不认识该查询、不回任何帧；
//   旧 SPA 对 approvals 因未知类型被 parseFrame 丢弃——双向兼容。SPA 侧按
//   「查询发出时刻」对齐，见 applyApprovalsSnapshot。
// - v1.43 本地窗口看板：出站 windows_query{machine} / window_watch{machine,
//   name, watch}（业务帧，E2E 加密）→ 网关回 / 推 windows{machine,
//   hookInstalled, items[{name, status, waitingFor?, cwd, startedAt?,
//   statusUpdatedAt?, watched}]}（业务帧）：该机器全部在线本地 Claude Code
//   窗口的权威快照（网关轮询注册表，可空）。peer 通道未启用的网关不回查询、
//   不推快照——SPA 侧「某机器没有键」即不显示看板；旧网关按未知 type 忽略两帧，
//   旧 SPA 对 windows 因未知类型被 parseFrame 丢弃——双向兼容。快照进 protocol
//   reducer（按机器整体替换）。关注（watched）是跨设备的全局状态，由网关持久化、
//   重启保留：SPA 只发 window_watch 并按快照显示，不保存名单、不对账——各设备
//   各存一份名单时，「A 设备取消关注」会被 B 设备的对账逻辑立刻补发回来，等于
//   取消不了。
// - v1.44 送达回执 + 网关版本 + 标签页关闭：message 帧可选 clientId（本机每次
//   发送生成一个，见 newClientId）——网关回 ack{machine, clientId, convId,
//   status, reason?, message?}（业务帧）：received = 已进入网关入站队列，
//   rejected = Dispatcher 明确拒绝（reason 四值 + 中文 message）。SPA 侧只有
//   **支持回执的机器**（gateway_info 的 caps 含 "acks"）的本机回显带 ack 状态
//   （pending → sent / failed / unconfirmed）；不支持的（旧网关）条目不带 ack
//   字段，界面与此前完全一致。出站 gateway_info_query{machine}（ready 后与该
//   机器加密会话建立后各查一次）→ 网关回 gateway_info{machine, version, caps}
//   （旧网关不回 = 不支持）；管理页机器行据此显示「网关 v{version}」。
//   e2e_close（封在 enc 里的 `{"v":1,"type":"e2e_close"}`）在 pagehide 时对每台
//   已加密机器各发一帧，通知网关回收本标签页的会话密钥（多标签页并存的修复
//   在网关侧：每个登录会话保留多把密钥；SPA 不选主）。
// - v1.45 驾驶舱问题卡：Claude Code 的 AskUserQuestion 经权限请求到达网关时，
//   approval_request / approvals 条目可选携带 questions[{header, question,
//   multiSelect, options[{label, description}]}]（网关仅在该工具的 input 解析
//   成功时携带；缺席 = 通用审批面板，旧行为不变）。SPA 渲染成问题卡，以
//   approval_response{decision:"answer", answers:[{question, header?, answers}]}
//   回答——未答的题不出现在数组里；decision 为其它值时帧字节与此前完全一致。
//   网关回 approval_resolved{decision:"answered", message:<答案摘要>}。

export const PROTOCOL_VERSION = 1;

/** 默认会话（网关 normalize_conv(None, "default") 的落点），恒存在。 */
export const DEFAULT_CONV = "web:default";

/** 缺省机器 id：帧不带 machine 字段（旧网关）时的归属；也是未收到 machines
 *  帧（旧 relay）单机模式下 currentMachine 的初值。 */
export const DEFAULT_MACHINE = "default";

/** conv 显示名：剥 `web:` / `peer:` 前缀（仅展示用，协议回传仍用完整 conv）。
 *  v1.41：`peer:<窗口名>` 会话（网关伪装 Claude Code peer）剥前缀直接显示
 *  窗口名——conv 本身已标识窗口，标题就是窗口名。 */
export function convDisplayName(convId: string): string {
  if (convId.startsWith("web:")) {
    return convId.slice("web:".length);
  }
  if (convId.startsWith("peer:")) {
    return convId.slice("peer:".length);
  }
  return convId;
}

// ---------------------------------------------------------------------------
// 会话自动命名（纯 SPA 侧，协议与后端零改动）：「会话 ID」与「显示名」解耦。
// 留空名字创建新会话时 SPA 生成短随机 ID（s-xxxx）走既有 /switch 流程；显示名
// 由 reducer 从该会话首条消息派生（ConvState.title，见 appendEntry）。
// ---------------------------------------------------------------------------

/** 自动会话完整形态：web:s-<4 位小写 hex>（newAutoConvName + web: 前缀）。 */
export const AUTO_CONV_RE = /^web:s-[0-9a-f]{4}$/;

/** 是否机器生成的自动会话（web:s-xxxx）。自动会话与 default 会话的显示名
 *  采用自动 title（见 convTitle）；手动名是用户输入（convId 即名字），恒不
 *  被自动 title 覆盖；local: 会话走剥前缀显示。 */
export function isAutoConv(convId: string): boolean {
  return AUTO_CONV_RE.test(convId);
}

/** 生成自动会话短名：s-<4 位小写 hex 随机>。同机重复概率 1/65536 极小，且
 *  ensureConv 按 convId 幂等（真撞上即并入同一会话，无碍）。 */
export function newAutoConvName(): string {
  const b = new Uint8Array(2);
  crypto.getRandomValues(b);
  return `s-${Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("")}`;
}

/** v1.44 客户端消息 id：message 帧可选 clientId，送达回执（ack 帧）按它关联回
 *  本机回显。形状 `m_` + 时间戳 36 进制 + `_` + 8 位随机十六进制（契约：1..64
 *  位 [A-Za-z0-9_-]）：时间戳保证跨标签页 / 跨设备不撞，随机位保证同一毫秒内
 *  连发多条也不撞。crypto 不可用（极老的运行环境）退回 Math.random——这里要的
 *  只是不重复，不是不可预测。 */
export function newClientId(): string {
  const b = new Uint8Array(4);
  if (typeof crypto !== "undefined" && typeof crypto.getRandomValues === "function") {
    crypto.getRandomValues(b);
  } else {
    for (let i = 0; i < b.length; i++) {
      b[i] = Math.floor(Math.random() * 256);
    }
  }
  return `m_${Date.now().toString(36)}_${Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("")}`;
}

/** conv 显示名（用户可见，手动名 > 自动 title > 剥前缀兜底）：自动会话
 *  （web:s-xxxx）与 default 会话优先首条消息派生的 title——default 恒为固定
 *  入口，未发消息（title 未派生）时回退 convDisplayName 显示 "default"；
 *  其余（手动名 / local）恒 convDisplayName 剥前缀。title 派生见
 *  ConvState.title。 */
export function convTitle(conv: ConvState | undefined, convId: string): string {
  return (isAutoConv(convId) || convId === DEFAULT_CONV) && conv?.title
    ? conv.title
    : convDisplayName(convId);
}

// ---------------------------------------------------------------------------
// 卡片载荷（crates/web/src/lib.rs CardPayload）
// ---------------------------------------------------------------------------

export type TodoStatus = "pending" | "in_progress" | "completed";

/** 任务清单项（TodoPayload）。 */
export type TodoItem = {
  id?: string;
  text: string;
  status: TodoStatus;
};

/** 单条工具调用记录（ToolCallPayload）。M3a 保留在 state，M3b 渲染。 */
export type ToolCallPayload = {
  name: string;
  summary: string;
  done: boolean;
  id?: string;
  /** v1.39 可选 unified diff（纯文本，每行以 +/-/空格 开头；末行可能为
   *  「…（已截断）」）：文件修改类工具（claude Edit/MultiEdit/Write、codex
   *  fileChange）完成条目携带；缺席 = 无 diff 内容（条目照旧渲染）。 */
  diff?: string;
};

export type CardPhase = "thinking" | "tool_running" | "outputting" | "waiting_approval";
export type CardTerminal = "running" | "done" | "error";

export type CardPayload = {
  text: string;
  tool_calls: ToolCallPayload[];
  thoughts: string[];
  todos: TodoItem[];
  phase: CardPhase;
  queued_hint?: string;
  run_secs: number;
  usage_display?: string;
  task_digest?: string;
  /** v1.56 加性可选段（照 windows 帧 backgroundTask 先例）：本轮 run 的后台
   *  子任务未完成判定，六变体 snake_case 字面量复用 BackgroundTaskState 词表
   *  （与网关 serde 输出逐字一致）。与 backgroundTask 的语义差：windows 帧
   *  是**进程级**最近判定断面（全局单槽、旧值跨 run 复用、重启清零），本字段
   *  是**本轮 run** 的精确判定（finalize 时随卡写入、每轮独立）——侧栏徽标答
   *  「最近有没有告警」，卡面 mark 答「哪条回复带了后台未完成」。缺席 = 本轮
   *  无后台告警（旧网关 / 无判定），按缺席渲染不占位。 */
  backgroundIssue?: BackgroundTaskState;
  terminal: CardTerminal;
  error?: string;
};

/** card / card_patch 帧的 state：streaming = terminal Running，done = 终态。 */
export type CardFrameState = "streaming" | "done";

// ---------------------------------------------------------------------------
// v1.2 会话层
// ---------------------------------------------------------------------------

/** relay 签发的会话凭证（hello_ack.session）：30 天有效期，重连 hello 用
 *  session.token 替代 USER_TOKEN。expiresAt 约定毫秒 epoch（秒级经
 *  normalizeExpiryMs 容错放大）。 */
export type SessionInfo = { id: string; token: string; expiresAt: number };

/** expiresAt 容错归一毫秒 epoch：秒级时间戳（< 1e12）自动 ×1000。 */
export function normalizeExpiryMs(expiresAt: number): number {
  return expiresAt < 1e12 ? expiresAt * 1000 : expiresAt;
}

/** UA → 设备短名（登录缺省设备名，如「iPhone/Safari」「Mac/Chrome」）。
 *  纯函数便于单测：OS 取 iPhone/iPad/Android/Mac/Windows/Linux 首个命中；
 *  浏览器判定顺序敏感——Edge/Opera 的 UA 同时含 Chrome/ 与 Safari/，须先
 *  判衍生再判本体；两者均未命中给兜底短名。 */
export function deviceSummary(ua: string): string {
  const os = ua.includes("iPhone")
    ? "iPhone"
    : ua.includes("iPad")
      ? "iPad"
      : ua.includes("Android")
        ? "Android"
        : ua.includes("Macintosh") || ua.includes("Mac OS X")
          ? "Mac"
          : ua.includes("Windows")
            ? "Windows"
            : ua.includes("Linux")
              ? "Linux"
              : undefined;
  const browser = /Edg(e)?\//.test(ua)
    ? "Edge"
    : ua.includes("OPR/") || ua.includes("Opera")
      ? "Opera"
      : ua.includes("Firefox/")
        ? "Firefox"
        : ua.includes("Chrome/")
          ? "Chrome"
          : ua.includes("Safari/")
            ? "Safari"
            : undefined;
  if (os && browser) {
    return `${os}/${browser}`;
  }
  return os ?? browser ?? "未知设备";
}

// ---------------------------------------------------------------------------
// 出站帧（浏览器 → 网关/relay）
// ---------------------------------------------------------------------------

/** hello 双形态（v1.2）+ 配对形态（v1.5）：首次登录带 token（+可选 device）；
 * 重连带 session（session 由新 relay 签发，只会发往新 relay；旧 relay 持有
 * session 场景不存在——token 缺失直接 1008 回登录页）。 */
export type HelloFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "hello";
  /** 首次登录：USER_TOKEN（一次性，签发 session 后 SPA 即删除）。 */
  token?: string;
  /** 重连：会话凭证。 */
  session?: string;
  /** 首次登录可选设备名（缺省 deviceSummary(navigator.userAgent)）。 */
  device?: string;
  /** v1.5 新设备配对：无凭证 hello，relay 创建 pending 并回 pairing_pending；
   * 该连接保持未认证等待态，被批准后 relay 直接换发 hello_ack.session。 */
  pairing?: boolean;
};

/** v1.7 媒体上行载荷（契约 A 段，字段名与 Rust MediaPayload 逐字一致）：
 * name ≤64 字符、mime 须 image/*、b64 单行无换行且解码后 ≤8MB（网关超限回
 * error{media_too_large}；SPA 侧经 canvas 预压缩规避，见 lib/imageCompress）。 */
export type MediaPayload = { name: string; mime: string; b64: string };

export type MessageFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "message";
  /** 完整 conv（如 web:default）；缺省落网关默认会话。 */
  convId?: string;
  /** 可选说明（纯图可为空串——text 与 media 至少其一非空）。 */
  text: string;
  /** 目标机器（v1.1）：多机在线时未指定会被 relay 回 ambiguous_machine，
   *  故多机模式下 SPA 必须恒带当前选中机器；单机模式（旧 relay）不带。 */
  machine?: string;
  /** v1.7 可选图片附件（message 已在 E2E 业务帧集合，media 随帧自动加密）。 */
  media?: MediaPayload;
  /** v1.44 可选客户端消息 id（newClientId）：网关据此回 ack 送达回执。形状不
   *  合规网关一律当缺席（照旧处理消息）；旧网关忽略该键。SPA 每次发送都带。 */
  clientId?: string;
};

// ---------------------------------------------------------------------------
// v1.45 驾驶舱问题卡（Claude Code 的 AskUserQuestion；契约见头注）：类型、形状
// 校验与作答纯函数。帧侧只扩展字段，不新增帧类型。
// ---------------------------------------------------------------------------

export type QuestionOption = {
  label: string;
  /** 可空串。 */
  description: string;
};

/** approval_request / approvals 条目的可选 questions 段元素（字段名与网关
 *  Question 结构体逐字一致；四个键恒在——网关下发的是结构体序列化）。 */
export type Question = {
  /** 小标题；可空串（渲染层非空才显示）。 */
  header: string;
  question: string;
  /** true = 多选（答案 ≥1 项）；false = 单选（答案恰 1 项）。 */
  multiSelect: boolean;
  /** 可空数组（纯自由输入的题）。 */
  options: QuestionOption[];
};

/** 一道题的答案条目（浏览器 → 网关 → core → 后端全程同一形状）：question 是
 *  题面原文（与 Question.question 精确匹配）；header 可选、只用于人读摘要；
 *  answers 每项 trim 后非空，单选 1 项、多选 ≥1 项。键序 question, header,
 *  answers（header 非空才带）。 */
export type AnswerEntry = {
  question: string;
  header?: string;
  answers: string[];
};

/** 上限（契约 §1，与网关 core 的 question 模块同值）。字符数一律按 Unicode 码点
 *  计（对齐 Rust chars().count()；JS length 是 UTF-16 码元，emoji 会算 2）。 */
export const MAX_QUESTIONS = 8;
export const MAX_OPTIONS = 16;
export const MAX_ANSWERS_PER_QUESTION = 16;
export const HEADER_MAX_CHARS = 64;
export const QUESTION_MAX_CHARS = 4000;
export const LABEL_MAX_CHARS = 300;
export const DESCRIPTION_MAX_CHARS = 2000;
export const ANSWER_MAX_CHARS = 500;

const charCount = (s: string): number => Array.from(s).length;

/** trim 后非空且码点数 ≤ max（question / label / 答案项同规）。 */
const trimmedTextOk = (v: unknown, max: number): boolean =>
  typeof v === "string" && v.trim() !== "" && charCount(v.trim()) <= max;

/** 可空的受限文本（header / description）：字符串且 trim 后码点数 ≤ max。 */
const boundedTextOk = (v: unknown, max: number): boolean =>
  typeof v === "string" && charCount(v.trim()) <= max;

const questionOptionOk = (o: unknown): boolean => {
  if (typeof o !== "object" || o === null) {
    return false;
  }
  const r = o as Record<string, unknown>;
  return trimmedTextOk(r.label, LABEL_MAX_CHARS) && boundedTextOk(r.description, DESCRIPTION_MAX_CHARS);
};

const questionOk = (q: unknown): boolean => {
  if (typeof q !== "object" || q === null) {
    return false;
  }
  const r = q as Record<string, unknown>;
  return (
    boundedTextOk(r.header, HEADER_MAX_CHARS) &&
    trimmedTextOk(r.question, QUESTION_MAX_CHARS) &&
    typeof r.multiSelect === "boolean" &&
    Array.isArray(r.options) &&
    r.options.length <= MAX_OPTIONS &&
    r.options.every(questionOptionOk)
  );
};

/** v1.45 approval_request / approvals 条目的可选 questions 段：条目数、各字段
 *  类型与上限同网关解析 AskUserQuestion input 的规则，但**不截断**——网关已截断
 *  过，到前端还超限说明帧可疑，整帧拒收。
 *
 *  缺失 / 类型错同样判畸形，不回落网关解析时的缺省值（header 缺失当 ""、
 *  options 缺失当空……）：那是网关面对模型产出的 input 时的宽容；本函数是布尔
 *  谓词，放行的帧原样进 reducer 与渲染层，一个非字符串的 header 或缺席的
 *  options 放过去就是一个类型对不上的 Question。网关下发的是 Question 结构体
 *  的序列化（四个键恒在、类型恒对），严格在这里换不来兼容性，只消掉风险。 */
export function questionsOk(v: unknown): v is Question[] {
  if (!Array.isArray(v) || v.length < 1 || v.length > MAX_QUESTIONS) {
    return false;
  }
  return v.every(questionOk);
}

/** v1.45 approval_response{decision:"answer"} 的 answers 载荷（出站前的最后一道
 *  形状闸；与网关校验入站 answers 同规则——不合规的帧网关整帧丢弃，用户却以为
 *  已答）：条目数 1..MAX_QUESTIONS；每条目 question trim 后非空、header 可选
 *  字符串、answers 1..MAX_ANSWERS_PER_QUESTION 且每项 trim 后非空 ≤ 上限；各条目
 *  的 question 互不相同。不要求去重（网关侧重复值去重保序、不判负）。 */
export function answerEntriesOk(v: unknown): v is AnswerEntry[] {
  if (!Array.isArray(v) || v.length < 1 || v.length > MAX_QUESTIONS) {
    return false;
  }
  const seen = new Set<string>();
  return v.every((e) => {
    if (typeof e !== "object" || e === null) {
      return false;
    }
    const r = e as Record<string, unknown>;
    const question = r.question;
    if (
      typeof question !== "string" ||
      !trimmedTextOk(question, QUESTION_MAX_CHARS) ||
      !(r.header === undefined || boundedTextOk(r.header, HEADER_MAX_CHARS)) ||
      !Array.isArray(r.answers) ||
      r.answers.length < 1 ||
      r.answers.length > MAX_ANSWERS_PER_QUESTION ||
      !r.answers.every((a) => trimmedTextOk(a, ANSWER_MAX_CHARS)) ||
      seen.has(question)
    ) {
      return false;
    }
    seen.add(question);
    return true;
  });
}

/** v1.45 一道题的作答状态（QuestionPanel 的受控状态）：selected = 选中选项的
 *  下标（多选可多个，答案恒按选项原序）；text = 自由输入原文。 */
export type QuestionPick = { selected: number[]; text: string };

const EMPTY_PICK: QuestionPick = { selected: [], text: "" };

/** 一道题的答案字符串数组：自由输入 trim 后非空 → 恰为该文本（覆盖选项
 *  选择）；否则为选中选项的 label；两者皆无 = 未作答 → 空数组。 */
export function answerOf(q: Question, pick: QuestionPick): string[] {
  const text = pick.text.trim();
  if (text !== "") {
    return [text];
  }
  return q.options.filter((_, i) => pick.selected.includes(i)).map((o) => o.label);
}

/** 问题卡 → answers 载荷：已作答的题各一条目（未答的题不出现），题序照原问；
 *  header 非空才带（契约 §2.1）。
 *
 *  同题面的题合并成一条：入站 questions 不禁止两道题题面相同（与网关解析规则
 *  一致），而出站要求各条目 question 互不相同（否则网关整帧丢弃）、网关回填
 *  也只按题面取值——不合并的话，这种卡一旦两题都答就永远提交不出去。合并时
 *  答案去重保序，header 取首次出现的那题。 */
export function buildAnswerEntries(
  questions: readonly Question[],
  picks: readonly QuestionPick[],
): AnswerEntry[] {
  const out: AnswerEntry[] = [];
  const byQuestion = new Map<string, AnswerEntry>();
  questions.forEach((q, i) => {
    const answers = answerOf(q, picks[i] ?? EMPTY_PICK);
    if (answers.length === 0) {
      return;
    }
    const prev = byQuestion.get(q.question);
    if (prev !== undefined) {
      for (const a of answers) {
        if (!prev.answers.includes(a)) {
          prev.answers.push(a);
        }
      }
      return;
    }
    const entry: AnswerEntry = { question: q.question, ...(q.header !== "" ? { header: q.header } : {}), answers };
    byQuestion.set(q.question, entry);
    out.push(entry);
  });
  return out;
}

/** 是否每道题都有答案（选了选项或填了文字）——「提交回答」可点的条件。 */
export function allAnswered(questions: readonly Question[], picks: readonly QuestionPick[]): boolean {
  return questions.every((q, i) => answerOf(q, picks[i] ?? EMPTY_PICK).length > 0);
}

/** 一段自由文本是否为合法答案项（trim 后非空且 ≤ ANSWER_MAX_CHARS）：输入框
 *  直答与题内自由输入共用——超长的答案网关整帧丢弃，必须在发出前拦下。 */
export function answerTextOk(text: string): boolean {
  return trimmedTextOk(text, ANSWER_MAX_CHARS);
}

/** 问题卡 aria-label 用的题面截断长度（码点）：只求可辨识，不求读完。 */
const QUESTION_LABEL_MAX_CHARS = 40;

/** 问题卡的无障碍名称素材：首行按码点截 40 字，超长加省略号（中文 / emoji 不
 *  劈半；题面可长达 4000 字，整段当 aria-label 读屏念不完）。 */
export function questionLabel(question: string): string {
  const chars = Array.from(firstLine(question));
  return chars.length > QUESTION_LABEL_MAX_CHARS
    ? `${chars.slice(0, QUESTION_LABEL_MAX_CHARS).join("")}…`
    : chars.join("");
}

export type ApprovalDecision = "allow" | "deny" | "always";

/** v1.45 approval_response 的决定值：既有三种 + "answer"（回答问题卡，帧带
 *  answers）。单列一个类型而不并入 ApprovalDecision：后者是审批决定的语义，
 *  approval_resolved 用的也是 "answered" 而非 "answer"，并入会让 resolvedLabel /
 *  ApprovalPanel 的 allow·deny·always 分支多出一个永不出现的取值。 */
export type ApprovalResponseDecision = ApprovalDecision | "answer";

/** convId / requestId 必须原样回传 approval_request 帧里的值。 */
export type ApprovalResponseFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "approval_response";
  convId: string;
  requestId: string;
  decision: ApprovalResponseDecision;
  /** v1.45 仅 decision === "answer" 时携带（契约 §2.1：answers 在 decision 之后、
   *  machine 之前）：已作答的题目各一条目，未答的题不出现。其它决定不带该键。 */
  answers?: AnswerEntry[];
  /** 目标机器（v1.1）：审批来自哪台机器就回哪台（非当前选中机器的审批
   *  也要能批）。 */
  machine?: string;
};

export type ControlFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "control";
  cmd: "stop" | "resume" | "switch";
  args?: string;
  machine?: string;
  /** v1.42 可选目标会话（完整 conv 形态，如 web:s-ab12）：stop 必须带上当前
   *  会话——缺省时网关落默认会话，非默认会话里点停止停不掉当前任务。旧网关
   *  忽略该字段（未知键）；缺席时帧字节与升级前一致。 */
  convId?: string;
};

export type SyncFrame = { v: typeof PROTOCOL_VERSION; type: "sync"; machine?: string };
export type PingFrame = { v: typeof PROTOCOL_VERSION; type: "ping"; machine?: string };

/** v1.2 设备管理：请求已登录设备列表。 */
export type DeviceListFrame = { v: typeof PROTOCOL_VERSION; type: "device_list" };

/** v1.2 设备管理：吊销设备（deviceId = devices 帧里的 id）。 */
export type DeviceRevokeFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "device_revoke";
  deviceId: string;
};

/** v1.3 通行钥匙管理：请求已注册 passkey 列表。 */
export type CredListFrame = { v: typeof PROTOCOL_VERSION; type: "cred_list" };

/** v1.3 通行钥匙管理：删除（credId = creds 帧里的 id）。 */
export type CredRevokeFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "cred_revoke";
  credId: string;
};

// ---------------------------------------------------------------------------
// v1.5 管理帧（浏览器 → relay 自产自消；全部带 adminToken，缺失/无效回
// error{admin_auth_required}。adminToken 来自 re-auth（lib/webauthn.ts），
// 5 分钟有效，内存态（lib/admin.ts）。管理帧恒明文（relay 消费，不经网关）。
// ---------------------------------------------------------------------------

/** 机器名约束（relay 侧同规）：1..=32 位 [a-zA-Z0-9_-]。 */
export const MACHINE_NAME_RE = /^[a-zA-Z0-9_-]{1,32}$/;

/** 网关 ed25519 公钥约束：64 位 hex（大小写宽容，提交前归一小写）。 */
export const PUBKEY_HEX_RE = /^[0-9a-fA-F]{64}$/;

export function machineNameValid(name: string): boolean {
  return MACHINE_NAME_RE.test(name);
}

export function machinePubkeyValid(pubkey: string): boolean {
  return PUBKEY_HEX_RE.test(pubkey);
}

export type MachineListFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "machine_list";
  adminToken: string;
};

export type MachineAddFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "machine_add";
  adminToken: string;
  name: string;
  /** 64 hex 网关公钥。 */
  pubkey: string;
};

export type MachineRemoveFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "machine_remove";
  adminToken: string;
  name: string;
};

export type UserTokenRotateFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "user_token_rotate";
  adminToken: string;
};

/** v1.5 配对批准（管理级，须 re-auth）：code = pairing_request 帧的 6 位码。 */
export type PairingApproveFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "pairing_approve";
  adminToken: string;
  code: string;
};

export type PairingDenyFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "pairing_deny";
  adminToken: string;
  code: string;
};

// ---------------------------------------------------------------------------
// v1.6 工作空间帧（浏览器 → 网关，E2E 业务帧）
// ---------------------------------------------------------------------------

/** 工作空间名约束（网关侧同规）：1..=32 位非空（trim 后）。 */
export const WORKSPACE_NAME_MAX = 32;

export function workspaceNameValid(name: string): boolean {
  const n = name.trim();
  return n.length >= 1 && n.length <= WORKSPACE_NAME_MAX;
}

/** v1.6 请求工作空间全量快照（网关回 workspaces 帧；连接 ready / 切机后发）。 */
export type WorkspaceListFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "workspace_list";
  /** 目标机器（v1.1 路由约定，同 message 族：多机模式必须带）。 */
  machine?: string;
};

/** v1.6 保存工作空间（name 1..=32 非空 trim 后；path 绝对路径）。 */
export type WorkspaceSaveFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "workspace_save";
  name: string;
  path: string;
  machine?: string;
};

/** v1.6 移除工作空间（按 name；成功/失败均回 workspaces 快照）。 */
export type WorkspaceRemoveFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "workspace_remove";
  name: string;
  machine?: string;
};

/** v1.6 绑定会话工作目录（convId 恒为完整 conv 形态；path 绝对路径；成功回
 *  conv_workdir 增量 + workspaces 快照）。 */
export type ConvWorkdirSetFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "conv_workdir_set";
  convId: string;
  path: string;
  machine?: string;
};

// ---------------------------------------------------------------------------
// v1.8 会话历史重放（浏览器 → 网关，E2E 业务帧）
// ---------------------------------------------------------------------------

/** v1.8 增量拉取会话出站日志：convId 恒为完整 conv 形态；since = 本地高水位
 *  （该 conv 已见的最大 seq，0 = 从头拉）；machine 同 message 族路由约定
 *  （多机模式必须带当前机器）。网关回 history 帧。 */
export type HistoryQueryFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "history_query";
  convId: string;
  since: number;
  machine?: string;
};

// ---------------------------------------------------------------------------
// v1.40 语音转写 whisper 主路径（浏览器 → 网关，E2E 业务帧；契约见头注）
// ---------------------------------------------------------------------------

/** v1.40 录音上行（字段名与网关契约逐字一致，不得偏离）：audio = 16kHz 单声
 *  道 16-bit PCM WAV 的 base64（SPA 纯前端编码，不走 MediaRecorder——免网关
 *  侧解码依赖；解码后 ≤8MB，录音上限 60s 截停，60s@16k16bit ≈ 1.92MB 恒在
 *  限内）；mime 恒 "audio/wav"；durationMs = 实际录音时长（毫秒）。machine
 *  同 message 族路由约定（业务帧，经 e2e outbound 判定包装）。网关回
 *  asr_result（新网关）或 error{asr_*}。 */
export type AsrRequestFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "asr_request";
  audio: string;
  mime: "audio/wav";
  durationMs: number;
  machine?: string;
};

// ---------------------------------------------------------------------------
// v1.41.3 会话删除（浏览器 → 网关，E2E 业务帧；契约见头注）
// ---------------------------------------------------------------------------

/** v1.41.3 删除会话：convId 恒为完整 conv 形态（`web:`/`peer:`/`local:`，
 *  与收到帧的回传纪律一致）；machine 同 message 族路由约定（多机模式必须带
 *  当前机器）。网关三处删除（sessions/outbound_log/卡片缓存）后回 workspaces
 *  快照 + 回执 text 帧（恒落 DEFAULT_CONV）；有进行中的轮次回
 *  error{code:"conv_busy"} 拒删（快照照回——SPA 本地先行移除的条目归位）。 */
export type ConvDeleteFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "conv_delete";
  convId: string;
  machine?: string;
};

// ---------------------------------------------------------------------------
// v1.42 待审批快照（浏览器 → 网关，业务帧，E2E 加密；契约见头注）
// ---------------------------------------------------------------------------

/** v1.42 查询某机器当前全部待审批：网关回 approvals 帧。machine 同 message
 *  族路由约定（多机模式必须带）。旧网关不认识该帧 type、不回任何帧。 */
export type ApprovalsQueryFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "approvals_query";
  machine?: string;
};

// ---------------------------------------------------------------------------
// v1.43 本地窗口看板（浏览器 → 网关，业务帧，E2E 加密；契约见头注）
// ---------------------------------------------------------------------------

/** v1.43 请求某机器当前在线的本地窗口快照：网关回一帧 windows（peer 通道未启用
 *  时不回任何帧）。machine 同 message 族路由约定（多机模式必须带）。 */
export type WindowsQueryFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "windows_query";
  machine?: string;
};

/** v1.43 关注 / 取消关注一个本地窗口（决定它跑完一轮是否推送）：网关处理完重发
 *  一帧 windows，让各设备的 watched 收敛。键序照契约示例
 *  （v / type / machine / name / watch）。 */
export type WindowWatchFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "window_watch";
  machine?: string;
  name: string;
  watch: boolean;
};

// ---------------------------------------------------------------------------
// v1.44 送达回执 + 网关版本 + 标签页关闭（浏览器 → 网关，业务帧，E2E 加密；
// 契约见头注）
// ---------------------------------------------------------------------------

/** v1.44 查询某机器网关的版本与可选能力：网关回 gateway_info{machine, version,
 *  caps}。machine 同 message 族路由约定（多机模式必须带；契约里没有 `name`
 *  之类的其它必填字段）。peer 通道是否启用无关，新网关都回；旧网关不认识该
 *  帧、不回任何帧——SPA 以「有没有回帧」判定是否支持回执。 */
export type GatewayInfoQueryFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "gateway_info_query";
  machine?: string;
};

/** v1.44 标签页关闭通知：封在 enc 里的业务帧，字面即契约原文
 *  `{"v":1,"type":"e2e_close"}`——**不带 machine**（中继按 enc 信封的 machine
 *  路由）。网关解开后删除解开它的那把会话密钥，不回任何帧；旧网关解开后按
 *  未知类型忽略。SPA 只在 pagehide 时发（WsManager）。 */
export type E2eCloseFrame = { v: typeof PROTOCOL_VERSION; type: "e2e_close" };

// ---------------------------------------------------------------------------
// v1.4 E2E 中继盲化（密码学构造与编码规约见 lib/e2e.ts 头注）
// ---------------------------------------------------------------------------

/** 握手第一步（浏览器 → 网关，经 relay 明文透传）：ek = 浏览器临时 X25519
 *  公钥（32B hex），n1 = 浏览器随机数（32B hex）。sid = 会话 id
 *  （hello_ack.session.id）：携带即定向加密形态（网关 enc{sid} 帧只投对应
 *  连接）；缺席 = 广播兼容模式（多浏览器同 token 时最后握手者有效）。 */
export type E2eHelloFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "e2e_hello";
  machine: string;
  ek: string;
  n1: string;
  sid?: string;
};

/** 加密业务帧（双向）：box = base64(nonce24 || XChaCha20-Poly1305(原帧 JSON))，
 *  machine = 会话所属机器（解密方据此选会话密钥；无需 sid——浏览器单会话）。
 *  方案C：fp 可选（新网关信封级新增，与 machine 同层的明文元数据）= 会话密钥
 *  指纹 16 hex——relay 据此把 enc 帧定向投给登记了该指纹的连接（旧网关缺席，
 *  缺席即旧格式）；box 内容零改动，SPA 不读该字段（逐把试解不变）。 */
export type EncFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "enc";
  machine: string;
  fp?: string;
  box: string;
};

/** 方案C 会话密钥指纹登记（浏览器 → relay，明文控制帧）：握手完成（active /
 *  confirming 皆持钥）后由 E2eCoordinator 经 sendFingerprint hook 直发（不经
 *  outbound() 的 enc 包装路径）。relay 解析后写**本连接**的绑定表并 `continue`
 *  ——不进业务路由、不回执（fire-and-forget：帧丢失只是回退广播，即现状行
 *  为）。fp = SHA-256(会话密钥) 前 8 字节的 16 位小写 hex（lib/e2e.ts
 *  keyFingerprint，与网关 enc 信封 fp 字段同一约定）。不带 sid：relay 从连接
 *  认证产物取会话（帧内 sid 可伪造），有意设计。**不得加入 BUSINESS_TYPES**
 *  （e2e.ts）——误入白名单会被 enc 信封包住，relay 无法解析。 */
export type E2eFingerprintFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "e2e_fingerprint";
  machine: string;
  fp: string;
};

export type OutboundFrame =
  | HelloFrame
  | MessageFrame
  | ApprovalResponseFrame
  | ControlFrame
  | SyncFrame
  | PingFrame
  | DeviceListFrame
  | DeviceRevokeFrame
  | CredListFrame
  | CredRevokeFrame
  | E2eHelloFrame
  | EncFrame
  | E2eFingerprintFrame
  | MachineListFrame
  | MachineAddFrame
  | MachineRemoveFrame
  | UserTokenRotateFrame
  | PairingApproveFrame
  | PairingDenyFrame
  | WorkspaceListFrame
  | WorkspaceSaveFrame
  | WorkspaceRemoveFrame
  | ConvWorkdirSetFrame
  | HistoryQueryFrame
  | AsrRequestFrame
  | ConvDeleteFrame
  | ApprovalsQueryFrame
  | WindowsQueryFrame
  | WindowWatchFrame
  | GatewayInfoQueryFrame
  | E2eCloseFrame;

/** 出站帧序列化（undefined 字段不序列化，与网关入站解析兼容）。 */
export function encodeFrame(frame: OutboundFrame): string {
  return JSON.stringify(frame);
}

// ---------------------------------------------------------------------------
// 入站帧（网关/relay → 浏览器）
// ---------------------------------------------------------------------------

/** v1.2：hello_ack 可选携带 session（旧 relay 缺席 → SPA 回退 USER_TOKEN
 *  直连模式，行为与 v1.1 完全一致）。 */
export type HelloAckFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "hello_ack";
  role: string;
  session?: SessionInfo;
};

export type MachineFrame = { v: typeof PROTOCOL_VERSION; type: "machine"; online: boolean };

/** v1.1：relay→浏览器全量在线机器快照（连接后推一次，此后任一网关上下线再推）。 */
export type MachinesFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "machines";
  online: string[];
};

/** v1.5 起可带 message（machine_invalid 等 relay 自产错误的说明文字）。 */
export type ErrorFrame = { v: typeof PROTOCOL_VERSION; type: "error"; code: string; message?: string };

export type TextFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "text";
  convId: string;
  text: string;
  /** 协议预留位（web 侧恒不发，类型保留）。 */
  hint?: string;
  /** 来源机器（v1.1）；旧网关缺席 → 归 DEFAULT_MACHINE。 */
  machine?: string;
  /** v1.36 网关落盘同源时间戳（unix 毫秒，与该消息 outbound_log 落盘行同值；
   *  一次取值同源，见网关 send_text/log_outbound_text）。旧网关缺席 → SPA
   *  回落本地到达时间（appendEntry 盖 Date.now()，重放去重不命中=退化重复）。 */
  at?: number;
  /** v1.41.8 可选：true = 该文本是**本用户自己发出**的消息镜像（网关回投
   *  peer 会话的驾驶舱出站文本），reducer 按 user 条目入会话并与本机回显
   *  去重。缺席/false/非布尔 = 既有语义（agent 文本）——校验不因该字段拒帧，
   *  消费侧只认严格的布尔 true。旧网关不发该键。 */
  self?: boolean;
};

/** card（新建/sync 重发）与 card_patch（更新）同形，仅 type 不同。 */
export type CardFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "card" | "card_patch";
  convId: string;
  /** 同 conv 内卡片的幂等 key：同 messageId 覆盖（整卡替换语义，非 diff）。 */
  messageId: string;
  card: CardPayload;
  state: CardFrameState;
  machine?: string;
};

export type ApprovalRequestFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "approval_request";
  convId: string;
  requestId: string;
  tool: string;
  inputSummary: string;
  machine?: string;
  /** v1.37 该次审批的超时预算（秒，非剩余时间）：SPA 以本地收到时刻起倒数。
   *  缺席 = 旧网关，条目不渲染倒计时。 */
  timeoutSecs?: number;
  /** v1.45 问题卡题目（契约 §2.2）：仅 tool 为 AskUserQuestion 且网关解析其
   *  input 成功时携带；存在即渲染成问题卡（点选 / 自由输入回答），缺席 = 通用
   *  审批面板（旧网关，或 input 解析失败退回通用审批）。存在时形状须通过
   *  questionsOk，否则整帧拒收。 */
  questions?: Question[];
};

/** v1.45：approval_resolved 的决定值多一个 "answered"——用户回答了问题卡
 *  （message 为答案摘要，如 `环境=国服生产（cn）；检查项=单测、性能回归`）。 */
export type ResolvedDecision = ApprovalDecision | "cancelled" | "answered";

export type ApprovalResolvedFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "approval_resolved";
  convId: string;
  requestId: string;
  decision: ResolvedDecision;
  message?: string;
  machine?: string;
};

export type PongFrame = { v: typeof PROTOCOL_VERSION; type: "pong" };

/** v1.2 已登录设备项（devices 帧）。lastSeen/created 容错为可选（缺席仅
 *  影响展示，不影响协议可用性）。 */
export type DeviceInfo = {
  id: string;
  name: string;
  connected: boolean;
  lastSeen?: number;
  created?: number;
};

/** v1.2：relay→浏览器设备列表快照（device_list 请求 / device_revoke 后回）。 */
export type DevicesFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "devices";
  devices: DeviceInfo[];
};

/** v1.3 已注册通行钥匙项（creds 帧）。created 为 unix 秒（缺席仅影响展示）。 */
export type PasskeyInfo = { id: string; label: string; created?: number };

/** v1.3：relay→浏览器通行钥匙列表快照（cred_list 请求 / cred_revoke 后回）。 */
export type CredsFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "creds";
  credentials: PasskeyInfo[];
};

// ---------------------------------------------------------------------------
// v1.5 管理/配对入站帧（relay 自产，恒明文）
// ---------------------------------------------------------------------------

/** machines_cfg 机器条目：pubkey_fp = 网关公钥 SHA-256 指纹前 16 hex（relay
 *  侧计算）；created = unix 秒（容错可选，缺席仅影响展示）。 */
export type MachineCfg = { name: string; pubkey_fp: string; created?: number };

/** v1.5：机器配置列表快照（machine_list 请求 / machine_add / machine_remove
 *  成功后回；管理页机器区数据源）。 */
export type MachinesCfgFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "machines_cfg";
  machines: MachineCfg[];
};

/** v1.5：USER_TOKEN 轮换结果。token 是新值明文——**仅此一次返回**，SPA 以
 *  结果弹层展示一次（复制落 ~/.imagent/web-relay.env），不落任何存储。 */
export type UserTokenRotatedFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "user_token_rotated";
  token: string;
};

/** v1.5：relay 向全部已认证会话广播的配对请求（新设备在登录页发起
 *  hello{pairing} 时产生）。expiresAt unix 秒（容错可选）。 */
export type PairingRequestFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "pairing_request";
  code: string;
  device: string;
  expiresAt?: number;
};

/** v1.5：配对等待确认（发往配对连接本身）：6 位数字码，5 分钟有效。 */
export type PairingPendingFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "pairing_pending";
  code: string;
};

// ---------------------------------------------------------------------------
// v1.6 工作空间帧（网关 → 浏览器，E2E 业务帧，经 enc 解密后二次分发进 reducer）
// ---------------------------------------------------------------------------

/** v1.6 工作空间条目（workspaces 帧 items 元素）。lastUsedAt unix 秒，可选
 *  （对齐 Rust skip_serializing_if——缺席即未序列化）。 */
export type WorkspaceInfo = { name: string; path: string; lastUsedAt?: number };

/** v1.7 会话持久化条目（workspaces 帧可选 sessions 段元素，契约 B 段）：
 * id = 完整 conv（store sessions 表 web: 前缀行）、title = 显示名（v1.9 三
 * 档：手动名 > 语义标题 > first_prompt 按 Unicode 码点截 24 字符）、
 * updatedAt = unix 秒。 */
export type SessionSummary = { id: string; title: string; updatedAt: number };

/** v1.8 模型菜单项（workspaces 帧可选 models 段 options 元素）：label = 菜单
 *  显示名（别名 sonnet/opus/haiku 或官方模型名）；target = 第三方映射的
 *  实际模型 id（无映射为 null——网关按可空字符串序列化，非缺席）。 */
export type ModelOption = { label: string; target: string | null };

/** v1.8 workspaces 帧可选 models 段（模型菜单动态化，网关侧汇聚）：current =
 *  /model 命令热设值（null = 未设置，跟随 CLI 默认）；cliDefault =
 *  settings.json env.ANTHROPIC_MODEL（CLI 侧默认模型，无则 null）；
 *  options = 菜单项（网关侧空 options 整段不下发）。 */
export type ModelsInfo = {
  current: string | null;
  cliDefault: string | null;
  options: ModelOption[];
};

/** v1.36 workspaces 帧可选 backends 段（新会话引擎选择，网关侧汇聚）：
 *  current = 网关默认引擎名；options = 全注册表引擎名（内置 default 在首、
 *  保序）。段缺席 = 旧网关/空注册表。 */
export type BackendsInfo = { current: string; options: string[] };

/** v1.6 工作空间全量快照（唯一事实源）：default = 该机器 default_workdir
 *  绝对路径；convs = convId → workdir 绝对路径（含 local: 前缀会话）。machine
 *  = 来源机器（旧网关缺席 → 归 DEFAULT_MACHINE）。v1.7 起可选携带 sessions
 *  （该机器持久化的历史会话列表，按 updatedAt 降序；旧网关缺席 → 不合并）；
 *  v1.8 起可选携带 models（/model 菜单数据，旧网关缺席 → SPA 内置兜底）；
 *  v1.36 起可选携带 backends（新会话引擎选择，畸形整段丢弃按缺席）；
 *  v1.40 起可选携带 asr（语音转写能力通告，缺席/false = 旧网关或未配置）。 */
export type WorkspacesFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "workspaces";
  default: string;
  workspaces: WorkspaceInfo[];
  convs: Record<string, string>;
  machine?: string;
  sessions?: SessionSummary[];
  models?: ModelsInfo;
  backends?: BackendsInfo;
  asr?: boolean;
};

/** v1.6 会话工作目录增量（conv_workdir_set 成功后随 workspaces 快照一起回）。 */
export type ConvWorkdirFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "conv_workdir";
  convId: string;
  workdir: string;
  machine?: string;
};

// ---------------------------------------------------------------------------
// v1.8 会话历史重放（网关 → 浏览器，E2E 业务帧，经 enc 解密后二次分发进 reducer）
// ---------------------------------------------------------------------------

/** v1.8 history 帧 entries 元素（与 StreamEntry 对齐的子集）：text 带 at
 *  （网关出站日志的 unix 毫秒）；card 恒为终态快照（state="done"）。key 前缀
 *  `h:` + seq（如 "h:42"）——与实时条目（text:N / card:m:c:msg）及本地恢复
 *  条目（h:text:N）键空间区分。v1.41.8：text 条目可选 self（落盘 payload
 *  透传，语义同 TextFrame.self——重放时转 user 条目；非布尔按缺席）。 */
export type HistoryEntry =
  | { kind: "text"; key: string; text: string; at: number; self?: boolean }
  | { kind: "card"; key: string; messageId: string; card: CardPayload; state: "done" };

/** v1.8 会话历史重放响应：entries = seq > since 的行（升序，≤500；空数组 =
 *  无增量，仅更新水位）；lastSeq = 该 conv 当前最大 seq（无任何记录时 0）；
 *  trimmed = 因 GC 返回集不含 since 之前的完整历史（客户端应丢弃本地该 conv
 *  缓存、以返回集重建）。machine = 来源机器（缺席归 DEFAULT_MACHINE）。 */
export type HistoryFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "history";
  convId: string;
  entries: HistoryEntry[];
  lastSeq: number;
  trimmed: boolean;
  machine?: string;
};

// ---------------------------------------------------------------------------
// v1.40 语音转写（网关 → 浏览器，E2E 业务帧，经 enc 解密后由 ws 连接层拦截）
// ---------------------------------------------------------------------------

/** v1.40 转写回包（字段名与网关契约逐字一致）：text = whisper 转写文本；
 *  durationMs = 音频时长（毫秒，回显用，网关批并行实现——旧网关无此帧，SPA
 *  按无响应超时处理）。**不进消息流**：ws 连接层在 onFrame 分发前拦截，经
 *  onAsrResult 回调直达 App → Composer（回填输入框）；reducer 侧仅防御性
 *  忽略（见 reduceFrame case 注释）。machine 同族（注入面判定取它）。 */
export type AsrResultFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "asr_result";
  text: string;
  durationMs: number;
  machine?: string;
};

/** v1.40 App → Composer 的语音转写 UI 事件（回包与 error 归一为一个事件
 *  流，prop 引用变化驱动 Composer effect）：result = asr_result 回包（文本
 *  追加输入框）；error = error 帧 asr_* code（行内 alert 人话映射）。每次
 *  事件构造新对象（同文本的连续回包也保证触发）。 */
export type AsrUiEvent =
  | { kind: "result"; text: string; durationMs: number }
  | { kind: "error"; code: string };

/** v1.42 待审批快照条目（approvals 帧 items 元素，字段名与网关契约逐字一致）。 */
export type ApprovalSnapshotItem = {
  /** 完整 conv 形态。 */
  convId: string;
  requestId: string;
  tool: string;
  /** 可为空串。 */
  inputSummary: string;
  /** **剩余**秒数（正整数）——区别于 approval_request.timeoutSecs（超时预算）。
   *  两者落同一个 PendingApproval.timeoutSecs 字段，但锚点 at 不同：实时条目
   *  的 at 是收到预算的时刻，快照条目的 at 是套用快照的时刻，截止时刻一致。 */
  timeoutSecs: number;
  /** v1.45 问题卡题目（契约 §2.3，键序在 inputSummary 之后、timeoutSecs 之前；
   *  缺席省略）：与 approval_request 同形，存在即问题卡。 */
  questions?: Question[];
};

/** v1.42 待审批快照（网关 → 浏览器，E2E 业务帧）：items = 该机器当前**全部**
 *  待审批的权威集合（空数组 = 该机器没有待审批）。它是 approvals_query 的
 *  应答；SPA 在 App 层 onFrame 拦截并转成 approvals_snapshot（见
 *  applyApprovalsSnapshot）——对齐需要「查询发出时刻」这个只有 App 层持有的
 *  上下文，故不进 protocol reducer 的帧路径。 */
export type ApprovalsFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "approvals";
  machine: string;
  items: ApprovalSnapshotItem[];
};

// ---------------------------------------------------------------------------
// v1.43 本地窗口快照（网关 → 浏览器，E2E 业务帧，经 enc 解密后进 reducer）
// ---------------------------------------------------------------------------

/** v1.43 本地窗口状态：注册表里的 busy / idle / waiting，以及「不是前三者或
 *  缺失」时的 unknown（网关侧归一）。 */
export type WindowStatus = "busy" | "idle" | "waiting" | "unknown";

/** v1.43 本地窗口条目（windows 帧 items 元素，字段名与网关契约逐字一致）。 */
export type WindowInfo = {
  name: string;
  status: WindowStatus;
  /** 等待原因（status 为 waiting 时才有；网关为 None 时不带该键）。 */
  waitingFor?: string;
  cwd: string;
  /** 窗口启动时刻（unix 毫秒；网关缺失时不带该键）。 */
  startedAt?: number;
  /** 最近一次写状态的时刻（unix 毫秒；网关缺失时不带该键）——界面上「空闲 ·
   *  N 分钟前」的时间取自它。 */
  statusUpdatedAt?: number;
  /** 当前是否被关注：跨设备的全局状态，由网关持久化（任一设备点星标即全局
   *  生效，重启保留）。SPA 不保存关注名单，界面上只认这个值。 */
  watched: boolean;
};

/** v1.49 peer 通道健康状态（windows 帧 peerChannelHealth.state 的四值字面量，
 *  与网关 serde 输出逐字一致；starting（不可判定）态网关侧省略整段——SPA 契约
 *  只认四值，缺席即旧形态帧或启动首扫前的不可判定窗口，语义见 PeerChannelHealth）。 */
export type PeerChannelHealthState = "ok" | "registry_parse_degraded" | "no_entries" | "hook_stale";

/** v1.49 peer 通道健康断面（windows 帧可选段 peerChannelHealth，字段名与网关
 *  契约逐字一致）：state = 判定结论（注册表条目 / 钩子上报链路的对账），其余
 *  为原始指标投影（自网关进程启动起累计，看趋势不看绝对值——侧栏徽标只消费
 *  state，其余字段留给排查；网关恒带全键，无缺键形态）。 */
export type PeerChannelHealth = {
  state: PeerChannelHealthState;
  /** 最近一次 scan 解析成功的注册表条目数（归零持续超阈 = 断链主信号）。 */
  registryEntries: number;
  /** 注册表条目解析失败累计（benign 基线下也持续缓涨，非零不是信号）。 */
  registryParseFail: number;
  /** peer 入站帧解析失败累计（对端帧契约变化信号，不参与判定）。 */
  frameMalformed: number;
  /** Stop 钩子上报总量累计（对账基准）。 */
  hookReportTotal: number;
  /** 钩子上报对账 matched 累计 = total − unmatched。 */
  hookMatched: number;
};

/** v1.53 后台任务判定状态（windows 帧 backgroundTask.state 的六值字面量，
 *  与网关 serde 输出（snake_case 变体名）逐字一致；网关本进程尚无判定记录时
 *  省整段——缺席即「启动以来没有后台任务判定 issue」，语义见 BackgroundTaskInfo）。
 *  v14 批B：新增第六值 bg_active_timeout（Active 态等待超 BG_ACTIVE_MAX 上限的
 *  显式收尾，2026-12-12 P1-5——网关侧第六变体同批落地）。 */
export type BackgroundTaskState =
  | "unconfirmed_timeout"
  | "exited_while_unconfirmed"
  | "exited_while_active"
  | "post_zero_timeout"
  | "post_zero_abnormal_exit"
  | "bg_active_timeout";

/** v1.53 后台任务最近判定断面（windows 帧可选段 backgroundTask，字段名与网关
 *  契约逐字一致）：这是**断面**而非逐轮状态——网关进程级单槽，保留最近一次
 *  判定（重启即清零），时间戳供判断新鲜度。纯 UI 可选段（侧栏告警徽标）。 */
export type BackgroundTaskInfo = {
  state: BackgroundTaskState;
  /** 判定时刻（epoch 秒——SPA 相对时间展示前须 ×1000 转 ms）。 */
  at: number;
};

/** v1.43 某机器的窗口快照内容（AppState.windows 的值 / Sidebar 的数据源）：
 *  hookInstalled = 该机器 Claude Code 用户级配置里是否装了指向本网关的 Stop
 *  钩子；items = 在线窗口（网关已按 startedAt 降序、同值按 name 升序排好）；
 *  v1.49 起 peerChannelHealth = peer 通道健康断面（最新一帧的可选段落表）；
 *  v1.53 起 backgroundTask = 后台任务最近判定断面（同为加性可选段）。 */
export type MachineWindows = {
  hookInstalled: boolean;
  /** v1.49 peer 通道健康断面（undefined = 从未收到过该段——旧网关 / 网关
   *  starting 态省键，侧栏不出健康徽标）。 */
  peerChannelHealth?: PeerChannelHealth;
  /** v1.53 后台任务最近判定断面（undefined = 从未收到过 / 网关无判定记录
   *  省键，侧栏不出告警徽标）。 */
  backgroundTask?: BackgroundTaskInfo;
  items: WindowInfo[];
};

/** v1.43 本地窗口快照：应答 windows_query、window_watch 处理完、以及网关轮询
 *  发现快照变化时都会发同一形态的帧。items 可为空数组（peer 通道已启用但没有
 *  在线窗口）。它是机器级数据（不是会话级），不随当前会话变化。v1.49 起带可选
 *  段 peerChannelHealth（加性可选段：评估为 starting 时网关省略整键——缺席即
 *  旧形态帧，旧 SPA 容忍未知字段、新 SPA 消费四值）；v1.53 起再带可选段
 *  backgroundTask（同款纪律：网关无判定记录时省略整键）。 */
export type WindowsFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "windows";
  machine: string;
  hookInstalled: boolean;
  /** v1.49 可选段：peer 通道健康断面（缺省 = starting / 旧网关，侧栏不出徽标）。 */
  peerChannelHealth?: PeerChannelHealth;
  /** v1.53 可选段：后台任务最近判定断面（缺省 = 旧网关 / 无判定记录，
   *  侧栏不出徽标）。 */
  backgroundTask?: BackgroundTaskInfo;
  items: WindowInfo[];
};

// ---------------------------------------------------------------------------
// v1.44 送达回执 + 网关版本（网关 → 浏览器，E2E 业务帧，经 enc 解密后进 reducer）
// ---------------------------------------------------------------------------

/** ack 帧的两种状态：received = 网关已收到并接下这条消息（进入入站队列后立即
 *  发出；证明的是「到达了网关」）；rejected = Dispatcher 在明确的丢弃点拒绝。 */
export type AckStatus = "received" | "rejected";

/** ack{rejected} 的原因码（契约四值；message 是对应的中文人话）。 */
export type AckReason = "not_allowed" | "queue_full" | "peer_unreachable" | "malformed";

/** 本机回显（user 条目）的送达状态（仅支持回执的机器才有，见 StreamEntry.user）：
 *  pending = 已发出、等回执；sent = 网关已收到（received）；failed = 网关明确
 *  拒绝（rejected）；unconfirmed = 等不到回执（超时 / 断线 / 进程重启后无从
 *  得知）——迟到的 received 仍会把它翻回 sent。 */
export type AckState = "pending" | "sent" | "failed" | "unconfirmed";

/** v1.44 送达回执：按 clientId 关联回本机回显（字段名与键序照契约：v / type /
 *  machine / clientId / convId / status / reason / message，后两者缺席省略）。
 *  同一 clientId 至多一条 received 和一条 rejected，received 恒先到。只有带
 *  合规 clientId 的 message 帧才会收到回执；别的设备发的消息在本机找不到对应
 *  条目，忽略。 */
export type AckFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "ack";
  machine: string;
  clientId: string;
  convId: string;
  status: AckStatus;
  reason?: AckReason;
  message?: string;
};

/** v1.44 网关版本与可选能力（gateway_info_query 的应答；键序照契约：v / type /
 *  machine / version / caps）。version = 网关 CARGO_PKG_VERSION；caps = 可选
 *  能力字面量数组，目前只有 "acks"（支持送达回执）。旧网关不回这个帧。 */
export type GatewayInfoFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "gateway_info";
  machine: string;
  version: string;
  caps: string[];
};

/** gateway_info 落表后的条目形态（AppState.gatewayInfo 的值）。 */
export type GatewayInfo = { version: string; caps: string[] };

/** 窗口名 → 它的会话 id（v1.41 起 `peer:<窗口名>` 会话已存在：本地 select_conv
 *  即可打开，发文本即投递该窗口，窗口回信落同一会话）。 */
export function peerConvOf(name: string): string {
  return `peer:${name}`;
}

/** 窗口状态 → 界面文字。 */
export function windowStatusText(status: WindowStatus): string {
  switch (status) {
    case "busy":
      return "运行中";
    case "idle":
      return "空闲";
    case "waiting":
      return "等待确认";
    case "unknown":
      return "未知";
  }
}

/** 注册表里已观察到的 waitingFor 取值 → 人话；没见过的原因原样返回（网关侧
 *  以后出现新原因时界面按原文显示，不至于留白）。 */
export function waitingForText(reason: string): string {
  switch (reason) {
    case "dialog open":
      return "等你确认";
    case "input needed":
      return "等你输入";
    case "sandbox request":
      return "等沙箱授权";
    case "goal proposal":
      return "等你定目标";
    default:
      return reason;
  }
}

const MINUTE_MS = 60_000;
const HOUR_MS = 3_600_000;
const DAY_MS = 86_400_000;

/** 相对时间（窗口行「N 分钟前」）：缺失返回空串（调用方据此省掉分隔符）；
 *  不足 60 秒「刚刚」、不足 60 分钟「N 分钟前」、不足 24 小时「N 小时前」、
 *  否则「N 天前」。now 由调用方传入（纯函数，便于单测；界面用 useNow 驱动
 *  分钟级刷新）。快照时间可能略晚于本机时钟（两台机器的时钟偏差）——差值为负
 *  落在「刚刚」，不必另设分支。 */
export function relativeTime(at: number | undefined, now: number): string {
  if (at === undefined) {
    return "";
  }
  const diff = now - at;
  if (diff < MINUTE_MS) {
    return "刚刚";
  }
  if (diff < HOUR_MS) {
    return `${Math.floor(diff / MINUTE_MS)} 分钟前`;
  }
  if (diff < DAY_MS) {
    return `${Math.floor(diff / HOUR_MS)} 小时前`;
  }
  return `${Math.floor(diff / DAY_MS)} 天前`;
}

/** v1.4 握手第二步（网关 → 浏览器，经 relay 明文透传）：gk = 网关 X25519
 *  公钥（32B hex），n2 = 网关随机数（32B hex），sig = 网关 ed25519 对
 *  bytes(ek)||bytes(gk)||bytes(n1)||bytes(n2) 的签名（64B hex），ik = 网关
 *  ed25519 身份公钥（32B hex——首次连接（未 pin）无信任锚，必须随帧携带供
 *  TOFU 确认；id/pk 为宽容别名，解析侧兼容）。 */
export type E2eAckFrame = {
  v: typeof PROTOCOL_VERSION;
  type: "e2e_ack";
  machine: string;
  gk: string;
  n2: string;
  sig: string;
  ik?: string;
  /** 宽容别名（跨实现字段命名差异）：ik/id/pk 任一存在即接受，e2e 层归一。 */
  id?: string;
  pk?: string;
};

export type InboundFrame =
  | HelloAckFrame
  | MachineFrame
  | MachinesFrame
  | ErrorFrame
  | TextFrame
  | CardFrame
  | ApprovalRequestFrame
  | ApprovalResolvedFrame
  | PongFrame
  | DevicesFrame
  | CredsFrame
  | E2eAckFrame
  | EncFrame
  | MachinesCfgFrame
  | UserTokenRotatedFrame
  | PairingRequestFrame
  | PairingPendingFrame
  | WorkspacesFrame
  | ConvWorkdirFrame
  | HistoryFrame
  | AsrResultFrame
  | ApprovalsFrame
  | WindowsFrame
  | AckFrame
  | GatewayInfoFrame;

// ---------------------------------------------------------------------------
// parseFrame：v/type 校验 + 每类帧关键字段存在性校验，非法返回 null（不抛）
// ---------------------------------------------------------------------------

type FieldCheck = (o: Record<string, unknown>) => boolean;

const isStr = (o: Record<string, unknown>, k: string) => typeof o[k] === "string";

/** v1.42 非空字符串字段：approvals 帧的 machine 与快照条目的 convId /
 *  requestId / tool 必须有值（空串会让快照无处归属 / 条目无法幂等与回传）。 */
const isNonEmptyStr = (o: Record<string, unknown>, k: string): boolean =>
  typeof o[k] === "string" && o[k] !== "";

/** v1.1 可选 machine 字段：缺席或字符串才合法。 */
const machineOk = (o: Record<string, unknown>): boolean =>
  o.machine === undefined || typeof o.machine === "string";

/** v1.36 text 帧可选 at（unix 毫秒，网关落盘同源）：缺席放行（旧网关）；
 *  存在时须为有限非负整数（Number.isInteger 已排除 NaN/±Infinity，与 history
 *  lastSeq 的校验形态一致）。 */
const atOk = (o: Record<string, unknown>): boolean =>
  o.at === undefined || (typeof o.at === "number" && Number.isInteger(o.at) && o.at >= 0);

/** v1.37 approval_request 可选 timeoutSecs（超时预算秒数）：缺席放行（旧网关）；
 *  存在时须为有限正数（秒可为非整数，宽容不设整型约束）。 */
const timeoutSecsOk = (o: Record<string, unknown>): boolean =>
  o.timeoutSecs === undefined ||
  (typeof o.timeoutSecs === "number" && Number.isFinite(o.timeoutSecs) && o.timeoutSecs > 0);

/** v1.40 asr_result 必带 durationMs（音频时长毫秒）：须为有限非负数（契约
 *  number≥0；非整数宽容——重采样边界可产生小数毫秒）。 */
const durationMsOk = (v: unknown): boolean =>
  typeof v === "number" && Number.isFinite(v) && v >= 0;

/** v1.40 workspaces 快照可选 asr（语音转写能力通告）：缺席放行（旧网关/
 *  未配置同义 false）；存在须为 boolean。 */
const asrOk = (o: Record<string, unknown>): boolean =>
  o.asr === undefined || typeof o.asr === "boolean";

/** v1.39 执行链条目可选 diff（ToolCallPayload.diff）：缺席放行（旧网关/仅
 *  通知场景）；存在须为 string（超长容忍——渲染层截断 400 行，校验不拒）。
 *  只对新增可选字段做形状兜底：tool_calls 其余深层字段沿用「载荷完整性由
 *  网关保证」的既有宽松策略（非数组/畸形元素不在此拒，渲染层防御）。 */
const toolCallDiffOk = (card: Record<string, unknown>): boolean => {
  const calls = card.tool_calls;
  if (!Array.isArray(calls)) {
    return true;
  }
  return calls.every((c) => {
    if (typeof c !== "object" || c === null) {
      return true;
    }
    const d = (c as Record<string, unknown>).diff;
    return d === undefined || typeof d === "string";
  });
};

const cardShapeOk = (o: Record<string, unknown>): boolean =>
  isStr(o, "convId") &&
  isStr(o, "messageId") &&
  typeof o.card === "object" &&
  o.card !== null &&
  isStr(o.card as Record<string, unknown>, "text") &&
  toolCallDiffOk(o.card as Record<string, unknown>);

/** v1.2 hello_ack.session：缺席（旧 relay）或 {id,token,expiresAt} 形状齐备。 */
const sessionOk = (o: Record<string, unknown>): boolean => {
  const s = o.session;
  if (s === undefined) {
    return true;
  }
  if (typeof s !== "object" || s === null) {
    return false;
  }
  const r = s as Record<string, unknown>;
  return isStr(r, "id") && isStr(r, "token") && typeof r.expiresAt === "number";
};

/** v1.2 devices 帧元素：id/name 字符串、connected 布尔；lastSeen/created
 *  可选但出现即须为数字（容错展示字段）。 */
const deviceOk = (d: unknown): boolean => {
  if (typeof d !== "object" || d === null) {
    return false;
  }
  const r = d as Record<string, unknown>;
  return (
    isStr(r, "id") &&
    isStr(r, "name") &&
    typeof r.connected === "boolean" &&
    (r.lastSeen === undefined || typeof r.lastSeen === "number") &&
    (r.created === undefined || typeof r.created === "number")
  );
};

/** v1.3 creds 帧元素：id/label 字符串；created 可选但出现即须为数字。 */
const passkeyOk = (p: unknown): boolean => {
  if (typeof p !== "object" || p === null) {
    return false;
  }
  const r = p as Record<string, unknown>;
  return isStr(r, "id") && isStr(r, "label") && (r.created === undefined || typeof r.created === "number");
};

/** v1.5 machines_cfg 帧元素：name/pubkey_fp 字符串；created 可选但出现即须
 *  为数字（容错展示字段）。 */
const machineCfgOk = (m: unknown): boolean => {
  if (typeof m !== "object" || m === null) {
    return false;
  }
  const r = m as Record<string, unknown>;
  return isStr(r, "name") && isStr(r, "pubkey_fp") && (r.created === undefined || typeof r.created === "number");
};

/** v1.6 workspaces 帧元素：name/path 字符串；lastUsedAt 可选但出现即须为
 *  数字（对齐 Rust skip_serializing_if）。 */
const workspaceOk = (w: unknown): boolean => {
  if (typeof w !== "object" || w === null) {
    return false;
  }
  const r = w as Record<string, unknown>;
  return (
    isStr(r, "name") &&
    isStr(r, "path") &&
    (r.lastUsedAt === undefined || typeof r.lastUsedAt === "number")
  );
};

/** v1.6 workspaces.convs：记录（convId → workdir 绝对路径字符串）。 */
const convDirsOk = (c: unknown): boolean => {
  if (typeof c !== "object" || c === null || Array.isArray(c)) {
    return false;
  }
  return Object.values(c as Record<string, unknown>).every((v) => typeof v === "string");
};

/** v1.7 workspaces.sessions 元素（可选段）：id/title 字符串、updatedAt 数字；
 *  段本身缺席（旧网关）合法。 */
const sessionSummaryOk = (s: unknown): boolean => {
  if (typeof s !== "object" || s === null) {
    return false;
  }
  const r = s as Record<string, unknown>;
  return isStr(r, "id") && isStr(r, "title") && typeof r.updatedAt === "number";
};

/** v1.8 workspaces.models.options 元素：label 字符串；target 字符串或 null
 *  （无映射的 null 形态——契约非缺席）。 */
const modelOptionOk = (o: unknown): boolean => {
  if (typeof o !== "object" || o === null) {
    return false;
  }
  const r = o as Record<string, unknown>;
  return isStr(r, "label") && (r.target === null || typeof r.target === "string");
};

/** v1.8 workspaces.models 段（可选）：current/cliDefault 字符串或 null、
 *  options 为全合法元素数组；段本身缺席（旧网关）合法。 */
const modelsOk = (m: unknown): boolean => {
  if (typeof m !== "object" || m === null) {
    return false;
  }
  const r = m as Record<string, unknown>;
  return (
    (r.current === null || typeof r.current === "string") &&
    (r.cliDefault === null || typeof r.cliDefault === "string") &&
    Array.isArray(r.options) &&
    r.options.every(modelOptionOk)
  );
};

/** v1.36 workspaces.backends 段形状（类型谓词，reducer 落表净化用）：current
 *  非空 string、options 为非空 string 数组（契约：default 在首，空 options 网
 *  关整段不下发）。与 models 的「畸形整帧拒」不同，本段纯 UI 可选，畸形**整段
 *  丢弃按缺席**（不拒帧）——parseFrame 不拦，reducer 落表处据此净化（引擎行
 *  优雅降级不渲染，其余快照段不受牵连）。 */
const backendsOk = (b: unknown): b is BackendsInfo => {
  if (typeof b !== "object" || b === null) {
    return false;
  }
  const r = b as Record<string, unknown>;
  return (
    typeof r.current === "string" &&
    r.current.length > 0 &&
    Array.isArray(r.options) &&
    r.options.length > 0 &&
    r.options.every((x) => typeof x === "string" && x.length > 0)
  );
};

// v1.49 windows.peerChannelHealth.state 的四值字面量（与网关 serde 输出逐字一致；
// starting 态网关侧省键，不在帧契约内）。
const PEER_HEALTH_STATES: readonly string[] = [
  "ok",
  "registry_parse_degraded",
  "no_entries",
  "hook_stale",
];

/** v1.49 健康断面指标形状：有限非负数字（计数器 / gauge 的 JSON 数字投影）。 */
const peerMetricOk = (v: unknown): boolean =>
  typeof v === "number" && Number.isFinite(v) && v >= 0;

/** v1.49 windows.peerChannelHealth 段形状（类型谓词，reducer 落表净化用）：state
 *  四值之一、五个指标均为有限非负数字（网关恒带全键，无缺键形态）。与 backends
 *  同款：本段纯 UI 可选（侧栏健康徽标），畸形**整段丢弃按缺席**（不拒帧）——
 *  parseFrame 不拦，reducer 落表处据此净化（徽标优雅降级不渲染，窗口条目与
 *  hookInstalled 等其余快照段不受牵连）。未知的 state 字面量同按畸形处理：帧
 *  照常消费（前向容忍），徽标降级缺席——网关加新状态时不致牵连整块看板。 */
const peerHealthOk = (h: unknown): h is PeerChannelHealth => {
  if (typeof h !== "object" || h === null) {
    return false;
  }
  const r = h as Record<string, unknown>;
  return (
    typeof r.state === "string" &&
    PEER_HEALTH_STATES.includes(r.state) &&
    peerMetricOk(r.registryEntries) &&
    peerMetricOk(r.registryParseFail) &&
    peerMetricOk(r.frameMalformed) &&
    peerMetricOk(r.hookReportTotal) &&
    peerMetricOk(r.hookMatched)
  );
};

// v1.53 windows.backgroundTask.state 的五值字面量（与网关 serde 输出逐字一致；
// 网关无判定记录时省整段，不在帧契约内）。
const BACKGROUND_TASK_STATES: readonly string[] = [
  "unconfirmed_timeout",
  "exited_while_unconfirmed",
  "exited_while_active",
  "post_zero_timeout",
  "post_zero_abnormal_exit",
];

/** v1.53 windows.backgroundTask 段形状（类型谓词，reducer 落表净化用）：state
 *  五值之一、at 为有限非负数字（epoch 秒）。与 peerChannelHealth 同款纪律：
 *  本段纯 UI 可选（侧栏告警徽标），畸形**整段丢弃按缺席**（不拒帧）——
 *  parseFrame 不拦，reducer 落表处据此净化（徽标优雅降级不渲染，窗口条目与
 *  hookInstalled 等其余快照段不受牵连）。未知的 state 字面量同按畸形处理：
 *  帧照常消费（前向容忍），徽标降级缺席——网关加新变体时不致牵连整块看板。 */
const bgTaskOk = (b: unknown): b is BackgroundTaskInfo => {
  if (typeof b !== "object" || b === null) {
    return false;
  }
  const r = b as Record<string, unknown>;
  return (
    typeof r.state === "string" &&
    BACKGROUND_TASK_STATES.includes(r.state) &&
    typeof r.at === "number" &&
    Number.isFinite(r.at) &&
    r.at >= 0
  );
};

/** v1.56 卡片载荷 backgroundIssue 段形状（reducer 落表净化用）：五变体字面量
 *  之一即可（无其余字段）。与 bgTaskOk 同款纪律：纯 UI 可选段，畸形**整段丢弃
 *  按缺席**（不拒帧——卡片是主内容，段级问题不牵连整卡）；未知的变体字面量
 *  同按畸形处理（帧照常消费前向容忍——网关加新变体时旧 SPA 降级缺席）。历史
 *  sync 重放 / IndexedDB 恢复等宽松路径不经落表净化，渲染侧按词表成员兜底。 */
const cardBgIssueOk = (b: unknown): b is BackgroundTaskState =>
  typeof b === "string" && BACKGROUND_TASK_STATES.includes(b);

/** v1.56 card 载荷 backgroundIssue 落表净化（upsertCard 用）：畸形 / 未知变体
 *  字面量整段丢弃按缺席（浅拷贝去键，其余字段原样保留）；合法或缺席原对象
 *  直返（与 upsertCard 直存 frame.card 的既有零拷贝路径一致）。 */
const sanitizeCardBgIssue = (card: CardPayload): CardPayload => {
  if (card.backgroundIssue === undefined || cardBgIssueOk(card.backgroundIssue)) {
    return card;
  }
  return { ...card, backgroundIssue: undefined };
};

/** v1.8 history 帧 entries 元素：kind 二选一——text 需 key/text；card 需
 *  key/messageId + card 对象（载荷完整性由网关保证，card 深层字段不作逐项
 *  校验——与 StreamEntry 渲染路径一致，畸形载荷不致崩溃）。 */
const historyEntryOk = (e: unknown): boolean => {
  if (typeof e !== "object" || e === null) {
    return false;
  }
  const r = e as Record<string, unknown>;
  if (r.kind === "text") {
    return isStr(r, "key") && isStr(r, "text");
  }
  if (r.kind === "card") {
    return (
      isStr(r, "key") && isStr(r, "messageId") && typeof r.card === "object" && r.card !== null
    );
  }
  return false;
};

/** v1.42 approvals.items 元素形状：convId / requestId / tool 非空字符串、
 *  inputSummary 字符串（可空）、timeoutSecs **剩余**秒数须为正整数（0 = 已
 *  过期，网关不应下发；小数 / 负数 / 非数字一律畸形）。任一项畸形整帧拒收
 *  （见 INBOUND_CHECKS.approvals）。
 *  v1.45：可选 questions 段（问题卡）存在时须通过 questionsOk——快照会把面板上
 *  的待审批集合整体替换，畸形的题目段不能拿去渲染。 */
const approvalItemOk = (it: unknown): boolean => {
  if (typeof it !== "object" || it === null) {
    return false;
  }
  const r = it as Record<string, unknown>;
  const t = r.timeoutSecs;
  return (
    isNonEmptyStr(r, "convId") &&
    isNonEmptyStr(r, "requestId") &&
    isNonEmptyStr(r, "tool") &&
    typeof r.inputSummary === "string" &&
    typeof t === "number" &&
    Number.isInteger(t) &&
    t > 0 &&
    (r.questions === undefined || questionsOk(r.questions))
  );
};

const WINDOW_STATUSES: readonly string[] = ["busy", "idle", "waiting", "unknown"];

/** v1.43 windows.items 元素形状：name 非空字符串（空串没法建 peer: 会话，也没法
 *  作为 window_watch 的 name）、status 四值之一、waitingFor 缺席或字符串、cwd
 *  字符串、
 *  startedAt / statusUpdatedAt 缺席或有限数字（契约里两者为 None 时省略键，
 *  非 null）、watched 布尔。任一项畸形整帧拒收（见 INBOUND_CHECKS.windows）。 */
const windowOk = (w: unknown): boolean => {
  if (typeof w !== "object" || w === null) {
    return false;
  }
  const r = w as Record<string, unknown>;
  return (
    isNonEmptyStr(r, "name") &&
    typeof r.status === "string" &&
    WINDOW_STATUSES.includes(r.status) &&
    (r.waitingFor === undefined || typeof r.waitingFor === "string") &&
    isStr(r, "cwd") &&
    (r.startedAt === undefined || (typeof r.startedAt === "number" && Number.isFinite(r.startedAt))) &&
    (r.statusUpdatedAt === undefined ||
      (typeof r.statusUpdatedAt === "number" && Number.isFinite(r.statusUpdatedAt))) &&
    typeof r.watched === "boolean"
  );
};

// v1.45 多一个 "answered"（问题卡已回答）
const RESOLVED_DECISIONS: readonly string[] = ["allow", "deny", "always", "cancelled", "answered"];

/** v1.4 e2e_ack 的网关身份公钥字段：ik（规范名）/ id / pk（宽容别名）任一
 *  为字符串即可（首次连接必须携带，否则 TOFU 无从展示指纹）。 */
const ackIdentityOk = (o: Record<string, unknown>): boolean =>
  isStr(o, "ik") || isStr(o, "id") || isStr(o, "pk");

const ACK_STATUSES: readonly string[] = ["received", "rejected"];
const ACK_REASONS: readonly string[] = ["not_allowed", "queue_full", "peer_unreachable", "malformed"];

/** v1.44 ack 帧形状：machine / clientId / convId 非空字符串；status 两值之一；
 *  rejected 必须带 reason（四值之一）与 message（字符串），received 不得带这
 *  两个键。任一不符整帧拒收——回执会把用户消息标成「未送达」或翻回「已送达」，
 *  半份可疑数据不能拿去改写界面（与 approvals / windows 同纪律）。 */
const ackOk = (o: Record<string, unknown>): boolean =>
  isNonEmptyStr(o, "machine") &&
  isNonEmptyStr(o, "clientId") &&
  isNonEmptyStr(o, "convId") &&
  typeof o.status === "string" &&
  ACK_STATUSES.includes(o.status) &&
  (o.status === "rejected"
    ? typeof o.reason === "string" && ACK_REASONS.includes(o.reason) && isStr(o, "message")
    : o.reason === undefined && o.message === undefined);

/** v1.44 gateway_info 帧：machine / version 非空字符串，caps 为字符串数组。 */
const gatewayInfoOk = (o: Record<string, unknown>): boolean =>
  isNonEmptyStr(o, "machine") &&
  isNonEmptyStr(o, "version") &&
  Array.isArray(o.caps) &&
  o.caps.every((c) => typeof c === "string");

/** 入站帧类型表：type → 关键字段校验（前向兼容靠“未知 type → null”由调用方忽略）。 */
const INBOUND_CHECKS: Record<string, FieldCheck> = {
  machine: (o) => typeof o.online === "boolean",
  machines: (o) =>
    Array.isArray(o.online) && o.online.every((m) => typeof m === "string"),
  error: (o) =>
    isStr(o, "code") && (o.message === undefined || typeof o.message === "string"),
  // v1.36 text 可选 at（网关落盘同源 unix 毫秒）：缺席放行（旧网关），存在须
  // 为有限非负整数（atOk）
  text: (o) => isStr(o, "convId") && isStr(o, "text") && machineOk(o) && atOk(o),
  card: (o) => cardShapeOk(o) && machineOk(o),
  card_patch: (o) => cardShapeOk(o) && machineOk(o),
  // v1.45：可选 questions 段存在时须通过 questionsOk，否则整帧拒收——问题卡
  // 会把「允许 / 拒绝」换成选项按钮，畸形的题目段不能拿去渲染。
  approval_request: (o) =>
    isStr(o, "convId") &&
    isStr(o, "requestId") &&
    isStr(o, "tool") &&
    isStr(o, "inputSummary") &&
    machineOk(o) &&
    timeoutSecsOk(o) &&
    (o.questions === undefined || questionsOk(o.questions)),
  approval_resolved: (o) =>
    isStr(o, "convId") &&
    isStr(o, "requestId") &&
    typeof o.decision === "string" &&
    RESOLVED_DECISIONS.includes(o.decision) &&
    machineOk(o),
  pong: () => true,
  hello_ack: (o) => isStr(o, "role") && sessionOk(o),
  devices: (o) => Array.isArray(o.devices) && o.devices.every(deviceOk),
  creds: (o) => Array.isArray(o.credentials) && o.credentials.every(passkeyOk),
  // v1.5 管理/配对帧：字段级形状校验
  machines_cfg: (o) => Array.isArray(o.machines) && o.machines.every(machineCfgOk),
  user_token_rotated: (o) => isStr(o, "token"),
  pairing_request: (o) =>
    isStr(o, "code") && isStr(o, "device") && (o.expiresAt === undefined || typeof o.expiresAt === "number"),
  pairing_pending: (o) => isStr(o, "code"),
  // v1.4：字段级形状校验（编码/长度/签名校验在 lib/e2e.ts 深层完成）
  e2e_ack: (o) =>
    isStr(o, "machine") && isStr(o, "gk") && isStr(o, "n2") && isStr(o, "sig") && ackIdentityOk(o),
  enc: (o) => isStr(o, "machine") && isStr(o, "box"),
  // v1.6 工作空间帧：逐字段形状校验（machine 可选——旧网关缺席归 DEFAULT_MACHINE）；
  // v1.7 sessions 可选段 / v1.8 models 可选段：出现即须为全合法元素；
  // v1.36 backends 可选段不在此校验——纯 UI 段畸形整段丢弃按缺席（不拒帧），
  // 净化在 reducer 落表处（backendsOk）；v1.40 asr 可选（缺席放行，存在须 boolean）
  workspaces: (o) =>
    isStr(o, "default") &&
    Array.isArray(o.workspaces) &&
    o.workspaces.every(workspaceOk) &&
    convDirsOk(o.convs) &&
    (o.sessions === undefined || (Array.isArray(o.sessions) && o.sessions.every(sessionSummaryOk))) &&
    (o.models === undefined || modelsOk(o.models)) &&
    asrOk(o) &&
    machineOk(o),
  conv_workdir: (o) => isStr(o, "convId") && isStr(o, "workdir") && machineOk(o),
  // v1.8 会话历史重放：entries 逐元素形状 + lastSeq 非负整数 + trimmed 布尔
  //（machine 可选——旧网关缺席归 DEFAULT_MACHINE）
  history: (o) =>
    isStr(o, "convId") &&
    Array.isArray(o.entries) &&
    o.entries.every(historyEntryOk) &&
    typeof o.lastSeq === "number" &&
    Number.isInteger(o.lastSeq) &&
    o.lastSeq >= 0 &&
    typeof o.trimmed === "boolean" &&
    machineOk(o),
  // v1.40 语音转写回包：text 必 string、durationMs 必有限非负数（machine 同族
  // 可选）。校验在此放行的帧由 ws 连接层拦截消费（onAsrResult），不进 reducer
  // 消息流——见 reduceFrame case "asr_result"。
  asr_result: (o) => isStr(o, "text") && durationMsOk(o.durationMs) && machineOk(o),
  // v1.42 待审批快照：machine 必填非空；items 每项逐字段校验（approvalItemOk），
  // 任一项畸形整帧拒收——快照会**替换**面板上的待审批集合，宁可不更新也不拿
  // 半份可疑数据覆盖。
  approvals: (o) =>
    isNonEmptyStr(o, "machine") && Array.isArray(o.items) && o.items.every(approvalItemOk),
  // v1.43 本地窗口快照：machine 必填非空、hookInstalled 布尔、items 每项逐字段
  // 校验（windowOk），任一项畸形整帧拒收——这份快照驱动一整块侧栏界面与状态条
  // 的「窗口在等你」提示，宁可不更新也不拿半份可疑数据渲染（与 approvals 同纪律）。
  windows: (o) =>
    isNonEmptyStr(o, "machine") &&
    typeof o.hookInstalled === "boolean" &&
    Array.isArray(o.items) &&
    o.items.every(windowOk),
  // v1.44 送达回执：machine / clientId / convId 非空；status 与 rejected 的
  // reason 限定在契约字面量内，received / rejected 各自的必带与禁带键逐项核对
  // （ackOk），不符整帧拒收。
  ack: ackOk,
  // v1.44 网关版本与能力：machine / version 非空、caps 为字符串数组
  // （gatewayInfoOk）。它决定该机器的消息显不显示送达状态，畸形帧不采纳。
  gateway_info: gatewayInfoOk,
};

/** 解析一条入站文本帧：信封 v=1 + 已知 type + 关键字段齐备才放行，否则 null。 */
export function parseFrame(raw: string): InboundFrame | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null) {
    return null;
  }
  const o = parsed as Record<string, unknown>;
  if (o.v !== PROTOCOL_VERSION || typeof o.type !== "string") {
    return null;
  }
  const check = INBOUND_CHECKS[o.type];
  if (!check || !check(o)) {
    return null;
  }
  return parsed as InboundFrame;
}

// ---------------------------------------------------------------------------
// 应用状态（reducer 归约，纯函数）
// ---------------------------------------------------------------------------

/** 消息流条目：按到达顺序渲染，三类 + 审批终态记录。user/text 带 at（到达
 *  时间戳，ms epoch，UI 显示 HH:MM；reducer 追加时统一盖戳）。 */
export type StreamEntry =
  | {
      kind: "user";
      key: string;
      text: string;
      at?: number;
      /** v1.41.8：true = 该 user 条目由网关的 self 镜像补回（实时帧 / history
       *  重放），**不是本机回显**——实时去重只认本机回显（send_echo，无此
       *  标记），否则观看端连续两条同文镜像会被误吞一条。渲染无差异。 */
      self?: boolean;
      /** v1.44：本机回显的客户端消息 id（send_echo 落条目时带入；镜像补回的
       *  条目没有）。键 user:<clientId> 即由它派生——回执按这个字段（不是键）
       *  关联，IndexedDB 恢复加 h: 前缀后照样找得到。 */
      clientId?: string;
      /** v1.44 送达状态（AckState）：仅**发出时该机器支持回执**的回显才带；
       *  不支持回执的机器（旧网关）与所有镜像条目不带该字段，界面与此前一致。 */
      ack?: AckState;
      /** ack === "failed" 时网关给的中文原因（ack 帧 rejected 的 message）。 */
      ackReason?: string;
      /** v1.44：true = 这条消息带图（纯图时 text 是占位「[图片]」）。图片本体发送
       *  后即丢弃，回显里没有它——这样的消息无法原样重发，界面不给「重发」。 */
      image?: boolean;
    }
  | { kind: "text"; key: string; text: string; hint?: string; at?: number }
  | { kind: "card"; key: string; messageId: string; card: CardPayload; state: CardFrameState }
  | { kind: "approval_note"; key: string; text: string; message?: string };

export type CardEntry = Extract<StreamEntry, { kind: "card" }>;

/** pending 审批（弹层渲染；requestId 为幂等 key）。machine = 审批来源机器，
 *  回传 approval_response 时必须带同一 machine（relay 按机器路由）。
 *  v1.37：at = 本地收到时刻（ms，倒计时锚点）；timeoutSecs = 帧携带的超时
 *  预算（秒，缺席 = 旧网关不渲染倒计时）。
 *  v1.45：questions = 问题卡题目（非空数组才落键，缺席 = 普通审批）。 */
export type PendingApproval = {
  machine: string;
  convId: string;
  requestId: string;
  tool: string;
  inputSummary: string;
  at: number;
  timeoutSecs?: number;
  questions?: Question[];
};

/** v1.45 问题卡形态的待审批条目（questions 恒为非空数组）。 */
export type PendingQuestion = PendingApproval & { questions: Question[] };

/** v1.45 该待审批条目是否为问题卡：questions 为非空数组（与「非空数组才落键」
 *  同一个判据——两个面板据此互补分拣，每个条目恰进其中一个：ApprovalPanel
 *  渲染 !isQuestion、QuestionPanel 渲染 isQuestion，既不重复也不遗漏）。
 *  Array.isArray 兜住「键存在但不是数组」的病态情形（未经 parseFrame 的手造帧）。 */
export function isQuestion(p: PendingApproval): p is PendingQuestion {
  return Array.isArray(p.questions) && p.questions.length > 0;
}

/** v1.45 帧 / 快照条目的 questions 段落 PendingApproval 时的形态：非空数组才
 *  落键，其余（缺席 / 空）不带该键——与 isQuestion 同一判据，addApproval 与
 *  applyApprovalsSnapshot 共用。 */
const questionsField = (questions: Question[] | undefined): { questions?: Question[] } =>
  Array.isArray(questions) && questions.length > 0 ? { questions } : {};

/** v1.45 输入框直答的定位：该会话的 pending 里**恰好一个**问题卡且**恰好一题**
 *  时返回它，否则 null——多个待答或多题时无法判断这句文本在回答哪一题，文本
 *  照旧走 message 帧。普通审批不参与计数（与问题卡并存时不影响直答）。 */
export function soleQuestionCard(pending: readonly PendingApproval[]): PendingQuestion | null {
  const cards = pending.filter(isQuestion);
  return cards.length === 1 && cards[0].questions.length === 1 ? cards[0] : null;
}

/** v1.37 审批倒计时的剩余秒数（向上取整；到 0 封底不再负数——「即将超时」态
 *  由网关超时兜底）。timeoutSecs 缺席（旧网关）返回 null = 不渲染倒计时。
 *  v1.45 从 ApprovalPanel 提出为纯函数：问题卡与审批条目共用同一套倒计时。 */
export function approvalRemainSecs(p: PendingApproval, now: number): number | null {
  if (p.timeoutSecs === undefined) {
    return null;
  }
  return Math.max(0, Math.ceil((p.at + p.timeoutSecs * 1000 - now) / 1000));
}

/** v1.45 问题卡的定位键：本机已作答、等网关确认的记录（AppState.localAnswers）
 *  用它去匹配 approval_resolved。requestId 只在单个会话内幂等，跨机器 / 跨会话
 *  可能撞号，三者都进键。拼接风格同 App 的 historyKey；requestId 放末尾，自身
 *  含 `||` 也不产生歧义。传空 requestId 即得「该机器该会话」的前缀。 */
export function answerKey(machine: string, convId: string, requestId: string): string {
  return `${machine}||${convId}||${requestId}`;
}

export type ConvState = {
  entries: StreamEntry[];
  pending: PendingApproval[];
  /** 侧边栏会话项预览：该会话最后一条消息的单行摘要（user/text 原文首行、card 正文首行）。 */
  lastPreview: string;
  /** 最后一条消息到达时间（Date.now() 毫秒，仅 UI 展示用）。 */
  lastAt: number;
  /** 未读计数（侧栏徽标）：非当前 conv 收到新消息（text 追加 / 已存在 conv 的新
   *  card 插入 / 已存在 conv 的卡片由运行中变终态且当前未读为 0）+1，select_conv
   *  点选清零。其余 card_patch 替换与首次物化的 card 插入（sync 重放 / 新会话
   *  首卡）不计——防刷新/重连/切机后全部会话被误点亮。 */
  unread: number;
  /** 自动显示名（会话自动命名）：该会话首条 user/text 消息的单行摘要（按字符
   *  截 CONV_TITLE_MAX_CHARS，中文不劈半），一旦写入不再变——首条消息即定调。
   *  所有会话一律派生，但仅自动形态（web:s-xxxx，见 isAutoConv）与 default
   *  会话的显示名采用（convTitle）；手动名 / local 会话派生而不用。 */
  title?: string;
};

/** 单台机器的会话空间：会话表 + conv 插入序（web:default 恒为首项）。 */
export type MachineSpace = {
  convs: Record<string, ConvState>;
  convOrder: string[];
};

/** 自动显示名（title）最大字符数：按 Unicode 码点截断（中文/emoji 不劈半）。 */
export const CONV_TITLE_MAX_CHARS = 24;

/** 消息条目内存护栏：单 conv 超过上限时丢弃最早的本地用户回显（ephemeral）；
 *  服务端条目（text/card，及 v1.41.8 镜像补回的带 self 标记 user 条目）不丢
 *  ——卡片终态可由 sync 重发兜底。 */
export const MAX_STREAM_ENTRIES = 200;

/** 一次性通知（机器自动切换等）：reducer 产出结构化事件，App 映射文案渲染
 *  toast 后发 clear_notice 清除。 */
export type MachineNotice =
  /** 当前机器不在 machines 列表 → 自动切到 to。 */
  | { kind: "switched"; from: string; to: string; at: number }
  /** 当前机器掉线且无任何在线机器可切。 */
  | { kind: "offline"; machine: string; at: number };

export type AppState = {
  /** key 生成序号（纯函数内单调递增）。 */
  seq: number;
  /** 每台机器一个会话空间（key = machine id；恒含 DEFAULT_MACHINE）。 */
  spaces: Record<string, MachineSpace>;
  /** 在线机器全量列表（machines 帧覆盖式维护）。 */
  machines: string[];
  /** 收到过 machines 帧 = 新 relay 多机模式；false = 旧 relay 单机兼容
   *  （出站帧不带 machine，不显示机器切换器）。 */
  machinesKnown: boolean;
  /** 当前选中机器（侧栏机器切换器 / machines 帧自动掉线切换维护）。 */
  currentMachine: string;
  /** 当前选中会话（侧栏点选 / 新会话创建维护，恒为完整 conv 形态）。未读计数
   *  的「当前 conv」判定依据（收到的帧落在当前 conv 不计未读）。 */
  currentConv: string;
  /** 旧网关 machine 帧（单机在线态）；多机模式以 machines 列表为准。 */
  machineOnline: boolean;
  /** v1.2 已登录设备列表（devices 帧）；null = 尚未拉取（设备面板未打开）。 */
  devices: DeviceInfo[] | null;
  /** v1.3 已注册通行钥匙列表（creds 帧）；null = 尚未拉取。 */
  passkeys: PasskeyInfo[] | null;
  /** v1.5 机器配置列表（machines_cfg 帧）；null = 尚未拉取（管理页未打开
   *  或 re-auth 未完成）。 */
  machinesCfg: MachineCfg[] | null;
  /** v1.5 待决配对请求（pairing_request 帧按 code 幂等追加；允许/拒绝帧
   *  发出后经 pairing_resolved 移除）。 */
  pairingRequests: PairingRequest[];
  /** v1.5 USER_TOKEN 轮换结果（仅显示一次的明文新值；clear_rotated_token
   *  关闭弹层即永失——不落任何存储）。 */
  rotatedToken: string | null;
  /** v1.6 逐机器工作空间快照（workspaces 帧按来源机器落表；空 = 尚未收到
   *  快照（旧网关），目录条与目录选择不渲染）。 */
  workspaces: Record<string, MachineWorkspaces>;
  /** v1.43 逐机器本地窗口快照（windows 帧按来源机器落表，整体替换）。没有某
   *  机器的键 = 从未收到过它的快照（旧网关 / 未启用 peer 通道）——侧栏不显示
   *  「本地窗口」区块。 */
  windows: Record<string, MachineWindows>;
  /** v1.44 逐机器网关版本与能力（gateway_info 帧按来源机器落表，整体替换）。
   *  没有某机器的键 = 这个加密会话里没收到过它的应答（旧网关 / 尚未回）——
   *  即「不支持回执」，该机器的本机回显不带 ack 状态。加密会话换代
   *  （gateway_info_forget）时清掉：上一代会话里问到的能力对新进程不算数。 */
  gatewayInfo: Record<string, GatewayInfo>;
  /** v1.45 本机已作答（点选项 / 点「提交回答」）、等网关 approval_resolved 确认的
   *  问题卡键（answerKey）。提交后条目被 approval_sent 乐观移除，网关的 answered
   *  帧到达时 pending 里已经没有它——不留这份记录，作答的这台设备上就永远不出
   *  「已回答」（别的设备 pending 还在，照常有）。输入框直答不入此集合（用户
   *  气泡就是记录）。不持久化：刷新后 pending 也为空，两边一起丢。 */
  localAnswers: string[];
  lastError: { code: string; at: number } | null;
  lastNotice: MachineNotice | null;
};

/** 只读兜底空空间（未收到任何帧的机器），绝不写回 state。 */
const EMPTY_SPACE: MachineSpace = { convs: {}, convOrder: [] };

/** 只读访问某机器会话空间（不存在时返回空空间引用，不落 state）。 */
export function spaceOf(state: AppState, machine: string): MachineSpace {
  return state.spaces[machine] ?? EMPTY_SPACE;
}

/** 新机器空间：预置默认会话（与单机模式 initialState 行为一致）。 */
function newSpace(): MachineSpace {
  return {
    convs: { [DEFAULT_CONV]: { entries: [], pending: [], lastPreview: "", lastAt: 0, unread: 0 } },
    convOrder: [DEFAULT_CONV],
  };
}

/** v1.5 待决配对请求条目（pairing_request 帧载荷 + 到达时间）。 */
export type PairingRequest = {
  code: string;
  device: string;
  /** unix 秒（容错可选；倒计时用）。 */
  expiresAt?: number;
  /** 到达时间（ms，UI 展示）。 */
  at: number;
};

/** v1.6 单台机器的工作空间快照（workspaces 帧按 frame.machine 归入）：
 *  default = 该机器 default_workdir；items = 已存空间；convs = convId →
 *  当前 workdir。SPA 以快照为唯一事实源（乐观更新一律不做）。v1.8 起可含
 *  models（/model 菜单数据；undefined = 网关未下发——空 options 或旧网关，
 *  chips 回退内置）。 */
export type MachineWorkspaces = {
  default: string;
  items: WorkspaceInfo[];
  convs: Record<string, string>;
  models?: ModelsInfo;
  /** v1.36 新会话引擎选择（backends 段落表；undefined = 网关未下发或段畸形
   *  已按缺席丢弃——弹窗引擎行不渲染）。 */
  backends?: BackendsInfo;
  /** v1.40 语音转写能力通告（快照 asr 字段落表；true = 网关 whisper 可用，
   *  缺席/false = 旧网关或未配置——Composer 🎤 回退 Web Speech 既有路径）。 */
  asr?: boolean;
};

export function initialState(): AppState {
  return {
    seq: 0,
    spaces: { [DEFAULT_MACHINE]: newSpace() },
    machines: [],
    machinesKnown: false,
    currentMachine: DEFAULT_MACHINE,
    currentConv: DEFAULT_CONV,
    machineOnline: false,
    devices: null,
    passkeys: null,
    machinesCfg: null,
    pairingRequests: [],
    rotatedToken: null,
    workspaces: {},
    windows: {},
    gatewayInfo: {},
    localAnswers: [],
    lastError: null,
    lastNotice: null,
  };
}

export type Action =
  | { type: "frame"; frame: InboundFrame }
  /** v1.44：clientId 由调用方（App）生成并传入——reducer 保持纯函数，条目键
   *  user:<clientId>；该机器支持回执时条目带 ack:"pending"。image = 这条消息
   *  带图（条目带上 image 标记，界面不给重发）。 */
  | { type: "send_echo"; convId: string; text: string; clientId: string; machine?: string; image?: boolean }
  /** v1.45 问题卡直答的本地回显（输入框里打的字被当作答案发出，见 App 的
   *  sendMessage）：它**不是 message 帧**，没有 clientId、也永远等不到 ack——
   *  带上就是一直「发送中」→ 超时「未确认送达」。键用 user:ans-<seq>（ans 与
   *  message 回显的 clientId 键空间 m_… 互不相交；IndexedDB 恢复的条目另有
   *  h: 前缀，刷新后 seq 归零也不撞键）。 */
  | { type: "send_echo"; convId: string; text: string; answer: true; machine?: string }
  /** v1.44 送达回执超时：把该机器该会话里仍是 pending 的那条回显置为
   *  unconfirmed（App 的定时 effect 按 timedOutAcks 的结果派发）。 */
  | { type: "ack_timeout"; machine: string; convId: string; clientId: string }
  /** v1.44 该机器的加密会话已换代（E2E active）：作废上一代会话里问到的网关
   *  能力并重查（App 层随即发 gateway_info_query）。 */
  | { type: "gateway_info_forget"; machine: string }
  /** v1.45：answer = true 表示这是一次问题卡作答（点选项 / 点「提交回答」）——
   *  reducer 把它记入 localAnswers，网关的 approval_resolved{answered} 到达时
   *  据此在本机留「已回答」记录。输入框直答不带该标记（用户气泡就是记录）；
   *  普通审批的 allow / deny / always 也不带（行为不变）。 */
  | { type: "approval_sent"; convId: string; requestId: string; machine?: string; answer?: boolean }
  /** 用户在机器切换器点选机器（currentConv 同时回到该机器默认会话）。 */
  | { type: "select_machine"; machine: string }
  /** 用户点选会话（仅切换 SPA 本地当前 conv，不发包；清该 conv 未读）。 */
  | { type: "select_conv"; convId: string }
  /** v1.43 关注 / 取消关注一个本地窗口：翻转该机器快照里该窗口的 watched（乐观
   *  更新；App 层在 window_watch 帧被接受后才 dispatch）。机器或窗口不在快照里
   *  → 原 state。 */
  | { type: "toggle_window_watch"; machine: string; name: string }
  /** v1.41.3 删除会话（侧边栏长按确认后）：本地先行移除（convOrder/convs/
   *  未读随条目清），若删除的是当前 conv 切回 DEFAULT_CONV；网关权威状态由
   *  随后的 workspaces 快照收敛（快照 sessions 段不含已删会话，不回填）。 */
  | { type: "delete_conv"; convId: string; machine?: string }
  /** v1.5 关闭轮换结果弹层（一次性明文 token 就此作废）。 */
  | { type: "clear_rotated_token" }
  /** v1.5 配对请求已应答（允许/拒绝帧发出后移除对应卡片）。 */
  | { type: "pairing_resolved"; code: string }
  | { type: "clear_error" }
  | { type: "clear_notice" };

function resolvedLabel(decision: ResolvedDecision): string {
  switch (decision) {
    case "allow":
      return "已批准";
    case "deny":
      return "已拒绝";
    case "always":
      return "已批准（始终允许）";
    case "cancelled":
      return "已取消";
    // v1.45 问题卡：用户已回答（message 为答案摘要）
    case "answered":
      return "已回答";
  }
}

/** 确保 machine 空间 + conv 存在（不可变），返回新 spaces；均已存在则原样返回。 */
function ensureConv(
  state: AppState,
  machine: string,
  convId: string,
): Record<string, MachineSpace> {
  const hadSpace = state.spaces[machine] !== undefined;
  const space = hadSpace ? state.spaces[machine] : newSpace();
  if (hadSpace && space.convs[convId]) {
    return state.spaces;
  }
  const nextSpace: MachineSpace = space.convs[convId]
    ? space
    : {
        convs: {
          ...space.convs,
          [convId]: { entries: [], pending: [], lastPreview: "", lastAt: 0, unread: 0 },
        },
        convOrder: [...space.convOrder, convId],
      };
  return { ...state.spaces, [machine]: nextSpace };
}

/** 条目 → 侧边栏单行预览（首行、去首尾空白）。 */
function previewOf(entry: StreamEntry): string {
  switch (entry.kind) {
    case "user":
    case "text":
    case "approval_note":
      return firstLine(entry.text);
    case "card": {
      const t = firstLine(entry.card.text);
      return t || entry.card.task_digest || "";
    }
  }
}

function firstLine(s: string): string {
  const i = s.indexOf("\n");
  return (i === -1 ? s : s.slice(0, i)).trim();
}

/** 自动命名摘要：首行（firstLine 已去空白）按码点截 CONV_TITLE_MAX_CHARS；
 *  截后为空串返回 null（不写 title，留待后续消息定调）。 */
function titleSummary(text: string): string | null {
  const s = Array.from(firstLine(text)).slice(0, CONV_TITLE_MAX_CHARS).join("");
  return s.length > 0 ? s : null;
}

/** 内存护栏：超上限丢最早的 user 回显；无 user 可丢（纯服务端条目）即停。
 *  v1.41.8：镜像补回的 user 条目（带 self 标记）等同服务端条目（网关
 *  outbound_log 有底，此前即为不丢的 text 条目）——只丢本机回显。 */
function trimEntries(entries: StreamEntry[]): StreamEntry[] {
  let trimmed = entries;
  while (trimmed.length > MAX_STREAM_ENTRIES) {
    const i = trimmed.findIndex((e) => e.kind === "user" && e.self !== true);
    if (i === -1) {
      break;
    }
    trimmed = trimmed.filter((_, idx) => idx !== i);
  }
  return trimmed;
}

function appendEntry(
  state: AppState,
  machine: string,
  convId: string,
  entry: StreamEntry,
): AppState {
  const spaces = ensureConv(state, machine, convId);
  const space = spaces[machine];
  const conv = space.convs[convId];
  // user/text 盖到达时间戳（approval_note 不展示时间）。v1.36：text 帧自带的
  // 网关落盘同源 at（实时帧与 outbound_log 行同值）必须保留——mergeHistory 的
  // 重放去重按 (text, at) 精确匹配，此处若盖本地时间会破坏同源事实致去重恒
  // 不命中；user 回显与旧网关 text（无 at）仍盖本地到达时间。v1.44：user 回显
  // 的这个时间戳即「发出时刻」，送达回执的超时判定（timedOutAcks）以它计时。
  const stamped: StreamEntry =
    entry.kind === "user" || (entry.kind === "text" && entry.at === undefined)
      ? { ...entry, at: Date.now() }
      : entry;
  // 未读：非当前 conv 的服务端条目（text / approval_note）+1；用户回显恒落
  // 当前 conv（send_echo 由 App 发送路径产生），不计。
  const bumpUnread = stamped.kind !== "user" && !(machine === state.currentMachine && convId === state.currentConv);
  // 自动命名：title 未定时由首条 user/text 消息定调（观看端无 user 回显时首条
  // text 同样派生；card / approval_note 不定调）。一旦写入不再变；空摘要不写。
  const derivedTitle =
    conv.title === undefined && (stamped.kind === "user" || stamped.kind === "text")
      ? titleSummary(stamped.text)
      : undefined;  return {
    ...state,
    seq: state.seq + 1,
    spaces: {
      ...spaces,
      [machine]: {
        ...space,
        convs: {
          ...space.convs,
          [convId]: {
            ...conv,
            entries: trimEntries([...conv.entries, stamped]),
            lastPreview: previewOf(stamped),
            lastAt: Date.now(),
            unread: bumpUnread ? conv.unread + 1 : conv.unread,
            ...(derivedTitle != null ? { title: derivedTitle } : {}),
          },
        },
      },
    },
  };
}

/** card / card_patch：同机器同 conv 内同 messageId 整卡替换（保留原位），否则追加。
 *  概要（lastPreview/lastAt）仅在卡片是会话最新条目时更新——补丁旧卡片不动概要。
 *  未读（均限非当前 conv）：「已存在的 conv」的新卡片插入计数；v1.42.1 起同 messageId
 *  替换里「运行中 → 终态」的状态转换那一帧也计（见函数内注释）；其余替换（运行中
 *  补丁、终态同态重发）与 conv 首次物化（刷新/切机后的 sync 恢复、新会话首卡）
 *  不计——刷新重连后不会把全部会话误点亮。 */
function upsertCard(state: AppState, machine: string, frame: CardFrame): AppState {
  const convExisted = state.spaces[machine]?.convs[frame.convId] !== undefined;
  const spaces = ensureConv(state, machine, frame.convId);
  const space = spaces[machine];
  const conv = space.convs[frame.convId];
  const idx = conv.entries.findIndex(
    (e) => e.kind === "card" && e.messageId === frame.messageId,
  );
  const entry: CardEntry = {
    kind: "card",
    key: `card:${machine}:${frame.convId}:${frame.messageId}`,
    messageId: frame.messageId,
    // v1.56 backgroundIssue 落表净化：畸形 / 未知变体整段丢弃按缺席（不拒帧），
    // 见 sanitizeCardBgIssue——宽松路径（history 重放等）由渲染侧兜底。
    card: sanitizeCardBgIssue(frame.card),
    state: frame.state,
  };
  let entries: StreamEntry[];
  if (idx >= 0) {
    entries = conv.entries.slice();
    entries[idx] = entry;
  } else {
    entries = [...conv.entries, entry];
  }
  entries = trimEntries(entries);
  const isLatest = idx === -1 || idx === conv.entries.length - 1;
  // 未读表示「有多少东西要去看」，不是事件计数。计入的两类：
  // ① 新卡片插入已存在的 conv（convExisted：首次物化是刷新 / 切机后的 sync
  //    恢复或新会话首卡，计了会把全部会话点亮）；
  // ② v1.42.1：卡片由运行中变为终态的那一帧——任务在别的会话里跑完了 / 出错了 /
  //    被中断。此前侧栏靠网关随后补发的一条「✅ 任务完成」文本点亮，驾驶舱已
  //    不再收到那条文本（终态卡页脚本就含时长 / 成本），改由状态转换本身计。
  //    - 只认状态转换：已是终态的卡再收到同态帧（sync 重发、重复终态补丁）不计；
  //    - 该会话已有未读（用户连任务开始都没看过）时不再叠加——点进去自然会看到
  //      终态，叠加只会让数字虚高。
  const prev = idx >= 0 ? conv.entries[idx] : undefined;
  const finishedNow =
    prev !== undefined &&
    prev.kind === "card" &&
    prev.state === "streaming" &&
    frame.state !== "streaming";
  const notCurrent = !(machine === state.currentMachine && frame.convId === state.currentConv);
  const bumpUnread =
    convExisted && notCurrent && (idx === -1 || (finishedNow && conv.unread === 0));
  const nextConv: ConvState = {
    ...conv,
    entries,
    unread: bumpUnread ? conv.unread + 1 : conv.unread,
    ...(isLatest ? { lastPreview: previewOf(entry), lastAt: Date.now() } : {}),
  };
  return {
    ...state,
    seq: idx >= 0 ? state.seq : state.seq + 1,
    spaces: {
      ...spaces,
      [machine]: { ...space, convs: { ...space.convs, [frame.convId]: nextConv } },
    },
  };
}

/** 清某机器某 conv 的未读计数（点选会话 / 机器切换落在默认会话）；无变化返回原 state。 */
function clearUnread(state: AppState, machine: string, convId: string): AppState {
  const space = state.spaces[machine];
  const conv = space?.convs[convId];
  if (!space || !conv || conv.unread === 0) {
    return state;
  }
  return {
    ...state,
    spaces: {
      ...state.spaces,
      [machine]: {
        ...space,
        convs: { ...space.convs, [convId]: { ...conv, unread: 0 } },
      },
    },
  };
}

/** v1.41.3 会话删除（本地先行移除）：convOrder 去掉 + convs 条目删除（entries/
 *  未读随条目整体清——不动其它 conv）；删除的是当前 conv 切回 DEFAULT_CONV。
 *  条目不存在（重复删除 / 他机空间）幂等原样。DEFAULT_CONV 自身不可删（恒存
 *  在的兜底会话——调用方入口不提供，此处防御性幂等）。 */
function deleteConv(state: AppState, machine: string, convId: string): AppState {
  const space = state.spaces[machine];
  if (!space || !space.convs[convId] || convId === DEFAULT_CONV) {
    return state;
  }
  const convs = { ...space.convs };
  delete convs[convId];
  const convOrder = space.convOrder.filter((c) => c !== convId);
  // v1.45：该会话里「本机已作答、等网关确认」的问题卡键一并清掉——会话都删了，
  // 迟到的 approval_resolved{answered} 不能再把它复活成只有一条记录的幽灵会话
  //（与 text 帧落 DEFAULT_CONV 不落被删会话同一条纪律）。
  const prefix = answerKey(machine, convId, "");
  const localAnswers = state.localAnswers.some((k) => k.startsWith(prefix))
    ? state.localAnswers.filter((k) => !k.startsWith(prefix))
    : state.localAnswers;
  return {
    ...state,
    localAnswers,
    currentConv:
      state.currentMachine === machine && state.currentConv === convId
        ? DEFAULT_CONV
        : state.currentConv,
    spaces: { ...state.spaces, [machine]: { convs, convOrder } },
  };
}

function addApproval(state: AppState, machine: string, frame: ApprovalRequestFrame): AppState {
  const spaces = ensureConv(state, machine, frame.convId);
  const space = spaces[machine];
  const conv = space.convs[frame.convId];
  if (conv.pending.some((p) => p.requestId === frame.requestId)) {
    return state; // 同 requestId 幂等
  }
  return {
    ...state,
    spaces: {
      ...spaces,
      [machine]: {
        ...space,
        convs: {
          ...space.convs,
          [frame.convId]: {
            ...conv,
            pending: [
              ...conv.pending,
              {
                machine,
                convId: frame.convId,
                requestId: frame.requestId,
                tool: frame.tool,
                inputSummary: frame.inputSummary,
                // 收到时刻即倒计时锚点（at + timeoutSecs = 截止）；缺席不落键
                at: Date.now(),
                ...(frame.timeoutSecs !== undefined ? { timeoutSecs: frame.timeoutSecs } : {}),
                // v1.45 问题卡题目：非空数组才落键（缺席 = 普通审批）
                ...questionsField(frame.questions),
              },
            ],
          },
        },
      },
    },
  };
}

/** 移出 pending 并在流里留终态记录；无对应 pending 则忽略（防 sync 噪声）。
 *
 *  v1.45 例外——本机作答过的问题卡：点选项提交后条目已被 approval_sent 乐观
 *  移除，网关的 answered 帧到达时 pending 里没有它。此时若键还在 localAnswers
 *  （本机发出过答案、尚未被确认）→ 照常留「已回答」记录（摘要取网关的 message，
 *  不自己拼）。只有 answered 补记录：别的决定（如超时 cancelled）对已作答的卡
 *  不编造结局，维持忽略。任何命中该键的 approval_resolved 都把键清掉——确认
 *  已经到了，无论哪一种，这个键都不必再等。 */
function resolveApproval(
  state: AppState,
  machine: string,
  frame: ApprovalResolvedFrame,
): AppState {
  const conv = spaceOf(state, machine).convs[frame.convId];
  const pending = conv?.pending.filter((p) => p.requestId !== frame.requestId);
  const inPending = conv !== undefined && pending !== undefined && pending.length !== conv.pending.length;
  const key = answerKey(machine, frame.convId, frame.requestId);
  const answeredHere = state.localAnswers.includes(key);
  if (!inPending && !(answeredHere && frame.decision === "answered")) {
    return answeredHere ? { ...state, localAnswers: state.localAnswers.filter((k) => k !== key) } : state;
  }
  let next: AppState = state;
  if (inPending) {
    next = {
      ...state,
      spaces: {
        ...state.spaces,
        [machine]: {
          ...state.spaces[machine],
          convs: { ...state.spaces[machine].convs, [frame.convId]: { ...conv, pending } },
        },
      },
    };
  }
  if (answeredHere) {
    next = { ...next, localAnswers: next.localAnswers.filter((k) => k !== key) };
  }
  return appendEntry(next, machine, frame.convId, {
    kind: "approval_note",
    key: `note:${state.seq + 1}`,
    text: resolvedLabel(frame.decision),
    message: frame.message,
  });
}

/** v1.45 两份 questions 是否逐题逐选项相等（深比较：题目对象每次帧都是新引用，
 *  按引用比较会让「内容相同」永不成立）。 */
function sameQuestions(a: readonly Question[] | undefined, b: readonly Question[] | undefined): boolean {
  if (a === b) {
    return true;
  }
  if (!a || !b || a.length !== b.length) {
    return false;
  }
  return a.every((p, i) => {
    const q = b[i];
    return (
      p.header === q.header &&
      p.question === q.question &&
      p.multiSelect === q.multiSelect &&
      p.options.length === q.options.length &&
      p.options.every((x, j) => {
        const y = q.options[j];
        return x.label === y.label && x.description === y.description;
      })
    );
  });
}

/** 两份 pending 列表的条目值是否完全相同（machine / convId / requestId / tool /
 *  inputSummary / timeoutSecs 逐项同序相等；v1.45 questions 深比较）。at 不参与：
 *  快照条目的 at 是套用快照的时刻，让它参与会让「内容相同」永不成立、每次快照
 *  都白渲染一遍。 */
function samePending(a: readonly PendingApproval[], b: readonly PendingApproval[]): boolean {
  return (
    a.length === b.length &&
    a.every((p, i) => {
      const q = b[i];
      return (
        p.machine === q.machine &&
        p.convId === q.convId &&
        p.requestId === q.requestId &&
        p.tool === q.tool &&
        p.inputSummary === q.inputSummary &&
        p.timeoutSecs === q.timeoutSecs &&
        sameQuestions(p.questions, q.questions)
      );
    })
  );
}

/** v1.42 待审批快照对齐：把网关回的「该机器当前全部待审批」权威集合套到该
 *  机器的会话空间上（重连 / 刷新 / 加密会话建立后调用，修复两类问题：离线
 *  期间到达的审批错过 approval_request 后再无按钮；离开期间已超时 / 已解决
 *  的审批错过 approval_resolved 后一直挂到刷新）。
 *
 *  对该机器空间的**每个** conv：
 *  - 新 pending = 快照中属于该 conv 的条目（at = 套用时刻，timeoutSecs 取快照
 *    的剩余秒数，其余字段照搬——与 addApproval 写入的形状一致）+ 原有 pending
 *    里 **at > queriedAt** 的条目。后者是查询发出之后才到达的实时
 *    approval_request：它晚于快照生成，快照对它不具权威性，不能误删；其
 *    requestId 若已出现在快照里则以快照为准（不重复）。
 *  - 不在快照里、也不是查询后才到达的旧条目 → 移除（网关侧已经没有它了）。
 *  - queriedAt 为 undefined = 完全权威：原有 pending 全部替换。
 *  快照引用了尚不存在的 conv → 用 ensureConv 物化空会话（同 addApproval），
 *  审批面板按 convOrder 遍历才能列出来。
 *
 *  **不**往消息流写 approval_note 之类的终态记录：被快照移除的审批真实结局
 *  不可知（允许 / 拒绝 / 超时 / 被中断），不编造；resolveApproval 行为不变。
 *  不可变更新；条目值与现状完全相同时返回原 state 引用（免无谓渲染）。 */
export function applyApprovalsSnapshot(
  state: AppState,
  machine: string,
  items: readonly ApprovalSnapshotItem[],
  queriedAt?: number,
): AppState {
  // 快照按 conv 分组。同一 conv 内同 requestId 只留首条：pending 以 requestId
  // 为幂等键，网关集合本不应重复，此处防御。
  const at = Date.now();
  const byConv = new Map<string, PendingApproval[]>();
  const snapIds = new Set<string>();
  for (const it of items) {
    const list = byConv.get(it.convId);
    if (list !== undefined && list.some((p) => p.requestId === it.requestId)) {
      continue;
    }
    snapIds.add(it.requestId);
    const entry: PendingApproval = {
      machine,
      convId: it.convId,
      requestId: it.requestId,
      tool: it.tool,
      inputSummary: it.inputSummary,
      // 套用时刻即倒计时锚点（at + timeoutSecs = 截止；timeoutSecs 是剩余量）
      at,
      timeoutSecs: it.timeoutSecs,
      // v1.45 问题卡题目：非空数组才落键（缺席 = 普通审批）
      ...questionsField(it.questions),
    };
    if (list) {
      list.push(entry);
    } else {
      byConv.set(it.convId, [entry]);
    }
  }
  let spaces = state.spaces;
  for (const convId of byConv.keys()) {
    if (spaces[machine]?.convs[convId] === undefined) {
      spaces = ensureConv({ ...state, spaces }, machine, convId);
    }
  }
  const space = spaces[machine];
  if (space === undefined) {
    return state; // 该机器尚无会话空间且快照为空：无事可做
  }
  const convIds = new Set([...space.convOrder, ...Object.keys(space.convs)]);
  const convs: Record<string, ConvState> = {};
  let changed = false;
  for (const convId of convIds) {
    const prev =
      space.convs[convId] ?? { entries: [], pending: [], lastPreview: "", lastAt: 0, unread: 0 };
    const snapshot = byConv.get(convId) ?? [];
    const kept = prev.pending.filter(
      (p) => queriedAt !== undefined && p.at > queriedAt && !snapIds.has(p.requestId),
    );
    const pending = [...snapshot, ...kept];
    if (samePending(prev.pending, pending)) {
      convs[convId] = prev;
    } else {
      convs[convId] = { ...prev, pending };
      changed = true;
    }
  }
  if (!changed) {
    return state;
  }
  return { ...state, spaces: { ...spaces, [machine]: { ...space, convs } } };
}

/** machines 帧：全量覆盖在线列表；当前机器不在列表时自动切第一台在线并出
 *  notice（多台网关掉线重排时保证 SPA 仍指向一台在线机器，出站帧不致
 *  machine_offline）。全部离线无可切时保持当前机器并出 offline notice。 */
function reduceMachines(state: AppState, frame: MachinesFrame): AppState {
  const online = frame.online;
  let { currentMachine } = state;
  let lastNotice = state.lastNotice;
  if (!online.includes(currentMachine)) {
    if (online.length > 0) {
      lastNotice = { kind: "switched", from: currentMachine, to: online[0], at: Date.now() };
      currentMachine = online[0];
    } else if (state.machinesKnown) {
      lastNotice = { kind: "offline", machine: currentMachine, at: Date.now() };
    }
  }
  return {
    ...state,
    machines: online,
    machinesKnown: true,
    currentMachine,
    lastNotice,
  };
}

/** 入站帧归属机器：带 machine 字段归该机器，缺省归 DEFAULT_MACHINE（旧网关兼容）。 */
type MachineBearingFrame =
  | TextFrame
  | CardFrame
  | ApprovalRequestFrame
  | ApprovalResolvedFrame
  | WorkspacesFrame
  | ConvWorkdirFrame
  | HistoryFrame;

function frameMachine(frame: MachineBearingFrame): string {
  return frame.machine ?? DEFAULT_MACHINE;
}

/** v1.6 conv_workdir 增量：合并进对应机器快照的 convs。该机器尚无快照时忽略
 *  ——按契约增量帧总与全量快照成对到达，无快照即无从归属（也不造无 default
 *  的残缺条目：目录条渲染以快照存在为前提）。 */
function mergeConvWorkdir(state: AppState, frame: ConvWorkdirFrame): AppState {
  const machine = frameMachine(frame);
  const cur = state.workspaces[machine];
  if (!cur) {
    return state;
  }
  return {
    ...state,
    workspaces: {
      ...state.workspaces,
      [machine]: { ...cur, convs: { ...cur.convs, [frame.convId]: frame.workdir } },
    },
  };
}

/** 重放集末条时间戳：从尾部找最近带 at 的 user/text（card 无 at），全无则 0
 *  （与 historyStore lastAtOfEntries 同语义，UI 展示用）。v1.41.8 起 self
 *  条目重放为 user 条目、同样带网关 at，一并参与。 */
function lastAtOfHistory(entries: StreamEntry[]): number {
  for (let i = entries.length - 1; i >= 0; i--) {
    const e = entries[i];
    if ((e.kind === "text" || e.kind === "user") && typeof e.at === "number") {
      return e.at;
    }
  }
  return 0;
}

/** v1.36 text 重放去重键：(text, at) 精确匹配。同文本不同 at 不算重复（如
 *  两次 /help 回显内容相同但时刻不同，必须都保留）；text 与 at 间以 \u0000
 *  分隔防拼接歧义（text="a1"/at=2 与 text="a"/at=12 朴素拼接同串）。 */
const textAtKey = (text: string, at: number): string => `${text}\u0000${at}`;

// ---- v1.41.8 用户自发文本镜像（text 帧 / history 条目可选 self，见文件头注）----

/** 镜像去重的文本对齐键：网关 dispatch 对出站文本先 trim 再镜像
 *  （dispatch_peer_message 取 `text.trim()`），本机回显保留用户原样输入——
 *  首尾带空白/换行的消息两边文本不同源，须按 trim 后对齐。 */
const mirrorKey = (text: string): string => text.trim();

/** 实时镜像帧的去重窗口（条数）：镜像帧到达时，本机回显就在会话末尾附近
 *  （发送 → 网关回投，中间至多夹进窗口对上一条的回复）。只看末尾若干条
 *  而非全量——避免别处的同文旧回显误吞本条（跨设备同文场景）。 */
const SELF_MIRROR_DEDUPE_TAIL = 5;

/** v1.41.8 self 文本帧 → 用户条目：会话末尾 [`SELF_MIRROR_DEDUPE_TAIL`] 条内
 *  已有同文的**本机回显**（send_echo，无 self 标记的 user 条目）→ 丢弃这条
 *  镜像（原 state 返回，消除「peer 会话直接打字双显」）；否则按 user 条目入
 *  会话（带 self 标记）——与 send_echo 走同一条 appendEntry 路径（盖本地
 *  时间戳、不计未读、概要/title 照常），即「/to 派活后进入会话看到的是自己
 *  的气泡」「别的设备可见因果」。镜像补回的条目不算回显：观看端连续两条
 *  同文镜像各是一条消息，都要保留。 */
function appendSelfText(state: AppState, machine: string, frame: TextFrame): AppState {
  const key = mirrorKey(frame.text);
  const tail =
    state.spaces[machine]?.convs[frame.convId]?.entries.slice(-SELF_MIRROR_DEDUPE_TAIL) ?? [];
  if (tail.some((e) => e.kind === "user" && e.self !== true && mirrorKey(e.text) === key)) {
    return state;
  }
  return appendEntry(state, machine, frame.convId, {
    kind: "user",
    key: `user:${state.seq + 1}`,
    text: frame.text,
    self: true,
  });
}

/** v1.61 P1-8 归位排序：合并集按条目 at 升序**稳定**重排——修复「本地已有实时
 *  条目时拉取历史，重放条目纯 append 到今天的新消息之后，阅读顺序整体颠倒」
 *  （实时条目的重放对齐凭证是 (text,at)，但纯 append 不看 at；会话水位只被
 *  history 帧推进，首次全量重放时本地已有今天的内容是常态而非例外）。
 *
 *  语义钉死（勿改回）：
 *  - 有 at 条目间按 at 升序稳定排序。Array.prototype.sort 自 ES2019 起稳定，
 *    同 at 条目保持既有相对序，不引入次级键。
 *  - 无 at 条目（本地 user 回显盖本地时间与网关 at 不同源、card / approval_note
 *    恒无 at）**锚定到合并序中前一个带 at 条目的时刻**（开头无锚者反扫取后一
 *    个带 at 条目的）——排序后仍紧随其原前邻（锚值与前邻相等，稳定排序不越过
 *    等值条目），相对邻序不动。这是「无 at 条目保持既有相对邻序」的自然实现
 *    形态：与其让无 at 条目按既有条目序插值出一个伪时刻，不如直接继承前邻的
 *    时刻——混排场景（无 at 条目夹在两条有 at 条目之间）下它跟随前邻块整体
 *    归位，不会单独漂移到错误时段。
 *  - 全集无带 at 条目 → 原样返回（无可排序依据，保持 append 序）。
 *  - 残余局限（接受）：无 at 条目若合并序中前后都没有带 at 条目可锚（全集仅
 *    其一带 at 的极端形态不存在——有 at 检查已排除；真正的局限是孤立旧卡的
 *    真实时序不可知），锚到本地近邻只是「不劣于改动前的纯 append」。 */
function orderByAt(entries: StreamEntry[]): StreamEntry[] {
  if (!entries.some((e) => "at" in e && typeof e.at === "number")) {
    return entries;
  }
  const keys: Array<number | undefined> = new Array(entries.length);
  let prev: number | undefined;
  for (let i = 0; i < entries.length; i++) {
    const e = entries[i];
    if ("at" in e && typeof e.at === "number") {
      prev = e.at;
      keys[i] = e.at;
    } else if (prev !== undefined) {
      keys[i] = prev;
    }
  }
  let next: number | undefined;
  for (let i = entries.length - 1; i >= 0; i--) {
    if (keys[i] !== undefined) {
      next = keys[i];
    } else if (next !== undefined) {
      keys[i] = next;
    }
  }
  // 至少一个带 at 条目（上方已检查）保证两扫后 keys 无空洞。
  return entries
    .map((e, i) => ({ e, i }))
    .sort((a, b) => (keys[a.i] as number) - (keys[b.i] as number))
    .map((x) => x.e);
}

/** v1.8 history 帧（会话历史重放）合并：重放条目**不进** appendEntry 消息流
 *  ——不计未读、不派生本地序号 key（key 即网关 seq 幂等键）。概要
 *  （lastPreview/lastAt）与 title 仅在该 conv 以重放集为全部内容时刷新——
 *  trimmed 整体替换（先清本地即空）或本地空 conv 首次物化；增量合并（本地
 *  非空）不动概要，本地优先。去重：本地已有同 key 跳过；card 同 messageId
 *  本地优先（本地可能持有等价/更新终态或流式中间态，重放恒为终态快照，覆盖
 *  无增益——与既有 sync/快照的本地优先语义一致）；v1.36 起 text 另按
 *  (text, at) 精确匹配跳过——实时 text 帧自 v1.36 起携带网关落盘同源 at
 *  （与 outbound_log 行同值），重放条目 key（h:<seq>）与实时条目 key
 *  （text:N）键空间不相交，同源 at 是唯一可靠对齐凭证；同文本异 at 不算
 *  重复；无 at 的本地条目（旧网关实时帧盖的本地时间、旧缓存形态）无法按此
 *  去重——升级一次性残留（重放后重复一份），可接受。entries 空（仅水位）
 *  reducer 无事可做，高水位由 App 层 lastSeqRef 维护。
 *
 *  v1.41.8 self 条目（用户自发文本镜像的落盘行）：重放为 **user 条目**（键
 *  仍 h:<seq>、时间戳取网关 at），本地每条同文 user 条目（本机回显 / 实时
 *  收到的镜像）至多吸收一条——回显盖的是本地时间，与网关 at 不同源，
 *  (text, at) 对齐不了，改按文本计数：计数而非「存在即吸收」，本机 2 条
 *  回显 + 重放 4 行同文（另 2 行是别的设备发的）须补回 2 条；计数只认合并
 *  前的本地条目——重放集内的同文行是各自独立的消息，互不吸收。 */
function mergeHistory(state: AppState, frame: HistoryFrame): AppState {
  if (frame.entries.length === 0) {
    return state;
  }
  const machine = frameMachine(frame);
  const replay: StreamEntry[] = frame.entries;
  const spaces = ensureConv(state, machine, frame.convId);
  const space = spaces[machine];
  const conv = space.convs[frame.convId];
  // trimmed：丢弃本地该 conv 缓存以重放集重建（契约）；否则本地条目保留在前，
  // 重放增量按 key / card messageId / text (text,at) / self 文本计数 去重 append
  // 在后——append 后再按 at 整体归位（v1.61 P1-8，见 orderByAt）：旧历史条目
  // 回到其时刻所在位置，不再滞留在今天的新消息之后。
  const local = frame.trimmed ? [] : conv.entries;
  const seenKeys = new Set(local.map((e) => e.key));
  const seenCardIds = new Set(
    local.filter((e): e is CardEntry => e.kind === "card").map((e) => e.messageId),
  );
  // v1.36：本地已收 text 的 (text, at) 集（仅带 at 条目参与——无 at 无法对齐）
  const seenTextAt = new Set(
    local
      .filter(
        (e): e is Extract<StreamEntry, { kind: "text" }> & { at: number } =>
          e.kind === "text" && typeof e.at === "number",
      )
      .map((e) => textAtKey(e.text, e.at)),
  );
  // v1.41.8：本地 user 条目按镜像对齐键计数（每条至多吸收一条同文 self 重放；
  // 只统计合并前的本地条目——重放过程中补回的条目不回填，见循环内注释）。
  const localUserTexts = new Map<string, number>();
  for (const e of local) {
    if (e.kind === "user") {
      const k = mirrorKey(e.text);
      localUserTexts.set(k, (localUserTexts.get(k) ?? 0) + 1);
    }
  }
  const merged = local.slice();
  for (const e of frame.entries) {
    if (seenKeys.has(e.key)) {
      continue;
    }
    if (e.kind === "card" && seenCardIds.has(e.messageId)) {
      continue;
    }
    if (e.kind === "text" && e.self === true) {
      // v1.41.8：本地同文 user 条目每条至多吸收一条；被吸收的不入 merged。
      const k = mirrorKey(e.text);
      const n = localUserTexts.get(k) ?? 0;
      if (n > 0) {
        localUserTexts.set(k, n - 1);
        continue;
      }
      // 补回为 user 条目（别的设备发的 / 本地缓存已裁剪）：键仍是网关 seq
      // 幂等键，带 self 标记（非本机回显）。**不**回填计数——同一重放集里
      // 的后续同文行是另一条消息，须各自补回；补回的条目到下次重放时已是
      // 本地 user 条目，天然幂等。
      merged.push({ kind: "user", key: e.key, text: e.text, at: e.at, self: true });
      seenKeys.add(e.key);
      continue;
    }
    if (e.kind === "text" && typeof e.at === "number" && seenTextAt.has(textAtKey(e.text, e.at))) {
      continue;
    }
    merged.push(e);
    seenKeys.add(e.key);
    if (e.kind === "card") {
      seenCardIds.add(e.messageId);
    }
    if (e.kind === "text" && typeof e.at === "number") {
      seenTextAt.add(textAtKey(e.text, e.at));
    }
  }
  if (merged.length === local.length) {
    return state; // 全部命中去重（重复重放/本地已含）——幂等无改动
  }
  // v1.61 P1-8：去重后的合并集按 at 归位（纯 append 会把旧历史排在今天新消息
  // 之后，阅读顺序颠倒；无 at 条目锚定前邻随块归位，见 orderByAt）。
  const ordered = orderByAt(merged);
  // 概要刷新仅限「本地为空」：重放集即该 conv 全部内容（与 restoreHistory 对
  // 新 conv 的概要派生同语义）；title 本地已定不覆盖（一旦写入不变），未定时
  // 由重放首条 text 补派生。
  const fresh = local.length === 0;
  const derivedTitle =
    fresh && conv.title === undefined
      ? titleSummary(replay.find((e): e is Extract<StreamEntry, { kind: "text" }> => e.kind === "text")?.text ?? "")
      : undefined;
  return {
    ...state,
    spaces: {
      ...spaces,
      [machine]: {
        ...space,
        convs: {
          ...space.convs,
          [frame.convId]: {
            ...conv,
            entries: trimEntries(ordered),
            ...(fresh
              ? { lastPreview: previewOf(ordered[ordered.length - 1]), lastAt: lastAtOfHistory(ordered) }
              : {}),
            ...(derivedTitle != null ? { title: derivedTitle } : {}),
          },
        },
      },
    },
  };
}

/** v1.7 会话持久化合并（契约 B 段，workspaces 快照可选 sessions 段）：
 *  sessions 里**尚不存在于本地 spaces** 的 conv 建空壳条目（entries 空、
 *  lastPreview = title、lastAt = updatedAt*1000、unread 0——离线历史不点亮
 *  未读；v1.9 起非空 title 同时落 ConvState.title），convOrder 按 updatedAt
 *  降序插入到 default 之后。
 *
 *  v1.9 语义标题放宽：本地**已存在**的 conv 不再全不动——快照 title 非空
 *  且与本地不同时**以快照为准更新 title**（网关权威：机械摘要 → 语义标题
 *  的升级靠它，快照 title = 手动名 > 语义标题 > 摘要三档汇聚后的结果）；
 *  本地 entries / 未读 / 概要 / 排序仍不动。空快照 title 不覆盖（网关无
 *  任何可用名时本地派生 title 更有价值，且避免掐断 appendEntry 的首条
 *  消息定调）。手动名会话不受影响（其快照 title = 手动名，而 convTitle
 *  对手动名恒走 convDisplayName，title 字段不参与显示）。convTitle 显示
 *  规则不变（自动形态 / default 用 title）。幂等：重复相同快照无效果。 */
function mergePersistedSessions(
  state: AppState,
  machine: string,
  sessions: SessionSummary[],
): Record<string, MachineSpace> {
  const hadSpace = state.spaces[machine] !== undefined;
  const space = hadSpace ? state.spaces[machine] : newSpace();
  // v1.9：已存在 conv 的 title 升级（快照权威），其余字段不动。
  let convs = space.convs;
  let upgraded = false;
  for (const s of sessions) {
    const conv = convs[s.id];
    if (conv !== undefined && s.title !== "" && conv.title !== s.title) {
      convs = { ...convs, [s.id]: { ...conv, title: s.title } };
      upgraded = true;
    }
  }
  const fresh = sessions
    .filter((s) => space.convs[s.id] === undefined)
    .sort((a, b) => b.updatedAt - a.updatedAt);
  if (fresh.length === 0 && !upgraded) {
    return hadSpace ? state.spaces : { ...state.spaces, [machine]: space };
  }
  convs = { ...convs }; // 未发生升级时仍是原 state 对象，填充前须拷贝（不可变纪律）
  for (const s of fresh) {
    convs[s.id] = {
      entries: [],
      pending: [],
      lastPreview: s.title,
      lastAt: s.updatedAt * 1000,
      unread: 0,
      // 与升级循环同语义：快照 title 即权威显示名（空则不置，留待本地
      // 首条消息派生——appendEntry 只在 title 未定时定调）。
      ...(s.title !== "" ? { title: s.title } : {}),
    };
  }
  const di = space.convOrder.indexOf(DEFAULT_CONV);
  const convOrder = [
    ...space.convOrder.slice(0, di + 1),
    ...fresh.map((s) => s.id),
    ...space.convOrder.slice(di + 1),
  ];
  return { ...state.spaces, [machine]: { convs, convOrder } };
}

/** 两份窗口清单是否逐项相同（同序，每个条目的七个字段逐一相等）。网关输出序
 *  确定（startedAt 降序、同值按 name 升序），故按序比较即可。内容相同即没有
 *  新信息，调用方据此保持原 state 引用——网关应答查询与主动推送常带来同一份
 *  快照，不该每次都重渲染整块侧栏。 */
function sameWindows(a: readonly WindowInfo[], b: readonly WindowInfo[]): boolean {
  return (
    a.length === b.length &&
    a.every((p, i) => {
      const q = b[i];
      return (
        p.name === q.name &&
        p.status === q.status &&
        p.waitingFor === q.waitingFor &&
        p.cwd === q.cwd &&
        p.startedAt === q.startedAt &&
        p.statusUpdatedAt === q.statusUpdatedAt &&
        p.watched === q.watched
      );
    })
  );
}

/** 两份 peer 通道健康断面是否逐字段相同（六个基元字段；任一缺席时按引用同一性
 *  比较——双方都缺席才算相同）。网关每轮快照都带最新指标（计数器单调涨），内容
 *  相同即没有新信息，调用方据此保持原 state 引用——与 sameWindows 同纪律。 */
function samePeerHealth(
  a: PeerChannelHealth | undefined,
  b: PeerChannelHealth | undefined,
): boolean {
  if (a === undefined || b === undefined) {
    return a === b;
  }
  return (
    a.state === b.state &&
    a.registryEntries === b.registryEntries &&
    a.registryParseFail === b.registryParseFail &&
    a.frameMalformed === b.frameMalformed &&
    a.hookReportTotal === b.hookReportTotal &&
    a.hookMatched === b.hookMatched
  );
}

/** 两份后台任务最近判定断面是否逐字段相同（state + at 两个基元字段；任一缺席
 *  时按引用同一性比较——双方都缺席才算相同）。判定断面只在网关出**新判定**时
 *  变化（不像健康指标每轮都涨），内容相同即没有新信息，调用方据此保持原 state
 *  引用——与 samePeerHealth 同纪律。 */
function sameBgTask(
  a: BackgroundTaskInfo | undefined,
  b: BackgroundTaskInfo | undefined,
): boolean {
  if (a === undefined || b === undefined) {
    return a === b;
  }
  return a.state === b.state && a.at === b.at;
}

// ---- v1.44 送达回执：本机回显的 ack 状态（见文件头注）----

/** 本机回显条目（StreamEntry 的 user 变体）。 */
type UserEntry = Extract<StreamEntry, { kind: "user" }>;

/** 发出后等回执的上限（ms）：超过即按 unconfirmed 处理。 */
export const ACK_TIMEOUT_MS = 15_000;
/** WS 不在 ready 时等回执的上限（ms）：连接断了回执就到不了，不必干等 15 秒。 */
export const ACK_OFFLINE_TIMEOUT_MS = 2_000;
/** 超时判定的巡检间隔（ms，App 的定时 effect）。 */
export const ACK_TIMEOUT_TICK_MS = 2_000;

/** ack_timeout 动作的载荷：一条待收敛的回执的定位。 */
export type AckRef = { machine: string; convId: string; clientId: string };

/** 该机器当前是否支持送达回执（gateway_info 的 caps 含 "acks"）。没有该机器的
 *  能力记录 = 不支持（旧网关不回 gateway_info）。 */
export function machineSupportsAcks(state: AppState, machine: string): boolean {
  return state.gatewayInfo[machine]?.caps.includes("acks") ?? false;
}

/** 送达回执超时判定（App 的定时 effect 每轮调用；纯函数，now 由调用方传入）：
 *  列出该转为 unconfirmed 的回显。只看**支持回执的机器**上仍 pending 的条目
 *  ——不支持回执的机器永远不会回 ack，对它计时等于把旧网关上的消息都标成
 *  「未确认送达」。两条规则满足其一即超时：发出已满 ACK_TIMEOUT_MS；或 WS
 *  不在 ready 且发出已满 ACK_OFFLINE_TIMEOUT_MS。 */
export function timedOutAcks(state: AppState, now: number, wsReady: boolean): AckRef[] {
  const out: AckRef[] = [];
  for (const [machine, space] of Object.entries(state.spaces)) {
    if (!machineSupportsAcks(state, machine)) {
      continue;
    }
    for (const [convId, conv] of Object.entries(space.convs)) {
      for (const e of conv.entries) {
        if (e.kind !== "user" || e.ack !== "pending" || e.clientId === undefined) {
          continue;
        }
        const age = now - (e.at ?? now);
        if (age >= ACK_TIMEOUT_MS || (!wsReady && age >= ACK_OFFLINE_TIMEOUT_MS)) {
          out.push({ machine, convId, clientId: e.clientId });
        }
      }
    }
  }
  return out;
}

/** 定位并改写某机器某会话里指定 clientId 的本机回显。找不到（别的设备发的
 *  消息 / 条目已被内存护栏裁掉）或改写后与原条目相同 → 原 state（免无谓渲染）。 */
function patchEcho(
  state: AppState,
  machine: string,
  convId: string,
  clientId: string,
  patch: (entry: UserEntry) => UserEntry,
): AppState {
  const space = spaceOf(state, machine);
  const conv = space.convs[convId];
  if (!conv) {
    return state;
  }
  const idx = conv.entries.findIndex((e) => e.kind === "user" && e.clientId === clientId);
  const cur = idx === -1 ? undefined : conv.entries[idx];
  if (!cur || cur.kind !== "user") {
    return state;
  }
  const next = patch(cur);
  if (next === cur) {
    return state;
  }
  const entries = conv.entries.slice();
  entries[idx] = next;
  return {
    ...state,
    spaces: {
      ...state.spaces,
      [machine]: { ...space, convs: { ...space.convs, [convId]: { ...conv, entries } } },
    },
  };
}

/** v1.44 ack 帧 → 同 clientId 的本机回显：received → sent 并清掉原因（迟到的
 *  received 把 unconfirmed 翻回 sent；已是 sent 再收到不变）；rejected → failed
 *  并记下网关给的中文原因（ackReason）。回执先于本机回显到达、或属于别的设备
 *  发的消息时找不到条目——忽略。 */
function applyAck(state: AppState, frame: AckFrame): AppState {
  if (frame.status === "received") {
    return patchEcho(state, frame.machine, frame.convId, frame.clientId, (e) => {
      if (e.ack === "sent" && e.ackReason === undefined) {
        return e;
      }
      // 原因随失败态一起消失：键整个摘掉（留下 ackReason: undefined 的空键会让
      // 「有没有原因」在 IndexedDB 恢复后仍然为真）。
      const { ackReason: _dropped, ...rest } = e;
      return { ...rest, ack: "sent" };
    });
  }
  return patchEcho(state, frame.machine, frame.convId, frame.clientId, (e) =>
    e.ack === "failed" && e.ackReason === frame.message ? e : { ...e, ack: "failed", ackReason: frame.message },
  );
}

/** 某机器失去回执能力时（加密会话换代 / 网关改报不支持），把它名下还在等回执的
 *  回显按 unconfirmed 收敛：上一代会话的回执不会再补发，留着 pending 就是一直
 *  「发送中」。迟到的 received 照常能把它们翻回 sent。无此类条目返回原 state。 */
function settlePendingAcks(state: AppState, machine: string): AppState {
  const space = spaceOf(state, machine);
  let convs = space.convs;
  let changed = false;
  for (const [convId, conv] of Object.entries(space.convs)) {
    let entries = conv.entries;
    for (let i = 0; i < conv.entries.length; i++) {
      const e = conv.entries[i];
      if (e.kind === "user" && e.ack === "pending") {
        if (entries === conv.entries) {
          entries = conv.entries.slice();
        }
        entries[i] = { ...e, ack: "unconfirmed" };
      }
    }
    if (entries !== conv.entries) {
      convs = { ...convs, [convId]: { ...conv, entries } };
      changed = true;
    }
  }
  return changed ? { ...state, spaces: { ...state.spaces, [machine]: { ...space, convs } } } : state;
}

/** 两个字符串数组是否逐项相同（同序）。 */
function sameStrings(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((x, i) => x === b[i]);
}

function reduceFrame(state: AppState, frame: InboundFrame): AppState {
  switch (frame.type) {
    case "hello_ack":
    case "pong":
      return state; // 连接管理层（ws.ts）消费，不进消息流
    case "pairing_pending":
      // v1.5：配对等待码由 ws 层 onPairingPending 消费，不进应用状态
      return state;
    case "e2e_ack":
    case "enc":
      // v1.4：ws 层 e2e 协调器消费（enc 解密后的内帧才二次分发进来）；
      // reducer 收到即说明上游漏拦，静默忽略。
      return state;
    case "machines":
      return reduceMachines(state, frame);
    case "devices":
      // v1.2 设备列表快照：全量覆盖（device_list 请求 / device_revoke 后回）
      return { ...state, devices: frame.devices };
    case "creds":
      // v1.3 通行钥匙列表快照：全量覆盖（cred_list 请求 / cred_revoke 后回）
      return { ...state, passkeys: frame.credentials };
    case "machines_cfg":
      // v1.5 机器配置快照：全量覆盖（machine_list / machine_add / machine_remove 后回）
      return { ...state, machinesCfg: frame.machines };
    case "user_token_rotated":
      // v1.5 轮换结果：一次性明文 token 存 reducer 供弹层展示（关闭即清）
      return { ...state, rotatedToken: frame.token };
    case "pairing_request":
      // v1.5 配对广播：按 code 幂等追加（relay 广播重放/多端同码不重复弹卡）
      if (state.pairingRequests.some((p) => p.code === frame.code)) {
        return state;
      }
      return {
        ...state,
        pairingRequests: [
          ...state.pairingRequests,
          { code: frame.code, device: frame.device, expiresAt: frame.expiresAt, at: Date.now() },
        ],
      };
    case "machine":
      return { ...state, machineOnline: frame.online };
    case "error":
      return { ...state, lastError: { code: frame.code, at: Date.now() } };
    case "text":
      // v1.41.8：self:true = 用户自己发出的消息镜像（peer 通道）→ user 条目 +
      // 与本机回显去重（见 appendSelfText）；只有严格的布尔 true 才算，
      // false / 非布尔按缺席走既有 agent text 路径。
      if (frame.self === true) {
        return appendSelfText(state, frameMachine(frame), frame);
      }
      // v1.36：at 为网关落盘同源时间戳（旧网关缺席 → appendEntry 盖本地到达
      // 时间），原样带进条目供 mergeHistory 按 (text, at) 重放去重。
      return appendEntry(state, frameMachine(frame), frame.convId, {
        kind: "text",
        key: `text:${state.seq + 1}`,
        text: frame.text,
        hint: frame.hint,
        at: frame.at,
      });
    case "card":
    case "card_patch":
      return upsertCard(state, frameMachine(frame), frame);
    case "approval_request":
      return addApproval(state, frameMachine(frame), frame);
    case "approval_resolved":
      return resolveApproval(state, frameMachine(frame), frame);
    case "workspaces": {
      // v1.6 全量快照：按帧来源机器整体落表（唯一事实源；失败回 error 帧且
      // 不再回快照——SPA 不做乐观更新，失败即维持上一份快照）。
      // v1.7：快照可选 sessions 段 → 先合并历史会话（仅补本地不存在的 conv），
      // 再落快照表。v1.8：快照可选 models 段随快照整体覆盖（缺席即清除——
      // 网关撤下 CLI 映射/配空 official 后下一条快照自然回落内置 chips）。
      // v1.36：可选 backends 段形状合法才采纳，畸形整段丢弃按缺席（纯 UI
      // 段不拒帧——引擎行降级不渲染，其余快照段不受牵连）。
      // v1.40：可选 asr 能力通告随快照整体覆盖（缺席即清除——网关撤下转写
      // 配置后下一条快照自然把 🎤 降回 Web Speech 老路）。
      const machine = frameMachine(frame);
      const spaces = frame.sessions
        ? mergePersistedSessions(state, machine, frame.sessions)
        : state.spaces;
      return {
        ...state,
        spaces,
        workspaces: {
          ...state.workspaces,
          [machine]: {
            default: frame.default,
            items: frame.workspaces,
            convs: frame.convs,
            models: frame.models,
            backends: backendsOk(frame.backends) ? frame.backends : undefined,
            asr: frame.asr,
          },
        },
      };
    }
    case "conv_workdir":
      // v1.6 增量：合并进对应机器快照 convs（机器取帧的 machine 字段）
      return mergeConvWorkdir(state, frame);
    case "history":
      // v1.8 会话历史重放：重放条目合并不走消息流（不计未读），见 mergeHistory
      return mergeHistory(state, frame);
    case "asr_result":
      // v1.40 转写回包是 Composer UI 服务的回包，**不进消息流**：ws 连接层
      // 在 onFrame 分发前已拦截（经 onAsrResult 回调直达 App → Composer，同
      // pairing_pending 的非消息帧模式）。reducer 收到即说明上游漏拦，静默
      // 忽略（不落 entries、不派生概要/未读）。
      return state;
    case "approvals":
      // v1.42 待审批快照由 App 层 onFrame 拦截并转成 approvals_snapshot（对齐
      // 需要「查询发出时刻」，只有 App 层持有，见 applyApprovalsSnapshot）。
      // reducer 收到原始帧即说明上游漏拦：静默忽略——没有 queriedAt 就套用
      // 等于按「完全权威」清掉查询后才到的实时审批。
      return state;
    case "windows": {
      // v1.43 本地窗口快照：按来源机器整体落表（网关每次给的都是该机器全部
      // 在线窗口，不与旧条目合并）。与现有内容逐项相等时返回原 state。
      // v1.49：可选 peerChannelHealth 段随快照整体替换（最新值）——纯 UI 段
      // 畸形整段丢弃按缺席（backends 同款，不拒帧）；缺席 = starting（网关
      // 省键）/ 旧网关，侧栏不出健康徽标。v1.53：可选 backgroundTask 段同款
      // 纪律（缺席 = 网关无判定记录省键 / 旧网关），侧栏不出告警徽标。
      const machine = frame.machine;
      const cur = state.windows[machine];
      const health = peerHealthOk(frame.peerChannelHealth) ? frame.peerChannelHealth : undefined;
      const bgTask = bgTaskOk(frame.backgroundTask) ? frame.backgroundTask : undefined;
      if (
        cur &&
        cur.hookInstalled === frame.hookInstalled &&
        samePeerHealth(cur.peerChannelHealth, health) &&
        sameBgTask(cur.backgroundTask, bgTask) &&
        sameWindows(cur.items, frame.items)
      ) {
        return state;
      }
      return {
        ...state,
        windows: {
          ...state.windows,
          [machine]: {
            hookInstalled: frame.hookInstalled,
            peerChannelHealth: health,
            backgroundTask: bgTask,
            items: frame.items,
          },
        },
      };
    }
    case "ack":
      // v1.44 送达回执：按 clientId 改写本机回显的 ack 状态（见 applyAck）
      return applyAck(state, frame);
    case "gateway_info": {
      // v1.44 网关版本与能力：按来源机器整体替换；内容相同时返回原 state
      // （重连后的重复应答不该让管理页重渲染）。
      const machine = frame.machine;
      const cur = state.gatewayInfo[machine];
      if (cur && cur.version === frame.version && sameStrings(cur.caps, frame.caps)) {
        return state;
      }
      const next: AppState = {
        ...state,
        gatewayInfo: { ...state.gatewayInfo, [machine]: { version: frame.version, caps: frame.caps } },
      };
      // 网关改报不支持回执（换成了旧二进制）：它名下还在等回执的回显无从确认。
      return machineSupportsAcks(next, machine) ? next : settlePendingAcks(next, machine);
    }
  }
}

export function reducer(state: AppState, action: Action): AppState {
  switch (action.type) {
    case "frame":
      return reduceFrame(state, action.frame);
    case "send_echo": {
      // machine 缺省落 default 空间（既有单机测试路径兼容）
      const machine = action.machine ?? DEFAULT_MACHINE;
      // v1.45：问题卡直答回显——它不是 message 帧，没有 clientId 也永远等不到
      // ack，故不生成 clientId、不落 ack 状态；键用 user:ans-<seq>（appendEntry
      // 每追加一条 seq 恰 +1，与 message 回显的 user:<clientId> 不撞键）。
      if ("answer" in action) {
        return appendEntry(state, machine, action.convId, {
          kind: "user",
          key: `user:ans-${state.seq + 1}`,
          text: action.text,
        });
      }
      // v1.44：键取 user:<clientId>（每次发送全局唯一，刷新后 seq 归零也不会
      // 与恢复条目撞键）；回显恒带 clientId 供迟到的回执关联。ack:"pending"
      // 只在**发出时该机器支持回执**才带——不支持的机器永远不会回 ack，带上
      // 就是一直「发送中」，刷新后还会被当成未确认送达。
      const acked = machineSupportsAcks(state, machine);
      return appendEntry(state, machine, action.convId, {
        kind: "user",
        key: `user:${action.clientId}`,
        text: action.text,
        clientId: action.clientId,
        ...(acked ? { ack: "pending" } : {}),
        ...(action.image ? { image: true } : {}),
      });
    }
    case "ack_timeout":
      // v1.44 超时收敛：只动仍是 pending 的那条（其间已收到回执 / 已被会话换代
      // 收敛的不碰）
      return patchEcho(state, action.machine, action.convId, action.clientId, (e) =>
        e.ack === "pending" ? { ...e, ack: "unconfirmed" } : e,
      );
    case "gateway_info_forget": {
      // v1.44 加密会话换代：上一代会话里问到的能力作废——网关可能已换进程 /
      // 换成旧二进制，而「不回帧」才等于不支持，留着旧记录就再也判不出来
      // （旧记录下每条新消息都会 pending → 超时 →「未确认送达」+ 诱导重发）。
      // 仍在等回执的回显随之收敛；App 层随后重查，新网关很快把记录补回来。
      const machine = action.machine;
      const settled = settlePendingAcks(state, machine);
      if (state.gatewayInfo[machine] === undefined) {
        return settled;
      }
      const gatewayInfo = { ...state.gatewayInfo };
      delete gatewayInfo[machine];
      return { ...settled, gatewayInfo };
    }
    case "approval_sent": {
      const machine = action.machine ?? DEFAULT_MACHINE;
      // v1.45：问题卡作答 → 记入「本机已答、等网关确认」（幂等）。先于 pending
      // 判断：条目即便已被快照对齐移走，答案确实发出去了，网关仍会回 answered。
      const key = answerKey(machine, action.convId, action.requestId);
      const localAnswers =
        action.answer === true && !state.localAnswers.includes(key)
          ? [...state.localAnswers, key]
          : state.localAnswers;
      const space = state.spaces[machine];
      const conv = space?.convs[action.convId];
      const pending = conv?.pending.filter((p) => p.requestId !== action.requestId);
      if (conv === undefined || pending === undefined || pending.length === conv.pending.length) {
        return localAnswers === state.localAnswers ? state : { ...state, localAnswers };
      }
      return {
        ...state,
        localAnswers,
        spaces: {
          ...state.spaces,
          [machine]: {
            ...space,
            convs: { ...space.convs, [action.convId]: { ...conv, pending } },
          },
        },
      };
    }
    case "select_machine":
      if (state.currentMachine === action.machine) {
        return state;
      }
      // 切机即回到该机器默认会话（视为「已读」落点，清其未读）
      return clearUnread(
        { ...state, currentMachine: action.machine, currentConv: DEFAULT_CONV },
        action.machine,
        DEFAULT_CONV,
      );
    case "select_conv": {
      // 点选会话：切当前 conv 并清未读；同 conv 重复点选仅承担清零
      const changed = clearUnread(state, state.currentMachine, action.convId);
      return changed.currentConv === action.convId ? changed : { ...changed, currentConv: action.convId };
    }
    case "toggle_window_watch": {
      // v1.43 星标的乐观翻转：只换快照里那一个条目的 watched（新数组 + 新条目，
      // 其余条目保持引用）；机器或窗口不在快照里则无事可做。Array.isArray 兜住
      // 「键存在但不是快照」的病态情形（如机器名恰为原型属性名）。
      const snap = state.windows[action.machine];
      if (!snap || !Array.isArray(snap.items)) {
        return state;
      }
      const idx = snap.items.findIndex((w) => w.name === action.name);
      if (idx < 0) {
        return state;
      }
      const items = snap.items.slice();
      items[idx] = { ...items[idx], watched: !items[idx].watched };
      return { ...state, windows: { ...state.windows, [action.machine]: { ...snap, items } } };
    }
    case "delete_conv":
      // v1.41.3 会话删除（本地先行移除，网关快照随后权威收敛）：条目不存在
      // 幂等原样；删除的是当前 conv 切回 DEFAULT_CONV（被删条目已不存在，
      // clearUnread 类清零路径无需再走）。
      return deleteConv(state, action.machine ?? DEFAULT_MACHINE, action.convId);
    case "clear_error":
      return state.lastError ? { ...state, lastError: null } : state;
    case "clear_notice":
      return state.lastNotice ? { ...state, lastNotice: null } : state;
    case "clear_rotated_token":
      return state.rotatedToken ? { ...state, rotatedToken: null } : state;
    case "pairing_resolved": {
      const left = state.pairingRequests.filter((p) => p.code !== action.code);
      return left.length === state.pairingRequests.length ? state : { ...state, pairingRequests: left };
    }
  }
}
