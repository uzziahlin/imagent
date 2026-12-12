//! [`WebPlatform`]：实现 [`imagent_core::Platform`]，接入 Dispatcher 全管线。
//!
//! 组织方式参照 wecom（client 任务 + 双 mpsc + 平台薄壳），但 web 无 proto
//! 加密、无 outbox、无 IM 协议——出站即 JSON 帧：
//! - `recv()`：inbound channel 前端（client 已把浏览器帧映射成
//!   [`InboundMessage`]）；断线期间无消息天然 pending（与 IM 平台断线一致）。
//! - `send_text` / `send_card` / `update_card` / `send_permission_ask` 族 /
//!   `reconnect` / `doctor_probes`：覆写为对应帧（见 lib.rs 帧药化函数），
//!   经出站 channel（容量 256）交给 client。断线期帧排队（client 重连后按序
//!   发出）；队列满（relay 长时间不可达）→ Err 上抛。
//! - sync 重发（D6 故障语义）：per-conv 缓存最近卡片（send_card / update_card
//!   更新，上限 32 conv 淘汰最旧），浏览器发 `sync` 时由独立 responder 任务
//!   全量重发 card 帧。relay 保证单浏览器连接，无定向问题。v1.42：该 responder
//!   同时消费 `approvals_query`（[`SyncRequest::ApprovalsQuery`]）——按
//!   [`PendingAsks`] 登记表回 `approvals` 待审批快照（离线期间到达的审批
//!   重连后可批 / 离开期间已超时的审批收敛）。v1.43：同一 responder 再消费
//!   `windows_query`（[`SyncRequest::Windows`]）——按 peer 共享态
//!   （`PeerState`，main 经 [`WebPlatform::set_peer_state`] 后填）回 `windows`
//!   本地窗口快照；peer 通道未启用时不回帧。
//! - 审批闭环自 v1.45 起区分**问题卡**（工具是 AskUserQuestion 且入参可解析）：
//!   `approval_request` / `approvals` 快照带 `questions`；用户的结构化答案使
//!   `approval_resolved` 为 `answered`（message = 答案摘要）；取消文案为
//!   「提问已取消…」。普通审批的帧字节不变。
//! - workspace 泵（v1.6 工作空间）：消费 client 转来的
//!   workspace_list/save/remove/conv_workdir_set 动作，直接读写 store KV
//!   （`workspace:`/`workdir:` 表，与终端 /ws /cd 同源互通）+
//!   [`imagent_core::validate_workdir`] 校验（复用 /cd 护栏，不经 dispatch
//!   命令链），每帧回 workspaces 全量快照（失败前置 error 帧）。构造注入
//!   store 句柄 + default_workdir（main 装配处传入）。
//! - 媒体泵（v1.7 媒体上行）：消费 client 转来的 message+media 动作——校验
//!   （mime 须 image/*、b64 解码 ≤8MB）→ 落盘 `<imagent_home>/media/
//!   up-<unix_ms>-<安全化name>`（目录 0755、文件 0600）→ 合成
//!   InboundMessage（text 非空才 Some）投回 inbound channel；任一步失败回
//!   error 帧（media_too_large / media_invalid）且不投递。v1.44：帧带合规
//!   `clientId` 时，合成消息进入 inbound channel 成功后回一帧 `ack{received}`
//!   （纯文本消息的同一回执由 client 层发——`Platform::on_message_rejected`
//!   的 `ack{rejected}` 在本平台覆写里出站）。
//! - 出站落盘 + history 泵（v1.8 会话历史重放）：send_text / card 终态帧
//!   （state=="done"）出站成功后异步落 store `outbound_log`（spawn 短任务
//!   不阻塞热路径；同 messageId 终态只落一次；流式中间帧 / sync 重发不落）；
//!   history_query 动作查 `list_outbound_since` 回 history 帧（增量重放，
//!   浏览器按本地高水位拉取）。v1.41.8：`send_user_text`（用户自发文本
//!   镜像，peer 通道）出站带 `"self":true` 的 text 帧，落盘 payload 同带
//!   标记——history 重放条目仍是用户气泡。
//! - ASR 泵（v1.40 语音转写 whisper 方案网关侧）：消费 asr_request 动作——
//!   b64 解码（坏 → asr_invalid；解码后 >8MB 复用 media 上限 →
//!   asr_too_large）→ 写 `<imagent_home>/tmp/asr-<unix_ms>.wav` 临时文件 →
//!   spawn `whisper-cli`（30s 超时 kill，逐次拉起用完即退不常驻）→ stdout
//!   多行合并单行空格拼接 → 回 asr_result 帧（空文本也算成功）；失败回
//!   error 帧（asr_unconfigured / asr_failed）。泵单消费者逐条 await 天然
//!   串行（单用户语音，重入排队即可），临时文件 finally 删除。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use imagent_store::{OutboundPage, Store, OUTBOUND_RETAIN};
use tokio::sync::{mpsc, Mutex as AsyncMutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use imagent_core::peer::{PeerState, WindowEvent, WindowEventKind, WindowInfo};
use imagent_core::question::{parse_questions, Question, QUESTION_TOOL, USER_CHOICE_PREFIX};
use imagent_core::{
    validate_workdir,
    workspace::{workdir_key, workspace_key, WorkspaceRecord, WORKDIR_PREFIX, WORKSPACE_PREFIX},
    ConvId, CoreError, InboundMessage, MediaRef, MessageRejectReason, OutboundCard,
    PermissionReply, Platform, PlatformCaps, ReplyHint, Result,
};

use crate::client::WebClient;
use crate::e2e::E2eIdentity;
use crate::models::{resolve_models, CliSource, ModelsContext};
use crate::titles::{TitleCandidate, TitleGen};
use crate::{
    encode_ack_frame, encode_approval_request_frame, encode_approval_resolved_frame,
    encode_approvals_frame, encode_asr_result_frame, encode_card_frame, encode_conv_workdir_frame,
    encode_error_frame, encode_history_frame, encode_text_frame, encode_user_text_frame,
    encode_windows_frame, encode_workspaces_frame, frame_text_of, history_entry_from_row,
    push_notify_title, session_title, truncate_text, AckStatus, CardPayload, GatewayCredential,
    InboundAction, PushEvent, PushNotifyKind, SessionEntryFrame, WorkspaceEntryFrame,
    HISTORY_FRAME_ENVELOPE_ALLOWANCE, HISTORY_FRAME_MAX_BYTES, TARGET,
};

const PLATFORM: &str = "web";

/// 出站 channel 容量（§5.1）：断线期 send_* 帧在此排队（client 重连后按序
/// 发出）；打满（relay 长时间不可达）→ send_* 返回 Err。
const OUTBOUND_CHANNEL_CAPACITY: usize = 256;
/// 入站 channel 容量（wecom 先例：dispatch 消费短暂抖动不丢消息）。
const INBOUND_CHANNEL_CAPACITY: usize = 64;
/// sync 请求 channel 容量。
const SYNC_CHANNEL_CAPACITY: usize = 8;
/// v14 P2-3：`sync` 全量重发的分批大小——每批 [`SYNC_RESEND_BATCH`] 条后
/// sleep(0) 让出，防大快照一次性 try_send 占住执行器、inbound 帧处理被挤到
/// 重发全部完成之后。
const SYNC_RESEND_BATCH: usize = 16;
/// workspace 动作 channel 容量（v1.6）：SPA 点按级频率（保存/删除/切目录），
/// 16 足以吸收突发；打满由 client 侧 1s 有界背压丢弃 + SPA 重发兜底。
const WORKSPACE_CHANNEL_CAPACITY: usize = 16;
/// 卡片缓存 conv 上限（§5.4）：超限淘汰最旧（seq 最小），防长寿命进程内存
/// 无界增长。
const CARD_CACHE_MAX_CONVS: usize = 32;
/// v1.6 工作空间错误帧 code（帧契约定案字面量，SPA 据此分支渲染）。
const WORKSPACE_ERROR_CODE: &str = "workspace_invalid";
/// workspace_save 的 name 上限（帧契约：trim 后 1..=32 char）。
const WORKSPACE_NAME_MAX_CHARS: usize = 32;
/// v1.7 媒体上行：解码后大小上限（契约：≤8MB，超限 media_too_large）。
const MEDIA_MAX_BYTES: usize = 8 * 1024 * 1024;
/// v1.7 媒体上行：media.name 上限（契约：超长截断，按码点）。
const MEDIA_NAME_MAX_CHARS: usize = 64;
/// v1.7 媒体错误帧 code（帧契约定案字面量）：超 8MB 上限。
const MEDIA_TOO_LARGE_CODE: &str = "media_too_large";
/// v1.7 媒体错误帧 code：非 image/* mime / base64 畸形 / 落盘失败。
const MEDIA_INVALID_CODE: &str = "media_invalid";
/// v1.7 媒体动作 channel 容量：用户点按级频率（单条含 ≤8MB 解码 + 落盘，
/// 泵毫秒级吞吐），8 足以吸收突发；打满由 client 侧 1s 有界背压丢弃。
const MEDIA_CHANNEL_CAPACITY: usize = 8;
/// v1.7 workspaces 快照 sessions 段上限（契约：最近 50 条）。
const WEB_SESSIONS_MAX: usize = 50;
/// v1.8 history 动作 channel 容量：SPA 连接 ready + 每次 select_conv 各一条，
/// 点按级频率，8 足以吸收突发；打满由 client 侧 1s 有界背压丢弃（下次
/// 切会话/重连的 history_query 兜底）。
const HISTORY_CHANNEL_CAPACITY: usize = 8;
/// v1.10 push_notify 埋点事件 channel 容量（共享契约定案 8）：事件由回合
/// 终态/审批触发，用户回合级频率，8 足以吸收突发；打满丢帧 warn（通知丢
/// 一条无正确性影响——下一终态/审批事件天然重试，SPA 侧 tag=convId 亦防
/// 重）。这是 client select 直消费的「泵」入端，无需背压等待。
const PUSH_CHANNEL_CAPACITY: usize = 8;
/// v1.8 已落盘终态卡片 messageId 查重集容量上限（per conv）：防长寿命进程
/// 内存无界增长。契约允许同 messageId 重复行（SPA 幂等替换），超限清空
/// 整 conv 集合最坏多落一行，无正确性影响。
const LOGGED_CARDS_PER_CONV: usize = 100;
/// v1.40 ASR 动作 channel 容量：单用户语音、泵串行消费（一条 30s 封顶），
/// 4 足以吸收重入排队（连发第 5 条起排队失败）；打满由 client 侧 1s 有界
/// 背压丢弃（SPA 无回执感知 + 重录重发兜底）。
const ASR_CHANNEL_CAPACITY: usize = 4;
/// v1.40 ASR：whisper-cli 单次转写超时（秒）。medium 模型 60s 音频常温秒级
/// ~数十秒；30s 封顶防呆（模型卡死/磁盘慢）——超时 kill 进程回 asr_failed。
const ASR_TIMEOUT: Duration = Duration::from_secs(30);
/// v1.40 ASR 错误帧 code（帧契约定案字面量）：转写失败/超时/二进制不存在。
const ASR_FAILED_CODE: &str = "asr_failed";
/// v1.40 ASR 错误帧 code：解码后 >8MB（复用 media 上限）。
const ASR_TOO_LARGE_CODE: &str = "asr_too_large";
/// v1.40 ASR 错误帧 code：base64 畸形。
const ASR_INVALID_CODE: &str = "asr_invalid";
/// v1.40 ASR 错误帧 code：whisper_bin / whisper_model 任一未配置。
const ASR_UNCONFIGURED_CODE: &str = "asr_unconfigured";
/// v1.41.3 会话删除错误帧 code（帧契约定案字面量，SPA ERROR_HINTS 按码渲染
/// toast）：删除目标 conv 有进行中的轮次（判定源 = dispatcher 在飞轮，经
/// [`RoundProbe`] 探测）。
const CONV_BUSY_CODE: &str = "conv_busy";
/// v1.41.3 会话删除错误帧 code：网关侧落库失败（sessions / outbound_log）。
const CONV_DELETE_FAILED_CODE: &str = "conv_delete_failed";
/// v1.41.3 会话删除回执落点（SPA 常驻会话，web-ui 协议头注 DEFAULT_CONV 同源
/// 硬编码）：conv_delete 帧不带发起者信息，回执落回被删会话会被 SPA 的 text
/// 帧处理复活成幽灵条目——恒落 web:default 兜底（/rm 命令侧有发起者信息，
/// 回执规则见 dispatch cmd_rm，两侧同一常量语义）。
const WEB_DEFAULT_CONV: &str = "web:default";

/// v1.41.3 活跃轮探测回调（main 装配处后填——平台构造早于 dispatcher，经
/// [`WebPlatform::set_round_probe`] 注入槽位；闭包持 `Dispatcher::round_active`）。
/// 异步闭包形态：判定读 dispatcher 的 conv_states（tokio Mutex 须 await）。
pub(crate) type RoundProbe = Arc<
    dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        + Send
        + Sync,
>;

/// v1.40 语音转写上下文（main 装配处注入——config `whisper_bin` /
/// `whisper_model` 原样透传）。两者皆 Some 才启用 ASR（快照 `asr` 能力位
/// 与泵 spawn 同以此为准；未配置时泵回 asr_unconfigured，不出进程）。构造
/// 型参参照 `ModelsContext` 先例（main 组装、WebPlatform 透传给泵）。
#[derive(Debug, Clone, Default)]
pub struct AsrContext {
    /// whisper-cli 可执行文件路径（如 `/opt/homebrew/bin/whisper-cli` 或
    /// PATH 里的 `whisper-cli`）。
    pub bin: Option<String>,
    /// whisper ggml 模型文件路径（如 `~/.imagent/models/ggml-medium.bin`）。
    pub model: Option<String>,
}

impl AsrContext {
    /// 是否已配置齐（bin 与 model 皆有非空白值——配置层不校验路径，空白串
    /// 视为未配置，与「缺省 None 不启用」同语义）。
    pub fn enabled(&self) -> bool {
        self.bin.as_deref().is_some_and(|s| !s.trim().is_empty())
            && self.model.as_deref().is_some_and(|s| !s.trim().is_empty())
    }
}

// ---------------------------------------------------------------------------
// 卡片缓存（D6 sync 重发）
// ---------------------------------------------------------------------------

/// per-conv 最近卡片缓存：`conv -> (seq, message_id, card)`。seq 单调递增，
/// 兼作淘汰序（最小者最旧）与快照序（旧→新重发）。纯内存临界区用 std
/// Mutex（锁内计算 → clone 出锁，relay Hub 同款纪律）。
#[derive(Default)]
struct CardCache {
    entries: HashMap<String, (u64, String, CardPayload)>,
    next_seq: u64,
}

impl CardCache {
    fn upsert(&mut self, conv: &str, message_id: &str, card: CardPayload) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.entries
            .insert(conv.to_string(), (seq, message_id.to_string(), card));
        if self.entries.len() > CARD_CACHE_MAX_CONVS {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (s, _, _))| *s)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest);
            }
        }
    }

    /// 全量快照（按 seq 旧→新排序，重发顺序与卡片创建顺序一致）。
    fn snapshot(&self) -> Vec<(String, String, CardPayload)> {
        let mut v: Vec<(u64, String, String, CardPayload)> = self
            .entries
            .iter()
            .map(|(k, (s, mid, c))| (*s, k.clone(), mid.clone(), c.clone()))
            .collect();
        v.sort_by_key(|(s, _, _, _)| *s);
        v.into_iter().map(|(_, k, mid, c)| (k, mid, c)).collect()
    }

    /// v1.41.3 会话删除：按 conv 移除缓存条目（未命中幂等）。不清除的话
    /// sync 重发会把已删会话的卡片推回浏览器，SPA 侧栏幽灵条目即复活——
    /// 与 sessions/outbound_log 同为删除语义的三处之一。
    fn remove(&mut self, conv: &str) {
        self.entries.remove(conv);
    }
}

/// 待审批记录（v1.42：快照重放需要完整字段；此前只存 request_id）。
#[derive(Debug, Clone)]
pub(crate) struct PendingAsk {
    pub request_id: String,
    /// 原始工具名（approval_request 帧的 tool 原文）。
    pub tool_name: String,
    /// 已渲染的单行摘要（approval_request 帧的 inputSummary 原文）。
    pub summary: String,
    /// 请求发出时刻（算剩余时限的基准）。
    pub created_at: Instant,
    /// v1.45：问题卡数据（仅 AskUserQuestion 且入参可解析时为 Some）——approvals
    /// 快照与重连重发的数据源，也决定取消文案（「提问已取消」）。
    pub questions: Option<Vec<Question>>,
}

/// pending 审批记录：`conv -> 该会话的待审批列表`（按请求先后追加）。
/// cancel_all 逐条收敛用；v1.42 起同时是 approvals 快照的数据源——表内有的
/// = 浏览器确实收到过 approval_request 帧的请求（登记在出站成功之后，见
/// [`WebPlatform::send_permission_ask`]）。
type PendingAsks = HashMap<String, Vec<PendingAsk>>;

/// sync 通道载荷（client → sync 泵）：`sync` 帧、v1.42 `approvals_query` 帧、
/// v1.43 `windows_query` 帧共用同一通道与同一泵——三者都是「浏览器请求 → 网关
/// 回权威快照」的只读查询，都不改变网关状态（`window_watch` 改关注名单是在
/// client 层做的，随后借 `Windows` 重发快照）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SyncRequest {
    /// `sync` 帧：重发卡片缓存（D6 会话恢复）。
    Sync,
    /// `approvals_query` 帧：回待审批快照（v1.42）。
    ApprovalsQuery,
    /// `windows_query` 帧 / `window_watch` 之后：回本地窗口快照（v1.43）。
    Windows,
}

/// approvals 快照帧的单个条目（协议 v1.42；帧编码见
/// [`crate::encode_approvals_frame`]，字段名逐字对齐 SPA 契约）。`conv_id`
/// 为审批请求发出时的完整 conv（`web:` / `local:` 等前缀原样）；`timeout_secs`
/// 为**剩余**秒数（整数 ≥1）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApprovalSnapshotItem {
    pub conv_id: String,
    pub request_id: String,
    pub tool_name: String,
    pub summary: String,
    pub timeout_secs: u64,
    /// v1.45：问题卡数据（与 approval_request 帧同款）；普通审批为 None。
    pub questions: Option<Vec<Question>>,
}

/// v1.45：该审批是否携带问题卡数据——仅当工具是 [`QUESTION_TOOL`] 且其入参可
/// 解析（[`parse_questions`]）时为 `Some`；其余（普通工具 / 入参被截断 / 形状
/// 变化）为 `None`，SPA 照旧显示通用审批面板（与飞书问题卡渲染失败即降级同
/// 口径）。
fn ask_questions(tool_name: &str, input_summary: &str) -> Option<Vec<Question>> {
    (tool_name == QUESTION_TOOL)
        .then(|| parse_questions(input_summary))
        .flatten()
}

/// push_notify 标题（纯函数）：带 `questions` 时取第一题题面，否则取工具名
/// （两者都经 [`push_notify_title`] trim + 截 32 码点）。
fn ask_push_title(tool_name: &str, questions: Option<&[Question]>) -> String {
    match questions {
        Some(qs) if !qs.is_empty() => push_notify_title(&qs[0].question),
        _ => push_notify_title(tool_name),
    }
}

/// approval_resolved 帧的 `(decision, message)`（纯函数）：v1.45 问题卡已回答
/// （`reply.answers` 为 Some）→ `("answered", 去掉「用户选择：」前缀的答案摘要)`；
/// 否则沿用既有映射——allow / always / deny + 原 message。
fn resolved_decision(reply: &PermissionReply) -> (&'static str, Option<String>) {
    if reply.answers.is_some() {
        let message = reply
            .message
            .as_deref()
            .map(|m| m.strip_prefix(USER_CHOICE_PREFIX).unwrap_or(m).to_string());
        return ("answered", message);
    }
    let decision = if reply.always {
        "always"
    } else if reply.allow {
        "allow"
    } else {
        "deny"
    };
    (decision, reply.message.clone())
}

/// approval_resolved(cancelled) 的文案（纯函数）：问题卡（带 `questions`）说
/// 「提问已取消」，普通审批文案不变；`by_stop` 区分 `/stop` 中断与超时 / 其它
/// 中断（既有两套措辞）。
fn ask_cancel_text(is_question: bool, by_stop: bool) -> &'static str {
    match (is_question, by_stop) {
        (false, false) => "审批已取消（超时或任务被中断）",
        (false, true) => "审批已取消（任务被 /stop 中断）",
        (true, false) => "提问已取消（超时或任务被中断）",
        (true, true) => "提问已取消（任务被 /stop 中断）",
    }
}

/// 待审批快照（协议 v1.42，纯函数便于单测）：该网关**当前全部待审批**的
/// 权威集合——跨会话、不分平台前缀。
/// - `timeout_secs` = 预算 − 已过整秒（elapsed 向下取整，等价于对剩余时间
///   向上取整——未到期的条目恒 ≥1；SPA 倒计时锚点 = 收到时刻 + timeoutSecs，
///   发剩余值即可让恢复出来的倒计时正确）。
/// - 已到期（已过整秒 ≥ 预算）的条目**跳过**：core 的超时路径随即 cancel
///   （撤卡 + untrack），把临界条目发给 SPA 只会立刻渲染成超时。
/// - 输出序确定（HashMap 迭代序随机，而帧字节可复现是本 crate 的既有
///   纪律）：`conv_id` 升序；同 conv 内按请求先后（`created_at` 升序，同刻
///   再按 request_id 升序兜底）。
///
/// 预算取 WebPlatform 构造注入的 `approval_timeout_secs`（= config
/// `permission_ask_timeout_secs`，与 approval_request 帧 timeoutSecs 同源）。
pub(crate) fn approvals_snapshot(
    pending: &PendingAsks,
    budget_secs: u64,
    now: Instant,
) -> Vec<ApprovalSnapshotItem> {
    let mut items = Vec::new();
    // 先按 conv 排序（HashMap 迭代序随机），再排同 conv 内的请求先后。
    let mut convs: Vec<(&String, &Vec<PendingAsk>)> = pending.iter().collect();
    convs.sort_by_key(|(a, _)| *a);
    for (conv_id, asks) in convs {
        let mut asks: Vec<&PendingAsk> = asks.iter().collect();
        asks.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.request_id.cmp(&b.request_id))
        });
        for ask in asks {
            // 已过整秒 ≥ 预算 ⇔ now ≥ created_at + 预算（等价比较，且不做
            // Instant + Duration 加法——超大预算下加法会溢出 panic）。now 早于
            // created_at（不可能，防御）时 elapsed 饱和为 0。
            let elapsed_secs = now.saturating_duration_since(ask.created_at).as_secs();
            if elapsed_secs >= budget_secs {
                continue;
            }
            items.push(ApprovalSnapshotItem {
                conv_id: conv_id.clone(),
                request_id: ask.request_id.clone(),
                tool_name: ask.tool_name.clone(),
                summary: ask.summary.clone(),
                timeout_secs: budget_secs - elapsed_secs,
                questions: ask.questions.clone(),
            });
        }
    }
    items
}

/// v1.8 已落盘终态卡片 messageId 查重集：`conv -> 已落盘 messageId`。
/// 契约语义「同 messageId 终态只落一次」（重复终态 patch / 同 id 复用跳过）；
/// HashSet 无序，超 [`LOGGED_CARDS_PER_CONV`] 上限时整 conv 清空重建
///（查重只是省一次重复落盘的优化——契约允许同 messageId 重复行，SPA
/// 幂等替换）。纯内存临界区用 std Mutex（lock_or_recover 同款纪律）。
#[derive(Default)]
struct LoggedCardIds(HashMap<String, HashSet<String>>);

impl LoggedCardIds {
    /// 登记一个待落盘的终态 messageId：返回 true = 首次（应落盘），
    /// false = 已登记过（跳过落盘）。
    fn register(&mut self, conv: &str, message_id: &str) -> bool {
        let set = self.0.entry(conv.to_string()).or_default();
        if set.contains(message_id) {
            return false;
        }
        if set.len() >= LOGGED_CARDS_PER_CONV {
            set.clear(); // 容量满：整 conv 清空（见类型注释的取舍）
        }
        set.insert(message_id.to_string());
        true
    }
}

/// 中毒（临界区 panic）时取回数据继续服务：纯内存临界区无 IO 副作用可回滚
/// （relay Hub / webhook 同款取舍）。client 读 peer 共享态槽位同用它
/// （`pub(crate)`——同步临界区只有一次 clone，不跨 await）。
pub(crate) fn lock_or_recover<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// unix 毫秒（合成卡片 id 时间锚的取值源；outbound_log.ts 契约粒度，语义
/// 对齐 store 侧 `now_millis`）。时钟异常（早于纪元）时退 0——仅退化为
/// 修复前的进程内自增语义（跨代唯一性失去保证，与 store 落盘取时的兜底
/// 同款取舍），不 panic 不阻塞热路径。
fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// I4 批3：windows 帧的 `peerChannelHealth` 投影。共享态在场（= peer server
/// 在运行，看板场景必然满足）才评估；评估为 starting（不可判定——启动首扫
/// 前的短暂窗口）时收敛为 None，帧省略键保持 v1.43 旧形态字节。评估是纯读
/// （core METRICS + 观测簿），无 IO、不阻塞出站泵。
fn peer_channel_frame_health(
    state: Option<&Arc<PeerState>>,
) -> Option<imagent_core::peer::health::PeerChannelHealth> {
    state?;
    imagent_core::peer::health::peer_channel_health(Instant::now()).to_frame()
}

/// sync responder：消费 client 转来的 sync 通道请求——`sync` 重发卡片缓存
/// （card 帧，state 依 terminal，v1.1 起带本机 machine 字段——与首发帧同
/// 形）；v1.42 `approvals_query` 回待审批快照（approvals 帧）；v1.43
/// `windows_query` 回本地窗口快照（windows 帧）。best-effort——出站队列满即
/// 丢弃并 warn（浏览器可再发请求刷新，不值得反压阻塞 client 的 sync
/// channel）。`cards` / `pending_asks` / `peer_state` 与平台主体共享同一 Arc
/// （见 [`handle_sync_request`]）。
#[allow(clippy::too_many_arguments)] // sync 泵随帧族演进逐个注入共享句柄（8 个）
async fn serve_sync_requests(
    mut sync_rx: mpsc::Receiver<SyncRequest>,
    machine_id: String,
    cards: Arc<Mutex<CardCache>>,
    pending_asks: Arc<Mutex<PendingAsks>>,
    approval_timeout_secs: u64,
    peer_state: Arc<Mutex<Option<Arc<PeerState>>>>,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            req = sync_rx.recv() => {
                let Some(req) = req else {
                    break; // client 退出（platform drop 连动），无后续请求
                };
                handle_sync_request(
                    req,
                    &machine_id,
                    &cards,
                    &pending_asks,
                    approval_timeout_secs,
                    &peer_state,
                    &outbound_tx,
                )
                .await;
            }
        }
    }
    debug!(target: TARGET, "sync responder 退出");
}

/// 处理一条 sync 通道请求并回帧（回帧一律 try_send——泵内直接调用；单测经
/// 平台私有字段直测，不必连真实 relay）。async 仅因 `Sync` 分支分批重发的
/// 批间让出（v14 P2-3）；`Windows` / `ApprovalsQuery` 分支无 await 点。
async fn handle_sync_request(
    req: SyncRequest,
    machine_id: &str,
    cards: &Mutex<CardCache>,
    pending_asks: &Mutex<PendingAsks>,
    approval_timeout_secs: u64,
    peer_state: &Mutex<Option<Arc<PeerState>>>,
    outbound_tx: &mpsc::Sender<String>,
) {
    match req {
        // `sync` 帧：卡片缓存全量重发（原行为不变）。
        SyncRequest::Sync => {
            let snapshot = lock_or_recover(cards).snapshot();
            debug!(target: TARGET, convs = snapshot.len(), "sync：重发缓存卡片");
            // v14 P2-3：分批重发 + 批间让出。此前一次性 for try_send 全快照，
            // 大量积压时本泵连续占住执行器跑完，inbound 帧处理被挤到重发完成
            // 之后。每批 [`SYNC_RESEND_BATCH`] 条、批间 sleep(0) 让出：纯发送
            // 循环（try_send 无真实 IO 往返依赖），sleep(0) 不引入真实等待，
            // 仅把本任务交回调度队列，让 inbound / 其它任务在批间穿插。出站
            // 队列满仍整轮放弃（原 break 语义，现双层循环用 return）。
            for batch in snapshot.chunks(SYNC_RESEND_BATCH) {
                for (conv, message_id, card) in batch {
                    match encode_card_frame(machine_id, "card", conv, message_id, card) {
                        Ok(json) => {
                            if outbound_tx.try_send(json).is_err() {
                                warn!(
                                    target: TARGET,
                                    conv = %conv,
                                    "sync 重发出站队列满，丢弃该轮重发"
                                );
                                return;
                            }
                        }
                        Err(e) => {
                            warn!(target: TARGET, error = %e, conv = %conv, "sync 重发帧序列化失败")
                        }
                    }
                }
                // 批间让出（末批也让：多一次零成本让出，省去批次下标判断）。
                tokio::time::sleep(Duration::from_millis(0)).await;
            }
        }
        // `windows_query` 帧（v1.43）/ `window_watch` 后的重发：本地窗口快照。
        // peer 通道未启用（槽位为 None）→ **不回帧**——契约：前端收不到 windows
        // 帧即不显示看板。出站走既有 outbound channel（E2E 会话活跃时逐 sid
        // 加密——窗口名 / cwd 是本机路径信息，属业务内容）。
        SyncRequest::Windows => {
            let state = lock_or_recover(peer_state).clone();
            let Some(state) = state else {
                debug!(target: TARGET, "windows 快照请求：peer 通道未启用，不回帧");
                return;
            };
            let windows = state.windows();
            let health = peer_channel_frame_health(Some(&state));
            // v1.53：本机最近一次后台任务判定断面（core 单槽纯读，无 IO）。
            let bg_task = imagent_core::backend_common::background_task_info();
            match encode_windows_frame(
                machine_id,
                state.hook_installed(),
                &windows,
                health,
                bg_task,
            ) {
                Ok(json) => {
                    if let Err(e) = outbound_tx.try_send(json) {
                        warn!(
                            target: TARGET,
                            error = %e,
                            "windows 快照出站队列满/通道关闭，丢弃（浏览器可重发 windows_query）"
                        );
                    }
                }
                Err(e) => warn!(target: TARGET, error = %e, "windows 快照帧序列化失败"),
            }
        }
        // `approvals_query` 帧：待审批快照（v1.42）。出站走既有 outbound
        // channel——E2E 会话活跃时随 client 的 send_business 逐 sid 加密
        // （inputSummary 是工具输入摘要，属业务内容，中继不可见）。
        SyncRequest::ApprovalsQuery => {
            let items = approvals_snapshot(
                &lock_or_recover(pending_asks),
                approval_timeout_secs,
                Instant::now(),
            );
            debug!(target: TARGET, items = items.len(), "approvals 快照");
            match encode_approvals_frame(machine_id, &items) {
                Ok(json) => {
                    if let Err(e) = outbound_tx.try_send(json) {
                        warn!(
                            target: TARGET,
                            error = %e,
                            "approvals 快照出站队列满/通道关闭，丢弃（浏览器可重发 approvals_query）"
                        );
                    }
                }
                Err(e) => warn!(target: TARGET, error = %e, "approvals 快照帧序列化失败"),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// workspace 泵（v1.6 工作空间：store KV 读写 + 校验 + 回帧）
// ---------------------------------------------------------------------------

/// workspace 泵主循环：消费 client 转来的工作空间动作（store API 是 async，
/// 在本泵内 await——不阻塞 client 收发循环与 dispatch）。`machine_id` 为
/// 本机身份（出站帧必带，v1.1 语义；与 serve_sync_requests 同款注入）。
/// `models` 为 v1.8 模型目录上下文（backend 句柄 + 官方回退列表）——每次
/// 组快照现读 CLI settings（低频操作可接受，不做缓存）。`backends` 为
/// v1.36 引擎名单（default + extras 保序去重，main 装配处注入的纯字符串
/// 表——快照 backends 段直传，无解析链）。`titles` 为 v1.9
/// 语义标题生成器（快照组装懒触发的共享防重复集，见 [`crate::titles`]）。
/// `asr_enabled` 为 v1.40 语音转写能力位（[`AsrContext::enabled`]——快照
/// `asr` 段数据源，main 装配处注入的纯 bool，无解析链）。`cards` / `probe`
/// 为 v1.41.3 会话删除所需（卡片缓存按 conv 移除 + 活跃轮探测槽位，与
/// WebPlatform 主体共享同一 Arc）。平台 Drop 时经 shutdown token 连动退出。
#[allow(clippy::too_many_arguments)] // 参数已达 12——v1.41.3 注入 cards/probe（先例 new_with_e2e）
async fn serve_workspace_actions(
    mut workspace_rx: mpsc::Receiver<InboundAction>,
    machine_id: String,
    store: Store,
    default_workdir: PathBuf,
    models: ModelsContext,
    backends: Vec<String>,
    titles: TitleGen,
    asr_enabled: bool,
    cards: Arc<Mutex<CardCache>>,
    probe: Arc<Mutex<Option<RoundProbe>>>,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            act = workspace_rx.recv() => {
                let Some(act) = act else {
                    break; // client 退出（platform drop 连动），无后续动作
                };
                // v1.8：每次组装现读 CLI/codex 配置（ccswitch 切供应商 / 改
                // ~/.codex/config.toml 后下一条快照即生效，无需重启/缓存失效）。
                // codex-app 批：按 backend 名分链（claude 系读 settings、
                // codex-app 读 codex config.toml）。
                let cli = crate::models::read_cli_for_backend(models.backend.name());
                handle_workspace_action(
                    &machine_id,
                    &store,
                    &default_workdir,
                    &models,
                    &backends,
                    &cli,
                    &titles,
                    asr_enabled,
                    &cards,
                    &probe,
                    act,
                    &outbound_tx,
                )
                .await;
            }
        }
    }
    debug!(target: TARGET, "workspace 泵退出");
}

/// 处理一条工作空间动作并回帧。规则（协议 v1.6 语义）：
/// - **每帧处理完（无论成败）都回一条 workspaces 全量快照**（SPA 单一数据
///   来源；失败时快照不变 + 前置 error 帧）。
/// - conv_workdir_set 成功时**额外**推一条 conv_workdir 增量帧。
/// - workspace_remove 未命中幂等（store delete 对不存在键即 Ok）。
/// - v1.41.3 conv_delete：活跃轮探测拒绝（conv_busy）或三处删除 + 回执文本
///   （见 [`handle_conv_delete`]），快照收尾两情形共用。
#[allow(clippy::too_many_arguments)] // 参数已达 12——v1.41.3 注入 cards/probe（先例 new_with_e2e）
async fn handle_workspace_action(
    machine: &str,
    store: &Store,
    default_workdir: &Path,
    models: &ModelsContext,
    backends: &[String],
    cli: &CliSource,
    titles: &TitleGen,
    asr_enabled: bool,
    cards: &Arc<Mutex<CardCache>>,
    probe: &Arc<Mutex<Option<RoundProbe>>>,
    act: InboundAction,
    outbound_tx: &mpsc::Sender<String>,
) {
    match act {
        InboundAction::WorkspaceList => {} // 直接回快照（收尾统一发）
        InboundAction::WorkspaceSave { name, path } => {
            if let Err(msg) = validate_workspace_save(&name, &path) {
                reply_workspace_error(machine, outbound_tx, &msg);
            } else {
                // 同名覆盖：写全新记录（lastUsedAt 缺席——刚保存未被用过）。
                let key = workspace_key(name.trim());
                let value = WorkspaceRecord::new(&path).encode();
                if let Err(e) = store.set_config(&key, &value).await {
                    reply_workspace_error(machine, outbound_tx, &format!("保存失败：{e}"));
                } else {
                    info!(target: TARGET, name = %name.trim(), "workspace_save：已保存工作空间");
                }
            }
        }
        InboundAction::WorkspaceRemove { name } => {
            // 未命中幂等：delete_config 对不存在键返回 Ok，不报错。
            if let Err(e) = store.delete_config(&workspace_key(&name)).await {
                reply_workspace_error(machine, outbound_tx, &format!("删除失败：{e}"));
            }
        }
        InboundAction::ConvWorkdirSet { conv, path } => {
            if let Err(msg) = validate_workdir_str(&path) {
                reply_workspace_error(machine, outbound_tx, &msg);
            } else {
                // 与 /cd 同键（workdir:<conv>）——终端与网页互通的关键。
                match store.set_config(&workdir_key(&conv), &path).await {
                    Err(e) => {
                        reply_workspace_error(machine, outbound_tx, &format!("保存失败：{e}"))
                    }
                    Ok(()) => {
                        bump_workspace_last_used(store, &path).await;
                        // 额外增量帧（先增量后快照——快照是 SPA 单一来源，放最后）。
                        match encode_conv_workdir_frame(machine, &conv, &path) {
                            Ok(json) => enqueue_best_effort(outbound_tx, json),
                            Err(e) => warn!(
                                target: TARGET,
                                conv = %conv,
                                error = %e,
                                "conv_workdir 增量帧序列化失败（快照兜底）"
                            ),
                        }
                    }
                }
            }
        }
        InboundAction::ConvDelete { conv } => {
            handle_conv_delete(machine, store, cards, probe, &conv, outbound_tx).await
        }
        // client 只转发上述五个变体进 workspace channel，其余分支不可达
        //（防御性忽略，不 panic——通道元素类型复用 InboundAction）。
        other => {
            debug!(target: TARGET, act = ?other, "workspace 泵收到非工作空间动作，忽略")
        }
    }
    // 每帧收尾：全量快照（无论成败）。
    match build_workspaces_frame(
        machine,
        store,
        default_workdir,
        models,
        backends,
        cli,
        titles,
        asr_enabled,
    )
    .await
    {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, error = %e, "workspaces 快照帧序列化失败"),
    }
}

/// workspaces 全量快照组帧：default = 配置 default_workdir；workspaces =
/// 全部命名空间（name 稳定序）；convs = 全部已知 conv 的当前 workdir
///（含 local: 会话）；sessions = `web:` 会话历史段（v1.7，见
/// [`collect_session_entries`]）；models = 模型目录段（**按 backend 分链**：
/// claude 链 = CLI 映射优先 + [`ModelsContext::official`].claude 回退；codex-app
/// 链 = 实时 list_models（[`ModelsContext::list_models`]，经 `spawn_blocking`
/// 调——实现侧自 spawn 临时 app-server，秒级阻塞不占 reactor worker，panic/
/// 失败回空静默落下层）→ codex config catalog → official.codex。current =
/// backend.model()——引擎实例默认（v1.38 会话级 /model 覆盖不进此快照，以
/// IM /model 回显为准）；空 options 组帧出口整段缺席）；asr = v1.40 语音
/// 转写能力位（true 序列化字面 `"asr":true`，false 整段缺席）。
/// best-effort：单段 list 失败 → warn + 该段空，快照照发（SPA 单一数据来源，
/// 宁可缺段不可断流）。
#[allow(clippy::too_many_arguments)] // 参数已达 8——v1.40 注入 asr_enabled（先例 new_with_e2e）
async fn build_workspaces_frame(
    machine: &str,
    store: &Store,
    default_workdir: &Path,
    models: &ModelsContext,
    backends: &[String],
    cli: &CliSource,
    titles: &TitleGen,
    asr_enabled: bool,
) -> Result<String> {
    let mut entries: Vec<WorkspaceEntryFrame> = Vec::new();
    match store.list_config(WORKSPACE_PREFIX).await {
        Ok(rows) => {
            for (k, v) in rows {
                let Some(name) = k.strip_prefix(WORKSPACE_PREFIX) else {
                    continue;
                };
                // 旧值（裸路径）与 v1.6 JSON 值统一 decode；损坏值跳过。
                if let Some(rec) = WorkspaceRecord::decode(&v) {
                    entries.push(WorkspaceEntryFrame {
                        name: name.to_string(),
                        path: rec.path,
                        last_used_at: rec.last_used_at,
                    });
                }
            }
        }
        Err(e) => warn!(target: TARGET, error = %e, "workspaces 快照：列出工作空间失败（段空）"),
    }
    let mut convs: BTreeMap<String, String> = BTreeMap::new();
    match store.list_config(WORKDIR_PREFIX).await {
        Ok(rows) => {
            for (k, v) in rows {
                if let Some(conv) = k.strip_prefix(WORKDIR_PREFIX) {
                    // workdir KV 值恒为裸路径（/cd 与本泵同形态写入）。
                    convs.insert(conv.to_string(), v);
                }
            }
        }
        Err(e) => {
            warn!(target: TARGET, error = %e, "workspaces 快照：列出 conv workdir 失败（段空）")
        }
    }
    entries.sort_by(|a, b| a.name.cmp(&b.name)); // 契约：按 name 稳定序
    let sessions = collect_session_entries(store, titles).await;
    // models 段：按 backend 分链汇聚（调用方现读注入，见
    // serve_workspace_actions）+ backend.model()（/model 热设值）；空 options
    // 整段缺席。
    let models_frame = match cli {
        // claude 链（含 exec codex 行为冻结：旧单列表消费者，不动）。
        CliSource::Claude(c) => resolve_models(c, &models.official.claude, models.backend.model()),
        // codex-app 链：实时 list_models（spawn_blocking 隔离秒级 app-server
        // 往返）→ codex config catalog → official.codex；实时空/panic 回空
        // 静默落下层。
        CliSource::Codex(c) => {
            let live = match &models.list_models {
                Some(f) => {
                    let f = f.clone();
                    tokio::task::spawn_blocking(move || f())
                        .await
                        .unwrap_or_default()
                }
                None => Vec::new(),
            };
            crate::models::resolve_codex_models(
                &live,
                c,
                &models.official.codex,
                models.backend.model(),
            )
        }
    };
    encode_workspaces_frame(
        machine,
        &default_workdir.to_string_lossy(),
        entries,
        convs,
        sessions,
        Some(models_frame),
        // v1.36 backends 段：引擎名单直传（无 IO、无解析链——注册表在进程
        // 生命周期内静态）；current = 首位 default。空名单 → None（整段
        // 缺席；encode 出口再兜底一次空 options，同 models 段模式）。
        (!backends.is_empty()).then(|| crate::BackendsFrame {
            current: backends[0].clone(),
            options: backends.to_vec(),
        }),
        // v1.40 asr 段：能力位直传（构造期 AsrContext::enabled() 的纯 bool，
        // 无 IO）——true 序列化字面 "asr":true，false 整段缺席。
        asr_enabled,
    )
}

/// v1.7 sessions 段数据源（契约 B）+ v1.9 语义标题懒触发点：store sessions
/// 表 `web:` 前缀行，按 updated_at 降序，上限 [`WEB_SESSIONS_MAX`]（50）。
/// title 三档：SessionRow.name（手动名）> sessions.title 语义标题（v1.9，
/// 独列单查——core 共享的 SessionRow 形状不扩散本列）> 该 conv 最近一条
/// session_history 的 first_prompt 摘要（主表无此列，无语义标题时补查
/// `list_session_history(conv, 1)`）。store 无「跨 conv 列 sessions」现成
/// API：`list_session_convs` 全枚举 + 逐 conv `get_session` 后排序截 50。
/// best-effort：读失败 → warn + 跳过（或整段空），快照其余部分照发。
///
/// v1.9 懒触发：组装中对「无手动名、无语义 title 且 first_prompt 非空」的
/// conv 记为候选（快照序新→旧），收尾交 [`TitleGen::spawn_lazy`]——每快照
/// 至多 3 个**最旧**候选 spawn headless CLI 生成，成功写库后**下一条**快照
/// 自然带出新 title（SPA 打开面板/切会话都会拉快照，多次快照逐批收敛）。
async fn collect_session_entries(store: &Store, titles: &TitleGen) -> Vec<SessionEntryFrame> {
    let convs = match store.list_session_convs().await {
        Ok(convs) => convs,
        Err(e) => {
            warn!(target: TARGET, error = %e, "workspaces 快照：列出会话失败（sessions 段空）");
            return Vec::new();
        }
    };
    let mut rows = Vec::new();
    for conv in convs {
        if !conv.starts_with("web:") {
            continue; // 仅本平台会话（ilink:/local: 等不进 SPA 驾驶舱列表）
        }
        match store.get_session(&conv).await {
            Ok(Some(row)) => rows.push(row),
            // list 与 get 之间被 /new 删除（或副表轮转），跳过。
            Ok(None) => {}
            Err(e) => warn!(target: TARGET, conv = %conv, error = %e, "读取会话行失败（跳过）"),
        }
    }
    // updated_at 降序；同秒并列按 conv_id 升序钉稳定序（帧字节可复现）。
    rows.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.conv_id.cmp(&b.conv_id))
    });
    rows.truncate(WEB_SESSIONS_MAX);
    let mut entries = Vec::with_capacity(rows.len());
    let mut candidates: Vec<TitleCandidate> = Vec::new();
    for row in rows {
        let has_manual_name = row.name.as_deref().is_some_and(|n| !n.trim().is_empty());
        // 语义标题独立单查（手动名会话显示不走此档，免查）。
        let semantic_title = if has_manual_name {
            None
        } else {
            match store.get_session_title(&row.conv_id).await {
                Ok(t) => t,
                Err(e) => {
                    warn!(target: TARGET, conv = %row.conv_id, error = %e, "读取语义标题失败（视为无）");
                    None
                }
            }
        };
        // first_prompt 摘要：仅当手动名与语义标题皆无才查（显示兜底 + 生成种子）。
        let first_prompt = if has_manual_name || semantic_title.is_some() {
            None
        } else {
            match store.list_session_history(&row.conv_id, 1).await {
                Ok(h) => h.into_iter().next().and_then(|r| r.first_prompt),
                Err(e) => {
                    warn!(
                        target: TARGET,
                        conv = %row.conv_id,
                        error = %e,
                        "读取会话 first_prompt 失败（title 回退空串）"
                    );
                    None
                }
            }
        };
        // v1.9 懒触发候选：无语义 title 且 first_prompt 非空（手动名会话
        // first_prompt 恒 None，天然排除——语义标题对显示无增益）。
        if semantic_title.is_none() {
            if let Some(prompt) = first_prompt.as_deref().filter(|p| !p.trim().is_empty()) {
                candidates.push(TitleCandidate {
                    conv: row.conv_id.clone(),
                    first_prompt: prompt.to_string(),
                    workdir: PathBuf::from(&row.workdir),
                });
            }
        }
        entries.push(SessionEntryFrame {
            id: row.conv_id.clone(),
            title: session_title(
                row.name.as_deref(),
                semantic_title.as_deref(),
                first_prompt.as_deref(),
            ),
            updated_at: u64::try_from(row.updated_at).unwrap_or(0),
        });
    }
    titles.spawn_lazy(&candidates);
    entries
}

/// conv_workdir_set 的 path 校验链（与 /cd 同链）：绝对路径 + is_dir +
/// [`validate_workdir`] 过宽目录拒绝——三者由 validate_workdir 一体覆盖
///（其内部先验绝对/存在再黑名单），错误文案即人话中文。
fn validate_workdir_str(path: &str) -> std::result::Result<(), String> {
    validate_workdir(Path::new(path))
}

/// workspace_save 校验：name trim 后 1..=32 char 非空；path 走
/// [`validate_workdir_str`] 同链。Err(中文原因) → error 帧 message。
fn validate_workspace_save(name: &str, path: &str) -> std::result::Result<(), String> {
    let chars = name.trim().chars().count();
    if chars == 0 {
        return Err("名称不能为空（trim 后 1~32 字符）".into());
    }
    if chars > WORKSPACE_NAME_MAX_CHARS {
        return Err(format!(
            "名称最长 {WORKSPACE_NAME_MAX_CHARS} 字符（当前 {chars}）"
        ));
    }
    validate_workdir_str(path)
}

/// conv_workdir_set 命中某空间 path 时 bump 其 lastUsedAt（best-effort：
/// 读写失败仅 warn——时间戳只影响 SPA「最近用过」排序，不影响功能）。
async fn bump_workspace_last_used(store: &Store, path: &str) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let rows = match store.list_config(WORKSPACE_PREFIX).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(target: TARGET, error = %e, "bump lastUsedAt：列出工作空间失败（跳过）");
            return;
        }
    };
    for (k, v) in rows {
        let Some(name) = k.strip_prefix(WORKSPACE_PREFIX) else {
            continue;
        };
        let Some(rec) = WorkspaceRecord::decode(&v) else {
            continue;
        };
        if rec.path == path {
            let bumped = WorkspaceRecord {
                last_used_at: Some(now),
                ..rec
            };
            if let Err(e) = store
                .set_config(&workspace_key(name), &bumped.encode())
                .await
            {
                warn!(target: TARGET, name, error = %e, "bump lastUsedAt 写回失败（忽略）");
            }
        }
    }
}

/// 出站帧 best-effort 入队（workspace 路径专用：队列满/通道关闭丢帧 warn——
/// SPA 重发或下条消息触发的快照兜底，不反压泵）。
fn enqueue_best_effort(outbound_tx: &mpsc::Sender<String>, json: String) {
    if let Err(e) = outbound_tx.try_send(json) {
        warn!(target: TARGET, error = %e, "工作空间出站帧入队失败（队列满/通道关闭），丢弃");
    }
}

/// 工作空间 error 帧（code=workspace_invalid，复用既有 error 帧形态；
/// machine 为本机身份，v1.1 出站帧必带）。
fn reply_workspace_error(machine: &str, outbound_tx: &mpsc::Sender<String>, message: &str) {
    reply_error_frame(machine, outbound_tx, WORKSPACE_ERROR_CODE, message);
}

/// 泵系 error 帧通用形态（code 由调用方定：workspace_invalid / conv_busy /
/// conv_delete_failed——SPA ERROR_HINTS 按码渲染；machine 为本机身份，v1.1
/// 出站帧必带）。
fn reply_error_frame(machine: &str, outbound_tx: &mpsc::Sender<String>, code: &str, message: &str) {
    match encode_error_frame(machine, code, message) {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, code, error = %e, "error 帧序列化失败"),
    }
}

/// v1.41.3 conv_delete 处理（workspace 泵分支）：会话三处删除的网关编排。
/// - **活跃轮拒绝**：经 [`RoundProbe`] 查 dispatcher 在飞轮（`running` 表，
///   单一事实源），有轮 → 回 error 帧（code=conv_busy，SPA toast 引导先
///   /stop）；probe 缺席（测试/装配窗口）= 无法核实，fail-open 放行删除。
///   探测与删除间存在天然竞态窗口（探测后轮次才起跑）——轮末 upsert_session
///   会把 sessions 行写回（罕见；对已删会话再删一次即清，视作已知边界）。
/// - **三处删除**：store 面 `delete_session`（失败即回
///   conv_delete_failed，视图收敛依赖它）+ `delete_outbound_conv`（失败仅
///   warn——历史重放残留，不影响本次视图收敛）+ 卡片缓存 `remove`（sync
///   重发不再复活已删会话）。`peer:` 会话同样可删：只删驾驶舱视图与网关
///   记录，**不影响窗口侧 claude 实例**（单向删除——窗口再次 SendMessage
///   以同名会话重新出现，属新会话语义）。
/// - **回执**：文本帧「已删除会话 <conv>」落 [`WEB_DEFAULT_CONV`]（帧不带
///   发起者信息，落回被删会话会被 SPA text 帧复活；/rm 命令侧有发起者，
///   回执规则见 dispatch cmd_rm）+ 同步落 outbound_log（history 重放可见，
///   与 dispatch 回执同语义）。
/// - 快照由 [`handle_workspace_action`] 收尾统一回（busy 拒绝时快照原样——
///   SPA 本地先行删除的条目由快照带回归位，conv_busy toast 解释原因）。
async fn handle_conv_delete(
    machine: &str,
    store: &Store,
    cards: &Arc<Mutex<CardCache>>,
    probe: &Arc<Mutex<Option<RoundProbe>>>,
    conv: &str,
    outbound_tx: &mpsc::Sender<String>,
) {
    // 活跃轮探测（异步回调槽位读取——std Mutex 临界区仅 clone 并立刻放锁，
    // guard 不跨 await——tokio::spawn 的 Send 约束）。
    let probe_fn = lock_or_recover(probe).clone();
    let busy = match probe_fn {
        Some(p) => p(conv.to_string()).await,
        None => {
            debug!(target: TARGET, conv = %conv, "conv_delete：活跃轮探针未装配，放行删除");
            false
        }
    };
    if busy {
        warn!(target: TARGET, conv = %conv, "conv_delete：该会话有进行中的轮次，拒绝");
        reply_error_frame(
            machine,
            outbound_tx,
            CONV_BUSY_CODE,
            "该会话有进行中的任务，请先 /stop",
        );
        return;
    }
    if let Err(e) = store.delete_session(conv).await {
        warn!(target: TARGET, conv = %conv, error = %e, "conv_delete：delete_session 失败");
        reply_error_frame(
            machine,
            outbound_tx,
            CONV_DELETE_FAILED_CODE,
            &format!("删除会话失败：{e}"),
        );
        return;
    }
    if let Err(e) = store.delete_outbound_conv(conv).await {
        warn!(target: TARGET, conv = %conv, error = %e, "conv_delete：delete_outbound_conv 失败（历史重放残留，不影响视图收敛）");
    }
    lock_or_recover(cards).remove(conv);
    info!(target: TARGET, conv = %conv, "conv_delete：已删除会话（sessions + outbound_log + 卡片缓存）");
    // 回执文本帧 + 落盘（v1.59 三方同文化：落盘取实时帧同文——frame_text_of
    // 口径，与 send_text 一致；回执文本恒短，帧不超软限 → 即原文；best-effort
    // 失败不影响删除本体）。
    let at = unix_ms_now() as u64;
    let text = format!("已删除会话 {conv}");
    match encode_text_frame(machine, WEB_DEFAULT_CONV, &text, at) {
        Ok(json) => {
            enqueue_best_effort(outbound_tx, json.clone());
            let frame_text = frame_text_of(&json, &text);
            let payload = serde_json::json!({"text": frame_text, "at": at}).to_string();
            if let Err(e) = store
                .append_outbound(WEB_DEFAULT_CONV, "text", &payload)
                .await
            {
                warn!(target: TARGET, error = %e, "conv_delete 回执落盘失败（不影响删除）");
            }
        }
        Err(e) => warn!(target: TARGET, error = %e, "conv_delete 回执帧序列化失败"),
    }
}

// ---------------------------------------------------------------------------
// history 泵（v1.8 会话历史重放：history_query → outbound_log 增量拉取回帧）
// ---------------------------------------------------------------------------

/// history 泵主循环：消费 client 转来的 history_query 动作（store IO 在本泵
/// 内 await，不阻塞 client 收发循环；workspace 泵同款纪律）。平台 Drop 时
/// 经 shutdown token 连动退出。回帧经 outbound_tx（client 出站路径——E2E
/// 会话活跃时同被 enc 包装，中继保持盲化）。
async fn serve_history_queries(
    mut history_rx: mpsc::Receiver<InboundAction>,
    machine_id: String,
    store: Store,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            act = history_rx.recv() => {
                let Some(act) = act else {
                    break; // client 退出（platform drop 连动），无后续查询
                };
                match act {
                    InboundAction::HistoryQuery { conv, since } => {
                        handle_history_query(&machine_id, &store, &conv, since, &outbound_tx).await;
                    }
                    // client 只转发 HistoryQuery 进 history channel，其余分支
                    // 不可达（防御性忽略，不 panic——通道元素类型复用
                    // InboundAction）。
                    other => {
                        debug!(target: TARGET, act = ?other, "history 泵收到非 history_query 动作，忽略")
                    }
                }
            }
        }
    }
    debug!(target: TARGET, "history 泵退出");
}

/// 处理一条 history_query 并回 history 帧（契约 v1.8 语义）：
/// - `seq > since` 的行 → entries（升序，≤[`OUTBOUND_RETAIN`] 条；超限截
///   最近 N 条 + trimmed=true）；行 payload 畸形单条跳过（best-effort）。
/// - 帧级字节护栏（v1.59）：组帧前逐条累计（[`build_history_entries`]），
///   超 [`HISTORY_FRAME_MAX_BYTES`] 停止追加并置 trimmed=true——自新到旧保
///   最新连续尾部（水位恒报全量 lastSeq，SPA 以返回集重建、不重拉，无风暴
///   循环）；单条超限 text 截断后放入、card 跳过（语义详见该函数注）。
/// - lastSeq = 该 conv 当前最大 seq（无任何记录 0——entries 空时浏览器只
///   更新水位）。
/// - 查库/组帧失败仅 warn 不回帧（SPA 下次切会话/重连的 history_query 兜底，
///   契约未定义 history 错误帧，不复用 workspace_invalid）。
async fn handle_history_query(
    machine: &str,
    store: &Store,
    conv: &str,
    since: i64,
    outbound_tx: &mpsc::Sender<String>,
) {
    let OutboundPage {
        rows,
        trimmed: store_trimmed,
    } = match store
        .list_outbound_since(conv, since, OUTBOUND_RETAIN)
        .await
    {
        Ok(page) => page,
        Err(e) => {
            warn!(target: TARGET, conv = %conv, since, error = %e, "history_query 查库失败，不回帧");
            return;
        }
    };
    let last_seq = match store.max_outbound_seq(conv).await {
        Ok(n) => n,
        Err(e) => {
            warn!(target: TARGET, conv = %conv, error = %e, "history_query 查 lastSeq 失败，不回帧");
            return;
        }
    };
    // v1.59 帧级字节护栏：组条目与字节累计一步完成（组帧前逐条，防整帧编码
    // 内存尖峰）。store 条数截断与字节截断任一发生都置 trimmed。
    let (entries, byte_trimmed) = build_history_entries(conv, &rows);
    let trimmed = store_trimmed || byte_trimmed;
    if byte_trimmed {
        warn!(
            target: TARGET,
            conv = %conv,
            since,
            kept = entries.len(),
            rows = rows.len(),
            last_seq,
            "history 帧超字节预算截断（trimmed=true，SPA 以返回集重建）"
        );
    }
    debug!(
        target: TARGET,
        conv = %conv,
        since,
        entries = entries.len(),
        last_seq,
        trimmed,
        "history 回放"
    );
    match encode_history_frame(
        machine,
        conv,
        serde_json::Value::Array(entries),
        last_seq,
        trimmed,
    ) {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, conv = %conv, error = %e, "history 帧序列化失败"),
    }
}

/// history 条目组装 + 帧级字节护栏（v1.59，纯函数便于单测）。seq 升序 rows
/// 逐行组条目（[`history_entry_from_row`]），**自新到旧**累计各条的序列化体
/// 积——精确计量（`serde_json::to_string` 的字节数，JSON 转义膨胀一并计入；
/// 逗号按条 +1 计入），每条组完即量即弃，峰值内存为最大单条，不发生整帧编
/// 码尖峰。entries 累计预算 = [`HISTORY_FRAME_MAX_BYTES`] -
/// [`HISTORY_FRAME_ENVELOPE_ALLOWANCE`]：
/// - 累计超限（该条可独立放入预算、加入后超出）：**停止追加**，更早的行不
///   入帧——返回集恒为「最新连续尾部」，对齐 store trimmed 的既有契约语义
///   （客户端丢弃本地缓存以返回集重建；trimmed=true 不触发 SPA 重拉，水位
///   恒报全量 lastSeq）。自新到旧（而非升序遇到超限即停的前缀截断）是正确
///   性要求：水位随帧 lastSeq 推进，前缀截断会让未发出的最新条目被水位跳
///   过、永久丢失。
/// - 单条超限（该条自身序列化 > 预算）：text 条目以 [`truncate_text`] 截断
///   后可放入则放入并继续（截断本身不置 trimmed——无行被丢弃，且与实时帧
///   同文，(text, at) 去重天然命中；`history_entry_from_row` 已按实时帧软限
///   分支兜底截断——text 条目恒 ≤ 软限 < 6MB 预算，本支路对 text 不可达，
///   纯防御不依赖上游截断的存在性），仍放不下则跳过；card 条目无文本窗可
///   截，单条超限即跳过。跳过的条目在该 conv 的 SPA 重放视图中缺失
///   （trimmed=true 重建后亦无）——以连接稳定换数据面完整性的显式取舍，
///   水位已过、不重拉。
///
/// 返回（条目升序集，字节护栏是否置 trimmed）。条数上限仍由 store 侧
/// [`OUTBOUND_RETAIN`] 封顶（500），畸形行照旧静默跳过（不置 trimmed）。
fn build_history_entries(
    conv: &str,
    rows: &[imagent_store::OutboundRow],
) -> (Vec<serde_json::Value>, bool) {
    let budget = HISTORY_FRAME_MAX_BYTES - HISTORY_FRAME_ENVELOPE_ALLOWANCE;
    // 自新到旧累计：accepted 以倒序收集，返回前反转为升序。
    let mut accepted_rev: Vec<serde_json::Value> = Vec::new();
    let mut cumulative = 0usize;
    let mut byte_trimmed = false;
    for row in rows.iter().rev() {
        let Some(mut entry) = history_entry_from_row(row) else {
            continue; // 畸形行：既有语义跳过，不置 trimmed、不占预算
        };
        let mut size = match serde_json::to_string(&entry) {
            Ok(s) => s.len() + 1, // +1 = 条目间逗号（保守计入每条）
            Err(e) => {
                warn!(target: TARGET, conv = %conv, seq = row.seq, error = %e, "history 条目序列化失败，跳过");
                continue;
            }
        };
        if size > budget && entry.get("kind").and_then(|k| k.as_str()) == Some("text") {
            // 单条超限 text：截断后重测（防御路，见函数注）。
            if let Some(truncated) = entry
                .get("text")
                .and_then(|t| t.as_str())
                .map(truncate_text)
            {
                entry["text"] = serde_json::Value::String(truncated);
                if let Ok(s) = serde_json::to_string(&entry) {
                    size = s.len() + 1;
                }
            }
        }
        if size > budget {
            // 单条超限且截断无效（card 无截断面 / text 极端不可达支路）：跳过。
            warn!(
                target: TARGET,
                conv = %conv,
                seq = row.seq,
                kind = %row.kind,
                bytes = size,
                "history 单条超帧预算，跳过该条并置 trimmed"
            );
            byte_trimmed = true;
            continue;
        }
        if cumulative + size <= budget {
            cumulative += size;
            accepted_rev.push(entry);
            continue;
        }
        // 累计超限：停止追加（该条及更早的行全部不入帧）——返回集 = 最新
        // 连续尾部，对齐 trimmed 既有语义（见函数注）。
        debug!(
            target: TARGET,
            conv = %conv,
            dropped_from_seq = row.seq,
            kept = accepted_rev.len(),
            budget,
            "history 帧字节超限，停止追加"
        );
        byte_trimmed = true;
        break;
    }
    accepted_rev.reverse();
    (accepted_rev, byte_trimmed)
}

/// unix 毫秒（v1.8 出站落盘 payload.at / outbound_log.ts 粒度契约）。
fn unix_ms_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// 媒体泵（v1.7 媒体上行：message 帧 media 段——校验 + 落盘 + 合成投递）
// ---------------------------------------------------------------------------

/// 媒体泵主循环：消费 client 转来的 MediaMessage 动作。文件系统 IO（b64
/// 解码 + 写盘）在本泵内 await——不阻塞 client 收发循环；平台 Drop 时经
/// shutdown token 连动退出。`media_dir` 生产为 `<imagent_home>/media`（与
/// ilink 入站媒体同目录，7 天 GC 同源兜底），测试注入临时目录。
async fn serve_media_messages(
    mut media_rx: mpsc::Receiver<InboundAction>,
    machine_id: String,
    media_dir: PathBuf,
    inbound_tx: mpsc::Sender<InboundMessage>,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            act = media_rx.recv() => {
                let Some(act) = act else {
                    break; // client 退出（platform drop 连动），无后续动作
                };
                process_media_message(&machine_id, &media_dir, act, &inbound_tx, &outbound_tx).await;
            }
        }
    }
    debug!(target: TARGET, "媒体泵退出");
}

/// 处理一条媒体消息（契约 A 全链）：b64 解码 → 校验（mime 须 image/*、解码
/// ≤8MB）→ 落盘（路径模板与安全化见 [`persist_up_media`]）→ 合成
/// InboundMessage（text 非空才 Some，media 引用落盘路径）投 inbound channel。
/// 任一步失败：回 error 帧（media_too_large / media_invalid）且**不投递消息**
/// （半途写坏的文件留给媒体目录 7 天 GC）。已知取舍：媒体消息经本泵多一跳，
/// 与随后到达的纯文本消息可能乱序——dispatch 按 conv 队列消费，影响仅为
/// 用户主动「先图后文」的展示序，不破坏正确性。
///
/// v1.44：帧带合规 `clientId` 时，合成消息**进入 inbound channel 成功之后**
/// 回一帧 `ack{received}`（与 client 层对纯文本消息的回执同一语义、同一时刻
/// 定义；媒体消息多这一跳，「已接下」的时刻在泵里而不是 client 层）。解码 /
/// 校验 / 落盘失败走 error 帧（toast），不发任何回执。
async fn process_media_message(
    machine: &str,
    media_dir: &Path,
    act: InboundAction,
    inbound_tx: &mpsc::Sender<InboundMessage>,
    outbound_tx: &mpsc::Sender<String>,
) {
    let InboundAction::MediaMessage {
        conv,
        text,
        media,
        client_id,
    } = act
    else {
        debug!(target: TARGET, "媒体泵收到非媒体动作，忽略");
        return;
    };
    // mime 白名单：本批仅图片（契约：其它类型拒绝）。
    if !media.mime.starts_with("image/") {
        reply_media_error(
            machine,
            outbound_tx,
            MEDIA_INVALID_CODE,
            &format!("仅支持图片（image/*），收到 {}", media.mime),
        );
        return;
    }
    // b64 解码（契约：单行无换行标准 base64，畸形即拒）。
    let bytes = {
        use base64::Engine as _;
        match base64::engine::general_purpose::STANDARD.decode(media.b64.as_bytes()) {
            Ok(b) => b,
            Err(e) => {
                reply_media_error(
                    machine,
                    outbound_tx,
                    MEDIA_INVALID_CODE,
                    &format!("base64 解码失败：{e}"),
                );
                return;
            }
        }
    };
    if bytes.len() > MEDIA_MAX_BYTES {
        // message 为契约原文（SPA 据此提示预压缩规避）。
        reply_media_error(
            machine,
            outbound_tx,
            MEDIA_TOO_LARGE_CODE,
            "图片超过 8MB 上限",
        );
        return;
    }
    let path = match persist_up_media(media_dir, &media.name, &bytes) {
        Ok(p) => p,
        Err(e) => {
            reply_media_error(
                machine,
                outbound_tx,
                MEDIA_INVALID_CODE,
                &format!("媒体落盘失败：{e}"),
            );
            return;
        }
    };
    // 回执要素在 client_id 被 move 进合成消息之前取出。
    let receipt = client_id
        .as_ref()
        .map(|client_id| (conv.clone(), client_id.clone()));
    let msg = crate::synth_media_message(
        conv.clone(),
        text,
        vec![MediaRef {
            // MediaRef 无独立 mime/name 字段（core 契约 kind+url）：kind 载
            // mime（media_hint_for 展示），name 已并入落盘文件名。
            kind: media.mime.clone(),
            url: path.to_string_lossy().into_owned(),
        }],
        client_id,
    );
    info!(
        target: TARGET,
        conv = %conv,
        path = %path.display(),
        bytes = bytes.len(),
        "媒体上行：已落盘并投递"
    );
    // 与 client 直投同款 1s 有界背压：dispatch 消费抖动不丢消息，持续满才丢弃。
    let mut delivered = false;
    match tokio::time::timeout(Duration::from_secs(1), inbound_tx.send(msg)).await {
        Ok(Ok(())) => delivered = true,
        Ok(Err(_)) => warn!(target: TARGET, "入站 channel 已关闭（platform 退出），丢弃媒体消息"),
        Err(_) => warn!(target: TARGET, "入站 channel 持续满 1s，丢弃媒体消息"),
    }
    // v1.44：只有真正进了入站 channel 才算「网关已收到」。
    if let Some((conv, client_id)) = receipt.filter(|_| delivered) {
        match encode_ack_frame(machine, &client_id, &conv, AckStatus::Received) {
            Ok(json) => enqueue_ack_best_effort(outbound_tx, json),
            Err(e) => warn!(target: TARGET, error = %e, "ack 帧序列化失败"),
        }
    }
}

/// v1.44 `ack` 帧入队（best-effort）：出站队列满 / 通道关闭只 debug、不重试
/// ——回执丢一条的后果只是浏览器把那条消息判成「未确认送达」，用户可重发。
/// 与 [`enqueue_best_effort`]（warn：快照 / error 帧）分级不同，日志文案也
/// 不带「工作空间」。
fn enqueue_ack_best_effort(outbound_tx: &mpsc::Sender<String>, json: String) {
    if let Err(e) = outbound_tx.try_send(json) {
        debug!(
            target: TARGET,
            error = %e,
            "ack 帧入队失败（队列满 / 通道关闭），丢弃（浏览器超时判定兜底）"
        );
    }
}

/// 媒体 error 帧（复用既有 error 帧形态；code=media_too_large|media_invalid，
/// machine 为本机身份，v1.1 出站帧必带）。
fn reply_media_error(machine: &str, outbound_tx: &mpsc::Sender<String>, code: &str, message: &str) {
    match encode_error_frame(machine, code, message) {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, error = %e, "媒体 error 帧序列化失败"),
    }
}

/// media.name 安全化（契约：仅保留 [A-Za-z0-9._-]，其余替换 `_`；≤64 字符
/// 超长截断——按码点，非 ASCII 1 码点 → 1 个 `_`）。路径分隔符 `/` 同被
/// 替换，穿越片段（`../`）退化为无害平文件名。纯函数便于单测。
fn sanitize_media_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .take(MEDIA_NAME_MAX_CHARS)
        .collect()
}

/// 媒体落盘（契约路径模板 `<media_dir>/up-<unix_ms>-<安全化name>`）：目录
/// 不存在则创建（0755）；文件 0600（OpenOptions 带 mode 原子创建——无
/// 「先 write 后 chmod」的 umask 暴露窗口，ilink persist_media 同款纪律）。
/// 同毫秒同名重复上传按 truncate 覆盖（模板契约固定，不追加去重后缀）。
fn persist_up_media(
    media_dir: &Path,
    name: &str,
    bytes: &[u8],
) -> std::result::Result<PathBuf, String> {
    let build_dir = || -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut b = std::fs::DirBuilder::new();
            // recursive：父目录（<imagent_home>）缺失时一并创建；已存在不报错
            //（mode 只作用于新建目录——不动 ilink 既有目录的权限）。
            b.recursive(true).mode(0o755);
            b.create(media_dir)
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(media_dir)
        }
    };
    build_dir().map_err(|e| format!("创建媒体目录 {} 失败：{e}", media_dir.display()))?;

    let unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let path = media_dir.join(format!("up-{unix_ms}-{}", sanitize_media_name(name)));
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|e| format!("写媒体文件 {} 失败：{e}", path.display()))?;
        f.write_all(bytes)
            .map_err(|e| format!("写媒体文件 {} 失败：{e}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&path, bytes)
            .map_err(|e| format!("写媒体文件 {} 失败：{e}", path.display()))?;
    }
    Ok(path)
}

// ---------------------------------------------------------------------------
// ASR 泵（v1.40 语音转写 whisper 方案网关侧：b64 解码 + 临时 WAV + spawn
// whisper-cli + asr_result 回帧）
// ---------------------------------------------------------------------------

/// ASR 泵主循环：消费 client 转来的 asr_request 动作。解码/写盘/转写（秒级
/// 进程 IO）在本泵内 await——不阻塞 client 收发循环；平台 Drop 时经 shutdown
/// token 连动退出。**串行语义**：mpsc 单消费者逐条 await 处理（转写完成才
/// 收下一条）即天然串行排队，无需 Mutex/semaphore——单用户语音重入在
/// channel（容量 4）与 client 背压处分档消化。`asr` 为转写配置（未配置时
/// 每条请求回 asr_unconfigured，不出进程）；`tmp_dir` 生产为
/// `<imagent_home>/tmp`，测试注入临时目录。
async fn serve_asr_requests(
    mut asr_rx: mpsc::Receiver<InboundAction>,
    machine_id: String,
    asr: AsrContext,
    tmp_dir: PathBuf,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            act = asr_rx.recv() => {
                let Some(act) = act else {
                    break; // client 退出（platform drop 连动），无后续动作
                };
                process_asr_request(&machine_id, &asr, &tmp_dir, act, &outbound_tx).await;
            }
        }
    }
    debug!(target: TARGET, "ASR 泵退出");
}

/// 处理一条语音转写请求（契约 v1.40 全链）：配置检查（未配置 →
/// asr_unconfigured，不出进程）→ b64 解码（坏 → asr_invalid）→ 大小检查
///（解码后 >8MB 复用 media 上限 → asr_too_large）→ 写临时 WAV（
/// `<tmp_dir>/asr-<unix_ms>.wav`，0600）→ spawn whisper-cli（30s 超时 kill，
/// stdout 捕获）→ 多行合并单行空格拼接 → 回 asr_result 帧（空文本也算成功，
/// SPA 端提示「没听清」）；任一步失败回对应 error 帧且不出结果帧。临时文件
/// 无论成败 finally 删除（此处串行逐条处理，删除点即处理收尾——含超时/失败
/// 各 return 路径，统一经内部 future 完成后执行）。
async fn process_asr_request(
    machine: &str,
    asr: &AsrContext,
    tmp_dir: &Path,
    act: InboundAction,
    outbound_tx: &mpsc::Sender<String>,
) {
    let InboundAction::AsrRequest { audio, duration_ms } = act else {
        debug!(target: TARGET, "ASR 泵收到非转写动作，忽略");
        return;
    };
    // duration_ms 为 SPA 上报的录音时长（网关仅日志用——转写限制在字节数
    // 不在时长，60s 截断是 SPA 侧职责）；转写耗时另行计（elapsed_ms）。
    debug!(target: TARGET, reported_ms = duration_ms, "收到语音转写请求");
    // 配置检查（enabled 含空白串防御——config 层不校验路径，空白与 None 同
    // 归「未配置」）：不出进程。
    if !asr.enabled() {
        reply_asr_error(
            machine,
            outbound_tx,
            ASR_UNCONFIGURED_CODE,
            "语音转写未配置（whisper_bin / whisper_model 须同时设置）",
        );
        return;
    }
    let bin = asr.bin.as_deref().unwrap_or_default().trim();
    let model = asr.model.as_deref().unwrap_or_default().trim();
    // b64 解码（契约：单行无换行标准 base64，畸形即拒——media 泵同款纪律；
    // 字符集粗校验即解码本身，解码失败已涵盖坏字符/长度问题）。
    let bytes = {
        use base64::Engine as _;
        match base64::engine::general_purpose::STANDARD.decode(audio.as_bytes()) {
            Ok(b) => b,
            Err(e) => {
                reply_asr_error(
                    machine,
                    outbound_tx,
                    ASR_INVALID_CODE,
                    &format!("录音 base64 解码失败：{e}"),
                );
                return;
            }
        }
    };
    if bytes.len() > MEDIA_MAX_BYTES {
        // 复用 media 上限常量（契约：≤8MB）。60s 录音 b64 ≈2.5MB，正常路径
        // 不会触顶——恶意/异常帧防御位。
        reply_asr_error(
            machine,
            outbound_tx,
            ASR_TOO_LARGE_CODE,
            "录音超过 8MB 上限",
        );
        return;
    }
    // 写临时 WAV（目录不存在先建；0600 同 media 落盘纪律）。
    let wav = match persist_asr_tmp(tmp_dir, &bytes) {
        Ok(p) => p,
        Err(e) => {
            reply_asr_error(
                machine,
                outbound_tx,
                ASR_FAILED_CODE,
                &format!("录音临时文件写入失败：{e}"),
            );
            return;
        }
    };
    let started = unix_ms_now();
    // 转写体独立 future——完成后（无论成败）先删临时文件再回帧（finally 语义
    // 覆盖超时/失败/成功全部路径）。
    let outcome = run_whisper(bin, model, &wav).await;
    // 墙钟毫秒粒度下亚毫秒操作会得 0——转写确实发生了时间，报告下限 1ms
    // （durationMs=0 对 SPA 展示有误导；.max(1) 让毫秒粒度的取整伪影不外泄）。
    let elapsed_ms = u64::try_from(unix_ms_now().saturating_sub(started))
        .unwrap_or(0)
        .max(1);
    if let Err(e) = std::fs::remove_file(&wav) {
        // best-effort：删除失败仅 warn（tmp 目录无 GC，残留一份 ≤2.5MB 文件
        // 不构成积累面——转写请求频率低；保守记录便于人工排查）。
        warn!(target: TARGET, path = %wav.display(), error = %e, "ASR 临时文件删除失败（残留）");
    }
    match outcome {
        Ok(text) => {
            // 契约：stdout trim 后多行合并为单行空格拼接（whisper 分段换行）；
            // split_whitespace 同时折叠段内多余空白与空段。空文本也算成功。
            let merged = text.split_whitespace().collect::<Vec<_>>().join(" ");
            info!(
                target: TARGET,
                chars = merged.chars().count(),
                elapsed_ms,
                bytes = bytes.len(),
                "语音转写完成"
            );
            match encode_asr_result_frame(machine, &merged, elapsed_ms) {
                Ok(json) => enqueue_best_effort(outbound_tx, json),
                Err(e) => warn!(target: TARGET, error = %e, "asr_result 帧序列化失败"),
            }
        }
        Err(reason) => {
            warn!(
                target: TARGET,
                bin,
                elapsed_ms,
                reason = %reason,
                "语音转写失败"
            );
            reply_asr_error(machine, outbound_tx, ASR_FAILED_CODE, &reason);
        }
    }
}

/// spawn whisper-cli 转写一个 WAV（契约旗标，上游 whisper.cpp
/// examples/cli/cli.cpp 逐字核实：`-m/--model`、`-l/--language`、
/// `-nt/--no-timestamps`、`-np/--no-prints`、`-f/--file`）。**本机核实结论
/// （2026-11）：未装 brew whisper-cli（`which whisper-cli` 落空），无法
/// `--help` 实测；旗标拼写以上游 cli.cpp 源码为准（与任务说明一致），后续
/// 真机若旗标漂移以 `whisper-cli --help` 校准**。stdout 全量捕获（识别文本），
/// stderr 捕获丢弃（whisper 进度/日志——stderr 不消费会撑爆管道挂死子进程）；
/// 30s 超时 kill（kill_on_drop 兜底超时路径的进程回收）；语言定 zh（本方案
/// 面向中文语音，契约如此）。成功 = 退出码 0，text = stdout 原文（多行合并
/// 在调用方做——单测可直接断言本层原文）；失败 = 人话中文原因（回帧 message）。
async fn run_whisper(bin: &str, model: &str, wav: &Path) -> std::result::Result<String, String> {
    use std::process::Stdio;
    // output() future 在 timeout 内 await——30s 未完成即整体超时（future 被
    // drop，kill_on_drop 兜底终止子进程，不留孤儿 whisper）。
    let fut = tokio::process::Command::new(bin)
        .args(["-m", model])
        .args(["-l", "zh"])
        .args(["-nt", "--no-prints"])
        .arg("-f")
        .arg(wav)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(ASR_TIMEOUT, fut).await {
        Err(_) => Err(format!(
            "语音转写超时（{}s），进程已终止",
            ASR_TIMEOUT.as_secs()
        )),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => Err(format!(
            "whisper-cli 不存在（{bin}）：请 `brew install whisper-cpp` 并配置 whisper_bin"
        )),
        Ok(Err(e)) => Err(format!("拉起 whisper-cli 失败：{e}")),
        Ok(Ok(out)) if out.status.success() => {
            Ok(String::from_utf8_lossy(&out.stdout).into_owned())
        }
        Ok(Ok(out)) => {
            // 失败原因取 stderr 尾部（whisper 报错在尾；全量回帧会淹没 UI）。
            let stderr = String::from_utf8_lossy(&out.stderr);
            let tail: String = {
                let chars: Vec<char> = stderr.chars().collect();
                let start = chars.len().saturating_sub(200);
                chars[start..].iter().collect()
            };
            Err(format!(
                "whisper-cli 退出码 {}：{}",
                out.status
                    .code()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "signal".into()),
                tail.trim()
            ))
        }
    }
}

/// 录音临时文件落盘（契约路径模板 `<tmp_dir>/asr-<unix_ms>.wav`）：目录不
/// 存在先建（0755 recursive，media 泵同款 cfg(unix) 纪律）；文件 0600
///（OpenOptions 带 mode 原子创建——无 umask 暴露窗口）。同毫秒重复请求不会
/// 并发（ASR 泵串行消费），且处理收尾即删文件，撞名窗口可忽略；万一同毫秒
/// 重复（手动并发调用），truncate 覆盖无害。
fn persist_asr_tmp(tmp_dir: &Path, bytes: &[u8]) -> std::result::Result<PathBuf, String> {
    let build_dir = || -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut b = std::fs::DirBuilder::new();
            // recursive：父目录（<imagent_home>）缺失时一并创建；已存在不报错
            //（mode 只作用于新建目录）。
            b.recursive(true).mode(0o755);
            b.create(tmp_dir)
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(tmp_dir)
        }
    };
    build_dir().map_err(|e| format!("创建临时目录 {} 失败：{e}", tmp_dir.display()))?;

    let unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let path = tmp_dir.join(format!("asr-{unix_ms}.wav"));
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|e| format!("写录音临时文件 {} 失败：{e}", path.display()))?;
        f.write_all(bytes)
            .map_err(|e| format!("写录音临时文件 {} 失败：{e}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&path, bytes)
            .map_err(|e| format!("写录音临时文件 {} 失败：{e}", path.display()))?;
    }
    Ok(path)
}

/// ASR error 帧（复用既有 error 帧形态；code = asr_unconfigured |
/// asr_failed | asr_too_large | asr_invalid，machine 为本机身份，v1.1 出站
/// 帧必带）。
fn reply_asr_error(machine: &str, outbound_tx: &mpsc::Sender<String>, code: &str, message: &str) {
    match encode_error_frame(machine, code, message) {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, error = %e, "ASR error 帧序列化失败"),
    }
}

// ---------------------------------------------------------------------------
// WebPlatform
// ---------------------------------------------------------------------------

/// Web 平台适配器（网关侧薄壳：两条 channel + 后台 client / sync responder）。
pub struct WebPlatform {
    /// relay 地址（doctor_probes 展示用）。
    relay_url: String,
    /// 本机 machine 身份（v1.1 多终端管理）：hello 自报 + 全部出站帧携带。
    machine_id: String,
    /// 出站帧通道（发给 client → relay → 浏览器）。
    outbound_tx: mpsc::Sender<String>,
    /// workspace 动作通道前端（v1.41.3 会话删除钩子复用：`on_conv_deleted`
    /// 经它触发一次 WorkspaceList——泵回全量快照，SPA 侧栏权威收敛）。
    workspace_tx: mpsc::Sender<InboundAction>,
    /// v1.10 push_notify 埋点事件通道（发给 client → relay，明文管理帧族；
    /// client select 直消费——不经 outbound 的 E2E seal 路径）。
    push_tx: mpsc::Sender<PushEvent>,
    /// `/reconnect` 强制重连信号（与 client run task 共享）。
    reconnect: Arc<Notify>,
    /// 入站消息 channel 前端（`recv` 直接 await；AsyncMutex 跨 await 持锁）。
    inbound_rx: Arc<AsyncMutex<mpsc::Receiver<InboundMessage>>>,
    /// 在线标志（client 维护）——doctor_probes / 测试用。
    online: Arc<AtomicBool>,
    /// per-conv 最近卡片缓存（sync 重发）。
    cards: Arc<Mutex<CardCache>>,
    /// v1.8 出站落盘句柄（text / card 终态帧异步写 outbound_log；与
    /// workspace / history 泵共享同一 store 连接）。
    store: Store,
    /// v1.8 已落盘终态卡片 messageId 查重集（同 messageId 终态只落一次）。
    logged_cards: Arc<Mutex<LoggedCardIds>>,
    /// 合成卡片 id 进程序号段：`web-card-<boot_ms>-<n>` 的 `<n>`，进程内
    /// 单调递增（§4.2 顺序可读性）；时间锚段见 [`Self::card_epoch_ms`]。
    card_seq: Arc<AtomicU64>,
    /// 合成卡片 id 时间锚（构造期取一次的 unix 毫秒，[`unix_millis`]）：
    /// 跨重启（重新构造平台实例）必不同。messageId 是 SPA 同 conv 卡片的
    /// 幂等 key（`web-ui/src/lib/protocol.ts` 按它整卡替换 / 重放去重），
    /// 纯进程自增 `web-card-<n>` 重启归零必与 outbound_log 存量行撞号，
    /// 顶掉/吞掉老卡片——时间锚保证跨代不重号，同代顺序可读性由 `<n>` 段
    /// 维持，热路径零 store IO（锚构造期一次取定）。
    card_epoch_ms: u64,
    /// pending 审批记录（cancel_all 收敛用；v1.42 起同时是 approvals 快照的
    /// 数据源，与 sync responder 共享同一 Arc）。
    pending_asks: Arc<Mutex<PendingAsks>>,
    /// v1.37：审批超时预算（秒，= config `permission_ask_timeout_secs`，main
    /// 装配处注入）——approval_request 帧的 timeoutSecs 数据源（SPA 倒计时；
    /// web 不经 dispatcher，无法从运行时取该值，构造期注入）。v1.42 起同时是
    /// approvals 快照里各条剩余时限的预算（见 [`approvals_snapshot`]）。
    approval_timeout_secs: u64,
    /// v1.41.3 活跃轮探测槽位（main 在 dispatcher 建立后经
    /// [`WebPlatform::set_round_probe`] 后填——平台构造早于 dispatcher，无法
    /// 构造期注入；缺席 = 无法核实，conv_delete fail-open 放行删除）。
    /// 与 workspace 泵共享同一 Arc（泵的删除分支读）。
    round_probe: Arc<Mutex<Option<RoundProbe>>>,
    /// v1.43 本地窗口看板的 peer 共享态槽位（[`PeerState`]：最近快照 / 关注
    /// 名单 / 钩子安装态）。与 client、sync 泵共享同一 Arc；平台构造早于
    /// `PeerServer::start`（共享态在那里才创建），故 main 在 peer server 起来
    /// 后经 [`WebPlatform::set_peer_state`] 后填。`None` = peer 通道未启用
    /// （`windows_query` 不回帧、`window_watch` 忽略）——同 `round_probe`
    /// 的后填理由。
    peer_state: Arc<Mutex<Option<Arc<PeerState>>>>,
    /// 停机信号（Drop 时 cancel，client / sync responder 连动退出）。
    shutdown: CancellationToken,
}

impl WebPlatform {
    /// 构造并后台 spawn client 任务（建连/认证/心跳/重连/收发）与 sync
    /// responder / workspace 泵任务。`relay_url` 形如 `wss://…/imagent/gateway`；
    /// `credential` 为网关认证凭证（v1.3：key 优先 token 回退，main 经
    /// [`crate::key::load_gateway_credential`] 装配——密钥文件
    /// `<imagent_home>/web-gateway-key` 缺省自动生成；`IMAGENT_WEB_GATEWAY_TOKEN`
    /// 为兼容回退）；`machine_id` 为本机 machine 身份（v1.1，main 经
    /// [`crate::resolve_machine_id`] 解析：config 显式值 / hostname 短名）；
    /// `default_session` 为无 convId 浏览器消息的落点（缺省 "default"）；
    /// `store` / `default_workdir` 为 v1.6 工作空间泵所需（store KV 句柄 +
    /// 快照 default 字段来源，main 装配处注入）；`models` 为 v1.8 模型目录
    /// 上下文（backend 句柄 + config official_models，main 装配处传现有
    /// backend clone——快照 models.current 取 backend.model()；测试传 mock）；
    /// `backends` 为 v1.36 引擎名单（default 在首位 + extras 保序去重的纯
    /// 名单，main 装配处随 ModelsContext 一并注入——快照 backends 段数据源，
    /// 空名单整段缺席；测试传 `Vec::new()`）；`asr` 为 v1.40 语音转写上下文
    ///（config `whisper_bin` / `whisper_model` 原样透传，main 装配处构造——
    /// 两者皆配置才启用：快照 asr 能力位 + ASR 泵 spawn whisper-cli，未配置
    /// 时泵回 asr_unconfigured；测试传 `AsrContext::default()`）；
    /// `approval_timeout_secs` 为 v1.37 审批超时预算（秒，= config
    /// `permission_ask_timeout_secs`——approval_request 帧 timeoutSecs 数据源）。
    /// `socks5_proxy` 为 v1.53 出站 SOCKS5 代理地址（= config
    /// `web_socks5_proxy`，load 期已校验 `host:port` 形态；None = 直连，
    /// 建连分流见 client.rs）。
    ///
    /// E2E 密钥（v1.4）锚定 `<imagent_home>/web-e2e-key`（main 不感知——
    /// E2E 是内容保密增强，装配失败不阻断网关启动，仅降级明文 + warn；
    /// 测试经 [`Self::new_with_e2e`] 注入临时路径）。
    #[allow(clippy::too_many_arguments)] // 参数已达 11——v1.40 注入 asr、v1.53 注入 socks5_proxy（先例 new_with_e2e）
    pub fn new(
        relay_url: String,
        credential: GatewayCredential,
        default_session: String,
        machine_id: String,
        store: Store,
        default_workdir: PathBuf,
        models: ModelsContext,
        backends: Vec<String>,
        asr: AsrContext,
        approval_timeout_secs: u64,
        socks5_proxy: Option<String>,
    ) -> Self {
        let e2e_key = imagent_core::paths::imagent_home().join("web-e2e-key");
        Self::new_with_e2e(
            relay_url,
            credential,
            default_session,
            machine_id,
            &e2e_key,
            store,
            default_workdir,
            models,
            backends,
            asr,
            approval_timeout_secs,
            socks5_proxy,
        )
    }

    /// [`Self::new`] 的全参形态（E2E 密钥路径可注入——集成测试用临时目录，
    /// 不落真实 `~/.imagent`）。
    #[allow(clippy::too_many_arguments)] // 参数已达 12——v1.40 注入 asr、v1.53 注入 socks5_proxy（历史演化提醒）
    pub fn new_with_e2e(
        relay_url: String,
        credential: GatewayCredential,
        default_session: String,
        machine_id: String,
        e2e_key_path: &std::path::Path,
        store: Store,
        default_workdir: PathBuf,
        models: ModelsContext,
        backends: Vec<String>,
        asr: AsrContext,
        approval_timeout_secs: u64,
        socks5_proxy: Option<String>,
    ) -> Self {
        let (inbound_tx, inbound_rx) = mpsc::channel::<InboundMessage>(INBOUND_CHANNEL_CAPACITY);
        let (outbound_tx, outbound_rx) = mpsc::channel::<String>(OUTBOUND_CHANNEL_CAPACITY);
        let (sync_tx, sync_rx) = mpsc::channel::<SyncRequest>(SYNC_CHANNEL_CAPACITY);
        let (workspace_tx, workspace_rx) =
            mpsc::channel::<InboundAction>(WORKSPACE_CHANNEL_CAPACITY);
        let (media_tx, media_rx) = mpsc::channel::<InboundAction>(MEDIA_CHANNEL_CAPACITY);
        let (history_tx, history_rx) = mpsc::channel::<InboundAction>(HISTORY_CHANNEL_CAPACITY);
        let (asr_tx, asr_rx) = mpsc::channel::<InboundAction>(ASR_CHANNEL_CAPACITY);
        let (push_tx, push_rx) = mpsc::channel::<PushEvent>(PUSH_CHANNEL_CAPACITY);

        // E2E 身份装配（v1.4）：e2e_ack 签名复用 v1.3 认证 ed25519 私钥——
        // 仅 key 凭证形态可用；token 回退形态无签名密钥，E2E 不可用（出站
        // 恒明文 = v1.3 行为，浏览器侧 10s fail-closed 自行提示明文选择）。
        // 密钥文件损坏同理降级不阻断（认证不受影响——两把密钥独立）。
        let e2e = match &credential {
            GatewayCredential::Key(sk) => {
                match E2eIdentity::load_or_generate(e2e_key_path, sk.clone()) {
                    Ok(id) => Some(id),
                    Err(e) => {
                        warn!(
                            target: TARGET,
                            key_path = %e2e_key_path.display(),
                            error = %e,
                            "E2E 密钥装配失败，业务帧保持明文中继（网关认证不受影响）"
                        );
                        None
                    }
                }
            }
            GatewayCredential::Token(_) => {
                debug!(
                    target: TARGET,
                    "token 凭证（v1.2 兼容路径）无 ed25519 签名密钥，E2E 加密不可用（明文）"
                );
                None
            }
        };

        let reconnect = Arc::new(Notify::new());
        let online = Arc::new(AtomicBool::new(false));
        let shutdown = CancellationToken::new();
        // v1.43：peer 共享态槽位——client（window_watch 改关注名单）、sync 泵
        // （windows_query 回帧）、平台主体（on_windows_changed 推帧）三方共享。
        let peer_state: Arc<Mutex<Option<Arc<PeerState>>>> = Arc::new(Mutex::new(None));

        // client 任务：连接立即开始（断线自动重连）。workspace_tx 留一份
        // clone 给平台主体（v1.41.3 on_conv_deleted 快照触发用）；outbound_tx
        // 也留一份给 client（v1.44：ack / gateway_info 自发帧入队）。
        let client = WebClient {
            relay_url: relay_url.clone(),
            // v1.53 出站 SOCKS5 代理（None = 直连原路径）——启动期装配值，
            // 重连沿用（config 改动需重启）。
            socks5_proxy,
            credential,
            machine_id: machine_id.clone(),
            default_session,
            online: online.clone(),
            e2e,
            inbound_tx: inbound_tx.clone(),
            outbound_tx: outbound_tx.clone(),
            sync_tx,
            workspace_tx: workspace_tx.clone(),
            media_tx,
            history_tx,
            asr_tx,
            peer_state: peer_state.clone(),
        };
        tokio::spawn(client.run(outbound_rx, push_rx, reconnect.clone(), shutdown.clone()));

        // sync responder（D6 会话恢复 + v1.42 approvals 快照 + v1.43 windows
        // 快照）。cards / pending_asks / peer_state 与平台主体共享同一 Arc——
        // sync 重发看到的卡片缓存、approvals 快照看到的待审批表、windows 快照
        // 看到的窗口清单，都是同一份状态。
        let cards: Arc<Mutex<CardCache>> = Arc::new(Mutex::new(CardCache::default()));
        let pending_asks: Arc<Mutex<PendingAsks>> = Arc::new(Mutex::new(PendingAsks::default()));
        tokio::spawn(serve_sync_requests(
            sync_rx,
            machine_id.clone(),
            cards.clone(),
            pending_asks.clone(),
            approval_timeout_secs,
            peer_state.clone(),
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // workspace 泵（v1.6 工作空间 + v1.8 models 段 + v1.9 语义标题懒触发 +
        // v1.36 backends 段 + v1.40 asr 能力位 + v1.41.3 会话删除；出站帧带
        // machine，v1.1 语义）。cards / probe 与平台主体共享同一 Arc——sync
        // 重发（responder）与删除钩子（on_conv_deleted）看到同一份缓存状态。
        let titles = TitleGen::new(store.clone());
        let asr_enabled = asr.enabled();
        let round_probe: Arc<Mutex<Option<RoundProbe>>> = Arc::new(Mutex::new(None));
        tokio::spawn(serve_workspace_actions(
            workspace_rx,
            machine_id.clone(),
            store.clone(),
            default_workdir,
            models,
            backends,
            titles,
            asr_enabled,
            cards.clone(),
            round_probe.clone(),
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // history 泵（v1.8 会话历史重放）：history_query → outbound_log 增量
        // 拉取 → history 帧回放（出站帧带 machine，v1.1 语义）。
        tokio::spawn(serve_history_queries(
            history_rx,
            machine_id.clone(),
            store.clone(),
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // 媒体泵（v1.7 上行图片落盘；落盘目录 <imagent_home>/media 与 ilink
        // 入站媒体共享，7 天 GC 同源兜底。error 帧带 machine，v1.1 语义）。
        let media_dir = imagent_core::paths::imagent_home().join("media");
        tokio::spawn(serve_media_messages(
            media_rx,
            machine_id.clone(),
            media_dir,
            inbound_tx,
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // ASR 泵（v1.40 语音转写：b64 解码 + 临时 WAV（<imagent_home>/tmp，
        // 处理完即删）+ spawn whisper-cli 30s 超时；未配置时逐条回
        // asr_unconfigured。error/asr_result 帧带 machine，v1.1 语义）。
        let asr_tmp_dir = imagent_core::paths::imagent_home().join("tmp");
        tokio::spawn(serve_asr_requests(
            asr_rx,
            machine_id.clone(),
            asr,
            asr_tmp_dir,
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        Self {
            relay_url,
            machine_id,
            outbound_tx,
            workspace_tx,
            push_tx,
            reconnect,
            inbound_rx: Arc::new(AsyncMutex::new(inbound_rx)),
            online,
            cards,
            store,
            logged_cards: Arc::new(Mutex::new(LoggedCardIds::default())),
            card_seq: Arc::new(AtomicU64::new(0)),
            card_epoch_ms: unix_millis(),
            pending_asks,
            approval_timeout_secs,
            round_probe,
            peer_state,
            shutdown,
        }
    }

    /// relay 连接是否在线（doctor_probes / 测试用）。
    pub fn is_online(&self) -> bool {
        self.online.load(Ordering::Relaxed)
    }

    /// 本机 machine 身份（测试用）。
    pub fn machine_id(&self) -> &str {
        &self.machine_id
    }

    /// v1.41.3 注入活跃轮探测（main 装配处：dispatcher 建立后调用——平台
    /// 构造早于 dispatcher，无法构造期注入）。注入后 conv_delete 帧的删除
    /// 前置检查经 [`RoundProbe`] 查 dispatcher 在飞轮；未注入（测试/装配
    /// 窗口）时 fail-open 放行删除（见 [`handle_conv_delete`]）。
    pub fn set_round_probe(&self, probe: RoundProbe) {
        *lock_or_recover(&self.round_probe) = Some(probe);
    }

    /// v1.43 注入本地窗口看板的 peer 共享态（main 装配处：`PeerServer::start`
    /// 成功后调用——共享态在那里才创建，晚于平台构造；未装 web 平台时无此
    /// 步）。注入后 `windows_query` 才会回帧、`window_watch` 才生效、轮询变化
    /// 才能推 `windows` 帧；未注入 = peer 通道未启用，前端收不到任何 windows
    /// 帧（看板不显示，契约的兼容语义）。
    pub fn set_peer_state(&self, state: Arc<PeerState>) {
        *lock_or_recover(&self.peer_state) = Some(state);
    }

    /// 出站帧入队（§5.1 断线语义）：try_send——断线期帧排队（Ok），队列满 /
    /// client 退出才 Err，不挂起 dispatch。
    fn enqueue(&self, json: String) -> Result<()> {
        match self.outbound_tx.try_send(json) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(CoreError::Platform(
                PLATFORM,
                "出站队列满：relay 长时间不可达".into(),
            )),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(CoreError::Platform(
                PLATFORM,
                "出站通道已关闭（client 已退出）".into(),
            )),
        }
    }

    /// 登记一条 pending 审批（cancel_all 逐条收敛 + v1.42 approvals 快照数据
    /// 源）。调用点唯一：[`Self::send_permission_ask`]，且在出站成功之后——
    /// 表里有的必须是浏览器确实收到过请求帧的审批。
    fn track_ask(&self, conv: &str, ask: PendingAsk) {
        lock_or_recover(&self.pending_asks)
            .entry(conv.to_string())
            .or_default()
            .push(ask);
    }

    /// 移除 pending 记录（已 resolve / 已 cancel），返回被移除的记录（未登记
    /// 过 / 已被移除 → None）。v1.45：`cancel_permission_ask` 据返回值是否带
    /// `questions` 选取消文案。
    fn untrack_ask(&self, conv: &str, request_id: &str) -> Option<PendingAsk> {
        let mut map = lock_or_recover(&self.pending_asks);
        let list = map.get_mut(conv)?;
        let idx = list.iter().position(|a| a.request_id == request_id)?;
        let removed = list.remove(idx);
        if list.is_empty() {
            map.remove(conv);
        }
        Some(removed)
    }

    // —— v1.8 出站落盘（outbound_log）：send 成功后异步写库，不阻塞热路径 ——

    /// text 帧出站成功后落盘（契约：kind='text'，payload=`{"text":<实时帧
    /// 同文>,"at":<unix_ms>}`——v1.59 三方同文化：`text` 由调用方经
    /// [`crate::frame_text_of`] 从发出的那帧解析（帧 ≤ 软限即原文，超限即
    /// encode_frame 截断支路的 truncate_text 产出）。v1.8 原口径「落盘取截断
    /// 前原文」在 >180KB 单条上与实时帧不同文，SPA (text, at) 精确去重 miss
    /// → 重放显示两次。`at` 由调用方传入，与实时帧同源同值，不再单独取时刻
    /// ——v1.36 起 SPA 靠它跨帧去重）。spawn 短任务写库：出站队列是 try_send
    /// 语义，落盘绝不在 dispatch 热路径上 await。
    fn log_outbound_text(&self, conv: &str, text: &str, at: u64) {
        let payload = serde_json::json!({"text": text, "at": at}).to_string();
        self.spawn_outbound_log(conv.to_string(), "text", payload);
    }

    /// v1.41.8 用户自发文本镜像帧出站成功后落盘（契约：kind='text'，payload
    /// = `{"text":<实时帧同文>,"at":<unix_ms>,"self":true}`——与
    /// [`Self::log_outbound_text`] 同形同口径、仅多 `self` 标记；
    /// [`history_entry_from_row`] 透传该键，重放条目仍按用户气泡渲染）。
    fn log_outbound_user_text(&self, conv: &str, text: &str, at: u64) {
        let payload = serde_json::json!({"text": text, "at": at, "self": true}).to_string();
        self.spawn_outbound_log(conv.to_string(), "text", payload);
    }

    /// card 终态帧（state=="done"，含 done/error 两终态）出站成功后收口
    ///（v1.8 落盘 + v1.10 push_notify 埋点，**同一查重闸**——同 messageId
    /// 终态只落一次也只推一次；sync 重发不经本路径）。查重登记在 spawn 前
    /// 同步完成——两条同 id 终态连发不会都过闸。
    fn on_terminal_card(&self, conv: &str, message_id: &str, card: &CardPayload) {
        if !lock_or_recover(&self.logged_cards).register(conv, message_id) {
            return;
        }
        // v1.10 push_notify：终态 → round_done / round_error；title 取
        // task_digest 优先、正文兜底（≤32 码点摘要，契约帧注）。
        let kind = if card.terminal == "error" {
            PushNotifyKind::RoundError
        } else {
            PushNotifyKind::RoundDone
        };
        let title = push_notify_title(card.task_digest.as_deref().unwrap_or(&card.text));
        self.spawn_push_notify(kind, conv, title);
        // v1.8 落盘主体（payload=encode 截断前的完整卡片 JSON）。
        let card_json = match serde_json::to_value(card) {
            Ok(v) => v,
            Err(e) => {
                // CardPayload 纯数据字段，序列化不可失败；兜底不阻断。
                warn!(target: TARGET, error = %e, "card payload 序列化失败，跳过落盘");
                return;
            }
        };
        let payload = serde_json::json!({"messageId": message_id, "card": card_json}).to_string();
        self.spawn_outbound_log(conv.to_string(), "card", payload);
    }

    /// v1.10 push_notify 埋点出站（spawn 短任务——对齐 spawn_outbound_log
    /// 纪律：dispatch 热路径零阻塞、绝不在通知上等待；try_send 打满即丢帧
    /// warn 不重试——丢一条通知无正确性影响，下一事件天然重试）。
    fn spawn_push_notify(&self, kind: PushNotifyKind, conv: &str, title: String) {
        let tx = self.push_tx.clone();
        let conv = conv.to_string();
        tokio::spawn(async move {
            let event = PushEvent {
                kind,
                conv_id: conv,
                title,
            };
            if let Err(e) = tx.try_send(event) {
                warn!(target: TARGET, error = %e, "push_notify 事件入队失败，丢弃");
            }
        });
    }

    /// 落盘执行体：spawn 短任务写 outbound_log。best-effort——写失败仅 warn
    /// 不阻断出站（契约纪律），也不重试（下一条出站消息 / SPA 重连重查兜底）。
    fn spawn_outbound_log(&self, conv: String, kind: &'static str, payload: String) {
        let store = self.store.clone();
        tokio::spawn(async move {
            if let Err(e) = store.append_outbound(&conv, kind, &payload).await {
                warn!(
                    target: TARGET,
                    conv = %conv,
                    kind,
                    error = %e,
                    "outbound_log 落盘失败（best-effort，不影响出站）"
                );
            }
        });
    }
}

/// 平台 drop 即 cancel：后台 client / sync responder 任务感知退出，不再无限
/// 重连（wecom P3-g 同款停机通路——测试隔离与多 profile 热替换不泄漏旧连接
/// 循环）。
impl Drop for WebPlatform {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

#[async_trait]
impl Platform for WebPlatform {
    /// B1 能力声明：CARDS | ASK | RECONNECT，与覆写清单逐族对照：
    /// - CARDS：send_card（card 帧 + 缓存终态供 sync 重发）/ update_card
    ///   （card_patch 帧 + 同步更新缓存）✅。（supports_streaming_card 恒 true
    ///   是 per-conv 细化方法，非能力位——core CardSession 据它分支建会话。）
    /// - ASK：send_permission_ask（approval_request）/ resolve_permission_ask /
    ///   cancel_permission_ask / cancel_all_permission_asks（approval_resolved）
    ///   ✅。（note_queued_on_ask / send_permission_ask_text 不覆写，走 default
    ///   ——web 卡无 note 行需求 / 纯文本降级路径无需平台实现。）
    /// - RECONNECT：reconnect（Notify 唤醒 client task 重连）✅。
    /// - ❌ 不声明（走 default 降级）：COMMAND_CARDS / FORMS（纯文本降级对
    ///   本平台已够——SPA 的按钮在浏览器侧由 approval/command 帧渲染）、
    ///   REACTIONS / TYPING / URGENT_TEXT / GROUP_CHATS（无对应语义）；
    ///   MEDIA_UPLOAD：send_media 覆写但显式 Err（MVP 无媒体上行）——声明
    ///   必须与实际能力一致（wecom send_media 同款处理），不声明。
    /// 一致性测试 `web_caps_match_overrides` 钉住本值。
    fn capabilities(&self) -> PlatformCaps {
        PlatformCaps::CARDS | PlatformCaps::ASK | PlatformCaps::RECONNECT
    }

    fn name(&self) -> &'static str {
        PLATFORM
    }

    async fn recv(&self) -> Result<InboundMessage> {
        self.inbound_rx.lock().await.recv().await.ok_or_else(|| {
            CoreError::Platform(PLATFORM, "入站 channel 已关闭（client 已退出）".into())
        })
    }

    async fn send_text(&self, conv: &ConvId, text: &str, _hint: &ReplyHint) -> Result<()> {
        // v1.36：一次取值同源——实时 text 帧与落盘行共享同一 at（SPA 按
        // (text, at) 精确去重防 history 重放重复；unix 毫秒恒非负，u64 契约）。
        let at = unix_ms_now() as u64;
        let json = encode_text_frame(&self.machine_id, &conv.0, text, at)?;
        // v1.59 三方同文：落盘取实时帧实际下发的正文（frame_text_of——帧未
        // 超软限即原文，超限即同一 truncate_text 产出），实时帧行为不变。
        let frame_text = frame_text_of(&json, text);
        self.enqueue(json)?;
        // v1.8：出站成功后异步落盘（实时帧同文；不阻塞 try_send 热路径）。
        self.log_outbound_text(&conv.0, &frame_text, at);
        Ok(())
    }

    /// v1.41.8 用户自发文本镜像（peer 通道两处镜像调用，语义见 trait 文档）：
    /// 出站 `self: true` 的 text 帧 + 落盘 payload 同带 `"self":true`（history
    /// 重放后仍是用户气泡）。与 [`Self::send_text`] 同款：`at` 一次取值同源
    /// （实时帧与落盘行共享）、落盘与实时帧同文（v1.59 三方同文化，见
    /// log_outbound_user_text）、try_send 热路径不阻塞。
    /// 走同一出站 channel——E2E 会话活跃时随 `send_business` 逐 sid 加密，
    /// 中继盲化不受新字段影响。
    async fn send_user_text(&self, conv: &ConvId, text: &str, _hint: &ReplyHint) -> Result<()> {
        let at = unix_ms_now() as u64;
        let json = encode_user_text_frame(&self.machine_id, &conv.0, text, at)?;
        // v1.59 三方同文：落盘取实时帧实际下发的正文（与 send_text 同款）。
        let frame_text = frame_text_of(&json, text);
        self.enqueue(json)?;
        self.log_outbound_user_text(&conv.0, &frame_text, at);
        Ok(())
    }

    /// v1.41：网关侧错误码 error 帧（peer_unreachable——peer 出站投递失败等）。
    /// 形态与 ASR error 帧同源（encode_error_frame）；SPA 侧走 lastError 全局
    /// toast（ERROR_HINTS 有 peer_unreachable 词条）。与 send_text 不同：error
    /// 帧不落 outbound_log（瞬时事件非会话消息，重放无意义）。
    async fn send_error_note(&self, _conv: &ConvId, code: &str, message: &str) {
        match encode_error_frame(&self.machine_id, code, message) {
            Ok(json) => {
                if let Err(e) = self.enqueue(json) {
                    warn!(
                        target: TARGET,
                        code,
                        error = %e,
                        "error 帧发送失败（驾驶舱不可达）"
                    );
                }
            }
            Err(e) => warn!(target: TARGET, error = %e, "error 帧序列化失败"),
        }
    }

    /// v1.42 peer 入站回复通知（trait 语义见 `Platform::on_peer_reply`）：窗口
    /// 回信已落 `peer:<窗口名>` 会话 → push_notify kind=peer_reply，把「窗口
    /// 回信了」推到离线设备——窗口回信是纯文本帧、没有卡片终态，不经此钩子
    /// 永远不推送（出门等窗口回信手机不响）。convId = 该 peer 会话（完整
    /// conv，SPA 据此深链回会话）；title = 回信正文 trim 后前 32 码点（空白
    /// 正文 → 空串，前端有兜底文案）。经既有 push 通道 → client 明文管理帧
    /// （见 [`Self::spawn_push_notify`]：spawn 短任务 + try_send 打满即丢，
    /// 不在通知上等待）。
    async fn on_peer_reply(&self, conv: &ConvId, body: &str) {
        self.spawn_push_notify(PushNotifyKind::PeerReply, &conv.0, push_notify_title(body));
    }

    /// v1.43 本地窗口快照变更（trait 语义见 `Platform::on_windows_changed`）：
    /// 编成 `windows` 帧入队。同步 best-effort（try_send 入队，队列满丢帧
    /// warn——前端有 `windows_query` 兜底；trait 约定本方法不得 IO/await）。
    /// `hookInstalled` 取共享态当前值（peer 通道未启用时槽位为空 → false，
    /// 但此时也不存在轮询任务，本钩子无人调）。帧带本机 machine（v1.1 出站
    /// 业务帧约定），E2E 会话活跃时随 `send_business` 逐 sid 加密。
    fn on_windows_changed(&self, windows: &[WindowInfo]) {
        let peer_state = lock_or_recover(&self.peer_state);
        let hook_installed = peer_state
            .as_ref()
            .is_some_and(|state| state.hook_installed());
        let health = peer_channel_frame_health(peer_state.as_ref());
        // v1.53：本机最近一次后台任务判定断面（core 单槽纯读；钩子约定不得
        // IO/await——纯内存读满足）。
        let bg_task = imagent_core::backend_common::background_task_info();
        match encode_windows_frame(&self.machine_id, hook_installed, windows, health, bg_task) {
            Ok(json) => {
                if let Err(e) = self.enqueue(json) {
                    warn!(
                        target: TARGET,
                        error = %e,
                        "windows 快照帧入队失败，丢弃（前端有 windows_query 兜底）"
                    );
                }
            }
            Err(e) => warn!(target: TARGET, error = %e, "windows 快照帧序列化失败"),
        }
    }

    /// v1.43 窗口事件推送（trait 语义见 `Platform::on_window_event`）：跑完
    /// 一轮 → push_notify kind=window_turn_end，进入 waiting → kind=
    /// window_waiting。convId = 该窗口的 `peer:<窗口名>` 会话（SPA 据此深链回
    /// 会话）；title = 窗口名（conv 剥 `peer:` 前缀，trim 后截 32 码点）——两个
    /// kind 的正文都不涉窗口输出，手机通知栏只露窗口名。经既有 push 通道 →
    /// client 明文管理帧（见 [`Self::spawn_push_notify`]）。
    async fn on_window_event(&self, conv: &ConvId, event: &WindowEvent) {
        let kind = match event.kind {
            WindowEventKind::TurnEnd => PushNotifyKind::WindowTurnEnd,
            WindowEventKind::Waiting => PushNotifyKind::WindowWaiting,
        };
        let window = conv.0.strip_prefix("peer:").unwrap_or(&conv.0);
        self.spawn_push_notify(kind, &conv.0, push_notify_title(window));
    }

    /// v1.44 消息拒绝回执（trait 语义见 `Platform::on_message_rejected`）：入队
    /// 一帧 `ack{rejected, reason, message}`，SPA 在该 conv 里按 clientId 把
    /// 用户那条消息标成「未送达：<原因>」+ 重发按钮。字面量取 core 的
    /// `MessageRejectReason`（单一事实源）。同步钩子：只做一次 `try_send`，
    /// best-effort——出站队列满只 debug（浏览器超时判定兜底）。与既有的
    /// `peer_unreachable` error 帧 / 白名单引导文案 / 排队告警文本**并存**：
    /// 那些不带关联 id，回执只是多一条能落到具体消息上的信号。
    fn on_message_rejected(&self, conv: &ConvId, client_id: &str, reason: MessageRejectReason) {
        let frame = encode_ack_frame(
            &self.machine_id,
            client_id,
            &conv.0,
            AckStatus::Rejected {
                reason: reason.code(),
                message: reason.text(),
            },
        );
        match frame {
            Ok(json) => enqueue_ack_best_effort(&self.outbound_tx, json),
            Err(e) => warn!(target: TARGET, error = %e, "ack 帧序列化失败"),
        }
    }

    /// v1.41.3 会话删除钩子（/rm 命令收尾——dispatch 已删完 store 两处）：
    /// 卡片缓存按 conv 移除（sync 重发不再复活已删会话）+ 触发一次
    /// workspaces 快照（经 workspace 通道让泵回全量快照，SPA 侧栏权威收敛）。
    /// 同步 best-effort（非阻塞——try_send 打满即丢 warn，下一条快照兜底），
    /// 钩子纪律同 on_workdir_changed（不得 IO/await）。
    fn on_conv_deleted(&self, conv: &ConvId) {
        lock_or_recover(&self.cards).remove(&conv.0);
        if let Err(e) = self.workspace_tx.try_send(InboundAction::WorkspaceList) {
            warn!(
                target: TARGET,
                conv = %conv.0,
                error = %e,
                "conv_delete 快照触发入队失败（丢弃，下一条快照兜底）"
            );
        }
    }

    async fn send_media(&self, _conv: &ConvId, _media: &MediaRef, _hint: &ReplyHint) -> Result<()> {
        // MVP 无媒体上行通道（relay 帧协议 v1 只有文本帧）。显式报错而非谎报
        // Ok——core 命令层（/img /file）会把文案回给用户。
        Err(CoreError::Platform(
            PLATFORM,
            "web 暂不支持媒体发送（M2 无媒体上行）".into(),
        ))
    }

    /// web 无 per-conv 差异：SPA 恒走流式卡片路径。
    fn supports_streaming_card(&self, _conv: &ConvId) -> bool {
        true
    }

    async fn send_card(
        &self,
        conv: &ConvId,
        card: &OutboundCard,
        _hint: &ReplyHint,
    ) -> Result<Option<String>> {
        // 时间锚 + 进程序号（见 card_epoch_ms 字段注）：跨重启必不同、
        // 同代内 `<n>` 单调递增；SPA/relay 均视 messageId 为不透明串，无
        // 协议变更。update_card / 缓存 / 落盘沿用本 ID，无需感知格式。
        let message_id = format!(
            "web-card-{}-{}",
            self.card_epoch_ms,
            self.card_seq.fetch_add(1, Ordering::Relaxed) + 1
        );
        let payload = CardPayload::from_card(card);
        // v1.8：终态帧（state=="done"）出站成功后落盘——先留完整 clone
        //（encode 内截断不影响落盘原文），非终态不 clone 不落盘。
        let log_card = (payload.state() == "done").then(|| payload.clone());
        let json = encode_card_frame(&self.machine_id, "card", &conv.0, &message_id, &payload)?;
        lock_or_recover(&self.cards).upsert(&conv.0, &message_id, payload);
        self.enqueue(json)?;
        if let Some(card) = log_card {
            self.on_terminal_card(&conv.0, &message_id, &card);
        }
        Ok(Some(message_id))
    }

    async fn update_card(
        &self,
        conv: &ConvId,
        message_id: &str,
        card: &OutboundCard,
        _hint: &ReplyHint,
    ) -> Result<()> {
        let payload = CardPayload::from_card(card);
        // v1.8：同 send_card——仅终态（state=="done"）落盘，同 messageId 幂等。
        let log_card = (payload.state() == "done").then(|| payload.clone());
        let json = encode_card_frame(
            &self.machine_id,
            "card_patch",
            &conv.0,
            message_id,
            &payload,
        )?;
        // 缓存语义是「该 conv 最近卡片」，patch 后直接覆盖（message_id 不匹配
        // 的陈旧 patch 也覆盖为最新——终态以最后一次为准）。
        lock_or_recover(&self.cards).upsert(&conv.0, message_id, payload);
        self.enqueue(json)?;
        if let Some(card) = log_card {
            self.on_terminal_card(&conv.0, message_id, &card);
        }
        Ok(())
    }

    async fn send_permission_ask(
        &self,
        conv: &ConvId,
        request_id: &str,
        tool_name: &str,
        input_summary: &str,
        _hint: &ReplyHint,
    ) -> Result<Option<String>> {
        // inputSummary 压成人可读单行（P8-1，与 feishu 审批卡同源）。
        // v1.37：timeoutSecs 下发本次审批的超时预算（SPA 倒计时数据源）。
        let summary = imagent_core::render::tool_summary(tool_name, input_summary);
        // v1.45：问题卡数据取自**入参原文**（不是压过的 summary）——仅
        // AskUserQuestion 且入参可解析时携带，帧字节位置见 encode 函数注释。
        let questions = ask_questions(tool_name, input_summary);
        let json = encode_approval_request_frame(
            &self.machine_id,
            &conv.0,
            request_id,
            tool_name,
            &summary,
            questions.as_deref(),
            Some(self.approval_timeout_secs),
        )?;
        // v1.42：**先出站成功、后登记**。待审批表是 approvals 快照的权威数据
        // 源——登记一条没发出去的请求，重连后的 SPA 会看到一个点开即 route
        // miss 的幽灵审批（回执字面 y/n 被当普通 prompt 跑一轮 agent）。出站
        // 失败时 core 直接撤 router 占位，不会再回调 cancel_permission_ask，
        // 此处留下的记录将无人清除。enqueue 与登记之间没有 await，不存在
        // 「帧已发出、登记未落」的窗口（与 core 侧「先 register 占位再发卡」
        // 不矛盾：那边防的是网络往返级的极速回调）。
        self.enqueue(json)?;
        // v1.10 push_notify：审批请求出站即埋点（title=工具名，≤32 码点；v1.45
        // 问题卡取第一题题面）。网关无脑发——SPA 在线免打扰判定在中继（订阅
        // session 有活跃 WS 则跳过投递）。
        let title = ask_push_title(tool_name, questions.as_deref());
        self.track_ask(
            &conv.0,
            PendingAsk {
                request_id: request_id.to_string(),
                tool_name: tool_name.to_string(),
                summary,
                created_at: Instant::now(),
                questions,
            },
        );
        self.spawn_push_notify(PushNotifyKind::Approval, &conv.0, title);
        // 返回 request_id 作 card_msg_id 锚点：浏览器审批回复带 requestId
        // （ask_req）精确路由，SPA 无「引用回复」形态，锚点即请求 id 本身。
        Ok(Some(request_id.to_string()))
    }

    async fn resolve_permission_ask(
        &self,
        conv: &ConvId,
        request_id: &str,
        reply: &PermissionReply,
    ) -> Result<()> {
        // v1.45：问题卡已回答（reply.answers 为 Some）→ decision "answered" +
        // 去前缀的答案摘要；映射见 [`resolved_decision`]。
        let (decision, message) = resolved_decision(reply);
        let json = encode_approval_resolved_frame(
            &self.machine_id,
            &conv.0,
            request_id,
            decision,
            message.as_deref(),
        )?;
        self.untrack_ask(&conv.0, request_id);
        self.enqueue(json)
    }

    async fn cancel_permission_ask(&self, conv: &ConvId, request_id: &str) -> Result<()> {
        // v1.45：先移除记录（core 侧 pending 已收敛，平台表无论如何都要清），
        // 据它是否为问题卡选取消文案；未登记过（幂等重入）按普通审批。
        let removed = self.untrack_ask(&conv.0, request_id);
        let text = ask_cancel_text(removed.is_some_and(|a| a.questions.is_some()), false);
        let json = encode_approval_resolved_frame(
            &self.machine_id,
            &conv.0,
            request_id,
            "cancelled",
            Some(text),
        )?;
        self.enqueue(json)
    }

    async fn cancel_all_permission_asks(&self, conv: &ConvId) -> Result<()> {
        // 该 conv 记录中的全部 pending 逐条发 approval_resolved(cancelled)
        // （按请求先后；v1.42 记录升级为完整 PendingAsk，request_id 取字段）。
        let drained = lock_or_recover(&self.pending_asks)
            .remove(&conv.0)
            .unwrap_or_default();
        for ask in drained {
            // v1.45：问题卡说「提问已取消」，普通审批文案不变。
            let text = ask_cancel_text(ask.questions.is_some(), true);
            let json = encode_approval_resolved_frame(
                &self.machine_id,
                &conv.0,
                &ask.request_id,
                "cancelled",
                Some(text),
            )?;
            self.enqueue(json)?;
        }
        Ok(())
    }

    /// 强制重连：notify_one 存 permit，client run task 的 select 消费后丢弃
    /// 连接 future 断开重连（退避重置为 1s）。
    async fn reconnect(&self) -> Result<()> {
        self.reconnect.notify_one();
        Ok(())
    }

    async fn doctor_probes(&self) -> Vec<String> {
        let state = if self.is_online() {
            "在线"
        } else {
            "重连中"
        };
        vec![format!(
            "✅ relay 连接：{state}（{}，machine={}）",
            self.relay_url, self.machine_id
        )]
    }

    /// v1.6 工作空间：终端 `/cd` 成功后实时推 conv_workdir 增量帧（同步
    /// best-effort——try_send 入队，队列满丢帧 warn，下条消息触发的快照
    /// 兜底；trait 约定本方法不得 IO/await）。帧带本机 machine（v1.1 出站
    /// 帧必带——SPA 增量合并按来源机器）。
    fn on_workdir_changed(&self, conv: &ConvId, path: &str) {
        match encode_conv_workdir_frame(&self.machine_id, &conv.0, path) {
            Ok(json) => {
                if let Err(e) = self.enqueue(json) {
                    warn!(
                        target: TARGET,
                        conv = %conv.0,
                        error = %e,
                        "conv_workdir 增量帧入队失败，丢弃（下条快照兜底）"
                    );
                }
            }
            Err(e) => warn!(
                target: TARGET,
                conv = %conv.0,
                error = %e,
                "conv_workdir 增量帧序列化失败"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    //! 逻辑测试不连真实 relay（地址用 loopback 拒连端口，后台任务退避空转，
    //! wecom 同款手法）；端到端行为见 tests/web_loopback.rs。

    use super::*;
    use crate::models::CliModels;
    use imagent_core::peer::{WindowEvent, WindowEventKind, WindowStatus};
    use imagent_core::{Backend, CardPhase, CardTerminal};
    use imagent_store::OutboundRow;

    /// 工作空间直测的 machine 断言锚点（出站帧必带，v1.1 语义）。
    const TEST_MACHINE: &str = "test-mac";

    /// 测试用临时 store（真实 sqlite，临时目录——工作空间泵的 KV 读写走
    /// 与生产同一条路径）。路径唯一性不能依赖 SystemTime 纳秒（实际分辨率
    /// 约微秒级，并行测试同时构造 store 会碰撞同名 db 文件导致测试间数据
    /// 互串——曾致 collect_session_entries_* 族 1/5~1/10 偶发失败）；
    /// pid + 原子计数器 = 进程内绝对唯一。
    static STORE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    async fn test_store() -> Store {
        let n = STORE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "imagent-web-platform-{}-{n}.sqlite",
            std::process::id()
        ));
        Store::open(&p).await.expect("open store")
    }

    /// 通过 validate_workdir 的测试目录（绝对 + is_dir + 非过宽）。
    fn valid_dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("imagent-web-ws-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    async fn offline_platform() -> WebPlatform {
        offline_platform_with_store(test_store().await).await
    }

    /// [`offline_platform`] 的 store 注入形态（v1.8 落盘测试用：平台与断言
    /// 共享同一 store 句柄——落盘是 spawn 出去的异步任务，只能从库侧观测）。
    async fn offline_platform_with_store(store: Store) -> WebPlatform {
        // Token 凭证 → E2E 身份不装配（无文件 IO），new_with_e2e 的路径仅
        // 满足签名（避免 new 的缺省路径锚定真实 ~/.imagent）。
        let e2e_key = std::env::temp_dir().join("imagent-web-platform-e2e-unused");
        WebPlatform::new_with_e2e(
            "ws://127.0.0.1:1/gateway".into(),
            GatewayCredential::Token("unused-token".into()),
            "default".into(),
            "test-mac".into(),
            &e2e_key,
            store,
            valid_dir(),
            empty_models(),
            Vec::new(),            // 空名单 → 快照 backends 段整段缺席（既有测试零感知）
            AsrContext::default(), // 未配置 → 快照 asr 段整段缺席（既有测试零感知）
            300,                   // 审批超时预算（timeoutSecs 断言数据源）
            None,                  // v1.53 未配 SOCKS5 代理 → 直连（既有测试零感知）
        )
    }

    /// 出站帧注入的测试夹具（v1.36 at 同源测试用）：替换平台的 outbound_tx
    ///（子模块直取私有字段，同 offline_platform_with_push_capture 手法；
    /// client 持有的原 rx 随假连接空转），实时帧可从 test rx 观察。
    async fn offline_platform_with_outbound_capture(
        store: Store,
    ) -> (WebPlatform, mpsc::Receiver<String>) {
        let mut p = offline_platform_with_store(store).await;
        let (tx, rx) = mpsc::channel::<String>(OUTBOUND_CHANNEL_CAPACITY);
        p.outbound_tx = tx;
        (p, rx)
    }

    /// v1.44 `on_message_rejected`：三种原因各入队恰一帧 `ack{rejected}`
    /// （字节级；reason / message 取 core 的 `MessageRejectReason` 字面量），
    /// machine 为本机身份，不带任何其它出站帧。
    #[tokio::test]
    async fn on_message_rejected_enqueues_rejected_ack() {
        use imagent_core::MessageRejectReason::{NotAllowed, PeerUnreachable, QueueFull};
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        for (reason, code, text) in [
            (NotAllowed, "not_allowed", "发送者未获授权，消息未被处理"),
            (QueueFull, "queue_full", "排队消息过多，这条被丢弃"),
            (
                PeerUnreachable,
                "peer_unreachable",
                "窗口不在线或已退出，消息未送达",
            ),
        ] {
            p.on_message_rejected(&ConvId("web:s-1".into()), "m_1a2b3c4d", reason);
            let frame = rx.try_recv().expect("应恰有一帧 ack 入队");
            assert_eq!(
                frame,
                format!(
                    r#"{{"v":1,"type":"ack","machine":"test-mac","clientId":"m_1a2b3c4d","convId":"web:s-1","status":"rejected","reason":"{code}","message":"{text}"}}"#
                )
            );
        }
        assert!(rx.try_recv().is_err(), "恰三帧，无多余出站帧");
        drop(p);
    }

    /// Drop 平台必须 cancel 停机信号（后台任务连动退出）。
    #[tokio::test]
    async fn drop_platform_cancels_shutdown_token() {
        let p = offline_platform().await;
        let token = p.shutdown.clone();
        assert!(!token.is_cancelled());
        drop(p);
        assert!(token.is_cancelled(), "Drop 必须 cancel 停机信号");
    }

    /// B1：caps 声明与覆写清单一致性（钉值防漂移，对照 capabilities() 旁注释）。
    #[tokio::test]
    async fn web_caps_match_overrides() {
        let p = offline_platform().await;
        assert_eq!(
            p.capabilities(),
            PlatformCaps::CARDS | PlatformCaps::ASK | PlatformCaps::RECONNECT,
            "web 声明 cards+ask+reconnect"
        );
        assert_eq!(p.name(), "web");
        assert!(p.supports_streaming_card(&ConvId("web:x".into())));
        // send_media 覆写为显式 Err → MEDIA_UPLOAD 不声明（覆写≠支持）。
        assert!(!p.capabilities().contains(PlatformCaps::MEDIA_UPLOAD));
        drop(p);
    }

    /// doctor_probes：离线（初始未连接）显示重连中；在线标志翻转后显示在线。
    #[tokio::test]
    async fn doctor_probes_reflect_online_state() {
        let p = offline_platform().await;
        let probes = p.doctor_probes().await;
        assert_eq!(probes.len(), 1);
        assert!(
            probes[0].contains("重连中") && probes[0].contains("ws://127.0.0.1:1/gateway"),
            "{}",
            probes[0]
        );
        // 直接翻 client 维护的标志（在线翻转路径由回环测试覆盖真连接）。
        p.online.store(true, Ordering::Relaxed);
        let probes = p.doctor_probes().await;
        assert!(probes[0].contains("在线"), "{}", probes[0]);
        drop(p);
    }

    /// send_media 显式 Err（不谎报 Ok）。
    #[tokio::test]
    async fn send_media_errors_explicitly() {
        let p = offline_platform().await;
        let e = p
            .send_media(
                &ConvId("web:x".into()),
                &MediaRef {
                    kind: "image".into(),
                    url: "/tmp/a.png".into(),
                },
                &ReplyHint::None,
            )
            .await
            .unwrap_err();
        assert!(format!("{e}").contains("媒体"), "{e}");
        drop(p);
    }

    // ---- v1.6 工作空间动作处理（handle_workspace_action 直测：store + 出站
    // channel 注入，不经网络；端到端路径见 tests/web_loopback.rs——含
    // on_workdir_changed 的 /cd 通知路径，帧在真实 relay 的浏览器端观测）----

    /// v1.8 mock backend（只读 model()——models.current 数据源；run 不可达）。
    struct TestBackend(Option<String>);

    #[async_trait]
    impl Backend for TestBackend {
        async fn run(
            &self,
            _ctx: imagent_core::RoundContext<'_>,
            _prompt: &str,
            _session: Option<&imagent_core::SessionId>,
            _chunks: tokio::sync::mpsc::Sender<imagent_core::AgentChunk>,
        ) -> Result<imagent_core::RunOutcome> {
            Err(CoreError::Platform(
                "test",
                "mock backend 不执行 run".into(),
            ))
        }

        fn name(&self) -> &'static str {
            "test"
        }

        fn model(&self) -> Option<String> {
            self.0.clone()
        }
    }

    /// 既有动作测试的空模型上下文（official 两后端全空 + 无 CLI 映射 → models
    /// 段整段缺席，快照字节与 v1.6/v1.7 一致——断言不依赖运行机器的
    /// ~/.claude 状态，确定性钉住）。
    fn empty_models() -> ModelsContext {
        ModelsContext {
            backend: Arc::new(TestBackend(None)),
            official: imagent_core::OfficialModels::default(),
            list_models: None,
        }
    }

    /// 处理一条动作并取回全部出站帧（解析为 Value 便于断言）。
    /// machine 固定 TEST_MACHINE（出站帧 machine 断言锚点）。
    async fn run_action(
        store: &Store,
        default: &Path,
        act: InboundAction,
    ) -> Vec<serde_json::Value> {
        run_action_with(
            store,
            default,
            &empty_models(),
            &[],
            &CliSource::Claude(CliModels::default()),
            act,
        )
        .await
    }

    /// [`run_action`] 的 v1.8 全参形态（模型上下文 + CLI/codex 配置快照 +
    /// v1.36 引擎名单可注入）。v1.41.3 conv_delete 测试经
    /// [`run_action_with_probe`]（注入活跃轮探针）。
    async fn run_action_with(
        store: &Store,
        default: &Path,
        models: &ModelsContext,
        backends: &[String],
        cli: &CliSource,
        act: InboundAction,
    ) -> Vec<serde_json::Value> {
        run_action_with_probe(
            store,
            default,
            models,
            backends,
            cli,
            act,
            Arc::new(Mutex::new(CardCache::default())),
            Arc::new(Mutex::new(None)),
        )
        .await
    }

    /// [`run_action_with`] 的 v1.41.3 全参形态（卡片缓存 + 活跃轮探针槽位
    /// 可注入——conv_delete 三处删除/busy 拒绝断言用）。
    #[allow(clippy::too_many_arguments)] // 测试夹具透传生产参数表
    async fn run_action_with_probe(
        store: &Store,
        default: &Path,
        models: &ModelsContext,
        backends: &[String],
        cli: &CliSource,
        act: InboundAction,
        cards: Arc<Mutex<CardCache>>,
        probe: Arc<Mutex<Option<RoundProbe>>>,
    ) -> Vec<serde_json::Value> {
        let (tx, mut rx) = mpsc::channel::<String>(32);
        handle_workspace_action(
            TEST_MACHINE,
            store,
            default,
            models,
            backends,
            cli,
            &disabled_titles(store),
            false, // v1.40 asr 能力位：既有动作测试缺省关闭（快照字节与 v1.36 一致）
            &cards,
            &probe,
            act,
            &tx,
        )
        .await;
        let mut out = Vec::new();
        while let Ok(json) = rx.try_recv() {
            out.push(serde_json::from_str(&json).unwrap());
        }
        out
    }

    /// 禁用语义标题的生成器（既有动作测试注入）：假执行器恒失败——懒触发
    /// 路径走通但零副作用（不依赖运行机器上的 claude，确定性钉住）。
    fn disabled_titles(store: &Store) -> TitleGen {
        TitleGen::with_runner(
            store.clone(),
            std::sync::Arc::new(|_argv: Vec<String>, _cwd: PathBuf| {
                let fut: futures::future::BoxFuture<'static, std::result::Result<String, String>> =
                    Box::pin(async { Err("测试禁用语义标题".into()) });
                fut
            }),
            Duration::from_millis(10),
        )
    }

    /// v1.8 models 段组装（任务验收项）：官方回退（无 CLI 映射 → options =
    /// official.claude 列表、target null、current = backend.model()）；CLI 映射
    /// 优先（只出有映射的别名、target = 映射值、cliDefault 原样）；空 official
    /// 且无映射 → 整段缺席（旧形态字节不变）。
    #[tokio::test]
    async fn workspace_snapshot_models_section() {
        let store = test_store().await;
        let default = valid_dir();

        // 官方回退 + current。
        let ctx = ModelsContext {
            backend: Arc::new(TestBackend(Some("glm-4.6".into()))),
            official: imagent_core::OfficialModels {
                claude: vec!["sonnet".into(), "opus".into(), "haiku".into()],
                codex: vec![],
            },
            list_models: None,
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &[],
            &CliSource::Claude(CliModels::default()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert_eq!(snap["machine"], TEST_MACHINE, "快照帧带本机 machine");
        let models = &snap["models"];
        assert_eq!(models["current"], "glm-4.6", "current = backend.model()");
        assert_eq!(models["cliDefault"], serde_json::Value::Null);
        let opts = models["options"].as_array().unwrap();
        assert_eq!(opts.len(), 3, "官方回退三件套：{opts:?}");
        assert_eq!(opts[0]["label"], "sonnet");
        assert!(
            opts.iter().all(|o| o["target"].is_null()),
            "官方回退 target 恒 null：{opts:?}"
        );

        // CLI 映射优先（2/3 子集；opus 无映射不出）+ cliDefault。
        let cli = CliModels {
            cli_default: Some("glm-4.6".into()),
            aliases: [
                ("sonnet".to_string(), "glm-4.6".to_string()),
                ("haiku".to_string(), "glm-4.5-air".to_string()),
            ]
            .into_iter()
            .collect(),
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &[],
            &CliSource::Claude(cli),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        let opts = snap["models"]["options"].as_array().unwrap();
        assert_eq!(
            opts.iter()
                .map(|o| (o["label"].as_str().unwrap(), o["target"].as_str().unwrap()))
                .collect::<Vec<_>>(),
            vec![("sonnet", "glm-4.6"), ("haiku", "glm-4.5-air")],
            "仅有映射的别名（opus 不出），展示序 sonnet→haiku"
        );
        assert_eq!(snap["models"]["cliDefault"], "glm-4.6");

        // 空 official 且无映射 → 整段缺席（旧形态字节不变）。
        let frames = run_action(&store, &default, InboundAction::WorkspaceList).await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert!(
            snap.get("models").is_none(),
            "空 options 整段缺席（契约）：{snap}"
        );
    }

    /// codex-app 链 models 段组装（codex-app 批验收项）：实时 list_models 闭包
    ///（经 build_workspaces_frame 的 spawn_blocking 通路）非空短路——options
    /// label=target=id；cliDefault 取 codex config 快照（与 options 来源解耦）；
    /// 实时空 → official.codex 接管（target null）。
    #[tokio::test]
    async fn workspace_snapshot_models_section_codex_app() {
        let store = test_store().await;
        let default = valid_dir();

        // 第①层：实时闭包非空 → 整表接管（target=Some(id)）。
        let ctx = ModelsContext {
            backend: Arc::new(TestBackend(Some("glm-5.1".into()))),
            official: imagent_core::OfficialModels {
                claude: vec![],
                codex: vec!["gpt-5-codex".into()],
            },
            list_models: Some(Arc::new(|| vec!["glm-5.1".into(), "gpt-5.3".into()])),
        };
        let codex = crate::models::CodexModels {
            cli_default: Some("gpt-5-codex".into()),
            catalog: vec!["gpt-5-codex".into()],
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &[],
            &CliSource::Codex(codex.clone()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        let models = &snap["models"];
        assert_eq!(models["current"], "glm-5.1", "current = backend.model()");
        assert_eq!(
            models["cliDefault"], "gpt-5-codex",
            "cliDefault 取 codex config"
        );
        let opts = models["options"].as_array().unwrap();
        assert_eq!(
            opts.iter()
                .map(|o| (o["label"].as_str().unwrap(), o["target"].as_str().unwrap()))
                .collect::<Vec<_>>(),
            vec![("glm-5.1", "glm-5.1"), ("gpt-5.3", "gpt-5.3")],
            "实时层短路（catalog 不出），label=target=id：{opts:?}"
        );

        // 第①层空回（失败降级形态）→ official.codex 接管，target null。
        let ctx_empty = ModelsContext {
            backend: Arc::new(TestBackend(None)),
            official: imagent_core::OfficialModels {
                claude: vec![],
                codex: vec!["gpt-5-codex".into(), "gpt-5.1-codex-mini".into()],
            },
            list_models: Some(Arc::new(Vec::new)),
        };
        let codex_empty = crate::models::CodexModels::default();
        let frames = run_action_with(
            &store,
            &default,
            &ctx_empty,
            &[],
            &CliSource::Codex(codex_empty),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        let opts = snap["models"]["options"].as_array().unwrap();
        assert_eq!(opts.len(), 2, "实时空 → 官方层接管：{opts:?}");
        assert!(
            opts.iter().all(|o| o["target"].is_null()),
            "官方层 target 恒 null：{opts:?}"
        );
    }

    /// v1.36 backends 段组装（任务验收项）：装配注入引擎名单后快照带
    /// `backends{current, options[]}`——current 恒 = 首位 default（未设
    /// `backend:<conv>` KV 的会话实际引擎），options 保序全名单；空名单 →
    /// 整段缺席（旧形态字节不变）。与 models 段同帧并存互不干扰（两段
    /// 数据源解耦：models 走 CLI/官方链，backends 纯名单直传）。
    #[tokio::test]
    async fn workspace_snapshot_backends_section() {
        let store = test_store().await;
        let default = valid_dir();

        // 注入名单：default 在首位 + extras 保序（main 装配形态）。
        let names = ["claude-cli".to_string(), "codex-app".to_string()];
        let frames = run_action_with(
            &store,
            &default,
            &empty_models(),
            &names,
            &CliSource::Claude(CliModels::default()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert_eq!(snap["machine"], TEST_MACHINE, "快照帧带本机 machine");
        let backends = &snap["backends"];
        assert_eq!(backends["current"], "claude-cli", "current = 首位 default");
        assert_eq!(
            backends["options"].as_array().map(Vec::len),
            Some(2),
            "options = 全注册表名单"
        );
        assert_eq!(backends["options"][0], "claude-cli");
        assert_eq!(backends["options"][1], "codex-app");

        // 与 models 段并存：两段各自独立成形（官方回退非空 + 名单非空）。
        let ctx = ModelsContext {
            backend: Arc::new(TestBackend(Some("glm-4.6".into()))),
            official: imagent_core::OfficialModels {
                claude: vec!["sonnet".into()],
                codex: vec![],
            },
            list_models: None,
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &names,
            &CliSource::Claude(CliModels::default()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert_eq!(
            snap["models"]["current"], "glm-4.6",
            "models 段不受名单影响"
        );
        assert_eq!(
            snap["backends"]["current"], "claude-cli",
            "backends 段独立成形"
        );

        // 空名单 → 整段缺席（未注入名单的装配形态，既有网关零感知）。
        let frames = run_action(&store, &default, InboundAction::WorkspaceList).await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert!(
            snap.get("backends").is_none(),
            "空名单整段缺席（契约）：{snap}"
        );
    }

    /// conv_workdir_set 校验链（任务说明验收项）：非绝对路径 / 目录不存在 /
    /// 过宽目录（/、home 根）→ error 帧 code=workspace_invalid 且
    /// `workdir:<conv>` 未写入 + 照常回快照（快照不变）。
    #[tokio::test]
    async fn conv_workdir_set_validation_chain_rejects() {
        let store = test_store().await;
        let default = valid_dir();
        let home = std::env::var("HOME").expect("测试环境应有 HOME");
        for bad in ["relative/x", "/definitely/not/exist/dir", "/", &home] {
            let frames = run_action(
                &store,
                &default,
                InboundAction::ConvWorkdirSet {
                    conv: "web:work".into(),
                    path: bad.to_string(),
                },
            )
            .await;
            let err = frames
                .iter()
                .find(|f| f["type"] == "error")
                .unwrap_or_else(|| panic!("{bad} 应回 error 帧：{frames:?}"));
            assert_eq!(err["code"], WORKSPACE_ERROR_CODE, "{bad}：{err}");
            assert_eq!(
                err["machine"], TEST_MACHINE,
                "{bad}：error 帧带本机 machine"
            );
            assert!(
                err["message"].as_str().is_some_and(|m| !m.is_empty()),
                "message 须为非空人话：{err}"
            );
            // 快照照常回（SPA 单一数据来源），但 workdir KV 未写入。
            assert!(
                frames.iter().any(|f| f["type"] == "workspaces"),
                "{bad} 失败也应回快照：{frames:?}"
            );
            assert!(
                store
                    .get_config(&workdir_key("web:work"))
                    .await
                    .unwrap()
                    .is_none(),
                "{bad} 不得写入 workdir:<conv>"
            );
            // conv_workdir 增量帧不出现（校验失败）。
            assert!(
                !frames.iter().any(|f| f["type"] == "conv_workdir"),
                "{bad} 校验失败不得推增量帧"
            );
        }
    }

    /// conv_workdir_set 成功链（任务说明验收项）：写 `workdir:<conv>`（与
    /// /cd 同键）；命中空间 path 时 bump lastUsedAt；额外推 conv_workdir
    /// 增量帧 + workspaces 快照（快照含 local: conv、含 legacy 裸路径值的
    /// 兼容读）。
    #[tokio::test]
    async fn conv_workdir_set_success_writes_bumps_and_replies() {
        let store = test_store().await;
        let default = valid_dir();
        let dir = valid_dir();
        // 种子：一个新格式空间（path 命中 dir，无 lastUsedAt）+ 一个旧格式
        // 裸路径空间（存量部署兼容读）+ 一条 local: conv 的 workdir（/cd 写）。
        store
            .set_config(
                &workspace_key("proj"),
                &WorkspaceRecord::new(dir.to_string_lossy()).encode(),
            )
            .await
            .unwrap();
        store
            .set_config(&workspace_key("legacy"), "/tmp/imagent-legacy-ws")
            .await
            .unwrap();
        store
            .set_config(&workdir_key("local:work"), "/tmp/imagent-local-ws")
            .await
            .unwrap();

        let frames = run_action(
            &store,
            &default,
            InboundAction::ConvWorkdirSet {
                conv: "local:work".into(),
                path: dir.to_string_lossy().into_owned(),
            },
        )
        .await;

        // KV：与 /cd 同键写入。
        assert_eq!(
            store
                .get_config(&workdir_key("local:work"))
                .await
                .unwrap()
                .as_deref(),
            Some(dir.to_string_lossy().as_ref()),
            "写 workdir:<conv>（裸路径，与 /cd 同形态）"
        );
        // bump：proj 的 lastUsedAt 出现。
        let bumped = WorkspaceRecord::decode(
            &store
                .get_config(&workspace_key("proj"))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert!(bumped.last_used_at.is_some(), "命中空间 path 须 bump");
        // 出站：增量帧 + 快照（均带 machine，v1.1 出站帧必带——SPA 按其
        // 归属机器）。
        let delta = frames.iter().find(|f| f["type"] == "conv_workdir").unwrap();
        assert_eq!(delta["convId"], "local:work");
        assert_eq!(delta["machine"], TEST_MACHINE, "增量帧带本机 machine");
        assert_eq!(delta["workdir"], dir.to_string_lossy().as_ref());
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert_eq!(snap["machine"], TEST_MACHINE, "快照帧带本机 machine");
        assert_eq!(snap["default"], default.to_string_lossy().as_ref());
        // 快照 workspaces：name 稳定序 + legacy 兼容读（裸路径 + lastUsedAt 缺席）。
        let ws = snap["workspaces"].as_array().unwrap();
        assert_eq!(ws.len(), 2);
        assert_eq!(ws[0]["name"], "legacy", "name 稳定序（legacy < proj）");
        assert!(
            ws[0].get("lastUsedAt").is_none(),
            "旧值读出 lastUsedAt 缺席"
        );
        assert_eq!(ws[0]["path"], "/tmp/imagent-legacy-ws");
        assert_eq!(ws[1]["name"], "proj");
        assert!(ws[1]["lastUsedAt"].is_u64(), "bump 后快照携带 lastUsedAt");
        // 快照 convs：含 local: 会话。
        assert_eq!(snap["convs"]["local:work"], dir.to_string_lossy().as_ref());
    }

    /// workspace_save / remove / list：非法 name（空白/超长）与非法 path →
    /// error 帧；合法保存落库新 JSON 格式；remove 未命中幂等（仅快照，无
    /// error）；list 仅回快照。每帧必有快照。
    #[tokio::test]
    async fn workspace_save_remove_list_flow() {
        let store = test_store().await;
        let default = valid_dir();
        let dir = valid_dir();

        // 非法 name：空白 / 超 32 char。
        for bad_name in ["   ", &"x".repeat(33)] {
            let frames = run_action(
                &store,
                &default,
                InboundAction::WorkspaceSave {
                    name: bad_name.to_string(),
                    path: dir.to_string_lossy().into_owned(),
                },
            )
            .await;
            let err = frames.iter().find(|f| f["type"] == "error").unwrap();
            assert_eq!(err["code"], WORKSPACE_ERROR_CODE);
            assert!(
                store
                    .list_config(WORKSPACE_PREFIX)
                    .await
                    .unwrap()
                    .is_empty(),
                "非法 name 不得落库"
            );
        }

        // 合法保存（trim 生效：` proj ` → `proj`）。
        let frames = run_action(
            &store,
            &default,
            InboundAction::WorkspaceSave {
                name: " proj ".into(),
                path: dir.to_string_lossy().into_owned(),
            },
        )
        .await;
        assert!(
            !frames.iter().any(|f| f["type"] == "error"),
            "合法保存不应有 error：{frames:?}"
        );
        let raw = store
            .get_config(&workspace_key("proj"))
            .await
            .unwrap()
            .unwrap();
        let rec = WorkspaceRecord::decode(&raw).unwrap();
        assert_eq!(rec.path, dir.to_string_lossy().as_ref());
        assert_eq!(rec.last_used_at, None, "刚保存 lastUsedAt 缺席");
        assert!(
            frames.iter().any(|f| f["type"] == "workspaces"),
            "每帧回快照"
        );

        // remove：命中删除；再次 remove（未命中）幂等——只回快照无 error。
        let frames = run_action(
            &store,
            &default,
            InboundAction::WorkspaceRemove {
                name: "proj".into(),
            },
        )
        .await;
        assert!(!frames.iter().any(|f| f["type"] == "error"));
        assert!(store
            .get_config(&workspace_key("proj"))
            .await
            .unwrap()
            .is_none());
        let frames = run_action(
            &store,
            &default,
            InboundAction::WorkspaceRemove {
                name: "proj".into(),
            },
        )
        .await;
        assert!(
            !frames.iter().any(|f| f["type"] == "error"),
            "未命中 remove 幂等：{frames:?}"
        );
        assert!(frames.iter().any(|f| f["type"] == "workspaces"));

        // list：空表也回快照（default + 空集合）。
        let frames = run_action(&store, &default, InboundAction::WorkspaceList).await;
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["type"], "workspaces");
        assert_eq!(frames[0]["workspaces"].as_array().unwrap().len(), 0);
    }

    // ---- v1.41.3 conv_delete（workspace 泵分支直测：三处删除 + busy 拒绝；
    // store 层 delete_outbound_conv 单测见 imagent-store，/rm 命令见 dispatch
    // tests，SPA 侧 reducer/长按交互见 web-ui vitest）----

    /// conv_delete 测试夹具：种子 web:gone（sessions 行 + 2 条 outbound +
    /// 卡片缓存）与无关 conv web:keep（同样三处），返回 (cards, probe 槽)。
    async fn seed_conv_delete_fixture(
        store: &Store,
    ) -> (Arc<Mutex<CardCache>>, Arc<Mutex<Option<RoundProbe>>>) {
        seed_session(store, "web:gone", None, Some("幽灵会话")).await;
        store
            .append_outbound("web:gone", "text", r#"{"text":"旧消息","at":1}"#)
            .await
            .unwrap();
        store
            .append_outbound("web:gone", "text", r#"{"text":"旧消息2","at":2}"#)
            .await
            .unwrap();
        seed_session(store, "web:keep", None, Some("无关会话")).await;
        store
            .append_outbound("web:keep", "text", r#"{"text":"保留","at":3}"#)
            .await
            .unwrap();
        let cards = Arc::new(Mutex::new(CardCache::default()));
        {
            let mut cache = lock_or_recover(&cards);
            cache.upsert(
                "web:gone",
                "web-card-1",
                CardPayload::from_card(&v18_card("旧卡", CardTerminal::Done)),
            );
            cache.upsert(
                "web:keep",
                "web-card-2",
                CardPayload::from_card(&v18_card("保留卡", CardTerminal::Done)),
            );
        }
        let probe: Arc<Mutex<Option<RoundProbe>>> = Arc::new(Mutex::new(None));
        (cards, probe)
    }

    /// conv_delete 成功路径（任务验收项）：三处全清 + 回执文本帧（落
    /// web:default）+ 快照；无关 conv 三处不受牵连。
    #[tokio::test]
    async fn conv_delete_removes_three_stores_and_replies() {
        let store = test_store().await;
        let default = valid_dir();
        let (cards, probe) = seed_conv_delete_fixture(&store).await;

        let frames = run_action_with_probe(
            &store,
            &default,
            &empty_models(),
            &[],
            &CliSource::Claude(CliModels::default()),
            InboundAction::ConvDelete {
                conv: "web:gone".into(),
            },
            cards.clone(),
            probe,
        )
        .await;

        // 无 error 帧；回执文本帧落 web:default + workspaces 快照收尾。
        assert!(
            !frames.iter().any(|f| f["type"] == "error"),
            "成功删除不应有 error：{frames:?}"
        );
        let receipt = frames
            .iter()
            .find(|f| f["type"] == "text")
            .expect("应回执文本帧");
        assert_eq!(receipt["convId"], WEB_DEFAULT_CONV);
        assert_eq!(receipt["text"], "已删除会话 web:gone");
        assert_eq!(receipt["machine"], TEST_MACHINE);
        assert!(
            frames.iter().any(|f| f["type"] == "workspaces"),
            "每帧回快照"
        );

        // 三处删除断言（store 两处 + 卡片缓存）。
        assert!(
            store.get_session("web:gone").await.unwrap().is_none(),
            "sessions 行应删除"
        );
        let gone = store
            .list_outbound_since("web:gone", 0, OUTBOUND_RETAIN)
            .await
            .unwrap();
        assert!(gone.rows.is_empty(), "outbound_log web:gone 应全删");
        let keep = store
            .list_outbound_since("web:keep", 0, OUTBOUND_RETAIN)
            .await
            .unwrap();
        assert_eq!(keep.rows.len(), 1, "无关 conv outbound 不受牵连");
        assert!(
            store.get_session("web:keep").await.unwrap().is_some(),
            "无关 conv sessions 行不动"
        );
        // 卡片缓存断言（临界区即取即放——guard 不得跨下方 await）。
        {
            let cache = lock_or_recover(&cards);
            assert!(!cache.entries.contains_key("web:gone"), "卡片缓存应移除");
            assert!(cache.entries.contains_key("web:keep"), "无关 conv 卡片不动");
        }

        // 回执落盘（history 重放可见）：web:default 新增一条 text 行。
        let receipt_rows = store
            .list_outbound_since(WEB_DEFAULT_CONV, 0, OUTBOUND_RETAIN)
            .await
            .unwrap();
        assert!(
            receipt_rows
                .rows
                .iter()
                .any(|r| r.kind == "text" && r.payload.contains("已删除会话 web:gone")),
            "回执应落 outbound_log（history 重放可见）"
        );
    }

    /// conv_delete busy 拒绝（任务验收项）：探针报活跃轮 → conv_busy error
    /// 帧 + 三处原样（不删）+ 快照照回（SPA 本地先行删除由快照带回归位）。
    #[tokio::test]
    async fn conv_delete_busy_rejected_with_error_frame() {
        let store = test_store().await;
        let default = valid_dir();
        let (cards, probe_slot) = seed_conv_delete_fixture(&store).await;
        // 探针：恒报「有在飞轮」。
        let busy_probe: RoundProbe = Arc::new(|conv: String| {
            Box::pin(async move {
                let _ = conv;
                true
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        });
        *lock_or_recover(&probe_slot) = Some(busy_probe);

        let frames = run_action_with_probe(
            &store,
            &default,
            &empty_models(),
            &[],
            &CliSource::Claude(CliModels::default()),
            InboundAction::ConvDelete {
                conv: "web:gone".into(),
            },
            cards.clone(),
            probe_slot,
        )
        .await;

        let err = frames
            .iter()
            .find(|f| f["type"] == "error")
            .expect("busy 应回 error 帧");
        assert_eq!(err["code"], CONV_BUSY_CODE);
        assert_eq!(err["message"], "该会话有进行中的任务，请先 /stop");
        assert!(
            !frames.iter().any(|f| f["type"] == "text"),
            "拒绝不回执文本"
        );
        assert!(
            frames.iter().any(|f| f["type"] == "workspaces"),
            "快照照回（SPA 收敛）"
        );

        // 三处原样。
        assert!(store.get_session("web:gone").await.unwrap().is_some());
        let gone = store
            .list_outbound_since("web:gone", 0, OUTBOUND_RETAIN)
            .await
            .unwrap();
        assert_eq!(gone.rows.len(), 2);
        assert!(lock_or_recover(&cards).entries.contains_key("web:gone"));
    }

    // ---- v1.7 媒体上行泵（process_media_message 直测：临时媒体目录 + 双通道
    // 注入，不经网络；端到端 enc 路径与 message 帧同链无需重复覆盖）----

    use crate::MediaPayload;
    use imagent_store::SessionRow;

    /// 每测试独立的临时媒体目录（pid+nanos 防并行互踩）。
    fn media_dir() -> PathBuf {
        std::env::temp_dir().join(format!(
            "imagent-web-media-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn media_b64(bytes: &[u8]) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    /// 构造一条媒体动作（text 缺省纯图形态）。
    fn media_act(name: &str, mime: &str, b64: &str) -> InboundAction {
        InboundAction::MediaMessage {
            conv: "web:work".into(),
            text: None,
            media: MediaPayload {
                name: name.into(),
                mime: mime.into(),
                b64: b64.into(),
            },
            client_id: None,
        }
    }

    /// 处理一条媒体动作，取回出站帧（解析为 Value）与投递的入站消息。
    async fn run_media(
        media_dir: &Path,
        act: InboundAction,
    ) -> (Vec<serde_json::Value>, Vec<InboundMessage>) {
        let (outbound_tx, mut outbound_rx) = mpsc::channel::<String>(32);
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<InboundMessage>(8);
        process_media_message(TEST_MACHINE, media_dir, act, &inbound_tx, &outbound_tx).await;
        let mut frames = Vec::new();
        while let Ok(json) = outbound_rx.try_recv() {
            frames.push(serde_json::from_str(&json).unwrap());
        }
        let mut msgs = Vec::new();
        while let Ok(m) = inbound_rx.try_recv() {
            msgs.push(m);
        }
        (frames, msgs)
    }

    /// 媒体上行正例（任务验收项）：image/png 合法 → 落盘（路径模板
    /// `up-<unix_ms>-<安全化name>`、0600、内容一致）+ InboundMessage 断言
    /// （media 引用落盘路径、kind 载 mime、text 非空才 Some）。无 error 帧。
    #[tokio::test]
    async fn media_message_persists_and_delivers() {
        let dir = media_dir();
        let bytes = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
        let (frames, msgs) = run_media(
            &dir,
            InboundAction::MediaMessage {
                conv: "web:work".into(),
                text: Some("看这张图".into()),
                media: MediaPayload {
                    name: "shot.png".into(),
                    mime: "image/png".into(),
                    b64: media_b64(&bytes),
                },
                client_id: None,
            },
        )
        .await;
        assert!(frames.is_empty(), "成功路径无出站帧：{frames:?}");
        assert_eq!(msgs.len(), 1);
        let m = &msgs[0];
        assert_eq!(m.conv_id, ConvId("web:work".into()));
        assert_eq!(m.client_id, None, "帧无 clientId → None");
        assert_eq!(m.text.as_deref(), Some("看这张图"));
        assert_eq!(m.media.len(), 1);
        assert_eq!(m.media[0].kind, "image/png");
        let path = Path::new(&m.media[0].url);
        assert!(path.is_file(), "媒体须落盘：{}", path.display());
        let fname = path.file_name().unwrap().to_str().unwrap();
        assert!(
            fname.starts_with("up-") && fname.ends_with("-shot.png"),
            "路径模板 up-<unix_ms>-<name>：{fname}"
        );
        assert_eq!(
            std::fs::read(path).unwrap(),
            bytes,
            "落盘内容与解码字节一致"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "媒体文件 0600");
        }

        // 纯图：text 空串 → None（契约：非空才 Some）。
        let (frames, msgs) = run_media(
            &dir,
            InboundAction::MediaMessage {
                conv: "web:work".into(),
                text: Some(String::new()),
                media: MediaPayload {
                    name: "shot2.png".into(),
                    mime: "image/png".into(),
                    b64: media_b64(&bytes),
                },
                client_id: None,
            },
        )
        .await;
        assert!(frames.is_empty());
        assert_eq!(msgs[0].text, None, "空串说明归一为 None");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// v1.44 媒体消息的 `received` 回执：带 clientId 的动作在合成消息进入
    /// inbound channel 之后，出站恰一帧 ack（字节级），且 client_id 随
    /// InboundMessage 带入；不带 clientId 的动作无任何出站帧（旧 SPA 如旧）。
    #[tokio::test]
    async fn media_message_received_ack_after_inbound_enqueue() {
        let dir = media_dir();
        let bytes = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
        let (frames, msgs) = run_media(
            &dir,
            InboundAction::MediaMessage {
                conv: "web:s-1".into(),
                text: Some("看图".into()),
                media: MediaPayload {
                    name: "shot.png".into(),
                    mime: "image/png".into(),
                    b64: media_b64(&bytes),
                },
                client_id: Some("m_img00001".into()),
            },
        )
        .await;
        assert_eq!(msgs.len(), 1, "合成消息进入入站 channel");
        assert_eq!(msgs[0].client_id.as_deref(), Some("m_img00001"));
        assert_eq!(frames.len(), 1, "恰一帧 received ack：{frames:?}");
        assert_eq!(frames[0]["type"], "ack");
        assert_eq!(frames[0]["clientId"], "m_img00001");
        assert_eq!(frames[0]["convId"], "web:s-1");
        assert_eq!(frames[0]["status"], "received");
        assert_eq!(frames[0]["machine"], TEST_MACHINE);
        assert!(
            frames[0].get("reason").is_none() && frames[0].get("message").is_none(),
            "received 不带 reason / message"
        );

        // 不带 clientId：无出站帧。
        let (frames, msgs) =
            run_media(&dir, media_act("b.png", "image/png", &media_b64(&bytes))).await;
        assert!(frames.is_empty(), "无 clientId 不发回执：{frames:?}");
        assert_eq!(msgs[0].client_id, None);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// v1.44 入站 channel 打满：媒体落盘后合成消息等 1s 被丢弃，**不得发
    /// received**（与 client 层纯文本消息同一纪律——回执只在真正进入 channel
    /// 之后发）。1s 是被测代码的有界背压常量。
    #[tokio::test]
    async fn media_message_no_received_ack_when_inbound_full() {
        let dir = media_dir();
        let bytes = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
        let (outbound_tx, mut outbound_rx) = mpsc::channel::<String>(32);
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<InboundMessage>(1);
        // 占满唯一的槽位。
        inbound_tx
            .send(crate::synth_message(
                "web:x".into(),
                "占位".into(),
                None,
                None,
            ))
            .await
            .unwrap();
        let act = InboundAction::MediaMessage {
            conv: "web:s-1".into(),
            text: None,
            media: MediaPayload {
                name: "shot.png".into(),
                mime: "image/png".into(),
                b64: media_b64(&bytes),
            },
            client_id: Some("m_img00002".into()),
        };
        process_media_message(TEST_MACHINE, &dir, act, &inbound_tx, &outbound_tx).await;
        let mut frames = Vec::new();
        while let Ok(json) = outbound_rx.try_recv() {
            frames.push(serde_json::from_str::<serde_json::Value>(&json).unwrap());
        }
        assert!(
            frames.is_empty(),
            "没进 channel：不得发 received：{frames:?}"
        );
        let m = inbound_rx.try_recv().expect("占位消息仍在");
        assert_eq!(m.text.as_deref(), Some("占位"));
        assert!(
            inbound_rx.try_recv().is_err(),
            "被丢弃的合成消息不在 channel"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 媒体上行反例（任务验收项）：非 image/* mime / 坏 b64 / 超 8MB → 对应
    /// error 帧（media_invalid / media_too_large，后者 message 为契约原文），
    /// 不投递消息、不落盘。边界：恰好 8MB（= 上限）放行。
    #[tokio::test]
    async fn media_message_rejects_invalid() {
        let dir = media_dir();
        // 非 image/* mime。
        let (frames, msgs) =
            run_media(&dir, media_act("clip.mp4", "video/mp4", &media_b64(b"x"))).await;
        let err = frames
            .iter()
            .find(|f| f["type"] == "error")
            .unwrap_or_else(|| panic!("非 image mime 应回 error 帧：{frames:?}"));
        assert_eq!(err["code"], MEDIA_INVALID_CODE);
        assert_eq!(err["machine"], TEST_MACHINE, "error 帧带本机 machine");
        assert!(msgs.is_empty(), "不投递消息");

        // 坏 b64。
        let (frames, msgs) =
            run_media(&dir, media_act("a.png", "image/png", "!!!not-base64!!!")).await;
        assert_eq!(frames[0]["code"], MEDIA_INVALID_CODE, "{frames:?}");
        assert!(msgs.is_empty());

        // 超 8MB（上限 +1 字节）：契约原文 message。
        let oversized = media_b64(&vec![0u8; MEDIA_MAX_BYTES + 1]);
        let (frames, msgs) = run_media(&dir, media_act("big.png", "image/png", &oversized)).await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], MEDIA_TOO_LARGE_CODE);
        assert_eq!(err["message"], "图片超过 8MB 上限", "契约原文 message");
        assert!(msgs.is_empty());

        // 失败路径不落盘任何文件（目录尚未创建）。
        assert!(
            std::fs::read_dir(&dir)
                .map(|mut it| it.next().is_none())
                .unwrap_or(true),
            "校验失败不得落盘"
        );

        // 边界：恰好 8MB（≤ 上限）放行。
        let exact = media_b64(&vec![0u8; MEDIA_MAX_BYTES]);
        let (frames, msgs) = run_media(&dir, media_act("exact.png", "image/png", &exact)).await;
        assert!(frames.is_empty(), "恰 8MB 不超限：{frames:?}");
        assert_eq!(msgs.len(), 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// media.name 安全化：非 [A-Za-z0-9._-] 替换 `_`（`/` 被替换——路径穿越
    /// 不可达）；≤64 字符按码点截断。
    #[test]
    fn sanitize_media_name_rules() {
        assert_eq!(sanitize_media_name("shot.png"), "shot.png");
        assert_eq!(sanitize_media_name("截 图 v1★.png"), "____v1_.png");
        let trav = sanitize_media_name("../../etc/passwd.png");
        assert!(!trav.contains('/'), "路径分隔符被替换：{trav}");
        assert_eq!(trav, ".._.._etc_passwd.png");
        assert_eq!(sanitize_media_name(&"a".repeat(70)), "a".repeat(64));
        assert_eq!(
            sanitize_media_name(&"中".repeat(80)),
            "_".repeat(64),
            "非 ASCII 按码点 1:1 替换后截 64"
        );
    }

    // ---- v1.40 ASR 泵（process_asr_request 直测：mock whisper 可执行脚本
    // 注入 + 临时目录观察落盘/清理，不经网络；端到端路径见
    // tests/web_loopback.rs 的 asr e2e 回环用例）----

    /// ASR 测试的临时目录（唯一路径：pid + 计数器，STORE_SEQ 同款纪律）。
    fn asr_tmp_dir() -> PathBuf {
        let n = STORE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let d =
            std::env::temp_dir().join(format!("imagent-web-asr-tmp-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// 写一个可执行 mock 脚本（chmod +x）返回路径——whisper_bin 注入点。
    /// POSIX sh：`for last` 取最后一个位置参数（= `-f <wav>` 的 wav 路径，
    /// 泵把 `-f` 放最后）。
    fn write_mock_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }

    /// 处理一条 ASR 动作并取回全部出站帧（解析为 Value 便于断言）。
    async fn run_asr(
        tmp_dir: &Path,
        asr: &AsrContext,
        act: InboundAction,
    ) -> Vec<serde_json::Value> {
        let (tx, mut rx) = mpsc::channel::<String>(32);
        process_asr_request(TEST_MACHINE, asr, tmp_dir, act, &tx).await;
        let mut out = Vec::new();
        while let Ok(json) = rx.try_recv() {
            out.push(serde_json::from_str(&json).unwrap());
        }
        out
    }

    /// 目录是否无临时 WAV（临时文件清理断言用——只看 asr-*.wav，mock 脚本
    /// 同目录共存不计）。
    fn dir_is_empty(dir: &Path) -> bool {
        std::fs::read_dir(dir)
            .map(|mut it| {
                it.all(|e| {
                    let n = e.unwrap().file_name().to_string_lossy().into_owned();
                    !(n.starts_with("asr-") && n.ends_with(".wav"))
                })
            })
            .unwrap_or(true)
    }

    /// mock whisper 全链（任务验收项）：帧入 → b64 解码 → 写临时 WAV（mock
    /// 脚本校验文件存在非空）→ spawn → asr_result 出——断言多行合并单行
    /// 空格拼接、durationMs>0、带 machine、恰 5 键；临时文件 finally 删除
    ///（目录空）。
    #[tokio::test]
    async fn asr_request_full_chain_with_mock_whisper() {
        let dir = asr_tmp_dir();
        let bin = write_mock_script(
            &dir,
            "whisper-ok",
            "# 校验 -f 的 wav 存在且非空（最后位置参数）\nfor last; do :; done\ntest -s \"$last\" || exit 3\nprintf '你好 世界\\n第二行\\n'\n",
        );
        let asr = AsrContext {
            bin: Some(bin.to_string_lossy().into_owned()),
            model: Some("/fake/ggml-medium.bin".into()),
        };
        let act = InboundAction::AsrRequest {
            audio: media_b64(b"RIFF....WAVEfmt fake-bytes"),
            duration_ms: 3210,
        };
        let frames = run_asr(&dir, &asr, act).await;
        let result = frames
            .iter()
            .find(|f| f["type"] == "asr_result")
            .unwrap_or_else(|| panic!("应回 asr_result 帧：{frames:?}"));
        assert_eq!(result["machine"], TEST_MACHINE, "出站帧带本机 machine");
        assert_eq!(
            result["text"], "你好 世界 第二行",
            "stdout 多行合并单行空格拼接（whisper 分段换行）"
        );
        let ms = result["durationMs"].as_u64().unwrap();
        assert!(ms > 0, "durationMs > 0（spawn+读 stdout 至少毫秒级）：{ms}");
        assert_eq!(
            result.as_object().map(|m| m.len()),
            Some(5),
            "恰好 5 键（v/type/machine/text/durationMs）"
        );
        // 临时文件 finally 删除（目录只剩 mock 脚本？——脚本也在同目录会被
        // 误判。脚本写在 dir 下但非 asr-*.wav；用条目名断言更准）。
        let leftovers: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("asr-") && n.ends_with(".wav"))
            .collect();
        assert!(leftovers.is_empty(), "临时 WAV 已删除：{leftovers:?}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 未配置（bin/model 任一 None 或空白串）→ asr_unconfigured，不出进程
    ///（mock 脚本不被执行——若执行会 exit 0 产生 asr_result，断言可区分）。
    #[tokio::test]
    async fn asr_request_unconfigured_replies_error() {
        let dir = asr_tmp_dir();
        let bin = write_mock_script(&dir, "whisper-should-not-run", "printf 'SHOULD NOT RUN'\n");
        let bin_s = bin.to_string_lossy().into_owned();
        for asr in [
            AsrContext::default(),
            AsrContext {
                bin: Some(bin_s.clone()),
                model: None,
            },
            AsrContext {
                bin: None,
                model: Some("/fake/model.bin".into()),
            },
            AsrContext {
                bin: Some("  ".into()),
                model: Some("/fake/model.bin".into()),
            },
        ] {
            let frames = run_asr(
                &dir,
                &asr,
                InboundAction::AsrRequest {
                    audio: media_b64(b"x"),
                    duration_ms: 0,
                },
            )
            .await;
            let err = frames
                .iter()
                .find(|f| f["type"] == "error")
                .unwrap_or_else(|| panic!("未配置应回 error 帧：{frames:?}"));
            assert_eq!(err["code"], ASR_UNCONFIGURED_CODE, "{frames:?}");
            assert_eq!(err["machine"], TEST_MACHINE);
            assert!(frames.len() == 1, "只回 error 不回结果帧：{frames:?}");
        }
        assert!(dir_is_empty(&dir), "未配置不出进程不落盘");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 坏 b64 → asr_invalid；解码后 >8MB（复用 media 上限）→ asr_too_large
    ///（契约原文 message）；两者均不写临时文件不 spawn。
    #[tokio::test]
    async fn asr_request_bad_b64_and_oversized() {
        let dir = asr_tmp_dir();
        let asr = AsrContext {
            bin: Some("/nonexistent/whisper-cli".into()),
            model: Some("/fake/model.bin".into()),
        };
        // 坏 b64（非法字符集）。
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: "!!!not-base64!!!".into(),
                duration_ms: 0,
            },
        )
        .await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], ASR_INVALID_CODE, "{frames:?}");
        assert!(frames.len() == 1);
        // 超 8MB（上限 +1 字节）：契约原文 message。
        let oversized = media_b64(&vec![0u8; MEDIA_MAX_BYTES + 1]);
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: oversized,
                duration_ms: 0,
            },
        )
        .await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], ASR_TOO_LARGE_CODE, "{frames:?}");
        assert_eq!(err["message"], "录音超过 8MB 上限", "契约原文 message");
        assert!(frames.len() == 1);
        assert!(dir_is_empty(&dir), "校验失败不落盘");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// whisper 失败（退出码非 0 / 二进制不存在）→ asr_failed 带人话原因；
    /// 空文本也算成功（契约：text=""，SPA 端提示「没听清」）；失败路径同样
    /// 删临时文件。
    #[tokio::test]
    async fn asr_request_whisper_failure_and_empty_text() {
        let dir = asr_tmp_dir();
        // 退出码 1：stderr 尾部进 message。
        let bin = write_mock_script(
            &dir,
            "whisper-fail",
            "echo 'model load failed' >&2\nexit 1\n",
        );
        let asr = AsrContext {
            bin: Some(bin.to_string_lossy().into_owned()),
            model: Some("/fake/model.bin".into()),
        };
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: media_b64(b"RIFF...."),
                duration_ms: 0,
            },
        )
        .await;
        let err = frames
            .iter()
            .find(|f| f["type"] == "error")
            .unwrap_or_else(|| panic!("非零退出应回 error 帧：{frames:?}"));
        assert_eq!(err["code"], ASR_FAILED_CODE, "{frames:?}");
        assert!(
            err["message"].as_str().unwrap().contains("退出码 1"),
            "message 带退出码：{}",
            err["message"]
        );
        assert!(
            err["message"]
                .as_str()
                .unwrap()
                .contains("model load failed"),
            "message 带 stderr 尾部：{}",
            err["message"]
        );
        assert!(frames.len() == 1, "失败不回 asr_result：{frames:?}");

        // 二进制不存在 → asr_failed（提示配置 whisper_bin）。
        let asr = AsrContext {
            bin: Some("/nonexistent/whisper-cli-xyz".into()),
            model: Some("/fake/model.bin".into()),
        };
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: media_b64(b"RIFF...."),
                duration_ms: 0,
            },
        )
        .await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], ASR_FAILED_CODE, "{frames:?}");
        assert!(
            err["message"]
                .as_str()
                .unwrap()
                .contains("whisper-cli 不存在"),
            "message 提示可操作方向：{}",
            err["message"]
        );

        // 退出码 0 + 空 stdout → 成功帧 text=""。
        let bin = write_mock_script(&dir, "whisper-silent", "true\n");
        let asr = AsrContext {
            bin: Some(bin.to_string_lossy().into_owned()),
            model: Some("/fake/model.bin".into()),
        };
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: media_b64(b"RIFF...."),
                duration_ms: 0,
            },
        )
        .await;
        let result = frames
            .iter()
            .find(|f| f["type"] == "asr_result")
            .unwrap_or_else(|| panic!("空文本也算成功：{frames:?}"));
        assert_eq!(result["text"], "", "空文本 = 成功帧（SPA 提示没听清）");
        assert!(result["durationMs"].as_u64().is_some_and(|n| n > 0));

        assert!(dir_is_empty(&dir), "成功/失败路径临时文件均已删除");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 快照 asr 能力位（任务验收项）：AsrContext 可用（bin+model 皆配置）→
    /// 快照带 `"asr":true`；未配置 → 整段缺席（既有快照形态字节不变）。
    #[tokio::test]
    async fn workspace_snapshot_asr_flag() {
        let store = test_store().await;
        let default = valid_dir();
        let run = |asr_enabled: bool| {
            let store = store.clone();
            let default = default.clone();
            async move {
                let (tx, mut rx) = mpsc::channel::<String>(32);
                handle_workspace_action(
                    TEST_MACHINE,
                    &store,
                    &default,
                    &empty_models(),
                    &[],
                    &CliSource::Claude(CliModels::default()),
                    &disabled_titles(&store),
                    asr_enabled,
                    // v1.41.3：asr 位测试不涉删除——空缓存 + 无探针槽位。
                    &Arc::new(Mutex::new(CardCache::default())),
                    &Arc::new(Mutex::new(None)),
                    InboundAction::WorkspaceList,
                    &tx,
                )
                .await;
                let mut out = Vec::new();
                while let Ok(json) = rx.try_recv() {
                    out.push(serde_json::from_str::<serde_json::Value>(&json).unwrap());
                }
                out
            }
        };
        // 已配置：快照带 asr:true。
        let frames = run(true).await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert_eq!(snap["asr"], true, "已配置 → asr:true：{snap}");

        // 未配置：整段缺席（既有形态）。
        let frames = run(false).await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert!(snap.get("asr").is_none(), "未配置 → asr 整段缺席：{snap}");
    }

    /// AsrContext::enabled() 语义：bin/model 皆非空白才 true（空白串视为
    /// 未配置——config 层不校验路径，空白与 None 同归「关闭」）。
    #[test]
    fn asr_context_enabled_semantics() {
        assert!(!AsrContext::default().enabled(), "全 None = 关闭");
        assert!(
            !AsrContext {
                bin: Some("/opt/homebrew/bin/whisper-cli".into()),
                model: None,
            }
            .enabled(),
            "缺 model = 关闭"
        );
        assert!(
            !AsrContext {
                bin: Some("  ".into()),
                model: Some("/m.bin".into()),
            }
            .enabled(),
            "空白 bin = 关闭"
        );
        assert!(
            AsrContext {
                bin: Some("whisper-cli".into()),
                model: Some("/m.bin".into()),
            }
            .enabled(),
            "皆配置 = 启用"
        );
    }

    // ---- v1.7 sessions 段数据源（collect_session_entries 直测：真实 store，
    // upsert_session 同表写入主表+历史副表）----

    /// 种子一条 session 行（主表 + 历史副表同事务写入，updated_at=now）。
    async fn seed_session(
        store: &Store,
        conv: &str,
        name: Option<&str>,
        first_prompt: Option<&str>,
    ) {
        store
            .upsert_session(&SessionRow {
                conv_id: conv.into(),
                session_id: format!("s-{conv}"),
                agent_kind: "claude".into(),
                workdir: "/w".into(),
                name: name.map(String::from),
                created_at: 0,
                updated_at: 0, // upsert 实际落库取 now_secs()，此处不生效
                first_prompt: first_prompt.map(String::from),
                task_todos: None,
            })
            .await
            .unwrap();
    }

    /// sessions 段数据源（任务验收项）：仅 `web:` 前缀；按 updated_at 降序
    /// （单调不增）；title 手动名优先 / first_prompt 摘要（历史副表最近行）
    /// 按码点截 24 / 皆无 → 空串。
    #[tokio::test]
    async fn collect_session_entries_filters_sorts_and_titles() {
        let store = test_store().await;
        let titles = disabled_titles(&store);
        // 非 web 会话：不进段。
        seed_session(&store, "ilink:u1", None, Some("不该出现")).await;
        seed_session(&store, "local:work", None, Some("也不该出现")).await;
        // web 会话：手动名 / 长 first_prompt（>24 中文）/ 两者皆无。
        seed_session(&store, "web:alpha", Some("手动名"), None).await;
        seed_session(
            &store,
            "web:beta",
            None,
            Some("这是一段超过二十四个字符长度的会话首条消息摘要样例文本"),
        )
        .await;
        seed_session(&store, "web:gamma", None, None).await;

        let entries = collect_session_entries(&store, &titles).await;
        let ids: Vec<&str> = entries.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids.len(), 3, "仅 web: 前缀：{ids:?}");
        assert!(ids.iter().all(|i| i.starts_with("web:")));
        // 降序（同秒并列按 conv_id 升序——alpha < beta < gamma）。
        assert_eq!(ids, vec!["web:alpha", "web:beta", "web:gamma"]);
        for w in entries.windows(2) {
            assert!(
                w[0].updated_at >= w[1].updated_at,
                "updated_at 降序：{entries:?}"
            );
        }
        let title_of = |id: &str| {
            entries
                .iter()
                .find(|e| e.id == id)
                .unwrap_or_else(|| panic!("{id} 缺席：{entries:?}"))
                .title
                .clone()
        };
        assert_eq!(title_of("web:alpha"), "手动名", "手动名优先");
        assert_eq!(
            title_of("web:beta"),
            "这是一段超过二十四个字符长度的会话首条消息摘要样",
            "first_prompt 摘要按码点截 24（中文）"
        );
        assert_eq!(title_of("web:gamma"), "", "无手动名无 first_prompt → 空串");
        assert!(
            entries.iter().all(|e| e.updated_at > 0),
            "updatedAt 为 unix 秒"
        );
    }

    /// sessions 段上限 50（契约）：种 52 条 web: 会话 → 恰 50 条。
    #[tokio::test]
    async fn collect_session_entries_caps_at_50() {
        let store = test_store().await;
        let titles = disabled_titles(&store);
        for i in 0..(WEB_SESSIONS_MAX + 2) {
            seed_session(&store, &format!("web:s{i:02}"), None, Some("首条")).await;
        }
        let entries = collect_session_entries(&store, &titles).await;
        assert_eq!(entries.len(), WEB_SESSIONS_MAX, "上限 50（52 条种子）");
        for w in entries.windows(2) {
            assert!(w[0].updated_at >= w[1].updated_at, "截断前已按降序排");
        }
    }

    /// v1.9 title 三档优先级（任务验收项）：手动名 > 语义标题
    ///（sessions.title 列）> first_prompt 摘要；语义标题已生成后不再查
    /// first_prompt（显示档位已定）。
    #[tokio::test]
    async fn collect_session_entries_title_priority_manual_semantic_prompt() {
        let store = test_store().await;
        let titles = disabled_titles(&store);
        // 手动名 + 语义标题 + first_prompt 三者齐备：手动名胜出。
        seed_session(&store, "web:p1", Some("手动名"), Some("首条摘要")).await;
        store.set_session_title("web:p1", "语义标题").await.unwrap();
        // 语义标题 + first_prompt：语义标题胜出。
        seed_session(&store, "web:p2", None, Some("首条摘要")).await;
        store.set_session_title("web:p2", "语义标题").await.unwrap();
        // 仅 first_prompt：机械摘要兜底（v1.7 行为不变）。
        seed_session(&store, "web:p3", None, Some("首条摘要")).await;

        let entries = collect_session_entries(&store, &titles).await;
        let title_of = |id: &str| {
            entries
                .iter()
                .find(|e| e.id == id)
                .unwrap_or_else(|| panic!("{id} 缺席：{entries:?}"))
                .title
                .clone()
        };
        assert_eq!(title_of("web:p1"), "手动名", "手动名 > 语义标题");
        assert_eq!(
            title_of("web:p2"),
            "语义标题",
            "语义标题 > first_prompt 摘要"
        );
        assert_eq!(title_of("web:p3"), "首条摘要", "first_prompt 摘要兜底");
    }

    /// v1.9 懒触发集成（任务验收项）：快照组装对「无手动名、无语义 title、
    /// first_prompt 非空」的 conv 逐批生成——假执行器记录调用，验证每快照
    /// 至多 3 个（防风暴）、手动名/已有语义标题/无 first_prompt 的 conv 不
    /// 触发、成功写库后下一条快照 title 升级为语义标题。「最旧优先」的精确
    /// 排序断言见 titles.rs 单测（此处种子同秒 upsert，秒界跨越会让「最旧」
    /// 组成抖动，故只钉批大小与收敛性）。
    #[tokio::test]
    async fn collect_session_entries_lazy_triggers_title_generation() {
        let store = test_store().await;
        // 5 个候选 + 三个不触发样本。
        for i in 1..=5 {
            seed_session(
                &store,
                &format!("web:t{i}"),
                None,
                Some(&format!("任务{i}的首条消息")),
            )
            .await;
        }
        seed_session(&store, "web:named", Some("手动名"), Some("不该触发的首条")).await; // 手动名：免生成
        seed_session(&store, "web:done", None, Some("已生成的首条")).await;
        store
            .set_session_title("web:done", "已有语义标题")
            .await
            .unwrap(); // 已有：免生成
        seed_session(&store, "web:empty", None, None).await; // 无 first_prompt：免生成

        // 记录型假执行器：按 prompt 末行（first_prompt 原文）回可辨认的标题。
        let calls: std::sync::Arc<Mutex<Vec<String>>> = std::sync::Arc::new(Mutex::new(Vec::new()));
        let rec = calls.clone();
        let runner = std::sync::Arc::new(move |argv: Vec<String>, _cwd: PathBuf| {
            let rec = rec.clone();
            let fut: futures::future::BoxFuture<'static, std::result::Result<String, String>> =
                Box::pin(async move {
                    let body = argv[2].lines().last().unwrap_or_default().to_string();
                    rec.lock().unwrap().push(body.clone());
                    // 从「任务N的…」提取 N 回标题（假「语义标题」）。
                    let n = body.chars().find_map(|c| c.to_digit(10)).unwrap_or(0);
                    Ok(format!("语义标题{n}"))
                });
            fut
        });
        let titles = TitleGen::with_runner(store.clone(), runner, Duration::from_secs(2));

        // 轮询：等待 5 个候选中恰 `want` 个已写语义标题。
        async fn wait_titled(store: &Store, want: usize) {
            for _ in 0..250 {
                let mut n = 0;
                for i in 1..=5 {
                    if store
                        .get_session_title(&format!("web:t{i}"))
                        .await
                        .unwrap()
                        .is_some()
                    {
                        n += 1;
                    }
                }
                if n >= want {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("等待 {want} 个语义标题写库超时（5s）");
        }

        // 第一条快照：5 个候选只 spawn 3 个（防风暴），且不含三个不触发样本。
        collect_session_entries(&store, &titles).await;
        wait_titled(&store, 3).await;
        let prompts = calls.lock().unwrap().clone();
        assert_eq!(
            prompts.len(),
            3,
            "每快照至多 3 个，手动名/已有语义标题/无首条的不触发：{prompts:?}"
        );
        assert!(
            prompts
                .iter()
                .all(|p| p.starts_with("任务") && p.ends_with("的首条消息")),
            "全部为候选 conv 的 first_prompt：{prompts:?}"
        );

        // 第二条快照：已生成的 3 个 title 升级为语义标题（网关权威，SPA merge
        // 靠快照带出），并补齐剩余 2 个候选。先定格库内 title 快照（第二批
        // spawn 发生在 collect 内，collect 后写入会造成比较竞态）。
        let mut db_titles: Vec<Option<String>> = Vec::new();
        for i in 1..=5 {
            db_titles.push(store.get_session_title(&format!("web:t{i}")).await.unwrap());
        }
        let entries = collect_session_entries(&store, &titles).await;
        let title_of = |entries: &[SessionEntryFrame], id: &str| {
            entries
                .iter()
                .find(|e| e.id == id)
                .unwrap_or_else(|| panic!("{id} 缺席：{entries:?}"))
                .title
                .clone()
        };
        for (i, expected) in db_titles.iter().enumerate() {
            let id = format!("web:t{}", i + 1);
            match expected {
                Some(t) => assert_eq!(title_of(&entries, &id), *t, "已生成的快照 title = 语义标题"),
                None => assert_eq!(
                    title_of(&entries, &id),
                    format!("任务{}的首条消息", i + 1),
                    "未及生成的仍是机械摘要"
                ),
            }
        }
        assert_eq!(
            title_of(&entries, "web:done"),
            "已有语义标题",
            "已有语义标题直读"
        );
        assert_eq!(title_of(&entries, "web:named"), "手动名", "手动名不受影响");
        wait_titled(&store, 5).await;
        assert_eq!(
            calls.lock().unwrap().len(),
            5,
            "第二条快照补齐剩余 2 个候选"
        );

        // 第三条快照：全部升级，不再有新 spawn（防重复）。
        let entries = collect_session_entries(&store, &titles).await;
        for i in 1..=5 {
            assert_eq!(
                title_of(&entries, &format!("web:t{i}")),
                format!("语义标题{i}"),
                "全部收敛为语义标题"
            );
        }
        assert_eq!(calls.lock().unwrap().len(), 5, "已生成/已登记的不再触发");
    }

    /// 卡片缓存：上限 32 conv 淘汰最旧；快照按 seq 旧→新排序。
    #[test]
    fn card_cache_evicts_oldest_and_snapshots_in_order() {
        let mut cache = CardCache::default();
        let card = || {
            CardPayload::from_card(&OutboundCard {
                text: "t".into(),
                tool_calls: vec![],
                thoughts: vec![],
                todos: vec![],
                phase: CardPhase::Thinking,
                queued_hint: None,
                run_secs: 0,
                usage_display: None,
                task_digest: None,
                background_incomplete: None,
                terminal: CardTerminal::Running,
            })
        };
        for i in 0..=CARD_CACHE_MAX_CONVS {
            cache.upsert(&format!("web:c{i}"), &format!("web-card-{i}"), card());
        }
        assert_eq!(cache.entries.len(), CARD_CACHE_MAX_CONVS, "超限淘汰");
        assert!(!cache.entries.contains_key("web:c0"), "最旧（c0）被淘汰");
        let snapshot = cache.snapshot();
        let convs: Vec<&str> = snapshot.iter().map(|(c, _, _)| c.as_str()).collect();
        assert_eq!(convs.len(), CARD_CACHE_MAX_CONVS);
        // seq 升序：c1 在 c2 前。
        assert!(
            convs.iter().position(|c| *c == "web:c1").unwrap()
                < convs.iter().position(|c| *c == "web:c2").unwrap()
        );
        // 同 conv 二次 upsert 覆盖（不涨条目）。
        cache.upsert("web:c1", "web-card-again", card());
        assert_eq!(cache.entries.len(), CARD_CACHE_MAX_CONVS);
        assert_eq!(cache.entries.get("web:c1").unwrap().1, "web-card-again");
    }

    // ---- v1.8 出站落盘 + history 泵（outbound_log 读写路径直测：store +
    // 出站 channel 注入，不经网络；帧映射/组帧字节级见 lib.rs 测试）----

    /// 测试用卡片骨架（phase/terminal 可调）。
    fn v18_card(text: &str, terminal: CardTerminal) -> OutboundCard {
        OutboundCard {
            text: text.into(),
            tool_calls: vec![],
            thoughts: vec![],
            todos: vec![],
            phase: CardPhase::Outputting,
            queued_hint: None,
            run_secs: 1,
            usage_display: None,
            task_digest: None,
            background_incomplete: None,
            terminal,
        }
    }

    /// 等待异步落盘达到目标行数（spawn 的短任务写库，只能轮询观测）。
    async fn wait_outbound_rows(store: &Store, conv: &str, want: usize) -> Vec<OutboundRow> {
        for _ in 0..250 {
            if let Ok(page) = store.list_outbound_since(conv, 0, OUTBOUND_RETAIN).await {
                if page.rows.len() >= want {
                    return page.rows;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("等待 outbound_log 落盘 {want} 行超时（5s）");
    }

    /// 落盘写入点（任务验收项）：text 帧落 kind=text（truncate_text 截断文 +
    /// at 毫秒——v1.59 三方同文口径，短文与原文逐字节一致）；card 流式中间帧
    ///（state=streaming）不落；card 终态帧（state=done）落 kind=card 且同
    /// messageId 幂等（重复终态只落一次）。
    #[tokio::test]
    async fn outbound_log_persists_text_and_terminal_card_idempotently() {
        let store = test_store().await;
        let p = offline_platform_with_store(store.clone()).await;
        let conv = ConvId("web:log".into());

        // text 出站成功 → 异步落一行 kind=text（payload 含正文与 at）。
        p.send_text(&conv, "你好，世界", &ReplyHint::None)
            .await
            .unwrap();
        let rows = wait_outbound_rows(&store, &conv.0, 1).await;
        assert_eq!(rows[0].kind, "text");
        let payload: serde_json::Value = serde_json::from_str(&rows[0].payload).unwrap();
        assert_eq!(
            payload["text"], "你好，世界",
            "落盘 = truncate_text 产出（短文恒等，与实时帧同文）"
        );
        assert!(
            payload["at"].as_i64().is_some_and(|a| a > 0),
            "at 为 unix 毫秒"
        );

        // 流式中间帧（Running → state=streaming）：不落盘（非终态无 spawn，
        // 此刻 text 行已确认入库，行数不变即证明）。
        let msg_id = p
            .send_card(
                &conv,
                &v18_card("流式中", CardTerminal::Running),
                &ReplyHint::None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .list_outbound_since(&conv.0, 0, OUTBOUND_RETAIN)
                .await
                .unwrap()
                .rows
                .len(),
            1,
            "流式中间帧不应落盘"
        );

        // 终态 patch（Done → state=done）：落一行 kind=card（messageId + 完整
        // CardPayload）。
        p.update_card(
            &conv,
            &msg_id,
            &v18_card("结论", CardTerminal::Done),
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let rows = wait_outbound_rows(&store, &conv.0, 2).await;
        assert_eq!(rows[1].kind, "card");
        let payload: serde_json::Value = serde_json::from_str(&rows[1].payload).unwrap();
        assert_eq!(payload["messageId"], msg_id);
        assert_eq!(payload["card"]["text"], "结论", "CardPayload 完整 JSON");
        assert_eq!(payload["card"]["terminal"], "done");

        // 同 messageId 重复终态（如 sync 后补 patch）：幂等跳过（register 同步
        // 拒绝、无 spawn），仍 2 行。
        p.update_card(
            &conv,
            &msg_id,
            &v18_card("结论2", CardTerminal::Done),
            &ReplyHint::None,
        )
        .await
        .unwrap();
        assert_eq!(
            store
                .list_outbound_since(&conv.0, 0, OUTBOUND_RETAIN)
                .await
                .unwrap()
                .rows
                .len(),
            2,
            "同 messageId 终态只落一次"
        );
        drop(p);
    }

    /// P0 修复回归：合成卡片 id 含构造期时间锚（`web-card-<boot_ms>-<n>`），
    /// 同代内时间锚段恒定、`<n>` 段单调递增——同代顺序可读性由 `<n>` 维持，
    /// 跨代唯一性由时间锚保证（跨代 / 同 store 重启形态用例见
    /// web_loopback `loopback_card_message_id_distinct_across_platform_restarts`）。
    #[tokio::test]
    async fn card_message_id_time_anchored_and_monotonic_within_generation() {
        let p = offline_platform().await;
        let conv = ConvId("web:id".into());

        let mut ids = Vec::new();
        for _ in 0..3 {
            ids.push(
                p.send_card(
                    &conv,
                    &v18_card("流式中", CardTerminal::Running),
                    &ReplyHint::None,
                )
                .await
                .unwrap()
                .unwrap(),
            );
        }

        // 格式：web-card-<unix_ms>-<n>，两段均为纯数字。
        let parsed: Vec<(u64, u64)> = ids
            .iter()
            .map(|id| {
                let rest = id
                    .strip_prefix("web-card-")
                    .unwrap_or_else(|| panic!("前缀 web-card-：{id}"));
                let (ms, n) = rest
                    .split_once('-')
                    .unwrap_or_else(|| panic!("时间锚-序号两段：{id}"));
                (
                    ms.parse().unwrap_or_else(|_| panic!("时间锚为数字：{id}")),
                    n.parse().unwrap_or_else(|_| panic!("序号为数字：{id}")),
                )
            })
            .collect();

        // 时间锚：构造期一次取定 → 同代恒定，且为近期 unix 毫秒。
        let now = unix_millis();
        for (ms, _) in &parsed {
            assert_eq!(*ms, parsed[0].0, "同代时间锚恒定：{ids:?}");
            assert!(
                now >= *ms && now - *ms < 60_000,
                "时间锚应为近期 unix 毫秒：{ms} vs now {now}"
            );
        }
        // 序号段：同代内单调递增。
        for w in parsed.windows(2) {
            assert!(w[0].1 < w[1].1, "同代序号单调递增：{ids:?}");
        }
        drop(p);
    }

    /// v1.36 at 同源（本批核心）：send_text 一次取值——实时 text 帧携带
    /// `at`（number），落盘行 payload 的 `at` 与实时帧**相等**（SPA 跨两路
    /// 按 (text, at) 精确去重的事实源）。帧侧观察经 outbound capture 夹具，
    /// 行侧经 wait_outbound_rows 轮询（spawn 落库有异步窗口）。
    #[tokio::test]
    async fn text_frame_at_matches_outbound_log_row() {
        let store = test_store().await;
        let (p, mut rx) = offline_platform_with_outbound_capture(store.clone()).await;
        let conv = ConvId("web:at".into());

        p.send_text(&conv, "你好，世界", &ReplyHint::None)
            .await
            .unwrap();

        // 实时帧 JSON 含 at（number）。
        let json = rx.recv().await.expect("实时 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "text");
        let at = v["at"]
            .as_u64()
            .expect("实时 text 帧应带 at（unix 毫秒 number）");

        // 落盘行 payload 的 at 与实时帧相等（同源断言）。
        let rows = wait_outbound_rows(&store, &conv.0, 1).await;
        assert_eq!(rows[0].kind, "text");
        let payload: serde_json::Value = serde_json::from_str(&rows[0].payload).unwrap();
        assert_eq!(
            payload["at"].as_u64(),
            Some(at),
            "落盘行 at 必须等于实时帧 at（一次取值同源）"
        );
        drop(p);
    }

    /// v1.41.8 用户自发文本镜像：`send_user_text` 出站帧带 `"self":true`，落盘
    /// 行 payload 同带 `"self":true` 且 `at` 与实时帧相等（同源，history 重放
    /// 条目据此仍是用户气泡）；同 conv 的普通 `send_text` 帧与落盘行均**不含**
    /// self 键（旧形态不变的回归钉）。落盘行按 payload 正文定位——两条落盘
    /// 是各自 spawn 的短任务，入库先后不保证。
    #[tokio::test]
    async fn user_text_frame_and_outbound_log_row_carry_self() {
        let store = test_store().await;
        let (p, mut rx) = offline_platform_with_outbound_capture(store.clone()).await;
        let conv = ConvId("peer:win-a".into());

        p.send_user_text(&conv, "帮我跑下构建", &ReplyHint::None)
            .await
            .unwrap();
        let json = rx.recv().await.expect("用户镜像 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "text");
        assert_eq!(v["self"], true, "用户自发文本镜像帧带 self:true：{v}");
        assert_eq!(v["convId"], "peer:win-a");
        assert_eq!(v["text"], "帮我跑下构建");
        let at = v["at"].as_u64().expect("实时帧应带 at（unix 毫秒 number）");

        // 同 conv 紧随其后的普通文本（窗口回复形态）：帧不带 self 键。
        p.send_text(&conv, "窗口的回复", &ReplyHint::None)
            .await
            .unwrap();
        let json = rx.recv().await.expect("普通 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(v.get("self").is_none(), "普通 text 帧不得带 self 键：{v}");

        let rows = wait_outbound_rows(&store, &conv.0, 2).await;
        let payload_of = |text: &str| -> serde_json::Value {
            let row = rows
                .iter()
                .find(|r| r.payload.contains(text))
                .unwrap_or_else(|| panic!("outbound_log 应含「{text}」行：{rows:?}"));
            assert_eq!(row.kind, "text");
            serde_json::from_str(&row.payload).unwrap()
        };
        let mirror = payload_of("帮我跑下构建");
        assert_eq!(
            mirror["self"], true,
            "落盘 payload 带 self（history 重放仍为用户气泡）"
        );
        assert_eq!(
            mirror["text"], "帮我跑下构建",
            "落盘 = truncate_text 产出（短文恒等，v1.59 三方同文口径）"
        );
        assert_eq!(
            mirror["at"].as_u64(),
            Some(at),
            "落盘行 at 必须等于实时帧 at（一次取值同源）"
        );
        let plain = payload_of("窗口的回复");
        assert!(
            plain.get("self").is_none(),
            "普通文本落盘行不得带 self 键：{plain}"
        );
        drop(p);
    }

    /// 已落盘终态卡片查重集：重复 register 返回 false；per conv 容量上限
    /// （超限整 conv 清空重建——契约允许重复行，清空最坏多落一行）。
    #[test]
    fn logged_card_ids_register_and_capacity() {
        let mut ids = LoggedCardIds::default();
        assert!(ids.register("web:a", "m1"));
        assert!(!ids.register("web:a", "m1"), "重复 register 拒绝");
        assert!(ids.register("web:b", "m1"), "跨 conv 互不影响");
        for i in 0..LOGGED_CARDS_PER_CONV {
            assert!(ids.register("web:a", &format!("n{i}")));
        }
        // 容量满后：老 id 被清掉（可重复 register，语义退化为可能多落一行）、
        // 新 id 仍正常登记。
        assert!(
            ids.register("web:a", "m1"),
            "清空后旧 id 可再登记（best-effort）"
        );
        assert!(ids.register("web:a", "fresh"));
        assert!(!ids.register("web:a", "fresh"));
    }

    // ---- v1.10 push_notify 埋点（mock 观察：替换 push 通道，直测事件触发
    // 与查重；帧字节级与中继侧解析见 lib.rs / relay push.rs 测试）----

    /// push 通道注入的测试夹具：替换平台的 push_tx（子模块直取私有字段，
    /// client 持有的原 rx 随假连接空转），事件可从 test rx 观察。
    async fn offline_platform_with_push_capture() -> (WebPlatform, mpsc::Receiver<PushEvent>) {
        let mut p = offline_platform().await;
        let (tx, rx) = mpsc::channel::<PushEvent>(PUSH_CHANNEL_CAPACITY);
        p.push_tx = tx;
        (p, rx)
    }

    /// 埋点触发矩阵（mock 观察）：流式中间帧不触发；终态 done/error 各触发
    /// round_done/round_error 且 title 取 task_digest；审批触发 approval 且
    /// title=工具名；同 messageId 重复终态不重复触发（与落盘同查重闸）。
    #[tokio::test]
    async fn push_notify_events_on_terminal_and_approval() {
        let (p, mut rx) = offline_platform_with_push_capture().await;
        let conv = ConvId("web:push".into());

        // 流式中间帧：不触发。
        let msg_id = p
            .send_card(
                &conv,
                &v18_card("流式中", CardTerminal::Running),
                &ReplyHint::None,
            )
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "流式中间帧不应触发 push");

        // 终态 done：round_done + title 取 task_digest 优先。
        let mut done_card = v18_card("结论文本", CardTerminal::Done);
        done_card.task_digest = Some("统计 Cargo 依赖".into());
        p.update_card(&conv, &msg_id, &done_card, &ReplyHint::None)
            .await
            .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("终态应触发 push 事件")
            .expect("通道开着");
        assert_eq!(ev.kind, PushNotifyKind::RoundDone);
        assert_eq!(ev.conv_id, "web:push");
        assert_eq!(ev.title, "统计 Cargo 依赖", "title 取 task_digest");

        // 同 messageId 重复终态：不重复触发（查重闸）。
        p.update_card(
            &conv,
            &msg_id,
            &v18_card("结论2", CardTerminal::Done),
            &ReplyHint::None,
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "同 messageId 终态只推一次");

        // 终态 error：round_error + title 兜底取正文。
        p.send_card(
            &conv,
            &v18_card("炸了", CardTerminal::Error("boom".into())),
            &ReplyHint::None,
        )
        .await
        .unwrap()
        .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("error 终态应触发")
            .expect("通道开着");
        assert_eq!(ev.kind, PushNotifyKind::RoundError);
        assert_eq!(ev.title, "炸了", "无 task_digest 时取正文");

        // 审批请求：approval + title=工具名。
        p.send_permission_ask(&conv, "req-1", "Bash", "rm -rf /tmp/x", &ReplyHint::None)
            .await
            .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("审批应触发")
            .expect("通道开着");
        assert_eq!(ev.kind, PushNotifyKind::Approval);
        assert_eq!(ev.conv_id, "web:push");
        assert_eq!(ev.title, "Bash");
        drop(p);
    }

    /// v1.37：approval_request 帧下发审批超时预算——platform 直测（构造注入
    /// 非零值 → send_permission_ask 出站帧含 timeoutSecs，SPA 倒计时数据源；
    /// 构造参 → 帧字段透传链路钉住。两形态编码断言在 lib.rs
    /// `approval_frames_shape`）。
    #[tokio::test]
    async fn send_permission_ask_frame_carries_timeout_secs() {
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        p.send_permission_ask(
            &ConvId("web:t".into()),
            "req-t",
            "Bash",
            "rm -rf /tmp/x",
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("帧应出站")
            .expect("通道开着");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "approval_request");
        assert_eq!(v["timeoutSecs"], 300, "构造注入的审批超时预算随帧下发");
        drop(p);
    }

    /// 埋点 title 规整贯通：审批工具名前后空白被 trim（push_notify_title
    /// 在埋点路径生效）。
    #[tokio::test]
    async fn push_notify_ask_title_is_trimmed() {
        let (p, mut rx) = offline_platform_with_push_capture().await;
        p.send_permission_ask(
            &ConvId("web:t".into()),
            "req-2",
            "  WebFetch  ",
            "https://…",
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("审批应触发")
            .expect("通道开着");
        assert_eq!(ev.title, "WebFetch");
        drop(p);
    }

    /// v1.42 窗口回信推送：on_peer_reply → PushEvent{kind: PeerReply, conv_id =
    /// `peer:<窗口名>`（完整 conv）, title = 回信正文 trim 后的前 32 码点}；
    /// 每次钩子恰一条事件；超长正文截到 32 码点（中文不劈半）；空白正文 →
    /// title 空串（契约：前端有兜底文案）。
    #[tokio::test]
    async fn peer_reply_pushes_peer_reply_notify() {
        /// 读下一条推送事件（钩子经 spawn 短任务入队，2s 内必到）。
        async fn recv_event(rx: &mut mpsc::Receiver<PushEvent>) -> PushEvent {
            tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("on_peer_reply 应触发推送事件")
                .expect("通道开着")
        }

        let (p, mut rx) = offline_platform_with_push_capture().await;

        // 常规回信：kind / convId / title（trim 后）。
        p.on_peer_reply(&ConvId("peer:x".into()), "  已修好，测试全绿  ")
            .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::PeerReply);
        assert_eq!(ev.conv_id, "peer:x", "convId = peer:<窗口名> 完整 conv");
        assert_eq!(ev.title, "已修好，测试全绿", "回信正文 trim 后的摘要");
        // 恰一条（钩子不重复推送）。
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "on_peer_reply 恰推一条"
        );

        // 超长正文：title 截到 32 码点。
        let long = format!("{}尾巴", "修".repeat(40));
        p.on_peer_reply(&ConvId("peer:y".into()), &long).await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::PeerReply);
        assert_eq!(ev.conv_id, "peer:y");
        assert_eq!(
            ev.title.chars().count(),
            crate::PUSH_TITLE_MAX_CHARS,
            "超长回信截到 32 码点"
        );
        assert_eq!(ev.title, "修".repeat(32));

        // 空白正文：title 空串（契约）。
        p.on_peer_reply(&ConvId("peer:z".into()), " \n\t ").await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::PeerReply);
        assert_eq!(ev.conv_id, "peer:z");
        assert_eq!(ev.title, "", "空白正文的 title 为空串");
        drop(p);
    }

    // ---- v1.42 待审批快照（approvals_query → approvals 帧）----
    // 帧字节级在 lib.rs `approvals_frame_byte_level`，真实 WS 回环在
    // tests/web_loopback.rs；此处钉快照纯函数与平台登记表的生命周期。

    /// 测试用 pending 记录（`created_at` 由调用方给定——快照纯函数的时间
    /// 基准可注入）。
    fn pending_at(request_id: &str, tool: &str, created_at: Instant) -> PendingAsk {
        PendingAsk {
            request_id: request_id.to_string(),
            tool_name: tool.to_string(),
            summary: format!("{tool} 摘要"),
            created_at,
            questions: None,
        }
    }

    fn snapshot_ids(items: &[ApprovalSnapshotItem]) -> Vec<&str> {
        items.iter().map(|i| i.request_id.as_str()).collect()
    }

    /// 快照纯函数：空表 → 空；未到期条目 `timeout_secs` = 预算 − 已过整秒
    /// （elapsed 向下取整 = 剩余向上取整，未到期恒 ≥1）；字段原样取自记录。
    #[test]
    fn approvals_snapshot_remaining_secs_and_empty() {
        // 时刻一律用加法表达（t0 + 偏移）：Instant 减法在刚开机的机器上
        // （单调时钟 < 被减秒数）会下溢 panic。
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);

        assert!(
            approvals_snapshot(&PendingAsks::default(), 300, at(0)).is_empty(),
            "空表 → 空快照"
        );

        let mut pending = PendingAsks::default();
        pending
            .entry("web:t".to_string())
            .or_default()
            .push(pending_at("req-1", "Bash", at(5)));
        let items = approvals_snapshot(&pending, 300, at(10));
        assert_eq!(
            items,
            vec![ApprovalSnapshotItem {
                conv_id: "web:t".into(),
                request_id: "req-1".into(),
                tool_name: "Bash".into(),
                summary: "Bash 摘要".into(),
                timeout_secs: 295,
                questions: None,
            }]
        );

        // 向上取整语义：已过 0.4s → 仍是整预算（不虚报超时）；已过 120s 整
        // → 180；已过 299.4s → 剩余 1（未到期的最后一秒仍是 1 而非 0）。
        let now = at(1000);
        let mut pending = PendingAsks::default();
        {
            let list = pending.entry("web:t".to_string()).or_default();
            list.push(pending_at(
                "fresh",
                "Bash",
                now - Duration::from_millis(400),
            ));
            list.push(pending_at("exact", "Bash", now - Duration::from_secs(120)));
            list.push(pending_at(
                "edge",
                "Bash",
                now - Duration::from_secs(299) - Duration::from_millis(400),
            ));
        }
        let items = approvals_snapshot(&pending, 300, now);
        assert_eq!(
            items
                .iter()
                .map(|i| (i.request_id.as_str(), i.timeout_secs))
                .collect::<Vec<_>>(),
            [("edge", 1), ("exact", 180), ("fresh", 300)],
            "同 conv 内按请求先后（最早发出的在前）"
        );
    }

    /// 快照纯函数：已到期条目（已过整秒 ≥ 预算，含恰好等于预算）不进快照；
    /// 全部到期 → 空数组；预算 0 防御性全跳过（不下溢 panic）；now 早于
    /// created_at（不可能）elapsed 饱和为 0。
    #[test]
    fn approvals_snapshot_skips_expired_entries() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let now = at(1000);

        let mut pending = PendingAsks::default();
        {
            let list = pending.entry("web:t".to_string()).or_default();
            list.push(pending_at("over-budget", "Bash", at(699))); // 已过 301s
            list.push(pending_at("eq-budget", "Bash", at(700))); // 已过 300s = 预算
            list.push(pending_at("still-alive", "Bash", at(701))); // 已过 299s
        }
        let items = approvals_snapshot(&pending, 300, now);
        assert_eq!(snapshot_ids(&items), ["still-alive"], "到期条目不进快照");
        assert_eq!(items[0].timeout_secs, 1);

        // 全部到期 → 空数组（SPA 据此清空面板里离开期间已超时的审批）。
        pending
            .get_mut("web:t")
            .unwrap()
            .retain(|a| a.request_id != "still-alive");
        assert!(approvals_snapshot(&pending, 300, now).is_empty());

        // 预算 0：config 校验 ≥1，但纯函数不得因此下溢 panic。
        assert!(
            approvals_snapshot(&pending, 0, now).is_empty(),
            "预算 0 → 全部视为到期"
        );

        // now 早于 created_at：elapsed 饱和为 0，剩余 = 整预算，不 panic。
        let items = approvals_snapshot(&pending, 300, at(0));
        assert_eq!(snapshot_ids(&items), ["over-budget", "eq-budget"]);
        assert!(items.iter().all(|i| i.timeout_secs == 300), "{items:?}");
    }

    /// 快照纯函数：输出序确定（HashMap 迭代序随机，帧字节须可复现）——
    /// conv_id 升序（含跨平台前缀）；同 conv 内按请求先后，插入序 ≠ 先后
    /// 也要排对，同刻按 request_id 升序兜底。
    #[test]
    fn approvals_snapshot_order_is_deterministic() {
        let t0 = Instant::now();
        let at = |secs: u64| t0 + Duration::from_secs(secs);
        let now = at(150);

        let mut pending = PendingAsks::default();
        // 10 个 conv 乱序插入：多 conv 让随机迭代序「碰巧有序」的概率可忽略。
        for i in [7u64, 2, 9, 0, 5, 1, 8, 3, 6, 4] {
            pending
                .entry(format!("web:c{i}"))
                .or_default()
                .push(pending_at(&format!("r{i}"), "Bash", at(100 + i)));
        }
        {
            let list = pending.entry("local:work".to_string()).or_default();
            list.push(pending_at("l-late", "Bash", at(140))); // 先插入但最新
            list.push(pending_at("l-tie-b", "Read", at(120)));
            list.push(pending_at("l-tie-a", "Read", at(120))); // 与上一条同刻
        }
        let items = approvals_snapshot(&pending, 300, now);
        let mut want: Vec<(String, String, u64)> = vec![
            ("local:work".into(), "l-tie-a".into(), 270),
            ("local:work".into(), "l-tie-b".into(), 270),
            ("local:work".into(), "l-late".into(), 290),
        ];
        for i in 0..10u64 {
            want.push((format!("web:c{i}"), format!("r{i}"), 250 + i));
        }
        assert_eq!(
            items
                .iter()
                .map(|i| (i.conv_id.clone(), i.request_id.clone(), i.timeout_secs))
                .collect::<Vec<_>>(),
            want
        );
    }

    /// 经 sync 泵的请求处理函数发一次 approvals_query，返回解析后的帧（每次
    /// 查询恰回一帧 approvals）。
    async fn query_approvals(
        p: &WebPlatform,
        tx: &mpsc::Sender<String>,
        rx: &mut mpsc::Receiver<String>,
    ) -> serde_json::Value {
        handle_sync_request(
            SyncRequest::ApprovalsQuery,
            TEST_MACHINE,
            &p.cards,
            &p.pending_asks,
            p.approval_timeout_secs,
            &p.peer_state,
            tx,
        )
        .await;
        let json = rx.try_recv().expect("每次 approvals_query 恰回一帧");
        assert!(rx.try_recv().is_err(), "一次查询只回一帧");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "approvals", "{v}");
        assert_eq!(v["machine"], TEST_MACHINE, "出站帧带本机 machine");
        v
    }

    /// 任务验收项：send_permission_ask 产生 pending → 查询出正确的 approvals
    /// 帧（跨会话 + 跨平台前缀，convId 升序；timeoutSecs 为剩余秒数）；
    /// resolve / cancel / cancel_all 之后再查 → 不再出现。空表时 items:[]。
    #[tokio::test]
    async fn approvals_query_tracks_pending_lifecycle() {
        let p = offline_platform().await;
        let (tx, mut rx) = mpsc::channel::<String>(32);

        // 空表：items 为空数组。
        let v = query_approvals(&p, &tx, &mut rx).await;
        assert_eq!(v["items"], serde_json::json!([]), "{v}");

        // 两条 pending（跨会话 + 跨平台前缀）。
        let web_t = ConvId("web:t".into());
        let local = ConvId("local:work".into());
        p.send_permission_ask(
            &web_t,
            "req-1",
            "Bash",
            r#"{"command":"npm test"}"#,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        p.send_permission_ask(
            &local,
            "req-2",
            "Write",
            r#"{"file_path":"/tmp/a"}"#,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let v = query_approvals(&p, &tx, &mut rx).await;
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 2, "{v}");
        assert_eq!(items[0]["convId"], "local:work", "convId 升序：{v}");
        assert_eq!(items[0]["requestId"], "req-2");
        assert_eq!(items[0]["tool"], "Write");
        assert_eq!(
            items[0]["inputSummary"], "/tmp/a",
            "已渲染摘要（tool_summary）"
        );
        assert_eq!(items[1]["convId"], "web:t");
        assert_eq!(items[1]["requestId"], "req-1");
        assert_eq!(items[1]["tool"], "Bash");
        assert_eq!(items[1]["inputSummary"], "npm test");
        // timeoutSecs = 预算 300 − 已过整秒（本段毫秒级完成，留 10s 余量防慢机器）。
        for it in items {
            let t = it["timeoutSecs"].as_u64().unwrap();
            assert!((290..=300).contains(&t), "剩余秒数：{it}");
        }

        // resolve（用户决定）→ 不再出现。
        p.resolve_permission_ask(
            &web_t,
            "req-1",
            &PermissionReply {
                allow: true,
                always: false,
                message: None,
                raw_text: None,
                cancelled: false,
                answers: None,
            },
        )
        .await
        .unwrap();
        let v = query_approvals(&p, &tx, &mut rx).await;
        assert_eq!(v["items"].as_array().unwrap().len(), 1, "{v}");
        assert_eq!(v["items"][0]["requestId"], "req-2");

        // cancel（超时 / 中断）→ 不再出现。
        p.cancel_permission_ask(&local, "req-2").await.unwrap();
        let v = query_approvals(&p, &tx, &mut rx).await;
        assert_eq!(v["items"], serde_json::json!([]), "{v}");

        // cancel_all：同 conv 两条 pending 一次清空。
        p.send_permission_ask(&web_t, "req-3", "Bash", "ls", &ReplyHint::None)
            .await
            .unwrap();
        p.send_permission_ask(
            &web_t,
            "req-4",
            "Read",
            r#"{"file_path":"/tmp/b"}"#,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let v = query_approvals(&p, &tx, &mut rx).await;
        assert_eq!(v["items"].as_array().unwrap().len(), 2, "{v}");
        p.cancel_all_permission_asks(&web_t).await.unwrap();
        let v = query_approvals(&p, &tx, &mut rx).await;
        assert_eq!(v["items"], serde_json::json!([]), "{v}");
        drop(p);
    }

    /// v1.42 登记纪律：出站失败的审批请求**不得**进待审批表——表是 approvals
    /// 快照的权威数据源，幽灵条目会让重连的 SPA 看到一个点开即 route miss 的
    /// 审批。容量 1 的出站通道预先塞满（无接收方消费 → try_send 恒 Full）
    /// 制造入队失败（tokio 有界 channel 不允许容量 0）。
    #[tokio::test]
    async fn send_permission_ask_enqueue_failure_not_tracked() {
        let mut p = offline_platform().await;
        let (tx, rx_hold) = mpsc::channel::<String>(1);
        tx.try_send("占位帧".to_string()).unwrap();
        p.outbound_tx = tx;
        let err = p
            .send_permission_ask(
                &ConvId("web:t".into()),
                "req-x",
                "Bash",
                "ls",
                &ReplyHint::None,
            )
            .await
            .expect_err("出站队列满应上抛 Err");
        assert!(format!("{err}").contains("出站队列满"), "{err}");
        assert!(
            lock_or_recover(&p.pending_asks).is_empty(),
            "入队失败的审批不得登记"
        );
        drop(rx_hold);
        drop(p);
    }

    /// sync 原行为回归（v1.42 泵扩展后）：驱动真实泵 [`serve_sync_requests`]——
    /// `SyncRequest::Sync` 仍重发卡片缓存且**不夹带** approvals 帧（即便有待
    /// 审批）；`ApprovalsQuery` 只回 approvals 帧、不重发卡片。
    #[tokio::test]
    async fn sync_resends_cards_and_approvals_query_only_snapshots() {
        let (sync_tx, sync_rx) = mpsc::channel::<SyncRequest>(4);
        let (tx, mut rx) = mpsc::channel::<String>(32);
        let cards: Arc<Mutex<CardCache>> = Arc::new(Mutex::new(CardCache::default()));
        lock_or_recover(&cards).upsert(
            "web:c",
            "web-card-1",
            CardPayload::from_card(&v18_card("卡片正文", CardTerminal::Done)),
        );
        let pending_asks: Arc<Mutex<PendingAsks>> = Arc::new(Mutex::new(PendingAsks::default()));
        lock_or_recover(&pending_asks)
            .entry("web:t".to_string())
            .or_default()
            .push(pending_at("req-1", "Bash", Instant::now()));
        let shutdown = CancellationToken::new();
        let pump = tokio::spawn(serve_sync_requests(
            sync_rx,
            TEST_MACHINE.to_string(),
            cards,
            pending_asks,
            300,
            Arc::new(Mutex::new(None)), // v1.43 peer 共享态：本用例不涉及 windows 快照
            tx.clone(),
            shutdown.clone(),
        ));

        // Sync：恰一帧 card（原 messageId / machine），无 approvals。
        sync_tx.send(SyncRequest::Sync).await.unwrap();
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("sync 应回卡片帧")
            .expect("通道开着");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "card", "{v}");
        assert_eq!(v["messageId"], "web-card-1");
        assert_eq!(v["machine"], TEST_MACHINE);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "sync 不得夹带 approvals 帧"
        );

        // ApprovalsQuery：恰一帧 approvals（带待审批条目），不重发卡片。
        sync_tx.send(SyncRequest::ApprovalsQuery).await.unwrap();
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("approvals_query 应回快照帧")
            .expect("通道开着");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "approvals", "{v}");
        assert_eq!(v["items"].as_array().unwrap().len(), 1, "{v}");
        assert_eq!(v["items"][0]["requestId"], "req-1");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "approvals_query 不得重发卡片"
        );

        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(2), pump)
            .await
            .expect("停机信号应让泵退出")
            .unwrap();
    }

    /// v14 P2-3：大快照分批重发的批间让出——并发任务（inbound 处理替身探针）
    /// 在重发完成前即被调度推进。缓存 conv 上限 32（[`CARD_CACHE_MAX_CONVS`]）
    /// 即快照满载，也是分批的现实最坏形态：32 张 = 2 批（16+16）→ ≥1 个批间
    /// 让出点。current-thread 调度下 inline future 若无让出点，探针在重发期间
    /// 零推进（handle 返回后测试代码同步执行 abort，不再轮到探针，计数冻结）
    /// ——据此断言批间 sleep(0) 让出真实发生。
    #[tokio::test]
    async fn sync_resend_yields_between_batches() {
        let cards: Arc<Mutex<CardCache>> = Arc::new(Mutex::new(CardCache::default()));
        for i in 0..CARD_CACHE_MAX_CONVS as u32 {
            lock_or_recover(&cards).upsert(
                &format!("web:c{i}"),
                &format!("m{i}"),
                CardPayload::from_card(&v18_card(&format!("卡片{i}"), CardTerminal::Done)),
            );
        }
        let (tx, mut rx) = mpsc::channel::<String>(64);
        let polls = Arc::new(AtomicU64::new(0));
        let probe = {
            let polls = polls.clone();
            tokio::spawn(async move {
                loop {
                    polls.fetch_add(1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                }
            })
        };
        handle_sync_request(
            SyncRequest::Sync,
            TEST_MACHINE,
            &cards,
            &Arc::new(Mutex::new(PendingAsks::default())),
            300,
            &Arc::new(Mutex::new(None)),
            &tx,
        )
        .await;
        probe.abort();
        // 32 张 = 2 批 → ≥1 个批间让出点（另有末批让出），每次让出探针至少
        // 推进 1；无让出点的旧实现此计数恒为 0。
        assert!(
            polls.load(Ordering::SeqCst) >= 1,
            "重发期间应批间让出让并发任务推进（探针计数 = {}）",
            polls.load(Ordering::SeqCst)
        );
        // 分批不改变重发结果：32 帧全部入队，按缓存 seq 旧→新有序。
        for i in 0..CARD_CACHE_MAX_CONVS as u32 {
            let json = rx.try_recv().expect("全快照应全部重发");
            let v: serde_json::Value = serde_json::from_str(&json).unwrap();
            assert_eq!(v["messageId"], format!("m{i}"), "重发序 = 缓存 seq 序");
        }
        assert!(rx.try_recv().is_err(), "重发恰为快照全量");
    }

    // ---- v1.43 本地窗口快照（windows_query / window_watch → windows 帧）+ 窗口事件推送 ----
    // 真实 WS 回环（E2E enc 包裹、window_watch 经 client 层）见 tests/web_loopback.rs；
    // 此处直测 sync 泵的 Windows 分支与两个平台钩子。

    /// 测试用 peer 共享态：已建基线的两窗口快照（win-a idle / win-b busy）+ 钩子已装。
    fn windows_test_state() -> Arc<PeerState> {
        let state = Arc::new(PeerState::new());
        let w = |name: &str, status: WindowStatus, started: i64| WindowInfo {
            name: name.into(),
            status,
            waiting_for: None,
            cwd: format!("/tmp/{name}"),
            started_at: Some(started),
            status_updated_at: Some(1_000),
            watched: false,
        };
        let _ = state.apply_snapshot(
            &[
                w("win-a", WindowStatus::Idle, 200),
                w("win-b", WindowStatus::Busy, 100),
            ],
            Instant::now(),
        );
        state.set_hook_installed(true);
        state
    }

    /// `windows_test_state` 对应的 windows 帧（machine = test-mac）；`watched_b`
    /// = win-b 的关注态，`hook_installed` = 帧里的 hookInstalled。
    fn windows_frame_json(watched_b: bool, hook_installed: bool) -> String {
        format!(
            r#"{{"v":1,"type":"windows","machine":"{TEST_MACHINE}","hookInstalled":{hook_installed},"items":[{{"name":"win-a","status":"idle","cwd":"/tmp/win-a","startedAt":200,"statusUpdatedAt":1000,"watched":false}},{{"name":"win-b","status":"busy","cwd":"/tmp/win-b","startedAt":100,"statusUpdatedAt":1000,"watched":{watched_b}}}]}}"#
        )
    }

    /// v1.43 `windows_query`：peer 通道未启用（共享态槽位为 None）→ **不回帧**
    /// （前端据此不显示看板）；注入共享态后每次查询恰回一帧 `windows`，
    /// 数据取自共享态（已排序 + hookInstalled）；关注态改了，重发的快照里
    /// `watched` 跟着变（`window_watch` 在 client 层改共享态后借本分支重发）。
    #[tokio::test]
    async fn windows_query_replies_only_with_peer_state() {
        let mut p = offline_platform().await;
        let (tx, mut rx) = mpsc::channel::<String>(32);
        p.outbound_tx = tx.clone();
        {
            let query = || {
                handle_sync_request(
                    SyncRequest::Windows,
                    TEST_MACHINE,
                    &p.cards,
                    &p.pending_asks,
                    300,
                    &p.peer_state,
                    &tx,
                )
            };
            query().await;
            assert!(
                rx.try_recv().is_err(),
                "peer 未启用：windows_query 不回任何帧"
            );

            p.set_peer_state(windows_test_state());
            query().await;
            assert_eq!(rx.try_recv().unwrap(), windows_frame_json(false, true));
            assert!(rx.try_recv().is_err(), "一次查询只回一帧");

            // 关注 / 取消关注：快照实时回填。
            let state = lock_or_recover(&p.peer_state).clone().expect("已注入");
            state.set_watched("win-b", true);
            query().await;
            assert_eq!(rx.try_recv().unwrap(), windows_frame_json(true, true));
            state.set_watched("win-b", false);
            query().await;
            assert_eq!(rx.try_recv().unwrap(), windows_frame_json(false, true));

            // hookInstalled 取共享态当前值。
            state.set_hook_installed(false);
            query().await;
            assert_eq!(rx.try_recv().unwrap(), windows_frame_json(false, false));
        }
        drop(p);
    }

    /// v1.43 `on_windows_changed`（轮询发现快照变化时的主动推送）：编成同一
    /// 形态的 `windows` 帧入队，hookInstalled 取共享态当前值。
    #[tokio::test]
    async fn on_windows_changed_enqueues_windows_frame() {
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        let state = windows_test_state();
        p.set_peer_state(state.clone());
        p.on_windows_changed(&state.windows());
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("应出一帧 windows")
            .expect("通道开着");
        assert_eq!(json, windows_frame_json(false, true));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "一次通知恰一帧"
        );
        // 空快照（窗口全部下线）：items 为空数组，键不省略。
        p.on_windows_changed(&[]);
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("空快照照常出帧")
            .expect("通道开着");
        assert_eq!(
            json,
            format!(
                r#"{{"v":1,"type":"windows","machine":"{TEST_MACHINE}","hookInstalled":true,"items":[]}}"#
            )
        );
        drop(p);
    }

    /// v1.43 `on_window_event`：跑完一轮 → push_notify kind=window_turn_end，
    /// 进入 waiting → kind=window_waiting；convId = `peer:<窗口名>` 完整 conv；
    /// title = conv 剥 `peer:` 前缀后的窗口名（截 32 码点）。每次钩子恰一条事件。
    #[tokio::test]
    async fn on_window_event_pushes_window_kinds() {
        async fn recv_event(rx: &mut mpsc::Receiver<PushEvent>) -> PushEvent {
            tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("on_window_event 应触发推送事件")
                .expect("通道开着")
        }
        let (p, mut rx) = offline_platform_with_push_capture().await;
        let event = |kind: WindowEventKind| WindowEvent {
            name: "win-a".into(),
            kind,
            waiting_for: None,
            push: true,
        };

        p.on_window_event(
            &ConvId("peer:win-a".into()),
            &event(WindowEventKind::TurnEnd),
        )
        .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::WindowTurnEnd);
        assert_eq!(ev.conv_id, "peer:win-a", "convId = peer:<窗口名> 完整 conv");
        assert_eq!(ev.title, "win-a", "title = conv 剥 peer: 前缀");

        p.on_window_event(
            &ConvId("peer:win-b".into()),
            &event(WindowEventKind::Waiting),
        )
        .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::WindowWaiting);
        assert_eq!(ev.conv_id, "peer:win-b");
        assert_eq!(ev.title, "win-b");

        // 超长窗口名截到 32 码点；恰一条。
        let long = "窗".repeat(40);
        p.on_window_event(
            &ConvId(format!("peer:{long}")),
            &event(WindowEventKind::TurnEnd),
        )
        .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.title, "窗".repeat(crate::PUSH_TITLE_MAX_CHARS));
        assert_eq!(ev.kind, PushNotifyKind::WindowTurnEnd);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "on_window_event 恰推一条"
        );
        drop(p);
    }

    /// history_query 处理回帧（任务验收项）：全量（since=0）/ 增量（since=
    /// 水位）/ 空（新会话 entries=[] + lastSeq=0，浏览器只更新水位）。条目
    /// 形态与帧字段逐字断言（字节级契约）；store 条数维的 trimmed 分支在此
    /// 不可达——查询上限与 GC 保留同为 500 条，`since 之后超过 500 行` 需保
    /// 留量 > 500，由 store 层（小 limit 参数）钉住；字节维 trimmed（v1.59）
    /// 由 history_frame_byte_guard_* 组钉住。
    #[tokio::test]
    async fn history_query_replies_full_incremental_and_empty() {
        let store = test_store().await;
        let (tx, mut rx) = mpsc::channel::<String>(32);

        // 种子：text / card / text 三行（与生产同路径 append_outbound）。
        store
            .append_outbound("web:h", "text", r#"{"text":"第一条","at":100}"#)
            .await
            .unwrap();
        store
            .append_outbound(
                "web:h",
                "card",
                r#"{"messageId":"web-card-1","card":{"text":"结论","terminal":"done"}}"#,
            )
            .await
            .unwrap();
        store
            .append_outbound("web:h", "text", r#"{"text":"第三条","at":300}"#)
            .await
            .unwrap();

        // 全量（since=0）。
        handle_history_query(TEST_MACHINE, &store, "web:h", 0, &tx).await;
        let v: serde_json::Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        assert_eq!(v["v"], 1);
        assert_eq!(v["type"], "history");
        assert_eq!(v["machine"], TEST_MACHINE, "出站帧带本机 machine");
        assert_eq!(v["convId"], "web:h", "convId 同请求原样");
        assert_eq!(v["lastSeq"], 3);
        assert_eq!(v["trimmed"], false);
        let entries = v["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0]["kind"], "text");
        assert_eq!(entries[0]["key"], "h:1");
        assert_eq!(entries[0]["text"], "第一条");
        assert_eq!(entries[0]["at"], 100);
        assert_eq!(entries[1]["kind"], "card");
        assert_eq!(entries[1]["key"], "h:2");
        assert_eq!(entries[1]["messageId"], "web-card-1");
        assert_eq!(entries[1]["card"]["terminal"], "done");
        assert_eq!(entries[1]["state"], "done");
        assert_eq!(entries[2]["key"], "h:3", "seq 升序");

        // 增量（since=1）：只回 seq>1 的行，lastSeq 仍报全量水位。
        handle_history_query(TEST_MACHINE, &store, "web:h", 1, &tx).await;
        let v: serde_json::Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        let entries = v["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["key"], "h:2");
        assert_eq!(entries[1]["key"], "h:3");
        assert_eq!(v["lastSeq"], 3);

        // 空增量（since=最大 seq）：entries=[] + lastSeq 照发。
        handle_history_query(TEST_MACHINE, &store, "web:h", 3, &tx).await;
        let v: serde_json::Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        assert_eq!(v["entries"].as_array().map(Vec::len), Some(0));
        assert_eq!(v["lastSeq"], 3, "空增量仍报水位");
        assert_eq!(v["trimmed"], false);

        // 新会话（无任何记录）：entries=[] + lastSeq=0。
        handle_history_query(TEST_MACHINE, &store, "web:fresh", 0, &tx).await;
        let v: serde_json::Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        assert_eq!(v["entries"].as_array().map(Vec::len), Some(0));
        assert_eq!(v["lastSeq"], 0);
        assert_eq!(v["trimmed"], false);
    }

    // ---- v1.59 帧级字节护栏 + 三方同文（v14 修复批 C）。既有测试 doc 注释
    // 里「trimmed 分支在此不可达」指 store 条数维（500 条与 GC 同参）；字节维
    // 的 trimmed 由下面 history_frame_byte_guard_* 组覆盖。----

    /// 每条 card 行 payload 的 card.text 用 `n` 个重复 char（1.2MB 量级）——
    /// history_entry_from_row 对 card 无截断面，条目序列化体积 ≈ n + 包裹。
    fn big_card_row_payload(message_id: &str, n: usize) -> String {
        serde_json::json!({
            "messageId": message_id,
            "card": {"text": "c".repeat(n), "terminal": "done"}
        })
        .to_string()
    }

    /// ① 帧级字节护栏（体积累计触发）：10 条 ~1.2MB card 行（累计 ~12MB ≫
    /// 6MB 预算）→ 只保**最新** 5 条（自新到旧累计，返回集 = 最新连续尾部），
    /// trimmed=true，lastSeq 恒报全量水位（SPA 水位推进与重拉语义不变——
    /// 不引发循环重拉）。
    #[tokio::test]
    async fn history_frame_byte_guard_keeps_newest_tail_and_trims() {
        let store = test_store().await;
        let (tx, mut rx) = mpsc::channel::<String>(8);
        for i in 1..=10i64 {
            store
                .append_outbound(
                    "web:big",
                    "card",
                    &big_card_row_payload(&format!("m{i}"), 1_200_000),
                )
                .await
                .unwrap();
        }

        handle_history_query(TEST_MACHINE, &store, "web:big", 0, &tx).await;
        let json = rx.recv().await.expect("history 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let entries = v["entries"].as_array().expect("entries 为数组");
        // 5 × (1.2MB + 包裹 + 逗号) ≤ 6MB - 512B < 6 × …——恰容 5 条。
        assert_eq!(entries.len(), 5, "预算内恰保 5 条最新条目");
        let keys: Vec<&str> = entries.iter().filter_map(|e| e["key"].as_str()).collect();
        assert_eq!(
            keys,
            ["h:6", "h:7", "h:8", "h:9", "h:10"],
            "升序且为最新连续尾部"
        );
        assert_eq!(v["trimmed"], true, "字节护栏触发置 trimmed");
        assert_eq!(v["lastSeq"], 10, "lastSeq 恒报全量水位（语义不变）");

        // 增量查询同口径：since 之后仍受字节预算封顶。
        handle_history_query(TEST_MACHINE, &store, "web:big", 5, &tx).await;
        let json = rx.recv().await.unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let entries = v["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 5, "seq>5 恰 5 行全在预算内（不再截断）");
        assert_eq!(v["trimmed"], false, "增量未触发字节护栏");
        assert_eq!(v["lastSeq"], 10);
    }

    /// ② 单条超限 text 截断后可放入：7MB 原文的存量 text 行经
    /// history_entry_from_row 兜底截断（≈24KB 头尾窗）→ 独条成帧，
    /// trimmed=false（无行被丢弃），重放文 = truncate_text(原文)。
    #[tokio::test]
    async fn history_frame_byte_guard_truncates_oversize_text_entry() {
        let store = test_store().await;
        let (tx, mut rx) = mpsc::channel::<String>(8);
        let raw = "x".repeat(7_000_000);
        store
            .append_outbound(
                "web:bigtext",
                "text",
                &serde_json::json!({"text": raw, "at": 1}).to_string(),
            )
            .await
            .unwrap();

        handle_history_query(TEST_MACHINE, &store, "web:bigtext", 0, &tx).await;
        let v: serde_json::Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        let entries = v["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1, "截断后的单条可放入");
        assert_eq!(
            entries[0]["text"].as_str(),
            Some(truncate_text(&raw).as_str()),
            "重放文 = truncate_text(落盘原文)（兜底截断）"
        );
        assert_eq!(v["trimmed"], false, "截断放入不丢行，不置 trimmed");
        assert_eq!(v["lastSeq"], 1);
    }

    /// ③ 单条超限 card 跳过并置 trimmed，其余小条目照常入帧：最新一条 7MB
    /// card 无文本窗可截 → 跳过（SPA 重放视图缺失该卡——连接稳定换数据面
    /// 完整性的显式取舍），更早的 text 行不受牵连。
    #[tokio::test]
    async fn history_frame_byte_guard_skips_oversize_card_and_trims() {
        let store = test_store().await;
        let (tx, mut rx) = mpsc::channel::<String>(8);
        store
            .append_outbound("web:bigcard", "text", r#"{"text":"小消息","at":1}"#)
            .await
            .unwrap();
        store
            .append_outbound(
                "web:bigcard",
                "card",
                &big_card_row_payload("m-giant", 7_000_000),
            )
            .await
            .unwrap();

        handle_history_query(TEST_MACHINE, &store, "web:bigcard", 0, &tx).await;
        let v: serde_json::Value = serde_json::from_str(&rx.recv().await.unwrap()).unwrap();
        let entries = v["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1, "超限卡跳过，其余条目照常");
        assert_eq!(entries[0]["kind"], "text");
        assert_eq!(entries[0]["text"], "小消息");
        assert_eq!(v["trimmed"], true, "card 单条超限置 trimmed");
        assert_eq!(v["lastSeq"], 2, "水位恒报全量（跳过卡不回拉）");
    }

    /// ④ 三方同文（本批核心）：>180KB 帧的 send_text / send_user_text——
    /// 实时帧文本（encode_frame 超限截断，既有行为）与落盘行 payload.text
    /// （v1.59 起同一 truncate_text 产出）逐字节一致，history 重放条目
    /// （from_row 兜底）再得同文 → SPA (text, at) 精确去重命中，重放不重复
    /// 显示。v1.59 前「实时截断文 / 落盘原文」两文分叉即去重 miss 的根源。
    #[tokio::test]
    async fn send_text_realtime_frame_row_and_replay_share_truncated_text() {
        let store = test_store().await;
        let (p, mut rx) = offline_platform_with_outbound_capture(store.clone()).await;
        let conv = ConvId("web:sametext".into());

        // 200_000 char ASCII → 实时帧序列化 > 180KB 软限 → encode_frame 截断。
        let raw = "x".repeat(200_000);
        p.send_text(&conv, &raw, &ReplyHint::None).await.unwrap();
        let json = rx.recv().await.expect("实时 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "text");
        let frame_text = v["text"].as_str().expect("text 帧正文").to_string();
        let frame_at = v["at"].as_u64().expect("实时帧带 at");
        assert_eq!(
            frame_text,
            truncate_text(&raw),
            "实时帧 = truncate_text(原文)（既有行为不变）"
        );

        // 落盘行与实时帧逐字节同文（v1.59 起三方同文化；at 同源同值）。
        let rows = wait_outbound_rows(&store, &conv.0, 1).await;
        let payload: serde_json::Value = serde_json::from_str(&rows[0].payload).unwrap();
        assert_eq!(
            payload["text"].as_str(),
            Some(frame_text.as_str()),
            "落盘行 text 与实时帧逐字节一致"
        );
        assert_eq!(payload["at"].as_u64(), Some(frame_at));

        // 重放条目三方同文：同一 (text, at) —— SPA 去重键命中。
        let (htx, mut hrx) = mpsc::channel::<String>(8);
        handle_history_query(TEST_MACHINE, &store, &conv.0, 0, &htx).await;
        let v: serde_json::Value = serde_json::from_str(&hrx.recv().await.unwrap()).unwrap();
        let entries = v["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0]["text"].as_str(),
            Some(frame_text.as_str()),
            "重放条目 text 与实时帧逐字节一致（三方同文）"
        );
        assert_eq!(entries[0]["at"].as_u64(), Some(frame_at));
        drop(p);

        // 中间带回归钉（100_000 char：整帧 ≤ 180KB 软限，实时帧发的是原文）：
        // 落盘与重放同样保原文——无条件截断口径会让该频段 (text, at) 去重
        // miss（把今天无重复的频段变坏），本组断言钉住分支口径。
        let (pm, mut rxm) = offline_platform_with_outbound_capture(store.clone()).await;
        let conv_mid = ConvId("web:midband".into());
        let mid = "m".repeat(100_000);
        pm.send_text(&conv_mid, &mid, &ReplyHint::None)
            .await
            .unwrap();
        let json = rxm.recv().await.expect("中间带实时帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(
            v["text"].as_str(),
            Some(mid.as_str()),
            "中间带实时帧 = 原文"
        );
        let rows = wait_outbound_rows(&store, &conv_mid.0, 1).await;
        let payload: serde_json::Value = serde_json::from_str(&rows[0].payload).unwrap();
        assert_eq!(
            payload["text"].as_str(),
            Some(mid.as_str()),
            "中间带落盘 = 原文"
        );
        handle_history_query(TEST_MACHINE, &store, &conv_mid.0, 0, &htx).await;
        let v: serde_json::Value = serde_json::from_str(&hrx.recv().await.unwrap()).unwrap();
        let entries = v["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0]["text"].as_str(),
            Some(mid.as_str()),
            "中间带重放 = 原文（三方同文）"
        );
        drop(pm);

        // send_user_text（self 镜像路径）同口径：同函数产出同文。
        let (p2, mut rx2) = offline_platform_with_outbound_capture(store.clone()).await;
        let peer = ConvId("peer:win-a".into());
        p2.send_user_text(&peer, &raw, &ReplyHint::None)
            .await
            .unwrap();
        let json = rx2.recv().await.expect("用户镜像 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["self"], true);
        let rows = wait_outbound_rows(&store, &peer.0, 1).await;
        let payload: serde_json::Value = serde_json::from_str(&rows[0].payload).unwrap();
        assert_eq!(payload["self"], true);
        assert_eq!(
            payload["text"].as_str(),
            v["text"].as_str(),
            "send_user_text 落盘与实时帧同文"
        );
        drop(p2);
    }

    // ---- v1.45 驾驶舱问题卡（questions / answered / 取消文案 / push 标题）。
    // 帧字节级在 lib.rs；真实 WS 回环在 tests/web_loopback.rs；此处钉问题卡判定、
    // 平台登记表生命周期与平台覆写行为。----

    /// AskUserQuestion 的合法入参（一题两选项）。
    const AUQ_INPUT: &str = r#"{"questions":[{"header":"环境","question":"要查哪个环境的日志？","multiSelect":false,"options":[{"label":"国服生产（cn）","description":"国服生产环境"},{"label":"国际（global）","description":"国际环境"}]}],"timeoutSecs":900}"#;

    fn auq_questions() -> Vec<Question> {
        parse_questions(AUQ_INPUT).expect("测试入参应可解析")
    }

    fn answer_entry(question: &str, header: &str, answers: &[&str]) -> imagent_core::AnswerEntry {
        imagent_core::AnswerEntry {
            question: question.into(),
            header: header.into(),
            answers: answers.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// 问题卡的结构化答案（core 的 parse_reply 产物，即 dispatch 传给平台的 reply）。
    fn answered_reply(entries: Vec<imagent_core::AnswerEntry>) -> PermissionReply {
        imagent_core::parse_reply(&imagent_core::encode_answer_text(&entries))
    }

    /// 读走出站通道里的全部帧（非阻塞）。
    fn drain_frames(rx: &mut mpsc::Receiver<String>) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(j) = rx.try_recv() {
            out.push(j);
        }
        out
    }

    async fn recv_push(rx: &mut mpsc::Receiver<PushEvent>) -> PushEvent {
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("应触发 push 事件")
            .expect("通道开着")
    }

    /// 问题卡判定：仅 AskUserQuestion + 入参可解析才带 questions。
    #[test]
    fn ask_questions_only_for_askuserquestion_with_valid_input() {
        let qs = ask_questions("AskUserQuestion", AUQ_INPUT).expect("合法入参应带问题卡");
        assert_eq!(qs.len(), 1);
        assert_eq!(qs[0].question, "要查哪个环境的日志？");
        assert_eq!(qs[0].options.len(), 2);
        // 其它工具即使入参同形也不带。
        assert!(ask_questions("Bash", AUQ_INPUT).is_none());
        assert!(
            ask_questions("askuserquestion", AUQ_INPUT).is_none(),
            "工具名大小写敏感"
        );
        // AskUserQuestion 但入参不可解析（被截断 / 形状变化）→ 降级通用审批。
        for bad in [
            "not json",
            "{}",
            r#"{"questions":[]}"#,
            "{\"questions\":[{\"question\":\"Q\"}",
        ] {
            assert!(ask_questions("AskUserQuestion", bad).is_none(), "{bad}");
        }
    }

    /// send_permission_ask：问题卡 → 帧带 questions（位置 inputSummary 之后、
    /// timeoutSecs 之前）且登记表带 questions；普通审批 / 降级 → 帧与 v1.44
    /// 逐字节一致、登记表 questions 为 None。
    #[tokio::test]
    async fn send_permission_ask_question_card_frame_and_pending() {
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        let conv = ConvId("web:s-1".into());
        p.send_permission_ask(
            &conv,
            "req-9",
            "AskUserQuestion",
            AUQ_INPUT,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let frames = drain_frames(&mut rx);
        assert_eq!(frames.len(), 1, "恰一帧 approval_request");
        assert!(
            frames[0].starts_with(&format!(
                r#"{{"v":1,"type":"approval_request","machine":"{TEST_MACHINE}","convId":"web:s-1","requestId":"req-9","tool":"AskUserQuestion","inputSummary":"{{\"questions\":[{{\"header\":\"环境\""#
            )),
            "inputSummary = tool_summary 产物（入参 JSON 压平截断）: {}",
            frames[0]
        );
        let tail = format!(
            concat!(r#"{}{}"#, r#""timeoutSecs":{}}}"#,),
            r#""questions":[{"header":"环境","question":"要查哪个环境的日志？","multiSelect":false,"#,
            r#""options":[{"label":"国服生产（cn）","description":"国服生产环境"},{"label":"国际（global）","description":"国际环境"}]}],"#,
            p.approval_timeout_secs,
        );
        assert!(
            frames[0].ends_with(&tail),
            "questions 在 inputSummary 之后、timeoutSecs 之前: {}",
            frames[0]
        );
        {
            let pending = lock_or_recover(&p.pending_asks);
            let ask = &pending["web:s-1"][0];
            assert_eq!(ask.request_id, "req-9");
            assert_eq!(ask.tool_name, "AskUserQuestion");
            assert_eq!(ask.questions, Some(auq_questions()));
        }

        // 普通审批：帧与 v1.44 逐字节一致（无 questions 键）。
        p.send_permission_ask(
            &conv,
            "req-10",
            "Bash",
            r#"{"command":"ls"}"#,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let frames = drain_frames(&mut rx);
        assert_eq!(
            frames,
            vec![format!(
                r#"{{"v":1,"type":"approval_request","machine":"{TEST_MACHINE}","convId":"web:s-1","requestId":"req-10","tool":"Bash","inputSummary":"ls","timeoutSecs":300}}"#
            )]
        );
        // AskUserQuestion 但入参不可解析：降级，同样不带 questions。
        p.send_permission_ask(
            &conv,
            "req-11",
            "AskUserQuestion",
            "not json",
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let frames = drain_frames(&mut rx);
        assert_eq!(frames.len(), 1);
        assert!(!frames[0].contains(r#""questions""#), "{}", frames[0]);
        assert!(lock_or_recover(&p.pending_asks)["web:s-1"][1]
            .questions
            .is_none());
        drop(p);
    }

    /// push 标题：问题卡取第一题题面（≤32 码点）；降级 / 普通审批取工具名。
    #[tokio::test]
    async fn question_card_push_title_is_first_question() {
        let (p, mut rx) = offline_platform_with_push_capture().await;
        let conv = ConvId("web:q".into());
        p.send_permission_ask(
            &conv,
            "req-q",
            "AskUserQuestion",
            AUQ_INPUT,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let ev = recv_push(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::Approval);
        assert_eq!(ev.conv_id, "web:q");
        assert_eq!(
            ev.title, "要查哪个环境的日志？",
            "带 questions 取第一题题面"
        );

        // 多题：仍取第一题；超长截到 32 码点。
        let long_q = "长".repeat(40);
        let two = format!(r#"{{"questions":[{{"question":"{long_q}"}},{{"question":"第二题"}}]}}"#);
        p.send_permission_ask(&conv, "req-q2", "AskUserQuestion", &two, &ReplyHint::None)
            .await
            .unwrap();
        let ev = recv_push(&mut rx).await;
        assert_eq!(ev.title, "长".repeat(32), "第一题题面截 32 码点");

        // 降级（入参不可解析）：工具名。
        p.send_permission_ask(
            &conv,
            "req-x",
            "AskUserQuestion",
            "not json",
            &ReplyHint::None,
        )
        .await
        .unwrap();
        assert_eq!(recv_push(&mut rx).await.title, "AskUserQuestion");
        // 纯函数全集。
        assert_eq!(
            ask_push_title("Bash", Some(&auq_questions())),
            "要查哪个环境的日志？"
        );
        assert_eq!(ask_push_title("  Bash  ", None), "Bash");
        assert_eq!(
            ask_push_title("Bash", Some(&[])),
            "Bash",
            "空题目列表回退工具名"
        );
        drop(p);
    }

    /// approvals 快照：条目的 questions 原样取自登记表（问题卡 Some、普通 None）。
    #[test]
    fn approvals_snapshot_carries_questions() {
        let t0 = Instant::now();
        let mut pending = PendingAsks::default();
        {
            let list = pending.entry("web:t".to_string()).or_default();
            list.push(PendingAsk {
                request_id: "q".into(),
                tool_name: "AskUserQuestion".into(),
                summary: "s".into(),
                created_at: t0,
                questions: Some(auq_questions()),
            });
            list.push(pending_at("p", "Bash", t0));
        }
        // 同刻登记：按 request_id 升序兜底（p < q）。
        let items = approvals_snapshot(&pending, 300, t0);
        assert_eq!(snapshot_ids(&items), ["p", "q"]);
        assert!(items[0].questions.is_none(), "普通审批不带 questions");
        assert_eq!(items[1].questions, Some(auq_questions()), "问题卡原样带出");
    }

    /// resolve：问题卡已回答 → `approval_resolved{decision:"answered", message:摘要}`；
    /// 普通审批的 decision / message 与 v1.44 逐字节一致。
    #[tokio::test]
    async fn resolve_question_card_answers_with_answered_decision() {
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        let conv = ConvId("web:s-1".into());
        p.send_permission_ask(
            &conv,
            "req-9",
            "AskUserQuestion",
            AUQ_INPUT,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let _ = drain_frames(&mut rx);

        let reply = answered_reply(vec![
            answer_entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"]),
            answer_entry("检查项", "", &["单测", "性能回归"]),
        ]);
        p.resolve_permission_ask(&conv, "req-9", &reply)
            .await
            .unwrap();
        assert_eq!(
            drain_frames(&mut rx),
            vec![format!(
                r#"{{"v":1,"type":"approval_resolved","machine":"{TEST_MACHINE}","convId":"web:s-1","requestId":"req-9","decision":"answered","message":"环境=国服生产（cn）；检查项=单测、性能回归"}}"#
            )]
        );
        assert!(lock_or_recover(&p.pending_asks).is_empty(), "已回答即出表");

        // 单题：message 只出答案（前缀「用户选择：」已去掉）。
        p.send_permission_ask(
            &conv,
            "req-a",
            "AskUserQuestion",
            AUQ_INPUT,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let _ = drain_frames(&mut rx);
        let reply = answered_reply(vec![answer_entry(
            "要查哪个环境的日志？",
            "",
            &["国服生产（cn）"],
        )]);
        assert_eq!(reply.message.as_deref(), Some("用户选择：国服生产（cn）"));
        p.resolve_permission_ask(&conv, "req-a", &reply)
            .await
            .unwrap();
        assert!(drain_frames(&mut rx)[0]
            .ends_with(r#""decision":"answered","message":"国服生产（cn）"}"#),);

        // 普通审批的既有映射不变。
        let deny = imagent_core::parse_reply("ask:先做数据库迁移");
        p.send_permission_ask(&conv, "req-b", "Bash", "ls", &ReplyHint::None)
            .await
            .unwrap();
        let _ = drain_frames(&mut rx);
        p.resolve_permission_ask(&conv, "req-b", &deny)
            .await
            .unwrap();
        assert_eq!(
            drain_frames(&mut rx),
            vec![format!(
                r#"{{"v":1,"type":"approval_resolved","machine":"{TEST_MACHINE}","convId":"web:s-1","requestId":"req-b","decision":"deny","message":"用户选择：先做数据库迁移"}}"#
            )]
        );
        p.send_permission_ask(&conv, "req-c", "Bash", "ls", &ReplyHint::None)
            .await
            .unwrap();
        let _ = drain_frames(&mut rx);
        p.resolve_permission_ask(
            &conv,
            "req-c",
            &PermissionReply {
                allow: true,
                always: true,
                message: None,
                raw_text: None,
                cancelled: false,
                answers: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            drain_frames(&mut rx),
            vec![format!(
                r#"{{"v":1,"type":"approval_resolved","machine":"{TEST_MACHINE}","convId":"web:s-1","requestId":"req-c","decision":"always"}}"#
            )],
            "always 不带 message 键（v1.44 形态不变）"
        );

        // 纯函数全集。
        let plain_allow = PermissionReply {
            allow: true,
            always: false,
            message: None,
            raw_text: None,
            cancelled: false,
            answers: None,
        };
        let mut plain_deny = plain_allow.clone();
        plain_deny.allow = false;
        plain_deny.message = Some("denied".into());
        assert_eq!(resolved_decision(&plain_allow), ("allow", None));
        assert_eq!(
            resolved_decision(&plain_deny),
            ("deny", Some("denied".into()))
        );
        assert_eq!(
            resolved_decision(&answered_reply(vec![answer_entry("Q", "", &["a"])])),
            ("answered", Some("a".into()))
        );
        drop(p);
    }

    /// 取消文案：问题卡「提问已取消…」、普通审批「审批已取消…」（v1.44 原文），
    /// 超时 / 中断与 /stop 两套措辞各自对应。
    #[test]
    fn ask_cancel_text_truth_table() {
        assert_eq!(
            ask_cancel_text(false, false),
            "审批已取消（超时或任务被中断）"
        );
        assert_eq!(
            ask_cancel_text(false, true),
            "审批已取消（任务被 /stop 中断）"
        );
        assert_eq!(
            ask_cancel_text(true, false),
            "提问已取消（超时或任务被中断）"
        );
        assert_eq!(
            ask_cancel_text(true, true),
            "提问已取消（任务被 /stop 中断）"
        );
    }

    /// cancel / cancel_all：按被移除 pending 是否为问题卡选文案（帧逐字节）；
    /// 未登记过的 request（幂等重入）按普通审批且照常出帧；表随之清空。
    #[tokio::test]
    async fn cancel_texts_distinguish_question_card() {
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        let conv = ConvId("web:s-1".into());
        let frame = |req: &str, msg: &str| {
            format!(
                r#"{{"v":1,"type":"approval_resolved","machine":"{TEST_MACHINE}","convId":"web:s-1","requestId":"{req}","decision":"cancelled","message":"{msg}"}}"#
            )
        };
        p.send_permission_ask(
            &conv,
            "req-q",
            "AskUserQuestion",
            AUQ_INPUT,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        p.send_permission_ask(&conv, "req-p", "Bash", "ls", &ReplyHint::None)
            .await
            .unwrap();
        p.send_permission_ask(
            &conv,
            "req-x",
            "AskUserQuestion",
            "not json",
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let _ = drain_frames(&mut rx);

        // cancel 单条：问题卡 / 普通 / 降级的问题工具。
        p.cancel_permission_ask(&conv, "req-q").await.unwrap();
        p.cancel_permission_ask(&conv, "req-p").await.unwrap();
        p.cancel_permission_ask(&conv, "req-x").await.unwrap();
        assert_eq!(
            drain_frames(&mut rx),
            vec![
                frame("req-q", "提问已取消（超时或任务被中断）"),
                frame("req-p", "审批已取消（超时或任务被中断）"),
                frame("req-x", "审批已取消（超时或任务被中断）"),
            ],
            "req-x 入参不可解析 → 不是问题卡，用普通文案"
        );
        assert!(lock_or_recover(&p.pending_asks).is_empty());
        // 未登记过：按普通审批，照常出帧（幂等重入）。
        p.cancel_permission_ask(&conv, "req-none").await.unwrap();
        assert_eq!(
            drain_frames(&mut rx),
            vec![frame("req-none", "审批已取消（超时或任务被中断）")]
        );

        // cancel_all：同 conv 混合，各用各的文案（/stop 措辞）。
        p.send_permission_ask(
            &conv,
            "req-q2",
            "AskUserQuestion",
            AUQ_INPUT,
            &ReplyHint::None,
        )
        .await
        .unwrap();
        p.send_permission_ask(&conv, "req-p2", "Bash", "ls", &ReplyHint::None)
            .await
            .unwrap();
        let _ = drain_frames(&mut rx);
        p.cancel_all_permission_asks(&conv).await.unwrap();
        assert_eq!(
            drain_frames(&mut rx),
            vec![
                frame("req-q2", "提问已取消（任务被 /stop 中断）"),
                frame("req-p2", "审批已取消（任务被 /stop 中断）"),
            ]
        );
        assert!(lock_or_recover(&p.pending_asks).is_empty());
        drop(p);
    }
}
