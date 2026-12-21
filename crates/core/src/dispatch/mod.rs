//! 消息调度核心。
//!
//! `Dispatcher` 持有注入的 `Arc<dyn Platform>` / `Arc<dyn Backend>` / `Store` /
//! `Auth` / 配置，循环 `platform.recv()` 并对每条消息 `tokio::spawn` 处理。
//!
//! 两条硬约束在此体现：
//! 1. 非白名单 sender 丢弃；发现模式（白名单为空）回引导消息但不驱动 agent。
//! 2. backend 只用配置的 `allowed_tools`、workdir 用配置的 `default_workdir`。
//!
//! 结构（5238 行巨石拆分，见 P4_ROADMAP 第六批）：本文件保留 Dispatcher 状态与
//! 生命周期（构造 / run 主循环 / conv 锁与批处理 runner / reply 基元）；
//! [`commands`] 是斜杠命令分派；[`round`] 是单轮 agent 状态机；[`socket`] 是
//! 权限审批 Unix socket；`tests` 集中全部单测。

mod commands;
mod peer;
mod round;
mod socket;

// v1.63.x 单源化（缺陷 #3）：/rm 回执兜底落点常量定义在 `commands` 域（/rm
// 命令契约的家），但 `commands` 是本模块的私有子模块，crate 根无法命名该
// 路径（E0603）——经本行网关出树后，lib.rs re-export 到 crate 根供
// imagent-web 直接引用（消 core/web 双址；上提先例见 [`rebind_delegate_run`]）。
pub use commands::WEB_DEFAULT_CONV;

#[cfg(test)]
mod tests;

use std::cmp::Reverse;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::auth::Auth;
use crate::backend::{backend_key, effort_key, model_key, Backend, RoundContext};
use crate::card_session::CardSession;
use crate::config::{CotDetail, PermissionMode, ReplyMode};
use crate::error::Result;
use crate::metrics::METRICS;
use crate::permission::{
    is_explicit_reply_word, parse_reply, PendingKind, PermissionReply, PermissionRouter,
};
use crate::platform::{Platform, PlatformCaps};
use crate::types::{
    AgentChunk, CardButton, CardButtonStyle, CardTerminal, ConfigFormField, ConvId, InboundMessage,
    MediaRef, MessageRejectReason, ReplyHint, SessionId, ToolCall,
};
use crate::workspace::{workdir_key, workspace_key};
use imagent_store::{NamedSessionRow, SessionRow, Store};
use parking_lot::RwLock;
use tokio::sync::{mpsc, Mutex};
use tracing::{debug, error, info, warn};

/// per-conv 排队消息上限：runner 在飞期间到达的消息暂存条数。超出回告警并丢弃，
/// 防刷屏把合并后的 prompt 撑爆。
const PENDING_QUEUE_CAP: usize = 100;

/// D2：存在待审批 pending 时，对「未被消费的自由文本」的提示去重间隔——
/// 同一 conv 在该窗口内只提示一次，避免每条消息都刷屏。
const PENDING_HINT_DEDUPE: Duration = Duration::from_secs(60);

/// D7：`/resume` 序号缓存的有效期——缓存按 (conv, sender) 隔离，过期防止
/// 陈旧序号在列表变化后错位。
const RESUME_CACHE_TTL: Duration = Duration::from_secs(600);

/// v1.37：/stop 优雅中断有界等待的缺省预算（[`TaskBudgets::stop_graceful_wait`]
/// 的 from_config 取值；运行参数非用户旋钮，不设独立 config 项）。仅对声明
/// graceful 中断能力的 backend 生效（codex-app 协议中断通常秒级收敛）；
/// 无能力位 backend 走既有立即 abort，不消耗本预算。
const STOP_GRACEFUL_WAIT: Duration = Duration::from_secs(8);

/// Dispatcher 时长类预算聚合（避免构造参数表随配置项继续膨胀）。
#[derive(Debug, Clone, Copy)]
pub struct TaskBudgets {
    /// 单次 agent 运行总超时（`agent_timeout_secs`；默认 3600s=1h，0 = 关闭）。
    pub agent_timeout: Duration,
    /// Ask 权限审批等待回复超时（`permission_ask_timeout_secs`，独立预算）。
    pub permission_ask_timeout: Duration,
    /// 终端 agent `ask_via_im` 等待回复的默认超时（`ask_via_im_timeout_secs`；
    /// 可被请求的 timeout_secs 覆盖，上限 86400）。
    pub ask_via_im_timeout: Duration,
    /// 优雅退出 drain in-flight task 宽限（`shutdown_grace_secs`）。
    pub shutdown_grace: Duration,
    /// 空闲看门狗：agent 连续无输出该时长则终止本轮（`agent_idle_timeout_secs`；
    /// 零值 = 关闭）。
    pub agent_idle_timeout: Duration,
    /// 批处理窗口：runner 起跑前等待后续消息并入同一轮的时长（`batch_window_ms`；
    /// 零值 = 关闭）。
    pub batch_window: Duration,
    /// W2-5：自动 compact 生效阈值（0 = 关闭；v1.19 起为比例档计算结果）。
    pub auto_compact_threshold_tokens: u64,
    /// v1.20 窗口自学习：比例档窗口原料（config `model_context_window_tokens`；
    /// 0 = 绝对值档）。运行期可被 ACP 学习值覆盖（见 Dispatcher 字段注释）。
    pub auto_compact_window_tokens: u64,
    /// v1.20：比例档比例（config `auto_compact_window_ratio`）。
    pub auto_compact_window_ratio: f64,
    /// v1.20：/cron 停机补跑策略（config `cron_catchup`；改动需重启）。
    pub cron_catchup: crate::config::CronCatchup,
    /// W4-1：per-sender 成本上限（美元，滚动 24h；None = 不限）。
    pub sender_daily_cost_limit_usd: Option<f64>,
    /// P2（code-review v13）：全局在飞轮数上限（config `max_concurrent_rounds`；
    /// 0 = 不限制）。生存护栏，非配额——见 config 字段文档。
    pub max_concurrent_rounds: usize,
    /// v1.37：/stop 优雅中断的有界等待预算——先请求 backend 协议层中断，再等
    /// 在飞轮自然结束的最长时长，超时才 abort 兜底。**仅对声明
    /// `supports_graceful_interrupt` 能力位的 backend 消费**（无能力位走既有
    /// 立即 abort，不进入等待）。config 无独立项（运行参数非用户旋钮），
    /// from_config 取 [`STOP_GRACEFUL_WAIT`]；测试收窄防用例拖慢。
    pub stop_graceful_wait: Duration,
}

impl TaskBudgets {
    /// 从 Config 构造（单位换算集中在这一处）。
    pub fn from_config(c: &crate::config::Config) -> Self {
        Self {
            agent_timeout: Duration::from_secs(c.agent_timeout_secs),
            permission_ask_timeout: Duration::from_secs(c.permission_ask_timeout_secs),
            ask_via_im_timeout: Duration::from_secs(c.ask_via_im_timeout_secs),
            shutdown_grace: Duration::from_secs(c.shutdown_grace_secs),
            agent_idle_timeout: Duration::from_secs(c.agent_idle_timeout_secs),
            batch_window: Duration::from_millis(c.batch_window_ms),
            // v1.18：生效阈值（比例档窗口×比例优先，见 Config 文档）。
            auto_compact_threshold_tokens: c.effective_auto_compact_threshold(),
            auto_compact_window_tokens: c.model_context_window_tokens,
            auto_compact_window_ratio: c.auto_compact_window_ratio,
            cron_catchup: c.cron_catchup,
            sender_daily_cost_limit_usd: c.sender_daily_cost_limit_usd,
            max_concurrent_rounds: c.max_concurrent_rounds,
            stop_graceful_wait: STOP_GRACEFUL_WAIT,
        }
    }
}

pub(super) fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}
/// 把字符串按字符截断到 n 个字符，超出则加省略号。
pub(super) fn truncate_str(s: &str, n: usize) -> String {
    let count = s.chars().count();
    let t: String = s.chars().take(n).collect();
    if count > n {
        format!("{t}…")
    } else {
        t
    }
}

/// 人读运行时长（/status 用）：`2d3h` / `4h05m` / `7m` / `42s`。
fn format_uptime(d: Duration) -> String {
    let secs = d.as_secs();
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let mins = (secs % 3_600) / 60;
    let s = secs % 60;
    if days > 0 {
        format!("{days}d{hours}h")
    } else if hours > 0 {
        format!("{hours}h{mins:02}m")
    } else if mins > 0 {
        format!("{mins}m{s:02}s")
    } else {
        format!("{s}s")
    }
}

/// 人读 Duration（S-10：超时/失败文案用，替代 `{:?}` 的 `180s` 裸 Debug 输出）：
/// `45 秒` / `3 分钟` / `2 小时 5 分钟` / `1 天 3 小时`。
fn format_duration_human(d: Duration) -> String {
    let secs = d.as_secs();
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let mins = (secs % 3_600) / 60;
    let s = secs % 60;
    if days > 0 {
        format!("{days} 天 {hours} 小时")
    } else if hours > 0 {
        format!("{hours} 小时 {mins} 分钟")
    } else if mins > 0 {
        format!("{mins} 分钟")
    } else {
        format!("{s} 秒")
    }
}

/// S-7：backend 失败统一文案模板——人可读摘要 + 是否可续接 + 建议动作；
/// 技术细节（原始错误串）只进服务端日志，不再裸发给用户。
fn backend_failure_reply(backend_name: &str) -> String {
    format!(
        "❌ {backend_name} 本轮执行失败，任务未完成。\n\
         已完成的进度已保留：直接重发消息即可续接（想全新开始可发 /new）。\n\
         若持续失败，可发 /doctor 自检；技术细节见服务端日志。"
    )
}

/// [`Dispatcher::build_im_permission_hook`] 早退回复：直接放行（审批集外 /
/// 会话 allow-set 命中）。无 message / 无答案——与旧 bool `true` 返回的
/// 信息面一致。
fn hook_auto_allow_reply() -> PermissionReply {
    PermissionReply {
        allow: true,
        always: false,
        message: None,
        raw_text: None,
        cancelled: false,
        answers: None,
    }
}

/// [`Dispatcher::build_im_permission_hook`] 系统收敛回复（发卡失败 / 回复路由
/// 失效 / 等待超时）：deny + cancelled（非用户答复，与 router.cancel 的系统
/// 收敛语义一致）；无 answers。旧 bool 通道只回 `false`，此处仅补结构化形态。
fn hook_system_deny_reply() -> PermissionReply {
    PermissionReply {
        allow: false,
        always: false,
        message: None,
        raw_text: None,
        cancelled: true,
        answers: None,
    }
}

/// B1 能力门：best-effort 平台调用前查 [`PlatformCaps`]，平台未声明该能力则
/// 返回 false（调用方跳过）。**行为不变**——过此门的族 default 本就是 no-op
/// （ASK 收敛族 / REACTIONS / TYPING / URGENT_TEXT），跳过只省一次注定无效的
/// 往返；default = 文本降级的方法（send_card / send_permission_ask /
/// send_command_card / send_config_form / send_urgent_text 催办）**禁止**过此门
/// ——降级文本本身就是用户可见交付，跳过等于吞消息。
///
/// 「为什么不生效」保持可观测：每族首次跳过记一条 debug（进程级一次——caps
/// 进程内恒定，逐消息重复无信息量）。
fn platform_supports(platform: &dyn Platform, cap: PlatformCaps, family: &'static str) -> bool {
    let caps = platform.capabilities();
    if caps.contains(cap) {
        return true;
    }
    capability_skip_logged(platform, caps, cap, family);
    false
}

/// 能力跳过的 debug 去重（能力位 ≤32 个，u64 位图锁无关够用）。
fn capability_skip_logged(
    platform: &dyn Platform,
    caps: PlatformCaps,
    cap: PlatformCaps,
    family: &'static str,
) {
    static LOGGED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    // 调用方传单能力位（多位于此无意义，取首位）。
    let bit = 1u64 << cap.bits().trailing_zeros();
    if LOGGED.fetch_or(bit, std::sync::atomic::Ordering::SeqCst) & bit == 0 {
        debug!(
            target: "imagent::core",
            platform = platform.name(),
            family,
            caps = %caps.summary(),
            "平台未声明该能力，跳过 best-effort 调用（default 亦为 no-op，行为不变）"
        );
    }
}

/// Wave B-1：审批等待过半的加急催办文案（纯函数，便于单测）。
/// 剩余分钟向上取整（剩 30 秒显示「剩 1 分钟」，宁多勿少）。
/// 真机校准（2026-08）：措辞平台中立——卡片平台按钮/👍 可用，纯文本平台
/// 回复 y/n；审批卡可能已被后续消息顶到上方，指明位置。
fn approval_buzz_text(tool_name: &str, remaining: Duration) -> String {
    let mins = remaining.as_secs().div_ceil(60).max(1);
    format!(
        "⏰ 审批即将超时（剩 {mins} 分钟）：{tool_name}——点上方审批卡的按钮或 👍，回复 y/n 亦可"
    )
}

/// 审批卡 note 行的倒计时警示（真机校准 2026-08：催办双通道之一——patch 卡
/// 片 note 行，上下文内可见；与 buzz 文本同分钟数）。
fn approval_buzz_note(remaining: Duration) -> String {
    let mins = remaining.as_secs().div_ceil(60).max(1);
    format!("⏰ 剩 {mins} 分钟将自动拒绝——点按钮或 👍 均可")
}

/// Wave B-1：审批等待出口（`wait_reply_with_buzz` 的结果，与原 timeout 包裹的
/// 三分支一一对应）。
#[derive(Debug)]
enum AskWaitOutcome {
    /// 用户已回复（allow/deny/always）。
    Replied(crate::permission::PermissionReply),
    /// receiver 被 drop（等待方已离开）。
    Dropped,
    /// 等满预算超时（fail-closed deny 由调用方落地）。
    TimedOut,
}

/// Wave B-1：等待审批回复——等待过半（elapsed ≥ timeout/2）仍未决时，向询问
/// 所在会话发一条 buzz 加急催办（**只发一次**），随后继续等剩余时间。
///
/// 取舍：催办发到询问所在 conv（群 conv 即发群里，询问卡本就贴在那）；
/// 分两段 `timeout` 而非 select 环路，结构上保证「最多提醒一次」。
async fn wait_reply_with_buzz(
    rx: tokio::sync::oneshot::Receiver<crate::permission::PermissionReply>,
    conv: &ConvId,
    tool_name: &str,
    timeout: Duration,
    platform: &dyn Platform,
) -> AskWaitOutcome {
    let mut rx = rx;
    let started = Instant::now();
    let half = timeout / 2;
    // 前半程：oneshot Receiver 是 Unpin，按引用等待（未决时 rx 仍可继续用）。
    match tokio::time::timeout(half, &mut rx).await {
        Ok(Ok(r)) => AskWaitOutcome::Replied(r),
        Ok(Err(_)) => AskWaitOutcome::Dropped,
        Err(_) => {
            // 过半未决：双通道催办（均 best-effort，失败仅 log 不影响等待）——
            // ① patch 审批卡的 note 行为倒计时警示（卡片平台上下文内可见；
            //    复用 P10-③ note 联动，纯文本平台 no-op）；
            // ② 加急文本推送（buzz 弹窗——用户可能没开聊天窗口，note patch
            //    无法主动触达；真机校准 2026-08 保留文本的根本原因）。
            // B1：①过 ASK 能力门（无卡可收敛的平台跳过注定 no-op 的调用）；
            // ②**不过门**——send_urgent_text 的 default 降级为普通文本，这条
            // 催办文本本身就是纯文本平台的交付（跳过等于吞催办）。
            let remaining = timeout.saturating_sub(started.elapsed());
            let text = approval_buzz_text(tool_name, remaining);
            let note = approval_buzz_note(remaining);
            if platform_supports(platform, PlatformCaps::ASK, "ask") {
                let _ = platform
                    .note_queued_on_ask(conv, &note, &ReplyHint::None)
                    .await;
            }
            if let Err(e) = platform
                .send_urgent_text(conv, &text, &ReplyHint::None)
                .await
            {
                tracing::warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    error = %e,
                    "审批过半催办发送失败（不影响等待）"
                );
            }
            // 继续等剩余时间（从轮次起点算，催办耗时不再挤占用户预算）。
            match tokio::time::timeout(timeout.saturating_sub(started.elapsed()), rx).await {
                Ok(Ok(r)) => AskWaitOutcome::Replied(r),
                Ok(Err(_)) => AskWaitOutcome::Dropped,
                Err(_) => AskWaitOutcome::TimedOut,
            }
        }
    }
}

/// Wave B-9：断档续接词表——「继续」类极短 prompt 命中且当前无可续接会话时，
/// 回复前置断档提示（用户预期续接旧会话、实际开了新会话，明确告知优于装正常）。
/// 词条精确全字匹配（trim + 小写）——中文条目 ≤4 字、英文 go on/continue 略长，
/// 全字匹配本身即白名单，无误伤面（长句不会命中）。
fn is_continuation_prompt(text: &str) -> bool {
    const WORDS: &[&str] = &["继续", "接着", "然后", "go on", "continue"];
    let t = text.trim();
    WORDS.contains(&t.to_ascii_lowercase().as_str())
}

/// Wave B-2：长任务完成强提醒文案（纯函数，便于单测）：
/// `✅ 任务完成 · 12m30s · $0.012`（usage 缺失时省略成本段）。
fn task_done_buzz_text(elapsed: Duration, usage_display: Option<&str>) -> String {
    let secs = elapsed.as_secs();
    let run = if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{:02}m", secs / 3600, (secs % 3600) / 60)
    };
    match usage_display {
        Some(u) => format!("✅ 任务完成 · {run} · {u}"),
        None => format!("✅ 任务完成 · {run}"),
    }
}

/// Wave B-2：完成强提醒触发条件（纯函数，便于单测）：运行超 5 分钟，或本轮
/// 发生过审批/询问（ask 计数有增量）**且运行超 1 分钟**——两者都意味着用户
/// 等过一段不确定的静默期，值得一条加急通知。含审批的短轮次（真机校准
/// 2026-08：24s 含审批也弹）不触发——刚点完审批的用户显然还在看着会话，
/// 终态卡 footer 已含时长/成本，再推一条纯噪音。
fn should_buzz_done(elapsed: Duration, asks_delta: u64) -> bool {
    elapsed > Duration::from_secs(300) || (asks_delta > 0 && elapsed > Duration::from_secs(60))
}

/// epoch 秒 → 相对时间（`/resume` 列表用）：`42秒前` / `5分钟前` / `3小时前` /
/// `2天前`；超 7 天仍用「N天前」（S-11：不再回退裸 epoch 时间戳——对用户无意义）。
fn format_rel_ts(ts: i64) -> String {
    let d = (now_secs() - ts).max(0);
    if d < 60 {
        format!("{d}秒前")
    } else if d < 3_600 {
        format!("{}分钟前", d / 60)
    } else if d < 86_400 {
        format!("{}小时前", d / 3_600)
    } else {
        format!("{}天前", d / 86_400)
    }
}

/// 格式化工具调用摘要：按 COT 档位展示（P4-6），超出 `max` 标 `…(+N)`。
/// P8-1：摘要是人可读单行（`Bash — git status`），形如
/// `\n\n🔧 工具调用：Bash — git status，Read — src/main.rs …(+3)`。
fn format_tool_summary(tool_calls: &[ToolCall], detail: CotDetail) -> String {
    let max = detail.max_tools();
    let shown: Vec<String> = tool_calls
        .iter()
        .take(max)
        .map(crate::render::tool_text_line)
        .collect();
    let mut s = format!("\n\n🔧 工具调用：{}", shown.join("，"));
    if tool_calls.len() > max {
        s.push_str(&format!(" …(+{})", tool_calls.len() - max));
    }
    s
}
/// 当前活动命名 session 的 config 键：`active_name:<conv_id>`。
/// 不存在/空值表示当前会话为默认未命名 session。
fn active_name_key(conv_id: &str) -> String {
    format!("active_name:{conv_id}")
}
/// 压缩摘要的 config 键：`compact_summary:<conv_id>`。
/// 由 /compact 写入，下次新建 session 时作为前情摘要注入后清除（一次性）。
fn compact_summary_key(conv_id: &str) -> String {
    format!("compact_summary:{conv_id}")
}
/// 错误是否指示 iLink session 过期（需重新 login）。///
/// 专用 `CoreError::SessionExpired` variant，靠类型判定而非 Display 子串（更鲁棒）。
fn is_session_expired_err(e: &crate::error::CoreError) -> bool {
    matches!(e, crate::error::CoreError::SessionExpired(_))
}

/// 消息是否可能作为权限审批回复被消费：非空且非斜杠命令。
/// 斜杠命令（如 `/stop`）在等待审批期间也必须可执行——否则会被当 deny 吞掉，
/// 用户将无法中断正等审批的任务；空文本（纯媒体消息）同样不消费。
fn is_permission_reply_candidate(text: &str) -> bool {
    let t = text.trim();
    !t.is_empty() && !t.starts_with('/')
}

/// 私聊 conv 判定（陌生人提示分流用）：按「明确的单人会话前缀」白名单识别——
/// 飞书私聊 `feishu:ou_*`、ilink / wecom 均为单人会话。识别不了的多方形态
/// （飞书群 `feishu:oc_*`、话题群、评论线程 `feishu:comment:*`）一律按非私聊
/// 处理（保持既有静默行为，宁可漏发引导不误发）。
fn is_p2p_conv(conv: &str) -> bool {
    conv.starts_with("feishu:ou_") || conv.starts_with("ilink:") || conv.starts_with("wecom:")
}

/// 合并一批排队消息为一轮 prompt 载体：非空文本拼接、media / media_errors
/// 拼接；sender 与 reply_hint 取首条（各消息入队前已各自过白名单）。
/// P10-④：批内出现**多个不同发送者**（群聊多人）时给各段加说话人标注——
/// 合并不再丢失归属，agent 能区分谁说了哪句；单人连发保持原样（不加噪音）。
/// 排队元素（见 [`ConvState::queue`] 字段文档）。
#[derive(Debug)]
struct QueuedMsg {
    /// queued_messages.rowid；0 = 持久化失败（仅内存，崩溃即丢——与旧无持久化
    /// 行为等同，warn 已在入队处记录）。
    rowid: i64,
    msg: InboundMessage,
}

/// v1.23 说话人归属：标注名——优先展示名，回退 open_id 前 10 位（群聊中
/// agent 与用户都能分辨「谁在说话」；裸 open_id 对 agent 上下文不可解析）。
fn sender_label(msg: &InboundMessage) -> String {
    msg.sender_name
        .as_deref()
        .filter(|n| !n.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| msg.sender.0.chars().take(10).collect())
}

fn merge_batch(batch: Vec<InboundMessage>) -> InboundMessage {
    let multi_sender = batch
        .iter()
        .map(|m| m.sender.0.as_str())
        .collect::<std::collections::HashSet<_>>()
        .len()
        > 1;
    let mut it = batch.into_iter();
    let mut first = it.next().expect("merge_batch: batch 非空");
    let first_label = sender_label(&first);
    let mut texts: Vec<String> = first
        .text
        .take()
        .filter(|t| !t.trim().is_empty())
        .map(|t| {
            if multi_sender {
                format!("【{first_label}】{t}")
            } else {
                t
            }
        })
        .into_iter()
        .collect();
    for m in it {
        let label = sender_label(&m);
        if let Some(t) = m.text.filter(|t| !t.trim().is_empty()) {
            texts.push(if multi_sender {
                format!("【{label}】{t}")
            } else {
                t
            });
        }
        first.media.extend(m.media);
        first.media_errors.extend(m.media_errors);
    }
    first.text = if texts.is_empty() {
        None
    } else {
        Some(texts.join("\n\n"))
    };
    first
}

/// P10：排队消息 → 展示摘要（最新一条）：文本取前 40 字符（S-6：按注释口径
/// 截断，防长消息把卡片 footer 撑爆）；纯媒体给占位。
pub(super) fn latest_snippet(msg: &InboundMessage) -> String {
    match msg.text.as_deref() {
        Some(t) if !t.trim().is_empty() => truncate_str(t.trim(), 40),
        _ if !msg.media.is_empty() => "（图片/文件）".to_string(),
        _ => String::new(),
    }
}

/// 统一 `/resume` 列表条目（P4-11）：IM 会话历史 ∪ 本机同项目 agent 会话。
#[derive(Debug, Clone)]
struct ResumeEntry {
    session_id: String,
    /// epoch 秒。
    updated_at: i64,
    /// 产生该会话的后端类型（历史行带原始 kind；本机会话按当前后端）。
    agent_kind: String,
    /// 首条用户消息摘要（本机扫描有；纯历史行可能空，展示回退 id 前缀）。
    first_prompt: String,
    /// 本机（电脑端）会话——不在 IM 历史表里的扫描结果；接管时附分叉提示。
    from_local: bool,
    /// 本机会话记录的工作目录（jsonl cwd；P5-15 接管前校验用）。
    cwd: Option<String>,
}

/// /resume 列表缓存（D7）：key = sender（conv 由 [`ConvState`] 表键承载——
/// T18 并入单表前为 (conv, sender) 二元组），值带写入时刻（TTL 惰性过期）。
type ResumeCache = HashMap<String, (Instant, Vec<ResumeEntry>)>;

/// T11（v13 #4）：轮次内部进度快照（/tasks 面板数据源）。round 消费循环在
/// TodoList / ToolUse chunk 处更新（std Mutex 短临界区，零 IO——chunk 消费路径
/// 不因面板观测增加任何 await）；/tasks 只读克隆。纯文本平台（wecom/ilink）与
/// 「不想翻卡片」场景由此获得轮次内部进度入口（/status 只有轮级摘要，此前
/// checklist 进度仅卡片平台可见）。
#[derive(Debug, Default, Clone)]
pub(super) struct RoundSnapshot {
    /// 最新任务清单（TodoList chunk 全量替换语义）。
    pub(super) todos: Vec<crate::types::TodoItem>,
    /// 本轮工具调用累计次数。
    pub(super) tool_calls: usize,
    /// 最近一次工具调用单行摘要（`Bash — git status`，展示格式即拼好）。
    pub(super) last_tool: Option<String>,
}

/// 在飞轮次句柄（v1.17 steering）：
/// - `abort`：/stop 中断用（原裸 AbortHandle）；
/// - `steer`：运行中转向通道（control 通道 CLI 支持；None = 不支持，消息排队）；
/// - `snapshot`：T11 轮次进度共享快照（消费循环写、/tasks 读）。
#[derive(Clone, Debug)]
pub(super) struct RoundHandle {
    pub(super) abort: tokio::task::AbortHandle,
    pub(super) steer: Option<tokio::sync::mpsc::Sender<String>>,
    /// v1.26 /status 明细：轮次起跑时刻 + 任务摘要（task_digest 同源）。
    pub(super) started: std::time::Instant,
    pub(super) digest: Option<String>,
    /// T11：进度快照句柄（Arc 共享——/stop remove 句柄后消费循环仍持有至轮末）。
    pub(super) snapshot: Arc<std::sync::Mutex<RoundSnapshot>>,
}

/// v1.58：在飞委托副轮句柄（/stop 中断入口 + /status 在飞可见性）。副轮可
/// 并发（`/delegate` 连发、与 agent 侧 MCP 调用并存），故 ConvState 持
/// Vec——单槽顶替会让先到副轮失去取消入口（跑满预算）。`abort` 触发后
/// `api.run` future drop → backend spawn 的 kill_on_drop 杀副子进程（
/// [`crate::delegate::DelegateApi`] 契约注明的取消依赖）。
#[derive(Clone, Debug)]
pub(super) struct DelegateRunHandle {
    /// 注册 id（进程内单调；收尾摘除按 id 精确移除，防同名连续两轮的 ABA）。
    pub(super) id: u64,
    pub(super) abort: tokio::task::AbortHandle,
    /// 委托名（/status 展示 + /stop 回执文案）。
    pub(super) name: String,
    /// 副轮起跑时刻（/status 已跑时长）。
    pub(super) started: std::time::Instant,
}

/// 副轮注册 id 发号器（进程内单调；static 免 Dispatcher 依赖——socket 连接
/// task 是无 &self 的关联函数）。
static DELEGATE_RUN_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

pub(super) fn next_delegate_run_id() -> u64 {
    DELEGATE_RUN_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// T8（v13 安全批）：webhook 暴露面摘要——`/doctor` 安全自检的入口面数据源。
/// core 拿不到 Config 与 webhook server 的绑定事实（server 在 main 装配），
/// 由 main 在 spawn webhook server 处把判定原料注入 Dispatcher（风格对齐
/// [`Dispatcher::set_approval_tools`]）。bool 向量足够支撑三档判定：
/// 非 loopback × 有无 secret（🔴 漂移）/ 非 loopback × 全 secret（🟡 重放
/// 防护提示）/ loopback（🟢）。
#[derive(Debug, Clone, Default)]
pub struct WebhookExposure {
    /// webhook server 是否在监听（webhook_addr 有效解析且 `[[webhook]]` 非空）。
    pub listening: bool,
    /// 绑定地址是否 loopback（127.x / ::1——仅本机可达）。
    pub loopback: bool,
    /// 每条 `[[webhook]]` 是否配置了验签 secret（与条目同序）。
    pub entry_secrets: Vec<bool>,
    /// 任一条目启用时间戳防重放协议（`replay_window_secs > 0`）。
    pub any_replay_window: bool,
}

pub struct Dispatcher {
    platform: Arc<dyn Platform>,
    backend: Arc<dyn Backend>,
    /// 批 A/2 多引擎注册表：除 default（`backend` 字段）外的可用引擎实例
    ///（name → 实例）。main 启动装配（claude-cli / codex-app 常驻 + config.agent
    /// 指定者，同名去重；见 bin 的 `build_extra_backends`），启动后不可变——
    /// SIGHUP 只热载参数不换后端实现。`/backend` 会话级切换的合法名集合由此
    /// 界定；ImPermissionHook 在 run() 注入**全部**注册实例（hook 为
    /// dispatcher 级 Arc，Clone 共享安全）。
    extras: RwLock<HashMap<String, Arc<dyn Backend>>>,
    store: Store,
    auth: Auth,
    default_workdir: PathBuf,
    allowed_tools: Arc<RwLock<Vec<String>>>,
    /// per-conv 串行锁：同一会话的 agent 任务排队执行，避免 session 冲突。
    conv_locks: Mutex<HashMap<String, Arc<Mutex<()>>>>,
    /// IM 权限审批路由（Ask 闭环用）。
    router: Arc<PermissionRouter>,
    /// 权限审批模式（存 **default 后端启动期解析结果**——backend 经共享句柄
    /// 直接消费；SIGHUP / `/perm` 热切写此句柄）。
    permission_mode: Arc<RwLock<PermissionMode>>,
    /// 批 A/2：config **原始**权限档位（Auto 不预解析）。`Auto` 一旦解析成
    /// AutoClaude/Off 就丢失「按后端再解析」的信息，per-conv 现算必须以 raw
    /// 为基准（见 [`Self::effective_permission_mode`]）。构造时取
    /// `permission_mode` 参初值（测试构造传具体档 = 恒等），main 启动 /
    /// SIGHUP 重载 / `/perm` 热切注入真实 config 值。
    raw_permission_mode: RwLock<PermissionMode>,
    /// 单次 agent 运行超时。超时则中止该次 run（backend 的 kill_on_drop 杀子进程）。
    agent_timeout: std::time::Duration,
    /// 权限审批（Ask）等待用户回复的超时（S-3：独立预算，不挤占 agent_timeout）。
    permission_ask_timeout: std::time::Duration,
    /// 终端 agent `ask_via_im` 等待回复的默认超时（socket ask 分支用）。
    ask_via_im_timeout: std::time::Duration,
    /// 优雅退出 drain in-flight task 的宽限期（R-1：原硬编码 30s）。
    shutdown_grace: std::time::Duration,
    /// v1.37：/stop 优雅中断有界等待预算（协议中断后等在飞轮自然结束，
    /// 超时 abort 兜底；来源 `TaskBudgets.stop_graceful_wait`，测试收窄）。
    stop_graceful_wait: std::time::Duration,
    /// 空闲看门狗：agent 连续无输出该时长则终止本轮（零值 = 关闭）。
    /// `/config agent_idle_timeout_secs` 可热改，故共享句柄。
    agent_idle_timeout: Arc<RwLock<Duration>>,
    /// 批处理窗口：runner 起跑前等待后续消息并入同一轮的时长（零值 = 关闭）。
    /// `/config batch_window_ms` 可热改，故共享句柄。
    batch_window: Arc<RwLock<Duration>>,
    /// W2-5：自动 compact 阈值（tokens；0 = 关闭）。config 注入。
    /// v1.18：AtomicU64——SIGHUP 热改（此前启动快照，改 config 须重启）。
    auto_compact_threshold: std::sync::atomic::AtomicU64,
    /// v1.20 窗口自学习：比例档当前窗口（初始 = config，ACP `UsageUpdate.size`
    /// 学习后覆盖——仅比例档激活时生效；绝对值档/关闭尊重显式配置）。
    auto_compact_window: std::sync::atomic::AtomicU64,
    /// v1.20：比例档比例（与窗口配套重算；SIGHUP 热改故 RwLock）。
    auto_compact_ratio: parking_lot::RwLock<f64>,
    /// v1.20：绝对值档阈值（窗口=0 时生效；学习不覆盖显式绝对值档）。
    auto_compact_absolute: parking_lot::RwLock<u64>,
    /// v1.20：/cron 停机补跑策略（Copy 值，启动注入；改动重启生效）。
    pub(crate) cron_catchup: crate::config::CronCatchup,
    /// W4-1：per-sender 成本上限（美元，滚动 24h；None = 不限）。config 注入。
    sender_cost_limit: Option<f64>,
    /// 工具过程（COT）展示档位（P4-6）：`/config cot_detail` 可热改。
    cot_detail: Arc<RwLock<CotDetail>>,
    /// 进程启动时刻（`/status` uptime 用）。
    started_at: Instant,
    /// 快捷命令（v1.17）：config `shortcuts`（name → prompt 模板，`$args`
    /// 占位）。main 启动/SIGHUP 经 [`Dispatcher::set_shortcuts`] 注入。
    shortcuts: Arc<std::sync::RwLock<HashMap<String, String>>>,
    /// v1.18 review：per-sender 成本上限提示的最近通知时刻（W4-1 刷屏去重）。
    /// 超限 sender 的每条入站消息（含 cron 合成的每分钟一条）此前都回一条
    /// 「用量已达上限」——cron 场景一天刷 1440 条。1 小时内同 sender 只提示
    /// 一次（拒绝照常，只是不再重复说服）。进程内状态即可。
    budget_notice_last: Mutex<HashMap<String, i64>>,
    /// v1.21 review：排队上限告警的 per-conv 去重（与 budget_notice_last 同款
    /// 手法）——队列打满时每条超限消息都回一条 IM 告警，webhook/cron 洪泛下
    /// 刷屏且可能触发平台频控；1 小时内同 conv 只提示一次（丢弃照常）。
    queue_cap_notice_last: Mutex<HashMap<String, i64>>,
    /// T18：per-conv 状态单表（结构、锁纪律与 LRU 驱逐见 [`ConvState`]）。
    /// tokio Mutex 对齐既有 per-conv map 风格（原 `running`/`queues` 等同款）；
    /// 临界区纯内存读写，无同步上下文访问点（std Mutex 换锁收益不存在）。
    conv_states: ConvStates,
    /// Wave B-4：quiet_hours 原文（config 注入，仅 /config 展示用——降级判定在
    /// 各平台实现侧，core 不重复实现时区逻辑）。
    quiet_hours_raw: RwLock<Option<String>>,
    /// P7-A3：陌生人被 @ 提示开关（config 注入，set_prefs 热设；共享句柄）。
    stranger_mention_hint: RwLock<bool>,
    /// 私聊陌生人引导开关（config 注入，默认 true——私聊是主动来找 bot 的，
    /// 无探测面；与群内 stranger_mention_hint 的静默默认相反，见 config 注释）。
    stranger_p2p_hint: RwLock<bool>,
    /// P7-A4：回复形态偏好（card/text，/config 可热改）。
    reply_mode: Arc<RwLock<ReplyMode>>,
    /// 审批集（ask 模式下仅清单内工具过 IM 审批，其余放行；空 = 全部过审）。
    /// main 启动注入 + SIGHUP 热重载（见 [`Self::set_approval_tools`]）。
    approval_tools: Arc<RwLock<Vec<String>>>,
    /// 管理员 sender（可 /allow /config /perm /admin）。S2：空 = **无人**是
    /// 管理员（IM 内管理命令全部不可用，须通过 CLI / setup 配置 admin_senders）。
    admin_senders: Arc<RwLock<Vec<String>>>,
    /// W3-3：per-conv 最近一轮的用户 prompt（/retry 与失败快捷操作卡用）。
    /// 上限 500 条（超量整体清空——粗防泄漏，语义无损）。
    /// 优雅退出信号（P1-5）：收到 SIGINT/SIGTERM 后 cancel，run() 停止收新消息并
    /// drain。D4：改用 CancellationToken（持久信号）——`Notify::notify_waiters` 只
    /// 唤醒**已注册**的等待者，信号先于监听者 await 到达时存在丢失窗口。
    shutdown: Arc<tokio_util::sync::CancellationToken>,
    /// in-flight handle task 集合（P1-5）：drain 时等待其完成，避免 SIGKILL 正在
    /// 写文件的 agent 子进程导致半写。task 完成自动移除。
    tasks: Arc<Mutex<tokio::task::JoinSet<()>>>,
    /// D12：permission socket accept task 是否已 spawn（幂等防重复 spawn；
    /// run() 启动与 /perm ask 热切共用同一路径）。
    socket_spawned: std::sync::atomic::AtomicBool,
    /// P2（code-review v13）：全局并发护栏——跨 conv 的在飞 agent 轮数上限。
    /// `running` 表只做 per-conv 串行，N 个 conv 在飞 = N 个 agent 子进程，
    /// 多群/cron 齐点/webhook 风暴下无界（内存与 API 配额同炸）。信号量在
    /// runner 持 conv 锁后、spawn agent 前获取，等待期间该 conv 后续消息照常
    /// 排队。SIGHUP 热改 = 重建信号量（见 [`Self::reload_max_concurrent_rounds`]，
    /// 只影响后续 acquire；在飞 permit 与已排队等待者不受影响）。
    round_gate: parking_lot::RwLock<RoundGate>,
    /// T4（P1-3）：「allowed_tools 非全量 × 后端不支持逐工具白名单」告警的
    /// 去重状态——最近一次评估时的工具清单签名（同签名不重复 warn，配置
    /// 变更后再进入告警态重新告警）。见 [`Self::capability_surface_warnings`]。
    allowlist_warn_state: parking_lot::Mutex<Option<Vec<String>>>,
    /// T4（P3-3）：「permission_mode = allow/deny × 非 FullLoop」告警的去重
    /// 状态——最近一次评估时的档位签名。语义同 [`Self::allowlist_warn_state`]。
    perm_mode_warn_state: parking_lot::Mutex<Option<PermissionMode>>,
    /// 【P2 能力矩阵 · code-review v14】：「off/auto（解析为 off）× claude-acp
    /// 形态后端」告警的去重状态——最近一次评估时的档位签名。语义同
    /// [`Self::allowlist_warn_state`]（离开告警态清空，再进入重新告警）。
    acp_off_warn_state: parking_lot::Mutex<Option<PermissionMode>>,
    /// T8（v13 安全批）：webhook 暴露面摘要（main 在 spawn webhook server 处
    /// 注入一次；server 不随 SIGHUP 重启，摘要与 server 同生命周期——不设
    /// 热载）。`/doctor` 安全自检读取。
    webhook_exposure: parking_lot::RwLock<WebhookExposure>,
    /// T12（v13 产品批 #3）：Bitable 数据面句柄（feishu 实现）。None = 未启用
    ///（config `feishu_bitable_app_token`/`table_id` 不齐备或非 feishu 平台）。
    /// main 启动注入 + SIGHUP 热改（见 [`Self::set_bitable`]）；socket accept
    /// task 经 Arc clone 共享读取（`kind=bitable` 请求路由到它，见 socket.rs）。
    /// `parking_lot` RwLock：临界区只做 clone，无 await。
    bitable: Arc<RwLock<Option<Arc<dyn crate::bitable::BitableApi>>>>,
    /// v1.31 委托编排句柄（main 装配的 `DelegateApi` 实现）。None = 未启用
    ///（config 无 `[[delegate]]` 条目）。main 启动注入 + SIGHUP 热改（见
    /// [`Self::set_delegate`]）；socket accept task 经 Arc clone 共享读取（`kind=delegate`
    /// 请求路由到它），`/delegate` 命令同读此句柄。
    delegate: DelegateHandle,
    /// v1.41 peer 出站句柄（网关伪装 Claude Code peer）。None = 未启用
    ///（config `peer_enabled = false` 或 PeerServer 启动失败）。main 启动注入
    ///（[`Self::set_peer_sender`]，无热改——PeerServer 随进程生命周期）；消费方：
    /// `peer:` 会话文本出站拦截（[`Self::dispatch_peer_message`]）、`/to`、
    /// `/peers` 命令。`parking_lot` RwLock：临界区只做 clone，无 await。
    peer: parking_lot::RwLock<Option<Arc<crate::peer::PeerSender>>>,
}

/// P2（code-review v13）：全局在飞轮数闸门。`limit` = 配置上限（0 = 不限制，
/// 此时 `sem` 不参与获取）；`sem` 持有跨整轮（含自动 compact 轮）。重建 =
/// 热改上限（旧 permit 继续有效，新 acquire 走新闸）。
pub(crate) struct RoundGate {
    pub(crate) limit: usize,
    pub(crate) sem: Arc<tokio::sync::Semaphore>,
}

impl RoundGate {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            sem: Arc::new(tokio::sync::Semaphore::new(limit)),
        }
    }
}

/// T18（v13 还债批 #1，结构性）：per-conv 状态单表。
///
/// 此前 Dispatcher 持有 ~10 张按 conv 键控的独立 map（排队队列 / 排队提示 /
/// 在飞轮次 / 停止标记 / 空闲看门狗覆盖 / COT 覆盖 / 待审批提示去重 / 压缩
/// 失败退避 / 轮次发起者 / resume 缓存），分散加锁、靠注释维持「锁序
/// queues→{running,hints} 单向」纪律。收敛为单表后：一把锁、临界区内**零
/// await 零 IO**（纯内存读写，见 [`Dispatcher::with_conv`]）；话题群 conv 无限
/// 基数下的慢泄漏（P3-5）由 LRU 驱逐兜底（豁免矩阵见
/// [`Dispatcher::evict_idle_conv_states`]）。跨 await 的复合操作沿用
/// 「锁内快照 → 锁外决策/IO → 锁内回写」模式（S-3/S-4 的复查手法）。
///
/// 十张 map 已全部并入（语义与原独立 map 完全一致，见各字段注释；迁移批次
/// 见 CHANGELOG T18）。`conv_locks` 是串行化原语不是状态，保持独立。
#[derive(Debug)]
pub(crate) struct ConvState {
    /// P6-9：空闲看门狗覆盖（原 `idle_overrides` map）——`Some(ZERO)` = 本会话
    /// 关闭；None = 跟随全局 `agent_idle_timeout`。进程内（会话级旋钮，不落盘）。
    idle_override: Option<Duration>,
    /// Wave B-7：COT 档位覆盖（原 `cot_overrides` map，`/config cot`，白名单
    /// 用户可改自己会话）——None = 跟随全局 `cot_detail`（`/config cot_detail`，
    /// admin）。进程内（会话级偏好，不落盘）。
    cot_override: Option<CotDetail>,
    /// D2：最近一次「存在待审批项」提示的时刻（原 `pending_hint_last` map，
    /// [`PENDING_HINT_DEDUPE`] 去重）。
    pending_hint_last: Option<Instant>,
    /// v1.21 review：自动压缩失败的退避起点（原 `compact_fail_last` map，
    /// epoch 秒）——失败后 1 小时内不再自动尝试（手动 /compact 不受限）。
    compact_fail_last: Option<i64>,
    /// per-conv `/resume` 列表缓存（原 `resume_cache` map，P4-11/D7）：key =
    /// sender（群聊多用户共用 conv，仅按 conv 缓存会互相覆盖错位）；值带写入
    /// 时刻，超 [`RESUME_CACHE_TTL`] 惰性过期；S-16：选中不移除条目（防序号
    /// 前移错位）。
    resume_cache: ResumeCache,
    /// P0-4（v1.17）：停止标记（原 `stop_requested` map，epoch 秒）。/stop 在
    /// 批窗口/注册间隙查无在飞句柄、但 conv 锁被 runner 持有时设置；runner
    /// 循环取批后起跑前检查，命中（60s 内）则本批不启动；轮次起跑前按
    /// 「起点水位之后新增」复查。过期兜底防 stray /stop 误杀之后不相关的轮次。
    stop_requested: Option<i64>,
    /// P2（code-review v13）：当前轮次发起者（原 `round_initiators` map，sender
    /// id）——审批锚定用。轮次起跑时与 `note_round_initiator` 同步记录，
    /// run_agent_round 统一收尾清除；/compact 自动轮在轮次收尾后触发，届时
    /// 已清除（锚定回退 None，宁漏拒不误拒）。socket/hook 侧注册 pending 时
    /// 据此锚定发起者（跨任务经 [`ConvStates`] 句柄共享本表）。
    round_initiator: Option<String>,
    /// P10：排队状态（原 `queued_hints` map，count + 最新摘要 + steered 注入
    /// 计数）——入队路径写、取批//stop 清、CardSession 每次 patch 拉取渲染进
    /// Running footer（状态上卡，不发消息；patcher 经 [`ConvStates`] 句柄
    /// 共享读取）。
    queued_hint: Option<crate::card_session::QueuedHint>,
    /// 在飞 agent 轮次句柄（原 `running` map，`/stop` 中断用；/compact 摘要
    /// 轮同样注册）。同 conv 轮次串行（conv 锁保证），插入/移除无 ABA。
    running: Option<RoundHandle>,
    /// v1.58：在飞委托副轮句柄集（`/delegate` 命令与 `kind=delegate` socket
    /// 路径注册；`/stop` 中断入口 + `/status` 可见性）。副轮不占 conv 串行
    /// 锁、可并发——Vec 按 id 注册/摘除（注册点 [`register_delegate_run`]，
    /// 收尾摘除 [`unregister_delegate_run`]，/stop 全量 take）。
    delegate_run: Vec<DelegateRunHandle>,
    /// 批处理队列（原 `queues` map）——runner 在飞期间到达的消息暂存。
    /// **Some = runner 活跃**（含取批后的空 Vec：L4 留空不删语义），None =
    /// 无 runner。入队与取批同锁原子判定，杜绝 lost-wakeup。排队元素：内存
    /// 消息 + 持久化行 rowid（0 = 落行失败，无崩溃保护）。v1.18 review：
    /// 取批/撤回/drop 按 rowid 精确删行，替代整 conv DELETE（防连带删掉并发
    /// 入队的新消息的行）。
    queue: Option<Vec<QueuedMsg>>,
    /// LRU 驱逐依据：最近一次**写**该 conv 状态的时刻。读路径不续命——活跃
    /// conv（在飞轮 / 排队）本就由豁免矩阵保护，此字段只需刻画「静默会话的
    /// 陈旧度」。
    last_touched: Instant,
}

impl Default for ConvState {
    fn default() -> Self {
        Self {
            idle_override: None,
            cot_override: None,
            pending_hint_last: None,
            compact_fail_last: None,
            resume_cache: HashMap::new(),
            stop_requested: None,
            round_initiator: None,
            queued_hint: None,
            running: None,
            delegate_run: Vec::new(),
            queue: None,
            last_touched: Instant::now(),
        }
    }
}

impl ConvState {
    /// CardSession patcher 的排队提示展示快照（P10：footer「排队 N 条 / 已
    /// 注入 N 条」）。跨模块只读入口——`queued_hint` 字段本身不外露。
    pub(crate) fn queued_hint_display(&self) -> Option<String> {
        self.queued_hint
            .as_ref()
            .and_then(crate::card_session::queued_hint_display)
    }

    /// 全字段空（无任何有效状态）——回到此形态即删 entry：表不因空 entry 累积，
    /// 驱逐语义也更精确（「此 conv 无内存状态」等价重启前的干净形态）。
    fn is_empty(&self) -> bool {
        self.idle_override.is_none()
            && self.cot_override.is_none()
            && self.pending_hint_last.is_none()
            && self.compact_fail_last.is_none()
            && self.resume_cache.is_empty()
            && self.stop_requested.is_none()
            && self.round_initiator.is_none()
            && self.queued_hint.is_none()
            && self.running.is_none()
            && self.delegate_run.is_empty()
            && self.queue.is_none()
    }
}

/// per-conv 状态表句柄：Dispatcher 持有；需要跨任务共享的读取方（CardSession
/// patcher 的排队提示快照、权限 socket 任务的发起者锚定）经 Arc clone 拿同表。
pub(crate) type ConvStates = Arc<Mutex<HashMap<String, ConvState>>>;

/// ConvState 写路径核心（entry 建立与 last_touched 刷新、回空剪除）。独立
/// 函数形态供无 Dispatcher 引用的共享句柄消费方（socket 连接 task 的副轮
/// 注册/摘除）复用同一份 entry/剪除语义；[`Dispatcher::with_conv`] 是
/// &self 薄封装。
async fn conv_state_write<R>(
    states: &ConvStates,
    conv: &str,
    f: impl FnOnce(&mut ConvState) -> R,
) -> R {
    let mut map = states.lock().await;
    let cs = map.entry(conv.to_string()).or_default();
    cs.last_touched = Instant::now();
    let r = f(cs);
    if cs.is_empty() {
        map.remove(conv);
    }
    r
}

/// v1.58：在飞副轮注册（`/delegate` 命令与 `kind=delegate` socket 路径共用；
/// socket 连接 task 无 Dispatcher 引用，经本函数与 with_conv 同语义写表）。
pub(super) async fn register_delegate_run(states: &ConvStates, conv: &str, h: DelegateRunHandle) {
    conv_state_write(states, conv, |cs| cs.delegate_run.push(h)).await;
}

/// v1.58：副轮收尾摘除（按 id 精确移除——同 conv 并发多副轮互不误删；
/// /stop 已全量 take 时 retain 不命中为 no-op）。
pub(super) async fn unregister_delegate_run(states: &ConvStates, conv: &str, id: u64) {
    conv_state_write(states, conv, |cs| cs.delegate_run.retain(|h| h.id != id)).await;
}

/// v14 P2-10：spawn 后把真实 abort 句柄回填进占位注册条目（单次锁内原子完成
/// ——/stop 的全量 take 无法穿插在「检查在表」与「回填」之间）。条目已被
/// /stop 抢先 take（rid 不在表）→ 返回 true，调用方须对刚 spawn 的副轮 task
/// 立即补 abort（spawn 前 abort 无 target 的窗口就此关闭）。表写走
/// [`conv_state_write`]（与 register/unregister 同一份 entry 建立 / 空表剪除
/// 语义——stop_won 路径闭包后状态回空自动剪除，不留空 entry）。
///
/// v1.62.0 期间曾因 `mod misc` 私有于 `commands` 子树（socket 侧路径命名撞
/// E0603）在 socket.rs 落过一份镜像副本；现上提至本文件单一实现，`/delegate`
/// 命令路径与 `kind=delegate` socket 路径共用。
pub(super) async fn rebind_delegate_run(
    states: &ConvStates,
    conv: &str,
    id: u64,
    abort: tokio::task::AbortHandle,
) -> bool {
    conv_state_write(states, conv, |cs| {
        match cs.delegate_run.iter_mut().find(|h| h.id == id) {
            Some(h) => {
                h.abort = abort;
                false
            }
            None => true,
        }
    })
    .await
}

/// T12：Bitable 数据面共享句柄（Dispatcher 与 permission socket accept task
/// 共享——`kind=bitable` 请求在连接处理里读当前值，SIGHUP 热改即时可见）。
pub(crate) type BitableHandle = Arc<RwLock<Option<Arc<dyn crate::bitable::BitableApi>>>>;

/// v1.31：委托编排共享句柄（语义同 [`BitableHandle`]——`kind=delegate` 请求与
/// `/delegate` 命令读当前值，SIGHUP 重建的委托表对后续调用即时可见）。
pub(crate) type DelegateHandle = Arc<RwLock<Option<Arc<dyn crate::delegate::DelegateApi>>>>;

/// T18：per-conv 状态表粗上限（housekeeping 60s 节拍 LRU 驱逐；远超单部署
/// 常见会话数，对齐 feishu 侧 PER_CONV_MAP_CAP 的量级取舍）。
const CONV_STATES_CAP: usize = 512;

/// T4（P1-3）：「allowed_tools 在该后端不生效」的告警/回执文案（None = 该
/// 组合无需提示）。warn 与展示共用同一份事实文案，避免两处口径漂移。
pub(crate) fn allowlist_divergence_notice(
    tools: &[String],
    backend_name: &str,
    supports_allowlist: bool,
) -> Option<String> {
    if !crate::backend::tool_allowlist_diverges(tools, supports_allowlist) {
        return None;
    }
    Some(format!(
        "allowed_tools = {tools:?} 在后端 {backend_name} 不按逐工具白名单生效：\
         当前后端不支持 allowed_tools 收敛，工具面实际由{}决定，参见 SECURITY.md「已知限制」",
        tool_boundary_mechanism(backend_name)
    ))
}

/// T4（P3-3）：「permission_mode = allow/deny 在该后端无执行点」的告警/回执
/// 文案（None = 该组合无需提示）。
pub(crate) fn perm_mode_dead_notice(
    mode: PermissionMode,
    backend_name: &str,
    capability: crate::backend::PermissionCapability,
) -> Option<String> {
    if !crate::backend::perm_mode_lacks_execution(mode, capability) {
        return None;
    }
    Some(format!(
        "permission_mode = \"{}\" 在后端 {backend_name}（{}）无执行点（无审批回调），\
         实际边界 = allowed_tools / 后端沙箱",
        mode.as_str(),
        capability.as_str()
    ))
}

/// 【P2 能力矩阵 · code-review v14】：「off/auto（解析为 off）× claude-acp 形态
/// 后端」象限的告警文案（None = 无需提示）。该象限下网关对 ACP 的
/// session/request_permission 一律自动放行（等同 allow），叠加 P1-3 已知限制
///（allowed_tools 在 ACP 后端不生效）后，高危工具完全不再经 IM 审批——与
/// claude-cli 的同档位行为（off 下工具面仍被 --allowedTools 收敛）不同。两个
/// FullLoop 后端间安全姿态静默分叉，用户极可能以为一致，故显式告警请确认。
/// 判定用能力位签名（FullLoop 且不支持逐工具白名单）而非后端名匹配——目前
/// 唯一命中是 claude-acp，未来同形态后端同样适用。
pub(crate) fn acp_off_mode_notice(
    mode: PermissionMode,
    backend_name: &str,
    capability: crate::backend::PermissionCapability,
    supports_allowlist: bool,
) -> Option<String> {
    if capability != crate::backend::PermissionCapability::FullLoop || supports_allowlist {
        return None;
    }
    // auto 解析：claude-acp 下 auto → off。运行时句柄通常已是解析后的具体档
    //（main 启动/SIGHUP 均先 resolve），这里再 resolve 一次兜底直写 auto 的
    // 路径（与 main 的 resolve 同源，backend_name 即解析依据）。
    if mode.resolve(backend_name) != PermissionMode::Off {
        return None;
    }
    Some(format!(
        "permission_mode = \"{}\" 运行于后端 {backend_name}：网关将自动放行全部权限请求（等同 allow），\
         allowed_tools 白名单在 ACP 后端不生效、高危工具不再经 IM 审批——与 claude-cli 同档位\
         行为（off 下仍有 --allowedTools 收敛）不同，请显式确认。参见 SECURITY.md「已知限制」",
        mode.as_str()
    ))
}

/// T4：不支持逐工具白名单的后端，工具面实际由什么决定（告警文案用）。按
/// backend name 描述已知后端的机制；未知后端给通用描述（能力位才是判定
/// 事实，此处仅文案）。
fn tool_boundary_mechanism(backend_name: &str) -> &'static str {
    match backend_name {
        "claude-acp" => "claude 自身工具策略 + IM 权限审批（ACP 协议无 --allowedTools 等价机制）",
        "codex" => "codex 沙箱档位（-s read-only/workspace-write，allowed_tools 仅粗粒度收敛）",
        "gemini" => "gemini --approval-mode + sandbox（allowed_tools 仅粗粒度收敛）",
        _ => "后端自身的工具策略/沙箱机制",
    }
}

impl Dispatcher {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        platform: Arc<dyn Platform>,
        backend: Arc<dyn Backend>,
        store: Store,
        auth: Auth,
        default_workdir: PathBuf,
        allowed_tools: Vec<String>,
        permission_mode: PermissionMode,
        budgets: TaskBudgets,
        cot_detail: CotDetail,
        admin_senders: Vec<String>,
    ) -> Self {
        Self::new_with_handles(
            platform,
            backend,
            store,
            auth,
            default_workdir,
            Arc::new(RwLock::new(allowed_tools)),
            Arc::new(RwLock::new(permission_mode)),
            budgets,
            cot_detail,
            admin_senders,
        )
    }

    /// 与 [`new`](Self::new) 相同，但接受外部持有的共享句柄
    /// （`allowed_tools` / `permission_mode` 的 `Arc<RwLock>`）。
    ///
    /// main 用此构造，把 `permission_mode` 句柄同时共享给 `ClaudeBackend`，
    /// 使 SIGHUP 热重载对二者同时生效。
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_handles(
        platform: Arc<dyn Platform>,
        backend: Arc<dyn Backend>,
        store: Store,
        auth: Auth,
        default_workdir: PathBuf,
        allowed_tools: Arc<RwLock<Vec<String>>>,
        permission_mode: Arc<RwLock<PermissionMode>>,
        budgets: TaskBudgets,
        cot_detail: CotDetail,
        admin_senders: Vec<String>,
    ) -> Self {
        // 批 A/2：raw 权限档初值 = 构造参（先读后 move——守卫临时值不能活到
        // 结构体字面量末尾）。
        let raw_permission_mode = *permission_mode.read();
        let disp = Self {
            platform,
            backend,
            extras: RwLock::new(HashMap::new()),
            store,
            auth,
            default_workdir,
            allowed_tools,
            conv_locks: Mutex::new(HashMap::new()),
            router: Arc::new(PermissionRouter::new()),
            raw_permission_mode: RwLock::new(raw_permission_mode),
            permission_mode,
            agent_timeout: budgets.agent_timeout,
            permission_ask_timeout: budgets.permission_ask_timeout,
            ask_via_im_timeout: budgets.ask_via_im_timeout,
            shutdown_grace: budgets.shutdown_grace,
            stop_graceful_wait: budgets.stop_graceful_wait,
            agent_idle_timeout: Arc::new(RwLock::new(budgets.agent_idle_timeout)),
            batch_window: Arc::new(RwLock::new(budgets.batch_window)),
            auto_compact_threshold: std::sync::atomic::AtomicU64::new(
                budgets.auto_compact_threshold_tokens,
            ),
            auto_compact_window: std::sync::atomic::AtomicU64::new(
                budgets.auto_compact_window_tokens,
            ),
            cron_catchup: budgets.cron_catchup,
            auto_compact_ratio: parking_lot::RwLock::new(budgets.auto_compact_window_ratio),
            auto_compact_absolute: parking_lot::RwLock::new(
                if budgets.auto_compact_window_tokens > 0 {
                    0
                } else {
                    budgets.auto_compact_threshold_tokens
                },
            ),
            sender_cost_limit: budgets.sender_daily_cost_limit_usd,
            cot_detail: Arc::new(RwLock::new(cot_detail)),
            started_at: Instant::now(),
            budget_notice_last: Mutex::new(HashMap::new()),
            queue_cap_notice_last: Mutex::new(HashMap::new()),
            shortcuts: Arc::new(std::sync::RwLock::new(HashMap::new())),
            conv_states: Arc::new(Mutex::new(HashMap::new())),
            quiet_hours_raw: RwLock::new(None),
            stranger_mention_hint: RwLock::new(false),
            stranger_p2p_hint: RwLock::new(true),
            reply_mode: Arc::new(RwLock::new(ReplyMode::Card)),
            approval_tools: Arc::new(RwLock::new(Vec::new())),
            admin_senders: Arc::new(RwLock::new(admin_senders)),
            shutdown: Arc::new(tokio_util::sync::CancellationToken::new()),
            tasks: Arc::new(Mutex::new(tokio::task::JoinSet::new())),
            socket_spawned: std::sync::atomic::AtomicBool::new(false),
            round_gate: parking_lot::RwLock::new(RoundGate::new(budgets.max_concurrent_rounds)),
            allowlist_warn_state: parking_lot::Mutex::new(None),
            perm_mode_warn_state: parking_lot::Mutex::new(None),
            acp_off_warn_state: parking_lot::Mutex::new(None),
            webhook_exposure: parking_lot::RwLock::new(WebhookExposure::default()),
            bitable: Arc::new(RwLock::new(None)),
            delegate: Arc::new(RwLock::new(None)),
            peer: parking_lot::RwLock::new(None),
        };
        // S2：admin_senders 为空 = 无人是管理员，IM 内管理命令全部不可用——
        // 构造即显著提示（防用户以为白名单用户仍可 /allow）。
        if disp.admin_senders.read().is_empty() {
            warn!(
                target: "imagent::core",
                "admin_senders 为空，IM 内管理命令不可用；请通过 CLI（imagent setup / config.toml admin_senders）配置管理员"
            );
        }
        disp
    }

    /// 审批集注入/热重载（main 启动与 SIGHUP 调用；空 = 全部权限请求过审）。
    pub fn set_approval_tools(&self, tools: Vec<String>) {
        *self.approval_tools.write() = tools;
    }

    /// T8（v13 安全批）：webhook 暴露面摘要注入（main 在 spawn webhook server
    /// 处调用一次；server 不随 SIGHUP 重启，故无热载路径）。`/doctor` 安全
    /// 自检的 webhook 入口面数据源。
    pub fn set_webhook_exposure(&self, exposure: WebhookExposure) {
        *self.webhook_exposure.write() = exposure;
    }

    /// T12（v13 产品批 #3）：Bitable 数据面注入/热改（main 启动 + SIGHUP 调用）。
    /// `Some` = 启用（feishu 实现，`kind=bitable` socket 请求经它落飞书）；
    /// `None` = 撤销（SIGHUP 删配置的语义——后续请求回「未配置」错误而非半生效）。
    /// 纯状态写入、无副作用（不 bind socket）：bitable 仅随 claude-cli（FullLoop，
    /// run() 无论档位都 bind socket）部署，socket 已由该路径保证；MCP 工具挂载
    /// 看的是 backend 运行参数（下一轮 spawn 生效），请求路由读本句柄（即时）。
    pub fn set_bitable(&self, api: Option<Arc<dyn crate::bitable::BitableApi>>) {
        *self.bitable.write() = api;
    }

    /// T12：Bitable 是否已注入（run() 的 socket 启动判定用）。
    pub fn bitable_enabled(&self) -> bool {
        self.bitable.read().is_some()
    }

    /// v1.31：委托编排注入/热改（main 启动 + SIGHUP 调用）。`Some` = 启用
    ///（main 装配的 `DelegateApi`——`kind=delegate` socket 请求与 `/delegate`
    /// 命令经它跑副后端）；`None` = 撤销（SIGHUP 删光 `[[delegate]]` 的语义——
    /// 后续调用回「未配置」错误而非半生效）。与 `set_bitable` 同款纯状态写入。
    pub fn set_delegate(&self, api: Option<Arc<dyn crate::delegate::DelegateApi>>) {
        *self.delegate.write() = api;
    }

    /// v1.31：委托是否已注入（/doctor、命令侧可用性提示用）。
    pub fn delegate_enabled(&self) -> bool {
        self.delegate.read().is_some()
    }

    /// v1.41：peer 出站句柄注入（main 启动 `PeerServer::start` 成功后调用；
    /// None = 未启用）。无 SIGHUP 热改路径——PeerServer 随进程生命周期，
    /// 改 `peer_enabled` 需重启。
    pub fn set_peer_sender(&self, sender: Option<Arc<crate::peer::PeerSender>>) {
        *self.peer.write() = sender;
    }

    /// 批 A/2：多引擎注册表注入（main 启动装配调用一次）。按 backend name
    /// 去重，与 default（config.agent）同名者跳过；注册是惰性的——实例构造
    /// 不 spawn 进程、不探测 CLI 存在（见 bin 的 `build_extra_backends`）。
    /// 返回新注册的引擎名（日志/测试断言用）。
    pub fn set_extra_backends(&self, extras: Vec<Arc<dyn Backend>>) -> Vec<String> {
        let default = self.backend.name();
        let mut map = self.extras.write();
        let mut registered = Vec::new();
        for b in extras {
            let name = b.name();
            if name == default {
                debug!(
                    target: "imagent::core",
                    backend = name,
                    "与 default 引擎同名，跳过注册"
                );
                continue;
            }
            if map.insert(name.to_string(), b).is_some() {
                debug!(
                    target: "imagent::core",
                    backend = name,
                    "引擎重复注册，以最后一次实例为准"
                );
            } else {
                registered.push(name.to_string());
            }
        }
        drop(map);
        registered.sort();
        if !registered.is_empty() {
            info!(
                target: "imagent::core",
                engines = ?registered,
                "多引擎注册表就绪（/backend <name> 可会话级切换）"
            );
        }
        registered
    }

    /// 可用引擎名列表（/backend 展示与 `/backend <name>` 合法性校验共用）：
    /// default 在前，extras 按名排序（展示稳定）。
    pub(crate) fn available_backend_names(&self) -> Vec<String> {
        let mut names = vec![self.backend.name().to_string()];
        let mut extra: Vec<String> = self.extras.read().keys().cloned().collect();
        extra.sort_unstable();
        names.extend(extra);
        names
    }

    /// per-conv 引擎解析（批 A/2）：`backend:<conv>` KV 命中且名字在注册表 →
    /// 该实例；KV 未设 / 存取失败 / 名字不在注册表（注册失败引擎的历史残留、
    /// 或降级部署）→ 回退 default。run 入口调用一次，本轮全程使用解析结果
    ///（agent_kind 校验、usage 落库与失败文案的 backend 名均取此值）。
    async fn resolve_backend(&self, conv_id: &str) -> Arc<dyn Backend> {
        match self.store.get_config(&backend_key(conv_id)).await {
            Ok(Some(name)) if !name.trim().is_empty() => {
                let name = name.trim();
                let hit = self.extras.read().get(name).cloned();
                if let Some(b) = hit {
                    return b;
                }
                debug!(
                    target: "imagent::core",
                    conv_id = conv_id,
                    backend = name,
                    "per-conv 引擎覆盖不在注册表，回退 default"
                );
                self.backend.clone()
            }
            _ => self.backend.clone(),
        }
    }

    /// 批 A/2：config 原始权限档位注入（main 启动 / SIGHUP 重载 / `/perm`
    /// 热切同步更新）。只存 raw——Auto 不在此预解析，per-conv 现算见
    /// [`Self::effective_permission_mode`]。
    pub fn set_raw_permission_mode(&self, mode: PermissionMode) {
        *self.raw_permission_mode.write() = mode;
    }

    /// 生效权限档位现算（批 A/2）：raw 配置档按 backend 名解析——Auto 遇
    /// claude-cli → AutoClaude、codex-app → 保留 Auto、其余 → Off；显式档
    /// 原样。run 路径按**解析出的 per-conv backend** 调用（capability 检查
    /// 与 auto 档语义随会话引擎走），与启动期「只按 default 解析一次」的
    /// `permission_mode` 句柄解耦。
    pub(crate) fn effective_permission_mode(&self, backend_name: &str) -> PermissionMode {
        self.raw_permission_mode.read().resolve(backend_name)
    }

    /// v1.31：`/delegate` 命令的入口句柄（命令分支与 socket 分支同源；crate 内
    /// 共享，避免命令模块经 Dispatcher 私有字段绕道）。
    pub(crate) fn delegate_handle(&self) -> DelegateHandle {
        self.delegate.clone()
    }

    /// P7：启动偏好注入（main 在 run 前调一次；构造器保持零新参，测试无感）。
    /// 私聊引导默认 true（构造器初值），未显式传前保持构造默认。
    pub fn set_prefs(
        &self,
        stranger_mention_hint: bool,
        stranger_p2p_hint: bool,
        reply_mode: ReplyMode,
    ) {
        *self.stranger_mention_hint.write() = stranger_mention_hint;
        *self.stranger_p2p_hint.write() = stranger_p2p_hint;
        *self.reply_mode.write() = reply_mode;
    }

    /// Wave B-4：quiet_hours 原文注入（main 启动时调一次；仅 /config 展示用，
    /// 降级判定在平台实现侧——core 不做时区换算）。
    pub fn set_quiet_hours(&self, raw: Option<String>) {
        *self.quiet_hours_raw.write() = raw;
    }

    // ---- T18：ConvState 单表访问入口 --------------------------------------
    // 纪律：闭包临界区内**零 await、零平台/存储调用**（纯内存读写）；需要跨
    // await 的复合操作用显式 lock → 快照 → drop → IO → 回写（见
    // enqueue_or_become_runner / take_batch_after_window 的 S-3/S-4 模式）。

    /// 取该 conv 的可变状态（无则创建）并刷新 last_touched；闭包返回后若状态
    /// 回到全空（[`ConvState::is_empty`]）则删 entry（表不积空 entry）。写路径
    /// 入口。
    async fn with_conv<R>(&self, conv: &str, f: impl FnOnce(&mut ConvState) -> R) -> R {
        conv_state_write(&self.conv_states, conv, f).await
    }

    /// 只读窥视（无则 None；不建 entry、不触碰 last_touched——读路径不给 LRU
    /// 续命，活跃性由写路径与驱逐豁免矩阵承载）。读路径入口。
    async fn peek_conv<R>(&self, conv: &str, f: impl FnOnce(Option<&ConvState>) -> R) -> R {
        let map = self.conv_states.lock().await;
        f(map.get(conv))
    }

    /// T18：per-conv 状态表 LRU 驱逐（run() 的 housekeeping 60s 节拍调用；
    /// 测试直调小上限验证豁免矩阵）。超 `cap` 按 last_touched 驱逐最久未活跃
    /// 的会话。**豁免**（不驱逐）：
    /// ① 有在飞轮（running）——句柄丢失会让 /stop 失效；
    /// ② runner 活跃（queue 为 Some，含取批后的空 Vec）——队列本体丢失会
    ///    改变批处理语义（在内存排队、行还在 store 的消息将等不到下一轮）；
    /// ③ 有挂起审批（PermissionRouter pending）——对齐 feishu 侧 ConvState
    ///    「挂起审批不动」的豁免语义（本表只丢提示去重时间戳，但驱逐活跃
    ///    等待中的会话徒增噪音）；
    /// ④ v1.58：有在飞委托副轮（delegate_run 非空）——同 ①，句柄丢失会让
    ///    /stop 失去副轮取消入口。
    /// router 的 pending 查询是 async（临界区内不可调用），故三段式：锁内
    /// 快照候选 → 锁外查 router → 锁内复核（last_touched 未变且仍非豁免）
    /// 再驱逐。被驱逐 conv 再来消息时从干净状态开始（等价重启语义：内存
    /// 覆盖项丢失；持久化状态——workdir / session 映射 / 排队消息行——全在
    /// store，不受影响）。返回驱逐条数。
    pub(crate) async fn evict_idle_conv_states(&self, cap: usize) -> usize {
        // ① 锁内快照候选（当前批次内存可判定的非豁免条目）。
        let candidates: Vec<(Instant, String)> = {
            let map = self.conv_states.lock().await;
            if map.len() <= cap {
                return 0;
            }
            map.iter()
                .filter(|(_, cs)| {
                    cs.running.is_none() && cs.queue.is_none() && cs.delegate_run.is_empty()
                })
                .map(|(k, cs)| (cs.last_touched, k.clone()))
                .collect()
        };
        // ② 锁外查 router pending——挂起审批的会话豁免。
        let mut evictable: Vec<(Instant, String)> = Vec::with_capacity(candidates.len());
        for (t, conv) in candidates {
            if !self.router.has_pending(&conv).await {
                evictable.push((t, conv));
            }
        }
        evictable.sort_unstable();
        // ③ 锁内复核 + 驱逐：逐条核对 last_touched 未变（窗口期被写路径触碰
        // 者跳过，下轮再来），驱逐到表长 ≤ cap。
        let mut removed = 0usize;
        let mut map = self.conv_states.lock().await;
        let mut need = map.len().saturating_sub(cap);
        for (t, conv) in evictable {
            if need == 0 {
                break;
            }
            let still_idle = map.get(&conv).is_some_and(|cs| {
                cs.last_touched == t
                    && cs.running.is_none()
                    && cs.queue.is_none()
                    && cs.delegate_run.is_empty()
            });
            if still_idle {
                map.remove(&conv);
                removed += 1;
                need -= 1;
            }
        }
        removed
    }

    /// P6-9：该会话的空闲看门狗——`/timeout` 覆盖优先（ZERO=关），否则全局值。
    async fn idle_timeout_for(&self, conv: &str) -> Duration {
        if let Some(d) = self
            .peek_conv(conv, |cs| cs.and_then(|c| c.idle_override))
            .await
        {
            return d;
        }
        *self.agent_idle_timeout.read()
    }

    /// Wave B-7：该会话的 COT 档位——`/config cot` 覆盖优先，否则全局值
    /// （`/config cot_detail`，admin）。每轮读取，热改对下一轮生效。
    async fn cot_for(&self, conv: &str) -> CotDetail {
        if let Some(d) = self
            .peek_conv(conv, |cs| cs.and_then(|c| c.cot_override))
            .await
        {
            return d;
        }
        *self.cot_detail.read()
    }

    /// 调用者是否为管理员（可 /allow /config /perm /admin）。S2：admin_senders
    /// 空 = **无人**是管理员（旧「空 = 全员可」语义使群部署下任意白名单成员可
    /// 自扩权，已收紧）；非空则严格匹配（P2-D）。
    /// 快捷命令注入（v1.17）：main 启动与 SIGHUP 热重载时调用。
    pub fn set_shortcuts(&self, map: HashMap<String, String>) {
        *self.shortcuts.write().expect("shortcuts 写锁") = map;
    }

    /// v1.18 review（agent-2 #4）：admin 名单热改（SIGHUP）——授权类配置静默
    /// 不生效最伤运维（移除的管理员保留权限到重启）。语义与启动并集一致：
    /// config 种子 ∪ store 动态条目（/admin add 持久化的），由调用方（main）
    /// 完成并集后传入。
    pub fn reload_admins(&self, admins: Vec<String>) {
        *self.admin_senders.write() = admins;
    }

    fn is_admin(&self, sender: &str) -> bool {
        let admins = self.admin_senders.read();
        let trimmed = sender.trim();
        admins.iter().any(|a| a.trim() == trimmed)
    }

    /// P5-1/S1（安全）：审批回复的发送者须过 **sender 白名单**（或为管理员）。
    /// 审批路由发生在 handle() **之前**，天然绕过其鉴权；旧「sender OR 会话白
    /// 名单」门在群被 `/chat allow` 加白后，任意群成员发 "y" 即可批准 Bash 等
    /// 高危工具——群白名单只代表「可对话」，不代表「可批高危操作」，故收紧为
    /// 仅 sender 白名单（管理员兜底）。飞书审批按钮回调携带 operator open_id
    /// 作 sender，同一门槛覆盖按钮路径。
    fn can_route_permission_reply(&self, msg: &InboundMessage) -> bool {
        self.auth.is_allowed(&msg.sender) || self.is_admin(&msg.sender.0)
    }

    /// P2（code-review v13）发起者锚定门：按 route() 同款三级解析定位 pending，
    /// 携带发起者且回复 sender 非发起者时返回 `Some(initiator)`（recv 循环据此
    /// 拒绝消费并提示）。**admin 放行**——管理员代批是合理语义（运维代管场景）。
    /// 私聊天然不受影响（conv 内只有 owner 一人，initiator == sender）。
    /// 调用方须已确认消息形态可消费（consumable），否则 pending 解析无意义。
    async fn permission_initiator_block(
        &self,
        conv_id: &str,
        msg: &InboundMessage,
    ) -> Option<String> {
        let initiator = self
            .router
            .pending_initiator_mismatch(
                conv_id,
                msg.ask_req.as_deref(),
                msg.reply_to.as_deref(),
                &msg.sender.0,
            )
            .await?;
        if self.is_admin(&msg.sender.0) {
            debug!(
                target: "imagent::core",
                conv_id = conv_id,
                sender = %msg.sender.0,
                initiator = %initiator,
                "admin 代批发起者锚定的询问（放行）"
            );
            return None;
        }
        Some(initiator)
    }

    /// SIGHUP 热重载：整体替换 allowed_tools。
    /// v1.18：自动压缩预算热改（SIGHUP）——此前为启动快照，改 config 须重启。
    /// v1.20：从「只收阈值」升级为收三原料（窗口/比例/绝对值），重置窗口
    /// 回 config 值（ACP 学习值随之重新校准）并重算生效阈值。
    pub fn reload_auto_compact_budget(&self, window: u64, ratio: f64, absolute: u64) {
        self.auto_compact_window
            .store(window, std::sync::atomic::Ordering::Relaxed);
        *self.auto_compact_ratio.write() = ratio;
        *self.auto_compact_absolute.write() = absolute;
        let effective = if window > 0 {
            (window as f64 * ratio) as u64
        } else {
            absolute
        };
        self.auto_compact_threshold
            .store(effective, std::sync::atomic::Ordering::Relaxed);
    }

    /// P2（code-review v13）：SIGHUP 热改全局并发护栏——重建信号量为新 permit
    /// 数（与 `reload_auto_compact_budget` 同款「整体替换句柄」手法：Semaphore
    /// 无法原地缩放）。热改只影响**后续 acquire**：在飞轮持有旧信号量的 permit
    /// 照常运行，已在旧信号量上排队的等待者也按旧闸放行（缩容时旧 permit 释放
    /// 后新 acquire 才受新上限约束——语义为「不打断进行中的工作」，与配置
    /// 文档一致）。main 的 SIGHUP 处理器调用。
    pub fn reload_max_concurrent_rounds(&self, limit: usize) {
        // 先取快照并**释放读锁**再拿写锁——持读锁取写锁在 parking_lot 上是
        // 自死锁（写侧等所有读者，读者是自己）。读写间隙的并发 reload 最坏
        // 后写覆盖（幂等配置值，语义无损）。
        let prev = self.round_gate.read().limit;
        if prev == limit {
            return; // 无变化不重建（避免无谓换闸）。
        }
        *self.round_gate.write() = RoundGate::new(limit);
        info!(
            target: "imagent::core",
            new_limit = limit,
            prev_limit = prev,
            "全局并发护栏热改（只影响后续 acquire，在飞轮不受影响）"
        );
    }

    /// v1.20 窗口自学习：ACP `UsageUpdate.size` 报告的真实模型窗口（每轮经
    /// RunOutcome.usage.context_window 上抛）。仅**比例档激活**（初始窗口>0）
    /// 时覆盖——绝对值档/关闭是用户显式选择，不自动改写。窗口变化即重算
    /// 阈值 = 窗口 × 比例；200k 模型部署从此不再依赖手配窗口。
    pub fn note_learned_context_window(&self, window: u64) {
        use std::sync::atomic::Ordering::Relaxed;
        if window == 0 {
            return;
        }
        // v1.21 review（护栏）：学习值无下限校验时，ACP 上报异常小窗口（协议
        // 兼容层的垃圾值）会让 窗口×比例 截断到 0 = 自动压缩静默关闭，小值则
        // 每轮必压；过大值（数亿 token）同样只可能是协议错误。区间外的学习
        // 丢弃并告警，保留现值。
        const LEARNED_WINDOW_MAX: u64 = 50_000_000;
        let cur = self.auto_compact_window.load(Relaxed);
        if cur == 0 || window == cur {
            return; // 绝对值/关闭档：尊重显式配置；窗口未变：no-op
        }
        if !(crate::config::AUTO_COMPACT_MIN..=LEARNED_WINDOW_MAX).contains(&window) {
            warn!(
                target: "imagent::core",
                learned_window = window,
                prev_window = cur,
                "ACP 上报的模型窗口超出合理区间，丢弃该学习值（疑似协议兼容层异常）"
            );
            return;
        }
        let threshold = (window as f64 * *self.auto_compact_ratio.read()) as u64;
        self.auto_compact_window.store(window, Relaxed);
        self.auto_compact_threshold.store(threshold, Relaxed);
        info!(
            target: "imagent::core",
            learned_window = window,
            ratio = *self.auto_compact_ratio.read(),
            threshold,
            prev_window = cur,
            "ACP 窗口自学习：自动压缩阈值按真实模型窗口重算"
        );
    }

    /// SIGHUP 热重载：整体替换 allowed_tools。
    ///
    /// T4（P1-3）：替换后重评能力面告警（返回本次实际发出的告警文案，空 =
    /// 无新告警；调用方可忽略——main 不用，测试/排障可观测）。
    pub fn reload_tools(&self, tools: Vec<String>) -> Vec<String> {
        *self.allowed_tools.write() = tools;
        self.capability_surface_warnings()
    }

    /// T4（P1-3/P3-3）：能力面矩阵告警——启动（run）/ SIGHUP 热载
    /// （[`Self::reload_tools`] / [`Self::reload_permission_mode`]）/ `/perm`
    /// 热切三个点位共用。覆盖两个反向缝隙（fail-closed 只堵了「闭环档 ×
    /// 非 FullLoop」一个象限）：
    /// 1. **P1-3**：allowed_tools 非全量白名单 × 后端不支持逐工具白名单——
    ///    用户配置的工具边界静默失效（acp 完全不生效；codex/gemini 仅粗粒度
    ///    映射到 sandbox/approval-mode）；
    /// 2. **P3-3**：permission_mode = allow/deny × 非 FullLoop——该档位的执行
    ///    位置在审批回调的固定答复，无回调后端上等于空操作，实际边界 =
    ///    allowed_tools / 后端沙箱；
    /// 3. **P2（code-review v14）**：off/auto（解析为 off）× claude-acp 形态
    ///    （FullLoop 但无逐工具白名单）——网关自动放行全部权限请求（等同
    ///    allow），高危工具不再经 IM 审批且 allowed_tools 不生效，与
    ///    claude-cli 同档位行为分叉，须显式确认（见 [`acp_off_mode_notice`]）。
    ///
    /// 去重：同一状态签名只 warn 一次；配置变更（签名变化）后再进入告警态
    /// 重新告警（SIGHUP 无变化时不刷屏）。返回本次实际发出的告警文案
    /// （空 = 无新告警；测试断言用）。
    pub(crate) fn capability_surface_warnings(&self) -> Vec<String> {
        let mut emitted = Vec::new();
        // 维度一（P1-3）：工具白名单 × 后端能力位。
        let tools = self.allowed_tools.read().clone();
        if let Some(notice) = allowlist_divergence_notice(
            &tools,
            self.backend.name(),
            self.backend.supports_tool_allowlist(),
        ) {
            let mut st = self.allowlist_warn_state.lock();
            if st.as_ref() != Some(&tools) {
                warn!(target: "imagent::core", backend = self.backend.name(), "{notice}");
                emitted.push(notice);
            }
            *st = Some(tools);
        } else {
            *self.allowlist_warn_state.lock() = None;
        }
        // 维度二（P3-3）：allow/deny 档位 × 非 FullLoop 能力。
        let mode = *self.permission_mode.read();
        if let Some(notice) = perm_mode_dead_notice(
            mode,
            self.backend.name(),
            self.backend.permission_capability(),
        ) {
            let mut st = self.perm_mode_warn_state.lock();
            if *st != Some(mode) {
                warn!(target: "imagent::core", backend = self.backend.name(), "{notice}");
                emitted.push(notice);
            }
            *st = Some(mode);
        } else {
            *self.perm_mode_warn_state.lock() = None;
        }
        // 维度三【P2 · code-review v14】：off/auto（解析为 off）× claude-acp 形态
        //（FullLoop 但无逐工具白名单）——网关自动放行全部权限请求，高危工具
        // 不再经 IM 审批且 allowed_tools 不生效，与 claude-cli 同档位行为分叉。
        // 接线与前两维同款（run() 启动 / reload_tools / reload_permission_mode
        // 三个点位共用本函数，SIGHUP 自然生效）。
        if let Some(notice) = acp_off_mode_notice(
            mode,
            self.backend.name(),
            self.backend.permission_capability(),
            self.backend.supports_tool_allowlist(),
        ) {
            let mut st = self.acp_off_warn_state.lock();
            if *st != Some(mode) {
                warn!(target: "imagent::core", backend = self.backend.name(), "{notice}");
                emitted.push(notice);
            }
            *st = Some(mode);
        } else {
            *self.acp_off_warn_state.lock() = None;
        }
        emitted
    }

    /// SIGHUP 热重载：更新 permission_mode（与 ClaudeBackend 共享同一句柄时
    /// 二者同步生效）。D12：热切到 Ask/auto-claude 闭环类档位时惰性补起
    /// socket accept task（幂等，见 [`Self::ensure_permission_socket`]），
    /// 不再要求重启。
    ///
    /// S-1（安全）：闭环档位 × 非 FullLoop 后端在热切路径同样校验（与 run()
    /// 启动期 fail-closed 同口径）——此前热重载只写句柄不校验，SIGHUP 重载
    /// 即可绕过启动期能力矩阵；校验不过返回 Err 且**不**写句柄（拒绝热切）。
    /// 闭环档位下 socket bind 失败同样返回 Err（模式已写入，但闭环不可用，
    /// 由调用方决定回滚/告警）。
    pub fn reload_permission_mode(
        &self,
        mode: PermissionMode,
    ) -> std::result::Result<(), crate::error::CoreError> {
        // 校验先于写句柄：拒绝热切时保持既有模式不变。
        if mode.needs_socket()
            && self.backend.permission_capability()
                != crate::backend::PermissionCapability::FullLoop
        {
            error!(
                target: "imagent::core",
                mode = mode.as_str(),
                backend = self.backend.name(),
                capability = self.backend.permission_capability().as_str(),
                "热切权限模式被拒绝：闭环档位需要 FullLoop 后端"
            );
            return Err(crate::error::CoreError::Config(format!(
                "permission_mode = \"{}\" 需要后端支持 IM 审批闭环，但当前后端 {} 的权限能力为 {}。\
                 请将 permission_mode 改为 auto/off/allow/deny，或改用支持闭环的后端（claude-cli / claude-acp / codex-app）",
                mode.as_str(),
                self.backend.name(),
                self.backend.permission_capability().as_str()
            )));
        }
        // 闭环档位先确保 socket 就绪再写句柄——socket 失败时同样保持原模式
        // （拒绝热切即完全拒绝，不留「模式已切但闭环不可用」的半切状态）。
        if mode.needs_socket() && !self.ensure_permission_socket() {
            return Err(crate::error::CoreError::Config(format!(
                "permission_mode = \"{}\" 需要权限审批 socket，但 socket 启动失败（路径/平台不支持）；\
                 Ask 审批闭环不可用，请检查日志或改用 off/allow/deny 档位",
                mode.as_str()
            )));
        }
        *self.permission_mode.write() = mode;
        // T4（P3-3）：热切后重评能力面告警（allow/deny × 非 FullLoop 无执行点；
        // 去重防 SIGHUP 重复刷屏）。/perm 回执另行带同一文案（用户即时可见）。
        let _ = self.capability_surface_warnings();
        Ok(())
    }

    /// D12：needs_socket 且 socket accept task 未启动时惰性 spawn（复用
    /// [`Self::spawn_socket_accept`]，其内部幂等防重复 spawn；socket 文件与
    /// token 残留由 spawn 时统一清理重建）。非 unix 平台恒 false。
    fn ensure_permission_socket(&self) -> bool {
        #[cfg(unix)]
        {
            match crate::permission::default_sock_path() {
                Some(sock) => self.spawn_socket_accept(sock.to_string_lossy().into_owned()),
                None => {
                    error!(
                        target: "imagent::core",
                        "Ask 模式但无法定位 socket 路径，权限请求将无法路由"
                    );
                    false
                }
            }
        }
        #[cfg(not(unix))]
        {
            warn!(
                target: "imagent::core",
                "Ask 权限审批闭环需要 Unix domain socket，当前平台(Windows)不可用；请改用 permission_mode = allow/deny/off 或在 macOS/Linux 运行"
            );
            false
        }
    }

    /// 暴露 auth（main 的 SIGHUP task 用其 reload）。
    pub fn auth(&self) -> &Auth {
        &self.auth
    }

    /// 启动时选定的后端名（= config.agent 原样）。backend 在 main 装配期构建、
    /// SIGHUP 只热载参数不换后端实现，故 `name()` 即启动期值——无需另存一份。
    /// main 的 SIGHUP 处理器用它对**运行中后端**解析新 config 的 permission_mode
    /// （resolve 按后端分叉：claude-cli → auto-claude，其余 → off），避免用错
    /// 重载前旧 config.agent 的档位。
    pub fn agent_label(&self) -> &'static str {
        self.backend.name()
    }

    /// 暴露 router（主进程 socket accept task 用）。
    pub fn router(&self) -> Arc<PermissionRouter> {
        self.router.clone()
    }

    /// B3：构造注入 backend 的 IM 审批闭环回调（ACP 的
    /// `session/request_permission` 经此进 IM）。与 socket.rs 的
    /// `handle_permission_kind_socket` 同一套语义（审批集过滤 → register →
    /// send_permission_ask → permission_ask_timeout 等待 → 超时/失败 deny），
    /// 只是回复走内存回调而非 socket 写回。
    ///
    /// v1.47 问题卡泛化（方案C 切片 1）：**提问类请求**（`tool_name ==
    /// QUESTION_TOOL` 且 `questions` 载荷非空——仅 codex requestUserInput 合成
    /// AUQ 后满足）绕过审批集过滤与会话 allow-set 直接进问题卡——它不是权限
    /// 请求，「审批集外放行」会让问题卡静默失效（回空 answers）；护栏双条件
    /// 绑定，权限类请求（无 questions 载荷）借道无效，仍走下方审批流（防权限
    /// 请求搭问题卡的车绕过审批）。提问类回复原样返回（answers 载荷供 codex
    /// 回填）；权限类回复把 Answered 收敛为 deny 并剥掉 answers（fail-closed）。
    fn build_im_permission_hook(&self) -> crate::backend::ImPermissionHook {
        let platform = self.platform.clone();
        let router = self.router.clone();
        let approval_tools = self.approval_tools.clone();
        let timeout = self.permission_ask_timeout;
        // Wave B-11：超时分支落 timeout 审计（审批统计聚合数据源）。
        let store = self.store.clone();
        // P2（v13）：发起者锚定——hook 触发于 backend.run 期间，取该 conv 当前
        // 轮次发起者（run_round_inner 与 note_round_initiator 同步写入；T18 起
        // 活在 ConvState 单表，hook 经 [`ConvStates`] 句柄共享读取）。
        let conv_states = self.conv_states.clone();
        Arc::new(move |ask: crate::backend::ImPermissionAsk| {
            let platform = platform.clone();
            let router = router.clone();
            let approval_tools = approval_tools.clone();
            let store = store.clone();
            let conv_states = conv_states.clone();
            Box::pin(async move {
                // v1.47 问题卡护栏（方案C 切片 1）：仅「提问类请求」（codex
                // requestUserInput 合成 AUQ：tool_name==QUESTION_TOOL 且带
                // questions 载荷）绕过审批集过滤与会话 allow-set。双条件绑定，
                // 权限类请求（questions=None）不得借道——照旧走下方审批流。
                let is_question_card =
                    ask.tool_name == crate::question::QUESTION_TOOL && ask.questions.is_some();
                // 审批集外直接放行（空集 = 全部过审），与 socket 路径口径一致。
                if !is_question_card
                    && !crate::permission::needs_approval(&approval_tools.read(), &ask.tool_name)
                {
                    info!(
                        target: "imagent::core",
                        conv_id = %ask.conv_id,
                        tool = %ask.tool_name,
                        "审批集外工具，直接放行（approval_tools 未命中）"
                    );
                    METRICS
                        .permission_decisions
                        .with_label_values(&["allow"])
                        .inc();
                    return hook_auto_allow_reply();
                }
                // D-记忆：该 conv 已「始终允许」此工具 → 跳过 IM 审批直接放行
                //（连续 N 次同工具不再每条进 IM）。提问类请求不消费 allow-set
                //（「始终允许」语义不适用于提问——自动放行等于回空答案）。
                if !is_question_card
                    && router
                        .is_session_allowed(&ask.conv_id, &ask.tool_name)
                        .await
                {
                    info!(
                        target: "imagent::core",
                        conv_id = %ask.conv_id,
                        tool = %ask.tool_name,
                        "会话级始终允许命中，跳过审批（session allow-set）"
                    );
                    METRICS
                        .permission_decisions
                        .with_label_values(&["allow"])
                        .inc();
                    return hook_auto_allow_reply();
                }
                let conv = ConvId(ask.conv_id.clone());
                // P2（v13）：发起者锚定——无在飞轮次记录（compact 自动轮等边缘
                // 场景）时为 None，维持既有不比对语义。
                let initiator = conv_states
                    .lock()
                    .await
                    .get(&ask.conv_id)
                    .and_then(|cs| cs.round_initiator.clone());
                // D5：先 register 占位再发卡（防极速按钮回调先于 register 到达）。
                let rx = router
                    .register(
                        &ask.conv_id,
                        &ask.request_id,
                        None,
                        PendingKind::Permission,
                        Some(&ask.tool_name),
                        initiator.as_deref(),
                    )
                    .await;
                // S-5（泄漏防护）：本 hook future 被 drop（run 被 /stop abort、总超时
                // 或空闲看门狗打断）时不会走任何 await 之后的 cancel 分支——挂上
                // Drop guard 兜底 cancel，防 pending 残留吞掉后续消息。正常完成 /
                // 显式 cancel 后 cancel 幂等（pending 已移除则 no-op）。
                let _leak_guard = PendingCancelGuard {
                    router: router.clone(),
                    conv: ask.conv_id.clone(),
                    request_id: ask.request_id.clone(),
                };
                let card_msg_id = match platform
                    .send_permission_ask(
                        &conv,
                        &ask.request_id,
                        &ask.tool_name,
                        &ask.input_summary,
                        &ReplyHint::None,
                    )
                    .await
                {
                    Ok(mid) => mid,
                    Err(e) => {
                        // P1-3：发卡失败 → 撤占位、deny，不留 pending。
                        warn!(
                            target: "imagent::core",
                            conv_id = %ask.conv_id,
                            error = %e,
                            "send permission ask 失败，回 deny 并撤占位 pending"
                        );
                        router.cancel(&ask.conv_id, &ask.request_id).await;
                        METRICS
                            .permission_decisions
                            .with_label_values(&["dropped"])
                            .inc();
                        return hook_system_deny_reply();
                    }
                };
                router
                    .set_card_msg_id(&ask.conv_id, &ask.request_id, card_msg_id)
                    .await;
                // S-3：独立预算 permission_ask_timeout；超时 deny（fail-closed）。
                // Wave B-1：等待过半仍未决时先发一条 buzz 加急催办（只一次），
                // 再继续等剩余时间（见 wait_reply_with_buzz）。
                match wait_reply_with_buzz(rx, &conv, &ask.tool_name, timeout, platform.as_ref())
                    .await
                {
                    AskWaitOutcome::Replied(r) => {
                        // v9-R5（L2 残余）：淘汰哨兵 → 与 socket 权限路径同款平台
                        // 收敛（撤卡防过期点击——pending 已被淘汰移除，残留卡点
                        // 「允许」route miss，字面 "y" 会被当 prompt 跑一轮
                        // agent），再原样回 deny（deny 与 socket 路径同口径）。
                        if r.raw_text.as_deref() == Some(crate::permission::EVICTED_SENTINEL) {
                            // B1：非 ASK 平台无卡可收敛，能力门跳过（default 亦 no-op）。
                            if platform_supports(platform.as_ref(), PlatformCaps::ASK, "ask") {
                                if let Err(e) =
                                    platform.cancel_permission_ask(&conv, &ask.request_id).await
                                {
                                    warn!(target: "imagent::core", error = %e, "淘汰询问收敛失败");
                                }
                            }
                        }
                        METRICS
                            .permission_decisions
                            .with_label_values(&[if r.allow { "allow" } else { "deny" }])
                            .inc();
                        // v1.47：权限类请求的回复收敛——Answered（问题卡结构化答案）
                        // 对权限语义恒 deny（allow 恒 false 已保证），显式剥掉
                        // answers 载荷，杜绝后端适配层在权限分支误读答案（重构
                        // 风险点钉死，测试锚见 im_permission_hook_* 用例）；提问类
                        // 请求原样返回（answers 载荷供 codex 回填 requestUserInput）。
                        if is_question_card {
                            r
                        } else {
                            PermissionReply { answers: None, ..r }
                        }
                    }
                    AskWaitOutcome::Dropped => {
                        router.cancel(&ask.conv_id, &ask.request_id).await;
                        METRICS
                            .permission_decisions
                            .with_label_values(&["dropped"])
                            .inc();
                        hook_system_deny_reply()
                    }
                    AskWaitOutcome::TimedOut => {
                        router.cancel(&ask.conv_id, &ask.request_id).await;
                        // 超时自动拒绝后收敛滞留询问卡（best-effort）。
                        // B1：能力门——非 ASK 平台跳过（default 亦 no-op）。
                        if platform_supports(platform.as_ref(), PlatformCaps::ASK, "ask") {
                            if let Err(e) =
                                platform.cancel_permission_ask(&conv, &ask.request_id).await
                            {
                                warn!(target: "imagent::core", error = %e, "超时询问卡收敛失败（不影响 deny）");
                            }
                        }
                        // S-18：超时 deny 不能对用户无声——回一条可读消息，说明
                        // 已自动拒绝及后果（否则用户以为点了稍后再说还有效）。
                        let _ = platform
                            .send_text(
                                &conv,
                                &format!(
                                    "⏳ 审批超时（等待 {}），已自动拒绝该操作，任务将被中断。\
                                     如仍需执行请重新发起任务并在时限内回复。",
                                    format_duration_human(timeout)
                                ),
                                &ReplyHint::None,
                            )
                            .await;
                        METRICS
                            .permission_decisions
                            .with_label_values(&["timeout"])
                            .inc();
                        // Wave B-11：timeout 也是一次审批结果——落审计（/stats 审批
                        // 分组的数据源；用户侧无 decision 词可 parse，这里显式记）。
                        if let Err(e) = store
                            .append_audit(
                                "permission_decision",
                                None,
                                Some(&ask.conv_id),
                                Some(&format!(
                                    "tool={} decision=timeout waited_secs={}",
                                    ask.tool_name,
                                    timeout.as_secs()
                                )),
                            )
                            .await
                        {
                            tracing::warn!(
                                target: "imagent::core",
                                error = %e,
                                "append_audit(permission_decision timeout) 失败"
                            );
                        }
                        hook_system_deny_reply()
                    }
                }
            })
        })
    }

    /// 触发优雅退出（P1-5）：run() 收到后停止 recv 并 drain in-flight task。
    /// 由 main 的信号处理 task 调用（SIGINT/SIGTERM）。
    pub fn shutdown(&self) {
        // D4：CancellationToken 持久——先 cancel 后监听也不会丢信号。
        self.shutdown.cancel();
    }

    /// v1.21：shutdown token 的只读克隆（main 的 webhook server 优雅关停用——
    /// 停机时停止 accept，不再让外部事件打进注定被丢弃的管线）。
    pub fn shutdown_token(&self) -> tokio_util::sync::CancellationToken {
        (*self.shutdown).clone()
    }

    /// v1.26：启动时把 store 持久化的 MCP servers 同步进 backend（/mcp 命令
    /// 热改的持久层，重启不丢；config.toml 的 mcp_config_path 文件源由 backend
    /// 构造时自行解析，两源在 write_mcp_config 合并）。
    async fn sync_mcp_on_boot(&self) {
        let rows = match self.store.list_config("mcp_server:").await {
            Ok(r) => r,
            Err(e) => {
                warn!(target: "imagent::core", error = %e, "MCP servers 启动载入失败");
                return;
            }
        };
        if rows.is_empty() {
            return;
        }
        let mut servers = serde_json::Map::new();
        for (k, v) in rows {
            let name = k.strip_prefix("mcp_server:").unwrap_or(&k).to_string();
            servers.insert(name, serde_json::json!({ "url": v.trim() }));
        }
        self.backend
            .set_user_mcp_servers(serde_json::json!({ "mcpServers": servers }));
        info!(target: "imagent::core", n = servers.len(), "MCP servers 已从 store 载入");
    }

    /// v1.21：启动恢复序列（崩溃轮次恢复 + 排队重放），main 在 webhook server
    /// 开始 accept 之前、run() 之前调用（时序依据见 run() 内注释）。幂等性由
    /// 调用方保证只调一次；测试直接跑 run() 的路径不依赖恢复（内存态干净）。
    pub async fn startup_recovery(self: &Arc<Self>) {
        self.sync_mcp_on_boot().await;
        self.recover_crashed_rounds().await;
        self.replay_persisted_queue().await;
    }

    /// 主循环。循环 `platform.recv()`，每条消息 `tokio::spawn` 处理（不阻塞 recv）。
    /// recv 返回 Err 时：session 过期 → 优雅停止（返回 Err 让 main 提示重新 login）；
    /// 其它错误 → 指数退避后继续重试（防 client 异常退出导致 dispatcher 忙循环刷屏；ilink 长轮询层另有退避），不 panic。
    /// v1.20 webhook 入站：外部事件（CI/告警，main 的 HTTP server 调用）注入。
    /// 与 cron 触发同款：spawn 进 tasks（drain 覆盖）+ 走 handle() 完整管线
    ///（鉴权/审批/批处理与手打消息完全同权——注入消息的 conv 须在会话
    /// 白名单，无旁路）。
    /// v1.21 review：停机中拒绝注入——drain 持有 tasks 锁最长 shutdown_grace，
    /// 此时 inject 会挂在锁上无响应；drain 后再注入的任务在 runtime 收尾时被
    /// 无声取消（客户端拿到 202 但消息既不执行也不持久化）。Err 由 main 映射
    /// 503，调用方可重试。
    pub async fn inject(
        self: &Arc<Self>,
        msg: InboundMessage,
    ) -> std::result::Result<(), crate::error::CoreError> {
        if self.shutdown.is_cancelled() {
            return Err(crate::error::CoreError::Config(
                "imagent 正在停机，拒收 webhook 注入（请稍后重试）".to_string(),
            ));
        }
        let this = self.clone();
        let mut tasks = self.tasks.lock().await;
        // v1.23 review：拿锁后复查——检查与拿锁之间 shutdown 可能已开始
        //（drain 持 tasks 锁），此时 spawn 的任务会在 drain 之后被无声取消。
        if self.shutdown.is_cancelled() {
            return Err(crate::error::CoreError::Config(
                "imagent 正在停机，拒收 webhook 注入（请稍后重试）".to_string(),
            ));
        }
        tasks.spawn(async move {
            this.handle(msg).await;
        });
        Ok(())
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        // B3：能力矩阵一行（启动日志，审计/排障用）。批 A/2：engines = 全部
        // 注册实例（default + extras，/backend 可切换的合法名集合）。
        let cap = self.backend.permission_capability();
        let mode = *self.permission_mode.read();
        info!(
            target: "imagent::core",
            backend = self.backend.name(),
            engines = ?self.available_backend_names(),
            permission_mode = mode.as_str(),
            capability = cap.as_str(),
            native_passthrough = self.backend.supports_native_permission_mode(),
            tool_allowlist = self.backend.supports_tool_allowlist(),
            "权限能力矩阵"
        );
        // B1：平台能力面一行（与 Backend 侧权限能力矩阵对称；逐项展开见
        // /doctor 的「平台能力」节）。caps 进程内恒定，启动打一次即可。
        info!(
            target: "imagent::core",
            platform = self.platform.name(),
            caps = %self.platform.capabilities().summary(),
            caps_bits = self.platform.capabilities().bits(),
            "平台能力矩阵"
        );
        // B3（fail-closed）：闭环类档位（Ask / auto-claude）要求 backend 支持
        // IM 审批闭环。此前 codex/gemini 在 ask 档下静默忽略审批（等于全放行），
        // ACP fail-closed 拒绝——现统一为启动即拒绝，错误信息给可行动建议。
        if mode.needs_socket() && cap != crate::backend::PermissionCapability::FullLoop {
            return Err(crate::error::CoreError::Config(format!(
                "permission_mode = \"{}\" 需要后端支持 IM 审批闭环，但当前后端 {} 的权限能力为 {}。\
                 请将 permission_mode 改为 auto/off/allow/deny，或改用支持闭环的后端（claude-cli / claude-acp / codex-app）",
                mode.as_str(),
                self.backend.name(),
                cap.as_str()
            )));
        }
        // T4（P1-3/P3-3）：能力面矩阵告警（allowed_tools × 白名单能力 /
        // allow|deny × 非 FullLoop）。置于 fail-closed 拒绝之后——ask 档位由
        // 上方启动校验直接拒绝，不进告警面。
        let _ = self.capability_surface_warnings();
        // B3：把 IM 审批闭环回调注入 backend（与 claude-cli 的 MCP→socket 闭环
        // 同一条 PermissionRouter 通道；ACP 的 session/request_permission 走此）。
        // 批 A/2：注入**全部注册实例**——hook 是 dispatcher 级 Arc
        //（ImPermissionHook = Arc<dyn Fn…>），Clone 共享安全；无闭环能力的
        // 后端 set_im_permission_hook 为 trait 缺省 no-op。会话级切到
        // codex-app / claude-cli 的 conv 由此获得同一审批通道。
        let hook = self.build_im_permission_hook();
        self.backend.set_im_permission_hook(Some(hook.clone()));
        for b in self.extras.read().values() {
            b.set_im_permission_hook(Some(hook.clone()));
        }
        // Ask 模式：spawn unix socket accept task（MCP server 转发的权限请求经此进主进程）。
        // D12：抽到 ensure_permission_socket（热切 /perm ask 复用同一路径）。
        // S-2（fail-closed）：bind 失败（路径不可写 / 平台不支持）时**拒绝启动**——
        // 此前返回值被丢弃会静默降级为「无审批」，是安全 posture 退化。
        // H1（code-review v8）：FullLoop 后端（claude 系）无论档位都 bind——
        // control 通道下 claude 自身门禁仍可能发 canUseTool（allow 档也有询问，
        // 由 socket 侧 mode 闸门固定放行），不 bind 则 allow 退化 deny。
        // T12：注入了 Bitable 数据面时同样必须 bind——`kind=bitable` 请求与审批
        // 共用同一 socket（claude-cli 恒 FullLoop 已覆盖，此处兜底未来非 claude
        // 后端接入的场景）。
        // 批 A/2：任一**注册实例**为 FullLoop 时同样必须 bind——会话级切到该
        // 引擎的 conv 审批闭环依赖 socket（此前只看 default，/backend 切出的
        // conv 会得到 fail-closed deny 而非审批卡）。
        let any_registered_full_loop =
            self.extras.read().values().any(|b| {
                b.permission_capability() == crate::backend::PermissionCapability::FullLoop
            });
        let mode_needs_sock = self.permission_mode.read().needs_socket()
            || self.backend.permission_capability()
                == crate::backend::PermissionCapability::FullLoop
            || any_registered_full_loop
            || self.bitable_enabled();
        if mode_needs_sock && !self.ensure_permission_socket() {
            return Err(crate::error::CoreError::Config(
                "permission_mode 为 Ask/auto-claude（IM 审批闭环）档位（或 Bitable 数据面已启用），\
                 但权限审批 socket 启动失败（Unix domain socket 不可用或路径无法绑定）。\
                 Ask 闭环完全不可用，拒绝启动；请改用 permission_mode = auto/off/allow/deny，\
                 或在 macOS/Linux 修复 socket 路径后重启"
                    .to_string(),
            ));
        }

        // v1.21 review（启动时序）：replay/recover 从 run() 前置到 main 的
        // startup_recovery()——在 webhook server 开始 accept **之前**执行。
        // 旧时序里 webhook 已可注入：注入消息落行后撞上 replay 的
        // clear_queued_all 整表清除（行被抹、消息重放 = 双执行窗口）；recover
        // 的崩溃扫描也可能把重放/webhook 抢跑写入的 inflight 误判为崩溃轮。
        // recover 先于 replay：扫描时不可能存在任何已起跑的轮次，竞态归零。

        // v1.18 /cron：定时任务调度器——30s tick 查询到期任务，合成消息走正常
        // handle 管线（白名单/会话域/审批链与手打消息完全同权）。触发前先重排
        // next_run（防长轮次执行期重复入队）；停机期间错过的到期首个 tick 触发
        // 一次后顺延，不补跑。
        {
            let disp = self.clone();
            let shutdown = self.shutdown.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(30));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = tick.tick() => disp.fire_due_cron_jobs().await,
                    }
                }
                info!(target: "imagent::core", "cron 调度器退出");
            });
        }

        // T18：per-conv 状态表 housekeeping——60s 节拍 LRU 驱逐：超
        // [`CONV_STATES_CAP`] 按 last_touched 驱逐最久未活跃会话（挂起审批/
        // 在飞轮/排队中的 conv 豁免，见 [`Self::evict_idle_conv_states`]）。
        // 话题群 conv 无限基数下 per-conv 内存状态的慢泄漏（P3-5）由此收口。
        {
            let disp = self.clone();
            let shutdown = self.shutdown.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => break,
                        _ = tick.tick() => {
                            let evicted = disp.evict_idle_conv_states(CONV_STATES_CAP).await;
                            if evicted > 0 {
                                info!(
                                    target: "imagent::core",
                                    evicted,
                                    "per-conv 状态表超上限，LRU 驱逐 {evicted} 个最久未活跃会话"
                                );
                            }
                        }
                    }
                }
                info!(target: "imagent::core", "per-conv 状态表 housekeeping 退出");
            });
        }

        // recv 失败退避（防 client 异常退出后 dispatcher 忙循环刷屏）。
        let mut recv_backoff = std::time::Duration::from_secs(1);
        const RECV_BACKOFF_CAP: std::time::Duration = std::time::Duration::from_secs(30);
        // v1.18 review：session 过期也要先 drain 再返回（见 Err 分支注释）。
        let mut expired_err: Option<crate::error::CoreError> = None;
        loop {
            // P1-5：监听 shutdown 信号，停止接收新消息并进入 drain。
            tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => {
                    info!(target: "imagent::core", "shutdown 信号到达，停止接收新消息，drain in-flight task");
                    break;
                }
                msg = self.platform.recv() => match msg {
                    Ok(msg) => {
                        recv_backoff = std::time::Duration::from_secs(1); // 成功，重置退避
                        let conv_id = msg.conv_id.0.clone();
                        // 权限闭环优先：若该 conv 正等待 approve/deny 回复，把这条消息
                        // 当作回复送达 oneshot。P2-2：直接 route（单次 lock 原子 check+
                        // remove+send），避免旧 has_pending→route 两次 lock 间隙被超时
                        // 清理（P1-8 cancel）击穿，导致 "yes" 误走 fallforward 当新 prompt。
                        // 斜杠命令不消费（/stop 在等审批时也要可执行），空文本（纯媒体）
                        // 同样不消费。P5-1：发送者须过白名单才可被消费（防群聊陌生人
                        // 用 "y" 批准权限请求）；未过门的消息落到 handle() 走正常鉴权
                        // 丢弃路径。
                        let text = msg.text.as_deref().unwrap_or("");
                        if is_permission_reply_candidate(text)
                            && self.can_route_permission_reply(&msg)
                        {
                            // D2：自由文本（无按钮回调 ask_req / 无引用回复
                            // reply_to 锚定询问卡）只有在**明确命中审批词表**
                            // （y/n 全字匹配，见 is_explicit_reply_word）时才可被
                            // 消费；否则回落正常 handle/批处理路径，不再被当
                            // deny 兜底吞掉。多 pending 并存且无锚定时无法消解
                            // 歧义，同样不消费，回一条去重提示引导回复卡片。
                            let explicit_word = is_explicit_reply_word(text);
                            // 消费门收紧（v1.18 review）：引用回复（reply_to）仅在
                            // ① 锚点真实命中询问卡，或 ② 明确审批词（y/n/allow/…，
                            // 兜底单 pending 的「对催办文本回 OK」校准仍成立）时
                            // 可消费——否则引用任意旧消息的正常追问会 fail-closed
                            // 解析成 deny，既误拒审批又吞掉消息。按钮回调（ask_req
                            // 带 request_id 精确路由）不受影响。
                            let consumable = if msg.ask_req.is_some() {
                                true
                            } else if let Some(parent) = msg.reply_to.as_deref() {
                                explicit_word
                                    || self
                                        .router
                                        .reply_anchor_hits_card(&conv_id, parent)
                                        .await
                            } else if !explicit_word {
                                false
                            } else {
                                matches!(self.router.pending_count(&conv_id).await, 0 | 1)
                            };
                            let mut reply = parse_reply(text);
                            // P2（code-review v13）发起者锚定：命中的 pending 携带
                            // 发起者且回复者既非发起者也非 admin → 拒绝消费（pending
                            // 保留，消息继续走后续管线）。补齐 v1.23 按钮路径之外的
                            // 文本路径——否则白名单群里成员 B 打字 "y" 可批准成员 A
                            // 触发的删库级 Bash。
                            let initiator_block = if consumable {
                                self.permission_initiator_block(&conv_id, &msg).await
                            } else {
                                None
                            };
                            // R4（code-review v9 残余，H1 回复侧）：热切出闭环档
                            //（deny/off）后，已发出的审批卡在 permission_ask_timeout
                            //（缺省 300s）窗口内点「允许」仍会放行——投递前复查
                            // 当前档位，deny/off 一律强制 deny（fail-closed）。仅当
                            // 该 conv 存在 Permission 类 pending 时生效：ask_via_im
                            // 的终端问答不受权限档位管辖（Off 档下答 y 是问答不是放行）。
                            if reply.allow {
                                let mode = *self.permission_mode.read();
                                if matches!(
                                    mode,
                                    crate::config::PermissionMode::Deny
                                        | crate::config::PermissionMode::Off
                                ) && self
                                    .router
                                    .has_pending_of_kind(
                                        &conv_id,
                                        crate::permission::PendingKind::Permission,
                                    )
                                    .await
                                {
                                    reply = crate::permission::PermissionReply {
                                        allow: false,
                                        always: false,
                                        message: Some(
                                            "已按当前 /perm 档位（deny/off）强制拒绝".into(),
                                        ),
                                        raw_text: reply.raw_text,
                                        cancelled: false,
                                        answers: None,
                                    };
                                }
                            }
                            let reply_for_card = reply.clone();
                            // 多 pending 三级路由：按钮回调带 ask_req 精确 → 引用
                            // 回复（reply_to）命中询问卡 → 最新 pending 兜底。
                            let routed = if consumable && initiator_block.is_none() {
                                self.router
                                    .route(
                                        &conv_id,
                                        msg.ask_req.as_deref(),
                                        msg.reply_to.as_deref(),
                                        reply,
                                    )
                                    .await
                            } else {
                                None
                            };
                            if let Some(decision) = routed {
                                let req = decision.request_id.clone();
                                // D-记忆/审计：审批决定（含「始终允许」）落一条
                                // permission_decision 审计——action/tool/decision/sender。
                                // 「始终允许」的 allow-set 写入在 router.route 内完成
                                //（pending 条目携带 tool_name）。
                                // v1.45：问题卡的结构化答案记 `answered`（action 仍是
                                // permission_decision；指标标签不动，仍记 deny）。
                                let decision_word =
                                    crate::permission::parse_decision(text).audit_word();
                                let audit_detail = format!(
                                    "tool={} decision={} sender={} waited_secs={}",
                                    decision.tool_name.as_deref().unwrap_or("<unknown>"),
                                    decision_word,
                                    msg.sender.0,
                                    decision.waited_secs
                                );
                                // L6（code-review v8）：终端问答（Ask）命中不落审批
                                // 审计——/stats 的审批占比口径只统计真权限决策。
                                let audit_action = if decision.kind
                                    == crate::permission::PendingKind::Ask
                                {
                                    "ask_answer"
                                } else {
                                    "permission_decision"
                                };
                                // P2（code-review v13）：审计与卡片收敛都是决策后的
                                // best-effort 收尾（oneshot 决策已在 route() 内同步
                                // 送达）——改 spawn 执行，防飞书 429/token 刷新
                                //（最坏 30s+）期间挂住整个 recv 循环（所有 conv 的
                                // 入站消息、其它审批回复、/stop 全停摆）。
                                {
                                    let store = self.store.clone();
                                    let sender = msg.sender.0.clone();
                                    let conv = conv_id.clone();
                                    self.tasks.lock().await.spawn(async move {
                                        if let Err(e) = store
                                            .append_audit(
                                                audit_action,
                                                Some(&sender),
                                                Some(&conv),
                                                Some(&audit_detail),
                                            )
                                            .await
                                        {
                                            tracing::warn!(
                                                target: "imagent::core",
                                                error = %e,
                                                "append_audit(permission_decision) 失败"
                                            );
                                        }
                                    });
                                }
                                // 真机校准 UX：决策已达 MCP，立即把询问卡收敛成
                                // 「已批准/已拒绝」终态（best-effort，无卡 no-op）；
                                // 问题卡（P6）显示「已记录你的选择：<选项>」。
                                // B1：能力门——非 ASK 平台连 spawn 都省（default 亦
                                // no-op，跳过不影响审批结果）。
                                if platform_supports(
                                    self.platform.as_ref(),
                                    PlatformCaps::ASK,
                                    "ask",
                                ) {
                                    let platform = self.platform.clone();
                                    let conv = msg.conv_id.clone();
                                    self.tasks.lock().await.spawn(async move {
                                        if let Err(e) = platform
                                            .resolve_permission_ask(&conv, &req, &reply_for_card)
                                            .await
                                        {
                                            tracing::warn!(
                                                target: "imagent::core",
                                                error = %e,
                                                "询问卡收敛失败（不影响审批结果）"
                                            );
                                        }
                                    });
                                }
                                continue;
                            }
                            // P2 发起者锚定拒绝：不消费 pending，回明确提示（与 D2
                            // 同一个 60s 去重窗口——同属「有 pending 但未消费」的
                            // 引导形态）；消息本身继续走后续 handle 管线（不吞）。
                            // 提示发送同样 spawn（send_text 含退避重试，见上）。
                            if let Some(initiator) = initiator_block {
                                let now = Instant::now();
                                let due = self
                                    .with_conv(&conv_id, |cs| {
                                        let due = cs
                                            .pending_hint_last
                                            .is_none_or(|t| now.duration_since(t) >= PENDING_HINT_DEDUPE);
                                        if due {
                                            cs.pending_hint_last = Some(now);
                                        }
                                        due
                                    })
                                    .await;
                                if due {
                                    let text = format!(
                                        "⏳ 该询问由 {initiator} 发起，请由其本人或管理员答复"
                                    );
                                    let conv = msg.conv_id.clone();
                                    let hint = msg.reply_hint.clone();
                                    let this = self.clone();
                                    self.tasks.lock().await.spawn(async move {
                                        this.reply(&conv, &text, &hint).await;
                                    });
                                }
                            } else if self.router.has_pending(&conv_id).await {
                                // D2：未被消费但确有 pending——回一条去重提示，引导
                                // 用户回复询问卡（或 y/n），避免静默落进 agent 批处理
                                // 造成「发了没人理」的困惑；60s 窗口去重防刷屏。
                                let now = Instant::now();
                                let due = self
                                    .with_conv(&conv_id, |cs| {
                                        let due = cs
                                            .pending_hint_last
                                            .is_none_or(|t| now.duration_since(t) >= PENDING_HINT_DEDUPE);
                                        if due {
                                            // 去重窗口状态先落（spawn 前）——防慢
                                            // 发送期间并发消息重复提示。
                                            cs.pending_hint_last = Some(now);
                                        }
                                        due
                                    })
                                    .await;
                                if due {
                                    let n = self.router.pending_count(&conv_id).await;
                                    let text = format!(
                                        "⚠️ 当前有 {n} 项待审批/待回答的询问，请回复对应询问卡（多待决时需引用对应卡片），或直接回复 y / n 表态（始终允许可回复 always）。"
                                    );
                                    let conv = msg.conv_id.clone();
                                    let hint = msg.reply_hint.clone();
                                    let this = self.clone();
                                    self.tasks.lock().await.spawn(async move {
                                        this.reply(&conv, &text, &hint).await;
                                    });
                                }
                            }
                        }
                        // 每条消息独立 spawn，不阻塞 recv。P1-5：入 JoinSet 以便 drain。
                        let this = self.clone();
                        self.tasks.lock().await.spawn(async move {
                            this.handle(msg).await;
                        });
                    }
                    Err(e) => {
                        if is_session_expired_err(&e) {
                            tracing::error!(
                                target: "imagent::core",
                                error = %e,
                                "session 过期，停止 dispatcher（需重新 login）"
                            );
                            // v1.18 review：不走提前 return——那会跳过下方 drain，
                            // 在飞的 agent 轮次（含其子进程）被 runtime drop 直接
                            // SIGKILL，恰是 P1-5/R-1 drain 要防的半写场景。break
                            // 走统一收尾，drain 后再把错误交还调用方。
                            expired_err = Some(e);
                            break;
                        }
                        warn!(
                            target: "imagent::core",
                            error = %e,
                            backoff_secs = recv_backoff.as_secs(),
                            "platform.recv 失败，退避后继续重试（防忙循环刷屏）"
                        );
                        tokio::time::sleep(recv_backoff).await;
                        recv_backoff = (recv_backoff * 2).min(RECV_BACKOFF_CAP);
                    }
                },
            }
        }
        // P1-5/R-1：drain in-flight handle task（最多 shutdown_grace，默认 60s），超时 abort。
        // 避免 SIGKILL 正在写文件的 agent 子进程导致半写；超时兜底防无限等待。
        // R-2：handle_permission_socket 也纳入 self.tasks，drain 一并等待。
        let mut tasks = self.tasks.lock().await;
        let drain = async { while tasks.join_next().await.is_some() {} };
        match tokio::time::timeout(self.shutdown_grace, drain).await {
            Ok(_) => info!(target: "imagent::core", "drain 完成（in-flight task 已结束）"),
            Err(_) => {
                warn!(
                    target: "imagent::core",
                    grace = ?self.shutdown_grace,
                    "drain 超时，abort 剩余 in-flight task"
                );
                tasks.abort_all();
            }
        }
        match expired_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// 取（或创建）conv 串行锁的 Arc clone。
    /// P1-F：slash 命令复用，与普通消息 agent task 串行（避免并发改 session 损坏状态）。
    /// 回收沿用普通消息路径的 release（strong_count==1 时 remove）；slash 路径不显式
    /// release，其 lock clone drop 后由下次普通消息 release 清理（延迟回收，最终回收）。
    async fn acquire_conv_lock(&self, conv: &str) -> Arc<Mutex<()>> {
        let mut map = self.conv_locks.lock().await;
        map.entry(conv.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    /// v1.26 排队回执：会话命令（/new //compact //resume 等）取 conv 锁前
    /// 若有在飞轮次，先回一条「已排队」提示——此前这些命令无回执静默等锁，
    /// 长任务期间用户不知命令是否送达。命令语义不变（锁到手照常执行）。
    async fn acquire_conv_lock_with_ack(
        &self,
        conv: &str,
        hint: &ReplyHint,
        cmd: &str,
    ) -> Arc<Mutex<()>> {
        let busy = self
            .peek_conv(conv, |cs| cs.is_some_and(|c| c.running.is_some()))
            .await;
        if busy {
            self.reply(
                &ConvId(conv.to_string()),
                &format!(
                    "⏳ 当前有任务在跑，{cmd} 已排队——任务结束后自动执行（要立即生效可先 /stop）"
                ),
                hint,
            )
            .await;
        }
        self.acquire_conv_lock(conv).await
    }

    /// v1.41.3 会话删除的活跃轮探测（main 装配处经 `WebPlatform::set_round_probe`
    /// 注入 web 平台的 conv_delete 泵——SPA 删除请求先查此探针，该 conv 有进行
    /// 中的轮次则拒绝）。判定与 [`Self::acquire_conv_lock_with_ack`] 的排队提示
    /// 同源（`running.is_some()`），单一事实源无漂移；判定与删除间存在天然竞态
    /// 窗口（探测后轮次才起跑）——由调用方的删除语义兜底（见 /rm 实现注释）。
    pub async fn round_active(&self, conv: &str) -> bool {
        self.peek_conv(conv, |cs| cs.is_some_and(|c| c.running.is_some()))
            .await
    }

    /// 回收 conv 串行锁（P1-7：失败/正常路径统一调用，防 conv_locks HashMap 项
    /// 在 backend 失败/panic 的 return 路径永久泄漏）。调用方需先 drop guard 再传 lock。
    /// strong_count==1 表示只剩 HashMap 那份，安全移除；竞态最坏漏清（下轮再来）。
    async fn release_conv_lock(&self, conv: &str, lock: Arc<Mutex<()>>) {
        drop(lock);
        let mut map = self.conv_locks.lock().await;
        if let Some(arc) = map.get(conv) {
            if Arc::strong_count(arc) == 1 {
                map.remove(conv);
            }
        }
    }

    /// 普通消息入队（P4-2 批处理）：runner 在飞 → push pending 返回 false（本 task
    /// 即返，消息将在下一轮合并）；无 runner → 建 queue 返回 true（调用方成为
    /// runner）。入队/成为 runner 在同一 ConvState 临界区内原子判定——与
    /// [`take_batch_after_window`](Self::take_batch_after_window) 的取批/交还互斥，
    /// 杜绝「消息卡在无人认领的队列」（lost-wakeup）。超上限回告警并丢弃。
    /// T18：原 queues/running/queued_hints 三锁协同（锁序 queues→{running,hints}
    /// 单向）收敛为单表单锁；跨 await 的复合操作保持「锁内快照 → 锁外 IO →
    /// 锁内回写 → 复查」结构（S-3/S-4 手法）。
    async fn enqueue_or_become_runner(
        &self,
        conv: &str,
        msg: InboundMessage,
        hint: &ReplyHint,
    ) -> bool {
        /// 锁内判定的入队动作（临界区零 IO，全部副作用移到锁外执行）。
        enum EnqueuePlan {
            /// 已 steering 注入当轮（无需排队）。
            Steered,
            /// 队列打满，本条丢弃（告警去重在锁外）。
            QueueFull,
            /// runner 在飞，本条入队（先落行再回写）。
            QueuePending { queued_mid: Option<String> },
            /// 无 runner，本条成为首批（先落行再回写）。
            BecomeRunner { queued_mid: Option<String> },
        }
        // ① 锁内判定 + steering 尝试（try_send 非阻塞、纯内存）。原
        // queues→running 嵌套锁在单表内同临界区消解：注入判定与 steered
        // 计数原子落地（旧版两锁之间的窗口会丢 footer 计数）。
        let plan = {
            let mut states = self.conv_states.lock().await;
            let runner_active = states.get(conv).is_some_and(|cs| cs.queue.is_some());
            if !runner_active {
                // v1.18 review：本条将成为 runner 的首批——同样先落行再入队
                //（此前该分支完全绕过持久化，是排队崩溃保护的漏洞）。
                let queued_mid = msg.source_msg_id.clone().filter(|m| m.starts_with("om_"));
                drop(states);
                EnqueuePlan::BecomeRunner { queued_mid }
            } else {
                let cs = states
                    .get_mut(conv)
                    .expect("上方 is_some_and 已判定 entry 在");
                // steering（v1.17，实验校准 2026-09-01）：运行中到达的**文本**
                // 消息直接注入当轮 stdin——CLI 在下个工具边界交付并改道；连发
                // 多条由 CLI 自动合并（无需自家防抖）。媒体消息走不了 stdin、
                // 注入失败（轮恰收尾/通道满）回落排队。多发送者不加【标注】
                //（stdin 单流；群聊归属由 agent 上下文自行分辨）。
                // v1.21 review：cron/webhook 合成消息（no_steer）不走本分支——
                // 定时任务须独立轮次（可审计/可 /stop），且 steering 注入无
                // 持久化兜底，轮恰收尾即丢。
                let mut steered = false;
                if !msg.no_steer && msg.media.is_empty() && msg.control.is_none() {
                    if let Some(text) = msg.text.as_deref().map(str::trim).filter(|t| !t.is_empty())
                    {
                        steered = cs
                            .running
                            .as_ref()
                            .and_then(|h| h.steer.as_ref())
                            .is_some_and(|tx| {
                                let labeled = if is_p2p_conv(conv) {
                                    text.to_string()
                                } else {
                                    format!("【{}】{text}", sender_label(&msg))
                                };
                                tx.try_send(labeled).is_ok()
                            });
                    }
                }
                if steered {
                    // v1.23 说话人归属：群 conv 的转向注入带【标注】——此前排队
                    // 路径有归属、转向路径没有，群聊中 B 插话纠正时 agent 无法
                    // 分辨是 A 改口还是 B 的意见。p2p 单人会话不加（唯一说话
                    // 人，纯噪音）。
                    // 卡面可见性（v1.18）：footer「已注入 N 条」——表情回执之外
                    // 的二次确认，轮次结束清零（见 runner 循环）。
                    cs.last_touched = Instant::now();
                    cs.queued_hint.get_or_insert_default().steered += 1;
                    drop(states);
                    EnqueuePlan::Steered
                } else {
                    let queue_len = cs.queue.as_ref().map_or(0, Vec::len);
                    drop(states);
                    if queue_len >= PENDING_QUEUE_CAP {
                        EnqueuePlan::QueueFull
                    } else {
                        info!(target: "imagent::core", conv_id = %conv, "runner 在飞，消息入队待下一轮合并");
                        // ⏳「稍等」打在入队消息上（runner 空闲后随批翻 OnIt→
                        // 终态）；push 前 capture（msg 被 move 进队列）。
                        let queued_mid = msg.source_msg_id.clone().filter(|m| m.starts_with("om_"));
                        EnqueuePlan::QueuePending { queued_mid }
                    }
                }
            }
        };
        match plan {
            EnqueuePlan::Steered => {
                // 回执：👀 打在消息上（与真排队 ⏳ 区分——steering 是「已注入
                // 当轮」，效果由 agent 在下个工具边界续写可见）。
                // B1：能力门——非 REACTIONS 平台跳过（default 亦 no-op）。
                if platform_supports(self.platform.as_ref(), PlatformCaps::REACTIONS, "reactions") {
                    if let Some(mid) = msg.source_msg_id.clone().filter(|m| m.starts_with("om_")) {
                        if let Err(e) = self
                            .platform
                            .react_to_message(
                                &ConvId(conv.to_string()),
                                &mid,
                                crate::MsgReaction::Processing,
                            )
                            .await
                        {
                            tracing::debug!(target: "imagent::core", error = %e, "转向消息表情标注失败（不影响注入）");
                        }
                    }
                }
                false
            }
            EnqueuePlan::QueueFull => {
                warn!(
                    target: "imagent::core",
                    conv_id = %conv,
                    cap = PENDING_QUEUE_CAP,
                    "排队消息超上限，丢弃本条"
                );
                // v1.44：带送达回执关联 id 的消息（驾驶舱）在明确的丢弃点上报
                // ——否则界面与发送成功无法区分（入站时的 received 已发）。
                // `msg` 在本分支未被移入队列，直接读。
                if let Some(client_id) = msg.client_id.as_deref() {
                    self.platform.on_message_rejected(
                        &ConvId(conv.to_string()),
                        client_id,
                        MessageRejectReason::QueueFull,
                    );
                }
                // v1.21 review：告警按 conv 时间窗去重（同 budget_notice_last
                // 手法）——洪泛源（泄漏的 token / CI 重试风暴）下逐条回发
                // 会刷屏并可能触发平台频控。丢弃本身照常。
                let now = now_secs();
                let should_notice = {
                    let mut last = self.queue_cap_notice_last.lock().await;
                    let hit = last.get(conv).copied().unwrap_or(0) + 3600 <= now;
                    if hit {
                        last.retain(|_, ts| now - *ts < 7200);
                        last.insert(conv.to_string(), now);
                    }
                    hit
                };
                if should_notice {
                    self.reply(
                        &ConvId(conv.to_string()),
                        &format!("⚠️ 排队消息已达上限（{PENDING_QUEUE_CAP} 条），超限消息将被丢弃；如需立即处理请发 /stop 中断当前任务后重发"),
                        hint,
                    )
                    .await;
                }
                false
            }
            EnqueuePlan::QueuePending { queued_mid } => {
                // v1.18 review（排队持久化重做）：**先落行再入队**（rowid 随元素
                // 进队列，取批按行精确删）。旧序（先入队后落行）在「落行完成前
                // 被取批」时该行不属于批次 rowid 集合而残留，崩溃后会重放已处理
                // 消息；新序崩溃在两步之间 = 行在内存无 → 重放执行（语义正确）。
                let rowid = self.persist_queued(conv, queued_mid.as_deref(), &msg).await;
                // ② 回写：push 与 hint 更新同临界区（原子——旧版两锁间隙靠下方
                // 复查兜底，现为同锁天然一致，复查保留为 note IO 期间的兜底）。
                // P1（code-review v14）：回写临界区内先复查 runner 身份。persist
                //（SQLite INSERT，可排队毫秒级）期间，在飞 runner 可能恰好取到
                // 空批并置 queue=None 交还身份退出——旧实现的无条件
                // get_or_insert 会在此时重建队列，造出「无 runner 的孤儿队列」；
                // 而 runner 身份恰是 queue.is_some()，后续消息只会继续入队、
                // 永不接棒，会话永久停摆（旧注释「等下一条消息激活」的断言
                // 错误）。对称复用 BecomeRunner 分支语义：queue 已交还 → 本条
                // 消息照常入队但**接棒成为 runner**（返回 true，调用方进入
                // runner 循环接手）；任务即将执行，「后面还排着 N 条」的
                // note_queued_on_ask 与排队表情标注语义不符，下方整段跳过
                //（S-3/S-4 的 stale hint 复查同理）。
                let (became_runner, count) = self
                    .with_conv(conv, |cs| match cs.queue.as_mut() {
                        Some(pending) => {
                            pending.push(QueuedMsg { rowid, msg });
                            let count = pending.len();
                            let latest = latest_snippet(&pending[pending.len() - 1].msg);
                            // v1.18 review：合并写入而非整体替换——steered（「已注入
                            // N 条」）与 count/latest 属同一 footer 的两个字段，整体
                            // 替换会把运行中注入计数清零（注入 3 条后再排队 1 条 →
                            // footer 只显示排队，注入可见性静默消失——恰是该特性最
                            // 常见的混合使用流）。
                            let h = cs.queued_hint.get_or_insert_default();
                            h.count = count;
                            h.latest = latest;
                            (false, count)
                        }
                        // runner 已在 persist 窗口内交还身份（交还语义 = 队列
                        // 必空）：本条接棒建队，元素即本条。
                        None => {
                            cs.queue = Some(vec![QueuedMsg { rowid, msg }]);
                            (true, 1)
                        }
                    })
                    .await;
                if became_runner {
                    return true;
                }
                // P10：排队状态上卡——①②流式卡 footer 由 CardSession 下次 patch
                // 拉取；③审批等待是最静默的窗口（无 chunk，footer 不动），推送
                // 重渲染审批卡 note 行（best-effort）。两者都是状态更新，不往
                // 消息流发任何东西。
                // B1：双能力门——非 ASK/REACTIONS 平台跳过（default 均 no-op）。
                let note = format!("⏳ 等待你审批 · 后面还排着 {count} 条消息");
                if platform_supports(self.platform.as_ref(), PlatformCaps::ASK, "ask") {
                    if let Err(e) = self
                        .platform
                        .note_queued_on_ask(&ConvId(conv.to_string()), &note, hint)
                        .await
                    {
                        tracing::debug!(target: "imagent::core", error = %e, "审批卡排队 note 更新失败（不影响排队）");
                    }
                }
                if platform_supports(self.platform.as_ref(), PlatformCaps::REACTIONS, "reactions") {
                    if let Some(mid) = &queued_mid {
                        if let Err(e) = self
                            .platform
                            .react_to_message(
                                &ConvId(conv.to_string()),
                                mid,
                                crate::MsgReaction::Queued,
                            )
                            .await
                        {
                            tracing::debug!(target: "imagent::core", error = %e, "排队消息表情标注失败（不影响排队）");
                        }
                    }
                }
                // S-3/S-4 竞态兜底：note/react IO 期间本批可能已被 runner 取走
                //（queue 交还、hint 已清）——复查一次，队列不在/已空则撤回
                // stale hint。
                // L4（code-review v8）：取批留空 Vec 不交还——is_none() 守卫漏过
                //「queue 在但已空」形态，stale hint 永不撤回。
                if self
                    .peek_conv(conv, |cs| {
                        cs.is_none_or(|c| c.queue.as_ref().is_none_or(|q| q.is_empty()))
                    })
                    .await
                {
                    self.with_conv(conv, |cs| cs.queued_hint = None).await;
                }
                false
            }
            EnqueuePlan::BecomeRunner { queued_mid } => {
                let rowid = self.persist_queued(conv, queued_mid.as_deref(), &msg).await;
                let mut states = self.conv_states.lock().await;
                let cs = states.entry(conv.to_string()).or_default();
                cs.last_touched = Instant::now();
                let elem = QueuedMsg { rowid, msg };
                match cs.queue.as_mut() {
                    // persist 期间他条消息建了队：并入（两批经 take 原子取、
                    // 不相交，语义不变）。
                    Some(pending) => pending.push(elem),
                    None => {
                        cs.queue = Some(vec![elem]);
                    }
                }
                drop(states);
                true
            }
        }
    }

    /// 排队行落库（入队前调用）：返回 rowid（0 = 失败，元素仅内存、崩溃即丢
    /// ——与无持久化行为等同，warn 已记）。失败不阻塞排队本身。
    async fn persist_queued(&self, conv: &str, mid: Option<&str>, msg: &InboundMessage) -> i64 {
        match serde_json::to_string(msg) {
            Ok(json) => match self.store.persist_queued_msg(conv, mid, &json).await {
                Ok(id) => id,
                Err(e) => {
                    warn!(target: "imagent::core", conv_id = conv, error = %e, "排队消息持久化失败（崩溃将丢失该条）");
                    0
                }
            },
            Err(e) => {
                warn!(target: "imagent::core", conv_id = conv, error = %e, "排队消息序列化失败（崩溃将丢失该条）");
                0
            }
        }
    }

    /// runner 起跑前等批处理窗口，然后原子取批：pending 空 → 交还 runner 身份
    /// 返回 None；非空 → drain 返回 Some（窗口期入队的消息自然并入本批）。
    ///
    /// W1-5（自适应窗口）：出批条件从「固定睡一个窗口」改为「**静默一个窗口**」
    /// ——连发未停（每窗口内仍有新消息入队）则继续等，硬上限（3× 窗口、封顶
    /// 10s）防持续输入把一轮无限推迟。单人单条消息路径与旧语义等价（睡一个
    /// 窗口、无新消息即出批）；用户长连发时不再被窗口边界切成多轮。
    async fn take_batch_after_window(&self, conv: &str) -> Option<Vec<InboundMessage>> {
        let window = *self.batch_window.read();
        let queue_len = || async {
            self.peek_conv(conv, |cs| {
                cs.map_or(0, |c| c.queue.as_ref().map_or(0, Vec::len))
            })
            .await
        };
        if !window.is_zero() {
            const TOTAL_CAP_MS: u64 = 10_000;
            let cap = window
                .saturating_mul(3)
                .min(Duration::from_millis(TOTAL_CAP_MS));
            let started = Instant::now();
            let mut last_len = queue_len().await;
            loop {
                tokio::time::sleep(window).await;
                let now_len = queue_len().await;
                if now_len == last_len || started.elapsed() >= cap {
                    break;
                }
                last_len = now_len;
            }
        }
        // S-4（原子）：取批、清 hint、交还身份在同一临界区完成——先清后取分离
        // 会有间隙：/stop 或新入队消息在两步之间落地导致 hint 与实际队列错位
        //（T18 前靠 queues+queued_hints 两锁同持保证，单表后天然同临界区）。
        let mut states = self.conv_states.lock().await;
        let batch = match states.get_mut(conv) {
            // 无 entry 或无 runner 身份：runner 退出。
            None => return None,
            Some(cs) => {
                let pending = cs.queue.as_mut()?;
                if pending.is_empty() {
                    // 交还 runner 身份（queue 置 None，等价旧 map.remove(entry)；
                    // entry 若因此全空则剪除）。
                    cs.queue = None;
                    if cs.is_empty() {
                        states.remove(conv);
                    }
                    return None;
                }
                // P10：本批转入处理——排队提示清零（本轮运行中新入队的会重新
                // 累积，展示在下一张卡 / 下一轮）。
                cs.queued_hint = None;
                // L4（code-review v8）：取批留空 Vec 不交还身份——`Some(空 Vec)`
                // 仍代表 runner 活跃，杜绝「取批间隙新消息成为第二个 runner /
                // 消息卡在无人认领的队列」。mem::take 清空内容、保留身份。
                std::mem::take(pending)
            }
        };
        drop(states);
        // v1.18 review（排队持久化重做）：按 rowid 精确删本批行——整 conv
        // DELETE 会连带删掉「取批释放锁之后、DELETE 落库前」并发入队的新消息
        // 的行（内存排队、DB 无行 = 崩溃即丢）。rowid=0（落行失败）跳过。
        let rowids: Vec<i64> = batch.iter().map(|q| q.rowid).filter(|r| *r > 0).collect();
        if !rowids.is_empty() {
            if let Err(e) = self.store.delete_queued_rows(&rowids).await {
                warn!(target: "imagent::core", conv_id = conv, error = %e, "持久化排队清理失败（下次启动可能重放已处理消息）");
            }
        }
        Some(batch.into_iter().map(|q| q.msg).collect::<Vec<_>>())
    }

    /// v1.20 崩溃轮次恢复：启动时扫描 `inflight_prompt:*` 残留（轮首落库、
    /// 正常收尾清除——残留 = 上次进程在轮次执行中死亡：崩溃 / kill -9 / 断电）。
    /// 处置：转存为 `last_prompt:`（复用 /retry 完整机制：失败卡快捷按钮与
    /// /retry 命令都读它）+ 通知会话可一键续跑。
    async fn recover_crashed_rounds(self: &Arc<Self>) {
        let rows = match self.store.list_config("inflight_prompt:").await {
            Ok(r) => r,
            Err(e) => {
                warn!(target: "imagent::core", error = %e, "崩溃轮次标记扫描失败（跳过恢复）");
                return;
            }
        };
        for (key, payload) in rows {
            let Some(conv) = key.strip_prefix("inflight_prompt:") else {
                continue;
            };
            info!(target: "imagent::core", conv_id = conv, "检测到崩溃前未完成的轮次，转入 /retry 可恢复");
            // 转存 last_prompt（/retry 数据源；解析失败也照存原文本，尽力保留）。
            let prompt_text = serde_json::from_str::<serde_json::Value>(&payload)
                .ok()
                .and_then(|v| v.get("prompt").and_then(|p| p.as_str()).map(str::to_string))
                .unwrap_or(payload.clone());
            // v13 P3（base 语义配套）：纯媒体轮的 inflight prompt 为空——无可
            // 重放指令（/retry 对空 prompt 回「没有可重试」），不覆盖
            // last_prompt 也不发误导性的 /retry 通知，清标记即收口。
            if prompt_text.trim().is_empty() {
                let _ = self.store.delete_config(&key).await;
                continue;
            }
            // v1.23 review（修正 v1.21 的方向反转）：v1.21 实现写成「存在
            // last_prompt 即不覆盖」——但轮次按 conv 串行下，崩溃残留的
            // inflight（轮首写入）**必然新于**任何先前的 last_prompt（失败
            // 收尾写入），旧实现等于在「前一轮曾失败」的常见场景下整体禁用
            // 崩溃恢复、且通知仍引导用户 /retry 到更旧的 prompt（副作用类
            // 指令有重复执行风险）。正确语义：解析 inflight 自带的 at，
            // 仅当现存 last_prompt 严格更新（inflight 清理失败留下的陈旧
            // 标记，见 round.rs 清除失败 warn 路径）才保留现存值。
            let inflight_at = serde_json::from_str::<serde_json::Value>(&payload)
                .ok()
                .and_then(|v| v.get("at").and_then(|a| a.as_i64()));
            let existing_at = self
                .store
                .get_config(&format!("last_prompt:{conv}"))
                .await
                .ok()
                .flatten()
                .and_then(|v| {
                    serde_json::from_str::<serde_json::Value>(&v)
                        .ok()
                        .and_then(|j| j.get("at").and_then(|a| a.as_i64()))
                });
            let keep_existing = match (inflight_at, existing_at) {
                (_, None) => false,                  // 无现存：崩溃轮接管
                (None, Some(_)) => false, // inflight 无 at（旧格式）：串行不变量下仍以崩溃轮为准
                (Some(cur), Some(old)) => old > cur, // 现存严格更新（陈旧 inflight 残留）才保留
            };
            if keep_existing {
                info!(
                    target: "imagent::core",
                    conv_id = conv,
                    "现存 last_prompt 比崩溃残留更新（陈旧 inflight），不覆盖"
                );
            } else {
                let at = inflight_at.unwrap_or_else(now_secs);
                let last_payload = serde_json::json!({ "prompt": prompt_text, "at": at });
                let _ = self
                    .store
                    .set_config(&format!("last_prompt:{conv}"), &last_payload.to_string())
                    .await;
            }
            let _ = self.store.delete_config(&key).await;
            self.reply(
                &ConvId(conv.to_string()),
                "⚠️ 进程上次在任务执行中退出，该轮未完成。发 /retry 可续跑上一轮指令。",
                &ReplyHint::None,
            )
            .await;
        }
    }

    /// v1.18 迭代（排队持久化）：启动时重放崩溃前落库的排队消息。语义：
    /// ① 载入全表 → 清表 → 逐条经 handle() 重走鉴权/去重/入队（空闲 conv 直接
    ///    成为 runner 起跑；运行中 conv（不会发生——刚启动无在飞轮）正常入队）；
    /// ② 反序列化失败的行丢弃并 warn（schema/类型演进残留）。
    /// 清表先于 handle：重放消息入队时会写新行，旧行不清会双份。
    async fn replay_persisted_queue(self: &Arc<Self>) {
        let rows = match self.store.load_queued_all().await {
            Ok(r) => r,
            Err(e) => {
                warn!(target: "imagent::core", error = %e, "持久化排队载入失败（跳过重放）");
                return;
            }
        };
        if rows.is_empty() {
            return;
        }
        if let Err(e) = self.store.clear_queued_all().await {
            warn!(target: "imagent::core", error = %e, "持久化排队清表失败（重放可能产生双份，下次启动去重交给 dedup）");
        }
        info!(target: "imagent::core", n = rows.len(), "重放崩溃前持久化的排队消息");
        for (conv, payload) in rows {
            match serde_json::from_str::<InboundMessage>(&payload) {
                Ok(mut msg) => {
                    // v1.23 review：旧版（< v1.21）落盘的 cron/webhook 排队行
                    // 反序列化时 serde default 把 no_steer 补成 false——按合成
                    // sender 形态补判，防重放时被 steering 吸进在飞轮。
                    if !msg.no_steer && msg.sender.0.starts_with("webhook:") {
                        msg.no_steer = true;
                    }
                    let this = self.clone();
                    self.tasks.lock().await.spawn(async move {
                        this.handle(msg).await;
                    });
                }
                Err(e) => {
                    warn!(target: "imagent::core", conv_id = %conv, error = %e, "持久化排队消息反序列化失败（丢弃）");
                }
            }
        }
    }

    /// 消息撤回（一期）：按平台消息 id 把同 id 的**排队**消息移出。全队列扫描——
    /// 撤回事件携带的会话 key（chat_id 形态）与排队 key（私聊为发送者 conv）可能
    /// 不同形，按 id 匹配最稳。命中则同步收缩排队提示（count/latest，空队列清
    /// hint）——T18 起队列与 hint 同在 ConvState 单表，单临界区完成。返回命中
    /// 条数。
    async fn remove_queued_by_msg_id(&self, msg_id: &str) -> usize {
        let mut removed = 0usize;
        // v1.18 review（排队持久化重做）：撤回按被撤元素的 rowid 精确删行
        //（替代整队重写——并发入队的新行不再有被重写吞掉的风险）。
        let mut removed_ids: Vec<i64> = Vec::new();
        {
            let mut states = self.conv_states.lock().await;
            for cs in states.values_mut() {
                let Some(pending) = cs.queue.as_mut() else {
                    continue;
                };
                let before = pending.len();
                let mut kept = Vec::with_capacity(before);
                for q in pending.drain(..) {
                    if q.msg.source_msg_id.as_deref() == Some(msg_id) {
                        if q.rowid > 0 {
                            removed_ids.push(q.rowid);
                        }
                    } else {
                        kept.push(q);
                    }
                }
                *pending = kept;
                if pending.len() == before {
                    continue;
                }
                removed += before - pending.len();
                let count = pending.len();
                let latest = pending
                    .last()
                    .map(|q| latest_snippet(&q.msg))
                    .unwrap_or_default();
                if count == 0 {
                    cs.queued_hint = None;
                } else {
                    // 合并写入保 steered（同 enqueue 路径的 v1.18 review 修正）。
                    let h = cs.queued_hint.get_or_insert_default();
                    h.count = count;
                    h.latest = latest;
                }
                // 与取批路径同语义：留空 Vec 不交还 runner 身份（runner 循环
                // 依赖），entry 剪除交给 with_conv / 取批收尾。
            }
        }
        if !removed_ids.is_empty() {
            if let Err(e) = self.store.delete_queued_rows(&removed_ids).await {
                warn!(target: "imagent::core", error = %e, "撤回后持久化行删除失败（重启后该撤回消息可能被重放执行）");
            }
        }
        removed
    }

    /// 平台控制信号分发（撤回 / bot 被移出群等系统事件的合成载体；handle 顶部、
    /// 白名单校验**之前**调用——控制信号不是用户对话输入，不应被鉴权丢弃）。
    async fn handle_control(&self, msg: InboundMessage) {
        let Some(control) = msg.control else {
            return;
        };
        match control {
            crate::types::InboundControl::MessageRecalled {
                notify_conv,
                probe_convs,
            } => {
                // 一期语义：只移出**排队**消息；已被 runner 取走（在飞/已执行）的
                // 不追杀——执行中仅回提示（不自动停，半途结果可能仍有价值），
                // 未入队/已执行完的静默忽略。
                let Some(msg_id) = msg.source_msg_id.clone().filter(|s| !s.is_empty()) else {
                    return;
                };
                let removed = self.remove_queued_by_msg_id(&msg_id).await;
                if removed > 0 {
                    info!(
                        target: "imagent::core",
                        message_id = %msg_id,
                        count = removed,
                        "消息撤回：已移出排队消息（下一轮不再合并）"
                    );
                    return;
                }
                let running_here = {
                    let states = self.conv_states.lock().await;
                    probe_convs
                        .iter()
                        .any(|c| states.get(&c.0).is_some_and(|cs| cs.running.is_some()))
                };
                if running_here {
                    if let Some(conv) = notify_conv {
                        self.reply(
                            &conv,
                            "ℹ️ 消息已撤回，但对应任务已开始执行；如需中断可发送 /stop。",
                            &msg.reply_hint,
                        )
                        .await;
                    }
                }
            }
            crate::types::InboundControl::BotRemovedFromChat => {
                // bot 被移出群（飞书 im.chat.member.bot.deleted_v1）：收回群授权，
                // 防「群已失联但白名单仍在」的僵尸条目。内存 + store 双写 + 审计
                // （与 /chat deny 同族；auth.revoke_chat 即 remove_chat 语义）。
                warn!(
                    target: "imagent::core",
                    conv_id = %msg.conv_id.0,
                    "bot 已被移出群，收回会话白名单授权"
                );
                if !self.auth.revoke_chat(&msg.conv_id.0) {
                    return; // 本就不在白名单：无需清理，也不打扰管理员。
                }
                if let Err(e) = self.store.remove_allowed_chat(&msg.conv_id.0).await {
                    warn!(
                        target: "imagent::core",
                        error = %e,
                        "移出群的白名单持久化失败（内存已移除，重启后需重新 /chat deny）"
                    );
                }
                let _ = self
                    .store
                    .append_audit(
                        "chat_bot_removed",
                        None,
                        Some(&msg.conv_id.0),
                        Some("auto: bot removed from chat"),
                    )
                    .await;
                // 通知首位管理员（私聊）。该事件目前仅飞书产生，admin sender 即
                // open_id，直接拼私聊 conv。
                let admin = self.admin_senders.read().first().cloned();
                if let Some(admin) = admin {
                    self.reply(
                        &ConvId(format!("feishu:{admin}")),
                        &format!("🤖 bot 已被移出群 {}，已从会话白名单移除。", msg.conv_id.0),
                        &msg.reply_hint,
                    )
                    .await;
                }
            }
        }
    }

    /// 统一 `/resume` 列表（P4-11）：IM 会话历史（store `session_history`）∪
    /// 本机同项目 agent 会话（`Backend::list_local_sessions`，按 conv 当前
    /// workdir 扫描——workdir 对齐由扫描天然保证；`/cd` 切换后列表随之变化）。
    ///
    /// 归属标注：在历史表里的 id 标 📱（IM 创建，含也被扫到的），仅本机扫描出的
    /// 标 💻；历史里有但扫描没有的（其它 backend 会话/文件已删）仍列出（📱）。
    /// 按时间倒序取前 10。
    async fn merged_resume_list(&self, conv: &str) -> Vec<ResumeEntry> {
        const MAX: usize = 10;
        let history = self
            .store
            .list_session_history(conv, 50)
            .await
            .unwrap_or_default();
        let hist_kinds: HashMap<String, Option<String>> = history
            .iter()
            .map(|r| (r.session_id.clone(), r.agent_kind.clone()))
            .collect();
        let wd = self.resolve_workdir(conv).await;
        let local = self.backend.list_local_sessions(&wd).await;
        let backend_name = self.backend.name().to_string();
        let mut seen: std::collections::HashSet<String> = Default::default();
        let mut entries: Vec<ResumeEntry> = local
            .into_iter()
            .map(|l| {
                seen.insert(l.session_id.clone());
                ResumeEntry {
                    agent_kind: hist_kinds
                        .get(&l.session_id)
                        .cloned()
                        .flatten()
                        .unwrap_or_else(|| backend_name.clone()),
                    from_local: !hist_kinds.contains_key(&l.session_id),
                    session_id: l.session_id,
                    updated_at: l.updated_at,
                    first_prompt: l.first_prompt,
                    cwd: l.cwd,
                }
            })
            .collect();
        for r in history {
            if seen.insert(r.session_id.clone()) {
                entries.push(ResumeEntry {
                    session_id: r.session_id,
                    updated_at: r.updated_at,
                    agent_kind: r.agent_kind.unwrap_or_else(|| backend_name.clone()),
                    first_prompt: String::new(),
                    from_local: false,
                    cwd: None,
                });
            }
        }
        entries.sort_by_key(|e| Reverse(e.updated_at));
        entries.truncate(MAX);
        entries
    }

    /// 解析 conv 的工作目录：per-conv KV（`/cd` 设置）覆盖，否则回退 `default_workdir`。
    async fn resolve_workdir(&self, conv_id: &str) -> PathBuf {
        match self.store.get_config(&workdir_key(conv_id)).await {
            Ok(Some(p)) => PathBuf::from(p),
            _ => self.default_workdir.clone(),
        }
    }

    /// P5-5：中断/失败路径保住 backend 已学到（`SessionStarted`）的 session id。
    ///
    /// agent 可能在被 abort 前已建立新会话（如首轮任务跑了几分钟被 /stop 打断、
    /// 或正常完成但无最终文本被 backend 判 Err）——RunOutcome 拿不到，不落库则
    /// 下条消息静默开新会话，用户感知为「agent 失忆」。仅当学到的 id 非空且与本轮
    /// 传入的不同时写（相同 = 续接既有会话，映射未变）；失败仅 log 不影响回复。
    /// 批 A/2：`backend_name` 由调用方传**本轮解析出的引擎名**（per-conv
    /// resolve 结果）——落库 agent_kind 必须与实际执行引擎一致，否则下轮
    /// agent_kind 校验会误判为跨引擎而弃用会话。
    async fn persist_learned_session(
        &self,
        conv: &ConvId,
        existing: Option<&str>,
        learned: &Option<String>,
        backend_name: &str,
    ) {
        let Some(sid) = learned.as_deref().filter(|s| !s.is_empty()) else {
            return;
        };
        if Some(sid) == existing {
            return;
        }
        let now = now_secs();
        let active_name = self
            .store
            .get_config(&active_name_key(&conv.0))
            .await
            .unwrap_or(None)
            .filter(|s| !s.is_empty());
        let workdir = self
            .resolve_workdir(&conv.0)
            .await
            .to_string_lossy()
            .to_string();
        let row = SessionRow {
            conv_id: conv.0.clone(),
            // 学到的裸 sid 无 prompt 上下文——None（历史行已有值则 COALESCE 保留）。
            first_prompt: None,
            session_id: sid.to_string(),
            agent_kind: backend_name.to_string(),
            workdir: workdir.clone(),
            name: active_name.clone(),
            created_at: now,
            updated_at: now,
            // 仅新会话 id 才走到这里：新会话任务库为空（快照 None）。
            task_todos: None,
        };
        if let Err(e) = self.store.upsert_session(&row).await {
            warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "中断路径 upsert_session 失败");
            return;
        }
        if let Some(name) = active_name {
            let nrow = NamedSessionRow {
                conv_id: conv.0.clone(),
                name,
                session_id: sid.to_string(),
                agent_kind: Some(backend_name.to_string()),
                workdir: Some(workdir),
                created_at: now,
                updated_at: now,
            };
            if let Err(e) = self.store.upsert_named_session(&nrow).await {
                warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "中断路径 upsert_named_session 失败");
            }
        }
        info!(
            target: "imagent::core",
            conv_id = %conv.0,
            session_id = %sid,
            "中断/失败路径已持久化 backend 学到的 session id（下条消息续接）"
        );
    }

    /// 回传文本；发送失败仅 log（见 [`Self::reply_ok`]）。
    async fn reply(&self, conv: &ConvId, text: &str, hint: &ReplyHint) {
        let _ = self.reply_ok(conv, text, hint).await;
    }

    /// P6-3：回命令交互卡片；平台无卡片能力时默认实现已降级纯文本，卡片发送
    /// 失败（权限/网络）在此再兜一层纯文本——命令永远有回执。
    async fn reply_card(
        &self,
        conv: &ConvId,
        title: &str,
        body_md: &str,
        buttons: Vec<CardButton>,
        hint: &ReplyHint,
    ) {
        if let Err(e) = self
            .platform
            .send_command_card(conv, title, body_md, &buttons, hint)
            .await
        {
            warn!(
                target: "imagent::core",
                conv_id = %conv.0,
                error = %e,
                "命令卡片发送失败，降级纯文本"
            );
            let text = crate::platform::command_card_fallback_text(title, body_md, &buttons);
            self.reply(conv, &text, hint).await;
        }
    }

    /// 回传文本，返回是否成功送达。P5-第五批：流式前缀累积据此只记成功送达
    /// 的部分——失败段落留给最终全量兜底，而非两处皆失。session 过期升级为
    /// error（用户侧已收不到回复）。
    async fn reply_ok(&self, conv: &ConvId, text: &str, hint: &ReplyHint) -> bool {
        self.reply_ok_via(conv, text, hint, false).await
    }

    /// v1.41.8 回传**用户自发文本的镜像**（[`Platform::send_user_text`]——
    /// 发送失败仅 log）。与 [`Self::reply`] 的区别只在语义标记：文本是用户
    /// 自己说的，驾驶舱按用户气泡渲染并与本机回显去重。仅 dispatch/peer.rs
    /// 的两处 peer 通道镜像调用；agent / 系统文本一律走 `reply`。
    async fn reply_user_text(&self, conv: &ConvId, text: &str, hint: &ReplyHint) {
        let _ = self.reply_ok_via(conv, text, hint, true).await;
    }

    /// [`Self::reply_ok`] / [`Self::reply_user_text`] 的公共送达循环
    /// （`user_text` 选择走 `send_user_text` 还是 `send_text`——重试、指标与
    /// 失败日志两种文本完全一致）。
    ///
    /// S-9：失败至少重试一次（短暂退避，瞬时网络抖动可自愈）；仍失败时记
    /// error 日志并附目标文本前 200 字符（排障定位「哪条消息没送出去」）。
    async fn reply_ok_via(
        &self,
        conv: &ConvId,
        text: &str,
        hint: &ReplyHint,
        user_text: bool,
    ) -> bool {
        let method = if user_text {
            "send_user_text"
        } else {
            "send_text"
        };
        let mut attempt = 0;
        loop {
            let sent = if user_text {
                self.platform.send_user_text(conv, text, hint).await
            } else {
                self.platform.send_text(conv, text, hint).await
            };
            match sent {
                Ok(()) => {
                    METRICS.messages_out.inc();
                    return true;
                }
                Err(e) => {
                    if is_session_expired_err(&e) {
                        // session 过期重试无意义，直接升级 error。
                        tracing::error!(
                            target: "imagent::core",
                            conv_id = %conv.0,
                            error = %e,
                            method,
                            "send_text session 过期（用户侧已收不到）"
                        );
                        return false;
                    }
                    if attempt == 0 {
                        attempt += 1;
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue; // 首次失败：退避后重试一次
                    }
                    tracing::error!(
                        target: "imagent::core",
                        conv_id = %conv.0,
                        error = %e,
                        retries = attempt,
                        method,
                        text_head = %truncate_str(text, 200),
                        "send_text 重试后仍失败（附目标文本前 200 字符）"
                    );
                    return false;
                }
            }
        }
    }
}

/// S-5：权限审批 pending 的 Drop 兜底 guard。
///
/// `build_im_permission_hook` 的 future 在任一 await 点被 drop（run 被 /stop
/// abort、agent_timeout / 空闲看门狗超时）时不会走 cancel 分支，pending 会在
/// router 里残留（后续自由文本被误当审批回复吞掉）。guard 在 drop 时向运行时
/// 提交一次 cancel（幂等：pending 已被正常消费/显式清理则 no-op）。
struct PendingCancelGuard {
    router: Arc<PermissionRouter>,
    conv: String,
    request_id: String,
}

impl Drop for PendingCancelGuard {
    fn drop(&mut self) {
        let router = self.router.clone();
        let conv = self.conv.clone();
        let request_id = self.request_id.clone();
        // drop 发生在 runtime 线程（task abort / timeout）时可直接 spawn；脱离
        // runtime（如测试手工 drop）则只能放弃兜底（记日志）。
        match tokio::runtime::Handle::try_current() {
            Ok(h) => {
                h.spawn(async move {
                    router.cancel(&conv, &request_id).await;
                });
            }
            Err(_) => {
                warn!(
                    target: "imagent::core",
                    conv_id = %self.conv,
                    request_id = %self.request_id,
                    "PendingCancelGuard drop 时无 runtime，无法兜底 cancel pending"
                );
            }
        }
    }
}
