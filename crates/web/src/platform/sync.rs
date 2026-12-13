//! sync 泵：`sync` / `approvals_query` / `windows_query` 三态共用同一 responder（[`serve_sync_requests`]），以及审批域数据面——待审批登记表（[`PendingAsk`] / [`PendingAsks`]）、approvals 快照（[`approvals_snapshot`] / [`ApprovalSnapshotItem`]）与问题卡辅助函数。
//!
//! 审批辅助（ask_questions / ask_push_title / resolved_decision / ask_cancel_text）与 mod.rs 的 `Platform::send_permission_ask` 族共用：trait impl 出站时登记待审批并渲染问题卡，sync 泵的 approvals_query 分支按同一登记表回快照——登记表、快照与取消文案同属审批闭环，故收拢本模块（v14 修复批 H 拆分时按实际引用关系定）。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use imagent_core::peer::PeerState;
use imagent_core::question::{parse_questions, Question, QUESTION_TOOL, USER_CHOICE_PREFIX};
use imagent_core::PermissionReply;

use crate::{
    encode_approvals_frame, encode_card_frame, encode_windows_frame, push_notify_title, TARGET,
};

use super::shared::{lock_or_recover, peer_channel_frame_health, CardCache, SYNC_RESEND_BATCH};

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
pub(crate) type PendingAsks = HashMap<String, Vec<PendingAsk>>;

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
pub(crate) fn ask_questions(tool_name: &str, input_summary: &str) -> Option<Vec<Question>> {
    (tool_name == QUESTION_TOOL)
        .then(|| parse_questions(input_summary))
        .flatten()
}

/// push_notify 标题（纯函数）：带 `questions` 时取第一题题面，否则取工具名
/// （两者都经 [`push_notify_title`] trim + 截 32 码点）。
pub(crate) fn ask_push_title(tool_name: &str, questions: Option<&[Question]>) -> String {
    match questions {
        Some(qs) if !qs.is_empty() => push_notify_title(&qs[0].question),
        _ => push_notify_title(tool_name),
    }
}

/// approval_resolved 帧的 `(decision, message)`（纯函数）：v1.45 问题卡已回答
/// （`reply.answers` 为 Some）→ `("answered", 去掉「用户选择：」前缀的答案摘要)`；
/// 否则沿用既有映射——allow / always / deny + 原 message。
pub(crate) fn resolved_decision(reply: &PermissionReply) -> (&'static str, Option<String>) {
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
pub(crate) fn ask_cancel_text(is_question: bool, by_stop: bool) -> &'static str {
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

/// sync responder：消费 client 转来的 sync 通道请求——`sync` 重发卡片缓存
/// （card 帧，state 依 terminal，v1.1 起带本机 machine 字段——与首发帧同
/// 形）；v1.42 `approvals_query` 回待审批快照（approvals 帧）；v1.43
/// `windows_query` 回本地窗口快照（windows 帧）。best-effort——出站队列满即
/// 丢弃并 warn（浏览器可再发请求刷新，不值得反压阻塞 client 的 sync
/// channel）。`cards` / `pending_asks` / `peer_state` 与平台主体共享同一 Arc
/// （见 [`handle_sync_request`]）。
#[allow(clippy::too_many_arguments)] // sync 泵随帧族演进逐个注入共享句柄（8 个）
pub(crate) async fn serve_sync_requests(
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
pub(crate) async fn handle_sync_request(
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::platform::shared::CARD_CACHE_MAX_CONVS;
    use crate::platform::tests::{
        offline_platform, offline_platform_with_outbound_capture,
        offline_platform_with_push_capture, test_store, v18_card, windows_frame_json,
        windows_test_state, TEST_MACHINE,
    };
    use crate::{CardPayload, PushEvent, PushNotifyKind, WebPlatform};
    use imagent_core::CardTerminal;
    use imagent_core::{ConvId, Platform, ReplyHint};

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
