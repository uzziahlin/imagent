//! history 泵（v1.8 会话历史重放：history_query → outbound_log 增量拉取回帧）+ v1.41.3 conv_delete 网关编排（workspace 泵分支调用——三处删除 + 回执落盘，见 [`handle_conv_delete`]）。

use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use imagent_store::{OutboundPage, Store, OUTBOUND_RETAIN};

use crate::{
    encode_history_frame, encode_text_frame, frame_text_of, history_entry_from_row, truncate_text,
    InboundAction, HISTORY_FRAME_ENVELOPE_ALLOWANCE, HISTORY_FRAME_MAX_BYTES, TARGET,
};

use super::shared::{
    enqueue_best_effort, lock_or_recover, reply_error_frame, unix_ms_now, CardCache, RoundProbe,
    CONV_BUSY_CODE, CONV_DELETE_FAILED_CODE, WEB_DEFAULT_CONV,
};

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
pub(crate) async fn handle_conv_delete(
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
pub(crate) async fn serve_history_queries(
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
pub(crate) async fn handle_history_query(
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
pub(crate) fn build_history_entries(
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

#[cfg(test)]
mod tests {
    use super::*;

    use crate::models::{CliModels, CliSource};
    use crate::platform::tests::{
        empty_models, offline_platform_with_outbound_capture, run_action_with_probe, seed_session,
        test_store, v18_card, valid_dir, wait_outbound_rows, TEST_MACHINE,
    };
    use crate::CardPayload;
    use imagent_core::CardTerminal;
    use imagent_core::{ConvId, Platform, ReplyHint};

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
}
