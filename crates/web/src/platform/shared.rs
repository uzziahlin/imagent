//! [`WebPlatform`] 五泵与主体共用的共享件：模块常量、跨泵共享类型（卡片缓存 / 落盘查重集 / 活跃轮探针）与出站、加锁、取时等工具函数。
//!
//! v14 修复批 H 自 platform.rs 纯移动而来；crate 内符号路径不变——见 mod.rs 的 re-export。

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tracing::{debug, warn};

use imagent_core::peer::PeerState;

use crate::{encode_error_frame, CardPayload, TARGET};

pub(crate) const PLATFORM: &str = "web";

/// 出站 channel 容量（§5.1）：断线期 send_* 帧在此排队（client 重连后按序
/// 发出）；打满（relay 长时间不可达）→ send_* 返回 Err。
pub(crate) const OUTBOUND_CHANNEL_CAPACITY: usize = 256;
/// 入站 channel 容量（wecom 先例：dispatch 消费短暂抖动不丢消息）。
pub(crate) const INBOUND_CHANNEL_CAPACITY: usize = 64;
/// sync 请求 channel 容量。
pub(crate) const SYNC_CHANNEL_CAPACITY: usize = 8;
/// v14 P2-3：`sync` 全量重发的分批大小——每批 [`SYNC_RESEND_BATCH`] 条后
/// sleep(0) 让出，防大快照一次性 try_send 占住执行器、inbound 帧处理被挤到
/// 重发全部完成之后。
pub(crate) const SYNC_RESEND_BATCH: usize = 16;
/// workspace 动作 channel 容量（v1.6）：SPA 点按级频率（保存/删除/切目录），
/// 16 足以吸收突发；打满由 client 侧 1s 有界背压丢弃 + SPA 重发兜底。
pub(crate) const WORKSPACE_CHANNEL_CAPACITY: usize = 16;
/// 卡片缓存 conv 上限（§5.4）：超限淘汰最旧（seq 最小），防长寿命进程内存
/// 无界增长。
pub(crate) const CARD_CACHE_MAX_CONVS: usize = 32;
/// v1.6 工作空间错误帧 code（帧契约定案字面量，SPA 据此分支渲染）。
pub(crate) const WORKSPACE_ERROR_CODE: &str = "workspace_invalid";
/// workspace_save 的 name 上限（帧契约：trim 后 1..=32 char）。
pub(crate) const WORKSPACE_NAME_MAX_CHARS: usize = 32;
/// v1.7 媒体上行：解码后大小上限（契约：≤8MB，超限 media_too_large）。
pub(crate) const MEDIA_MAX_BYTES: usize = 8 * 1024 * 1024;
/// v1.7 媒体上行：media.name 上限（契约：超长截断，按码点）。
pub(crate) const MEDIA_NAME_MAX_CHARS: usize = 64;
/// v1.7 媒体错误帧 code（帧契约定案字面量）：超 8MB 上限。
pub(crate) const MEDIA_TOO_LARGE_CODE: &str = "media_too_large";
/// v1.7 媒体错误帧 code：非 image/* mime / base64 畸形 / 落盘失败。
pub(crate) const MEDIA_INVALID_CODE: &str = "media_invalid";
/// v1.7 媒体动作 channel 容量：用户点按级频率（单条含 ≤8MB 解码 + 落盘，
/// 泵毫秒级吞吐），8 足以吸收突发；打满由 client 侧 1s 有界背压丢弃。
pub(crate) const MEDIA_CHANNEL_CAPACITY: usize = 8;
/// v1.7 workspaces 快照 sessions 段上限（契约：最近 50 条）。
pub(crate) const WEB_SESSIONS_MAX: usize = 50;
/// v1.8 history 动作 channel 容量：SPA 连接 ready + 每次 select_conv 各一条，
/// 点按级频率，8 足以吸收突发；打满由 client 侧 1s 有界背压丢弃（下次
/// 切会话/重连的 history_query 兜底）。
pub(crate) const HISTORY_CHANNEL_CAPACITY: usize = 8;
/// v1.10 push_notify 埋点事件 channel 容量（共享契约定案 8）：事件由回合
/// 终态/审批触发，用户回合级频率，8 足以吸收突发；打满丢帧 warn（通知丢
/// 一条无正确性影响——下一终态/审批事件天然重试，SPA 侧 tag=convId 亦防
/// 重）。这是 client select 直消费的「泵」入端，无需背压等待。
pub(crate) const PUSH_CHANNEL_CAPACITY: usize = 8;
/// v1.8 已落盘终态卡片 messageId 查重集容量上限（per conv）：防长寿命进程
/// 内存无界增长。契约允许同 messageId 重复行（SPA 幂等替换），超限清空
/// 整 conv 集合最坏多落一行，无正确性影响。
pub(crate) const LOGGED_CARDS_PER_CONV: usize = 100;
/// v1.40 ASR 动作 channel 容量：单用户语音、泵串行消费（一条 30s 封顶），
/// 4 足以吸收重入排队（连发第 5 条起排队失败）；打满由 client 侧 1s 有界
/// 背压丢弃（SPA 无回执感知 + 重录重发兜底）。
pub(crate) const ASR_CHANNEL_CAPACITY: usize = 4;
/// v1.40 ASR：whisper-cli 单次转写超时（秒）。medium 模型 60s 音频常温秒级
/// ~数十秒；30s 封顶防呆（模型卡死/磁盘慢）——超时 kill 进程回 asr_failed。
pub(crate) const ASR_TIMEOUT: Duration = Duration::from_secs(30);
/// v1.40 ASR 错误帧 code（帧契约定案字面量）：转写失败/超时/二进制不存在。
pub(crate) const ASR_FAILED_CODE: &str = "asr_failed";
/// v1.40 ASR 错误帧 code：解码后 >8MB（复用 media 上限）。
pub(crate) const ASR_TOO_LARGE_CODE: &str = "asr_too_large";
/// v1.40 ASR 错误帧 code：base64 畸形。
pub(crate) const ASR_INVALID_CODE: &str = "asr_invalid";
/// v1.40 ASR 错误帧 code：whisper_bin / whisper_model 任一未配置。
pub(crate) const ASR_UNCONFIGURED_CODE: &str = "asr_unconfigured";
/// v1.41.3 会话删除错误帧 code（帧契约定案字面量，SPA ERROR_HINTS 按码渲染
/// toast）：删除目标 conv 有进行中的轮次（判定源 = dispatcher 在飞轮，经
/// [`RoundProbe`] 探测）。
pub(crate) const CONV_BUSY_CODE: &str = "conv_busy";
/// v1.41.3 会话删除错误帧 code：网关侧落库失败（sessions / outbound_log）。
pub(crate) const CONV_DELETE_FAILED_CODE: &str = "conv_delete_failed";
/// v1.41.3 会话删除回执落点（conv_delete / /rm 回执恒落 SPA 驾驶舱常驻会话：
/// 回执落回被删会话会被 SPA 的 text 帧处理复活成幽灵条目；网关侧语义见
/// history.rs `handle_conv_delete`，core 侧定义区与 /rm 规则见 dispatch
/// cmd_rm）。v1.63.x 单源化（缺陷 #3）：原为本地手抄 `"web:default"`（与
/// core dispatch::commands 双址同字面量、无漂移钉），改为 re-export core
/// 常量——crate 内符号路径与消费方导入（`super::shared::WEB_DEFAULT_CONV`）
/// 不变，双址漂移编译期即不可能（单一事实源）；`web:default` 字面量本身是
/// web-ui 协议头 DEFAULT_CONV 的外部契约（SPA 硬编码，core 无法引用），由
/// 钉测试 `web_default_conv_matches_core` 看护。
pub(crate) use imagent_core::WEB_DEFAULT_CONV;

/// v1.41.3 活跃轮探测回调（main 装配处后填——平台构造早于 dispatcher，经
/// [`WebPlatform::set_round_probe`] 注入槽位；闭包持 `Dispatcher::round_active`）。
/// 异步闭包形态：判定读 dispatcher 的 conv_states（tokio Mutex 须 await）。
pub(crate) type RoundProbe = Arc<
    dyn Fn(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>
        + Send
        + Sync,
>;

// ---------------------------------------------------------------------------
// 卡片缓存（D6 sync 重发）
// ---------------------------------------------------------------------------

/// per-conv 最近卡片缓存：`conv -> (seq, message_id, card)`。seq 单调递增，
/// 兼作淘汰序（最小者最旧）与快照序（旧→新重发）。纯内存临界区用 std
/// Mutex（锁内计算 → clone 出锁，relay Hub 同款纪律）。
#[derive(Default)]
pub(crate) struct CardCache {
    pub(crate) entries: HashMap<String, (u64, String, CardPayload)>,
    next_seq: u64,
}

impl CardCache {
    pub(crate) fn upsert(&mut self, conv: &str, message_id: &str, card: CardPayload) {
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
    pub(crate) fn snapshot(&self) -> Vec<(String, String, CardPayload)> {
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
    pub(crate) fn remove(&mut self, conv: &str) {
        self.entries.remove(conv);
    }
}

/// v1.8 已落盘终态卡片 messageId 查重集：`conv -> 已落盘 messageId`。
/// 契约语义「同 messageId 终态只落一次」（重复终态 patch / 同 id 复用跳过）；
/// HashSet 无序，超 [`LOGGED_CARDS_PER_CONV`] 上限时整 conv 清空重建
///（查重只是省一次重复落盘的优化——契约允许同 messageId 重复行，SPA
/// 幂等替换）。纯内存临界区用 std Mutex（lock_or_recover 同款纪律）。
#[derive(Default)]
pub(crate) struct LoggedCardIds(HashMap<String, HashSet<String>>);

impl LoggedCardIds {
    /// 登记一个待落盘的终态 messageId：返回 true = 首次（应落盘），
    /// false = 已登记过（跳过落盘）。
    pub(crate) fn register(&mut self, conv: &str, message_id: &str) -> bool {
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
pub(crate) fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// I4 批3：windows 帧的 `peerChannelHealth` 投影。共享态在场（= peer server
/// 在运行，看板场景必然满足）才评估；评估为 starting（不可判定——启动首扫
/// 前的短暂窗口）时收敛为 None，帧省略键保持 v1.43 旧形态字节。评估是纯读
/// （core METRICS + 观测簿），无 IO、不阻塞出站泵。
pub(crate) fn peer_channel_frame_health(
    state: Option<&Arc<PeerState>>,
) -> Option<imagent_core::peer::health::PeerChannelHealth> {
    state?;
    imagent_core::peer::health::peer_channel_health(Instant::now()).to_frame()
}

/// 出站帧 best-effort 入队（workspace 路径专用：队列满/通道关闭丢帧 warn——
/// SPA 重发或下条消息触发的快照兜底，不反压泵）。
pub(crate) fn enqueue_best_effort(outbound_tx: &mpsc::Sender<String>, json: String) {
    if let Err(e) = outbound_tx.try_send(json) {
        warn!(target: TARGET, error = %e, "工作空间出站帧入队失败（队列满/通道关闭），丢弃");
    }
}

/// 泵系 error 帧通用形态（code 由调用方定：workspace_invalid / conv_busy /
/// conv_delete_failed——SPA ERROR_HINTS 按码渲染；machine 为本机身份，v1.1
/// 出站帧必带）。
pub(crate) fn reply_error_frame(
    machine: &str,
    outbound_tx: &mpsc::Sender<String>,
    code: &str,
    message: &str,
) {
    match encode_error_frame(machine, code, message) {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, code, error = %e, "error 帧序列化失败"),
    }
}

/// unix 毫秒（v1.8 出站落盘 payload.at / outbound_log.ts 粒度契约）。
pub(crate) fn unix_ms_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// v1.44 `ack` 帧入队（best-effort）：出站队列满 / 通道关闭只 debug、不重试
/// ——回执丢一条的后果只是浏览器把那条消息判成「未确认送达」，用户可重发。
/// 与 [`enqueue_best_effort`]（warn：快照 / error 帧）分级不同，日志文案也
/// 不带「工作空间」。
pub(crate) fn enqueue_ack_best_effort(outbound_tx: &mpsc::Sender<String>, json: String) {
    if let Err(e) = outbound_tx.try_send(json) {
        debug!(
            target: TARGET,
            error = %e,
            "ack 帧入队失败（队列满 / 通道关闭），丢弃（浏览器超时判定兜底）"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use imagent_core::{CardPhase, CardTerminal, OutboundCard};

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

    /// v1.63.x 漂移钉（缺陷 #3）：WEB_DEFAULT_CONV 已单源化——本模块 re-export
    /// core 常量（编译期同一事实源，core/web 双址漂移编译期即不可能，无需跨
    /// crate 值比对）。测试保留为协议字面量钉：`web:default` 是 web-ui 协议头
    /// DEFAULT_CONV 的外部契约（SPA 硬编码，core 无法引用），core 侧改值必须
    /// 同步核对 SPA 协议头与本断言。
    #[test]
    fn web_default_conv_matches_core() {
        assert_eq!(WEB_DEFAULT_CONV, "web:default");
    }
}
