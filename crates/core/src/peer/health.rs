//! peer 通道健康断面（I4 批3：断链阈值判定 + 降级出口）。
//!
//! 批1/批2 已把升级静默打断的原始信号落成六个指标（见 [`crate::metrics`]）；
//! 本模块把它们闭环成**一个可投影的判定结论**：windows 帧 `peerChannelHealth`
//! 与运维 `/health` 的 peer 段共用同一份评估（纯读 METRICS + 观测簿，观测点
//! 全部是既有链路上的 O(1) 写，主链路零行为变化）。
//!
//! **判定口径（benign 基线锚定，2026-12-05 真机取证）**：
//! - 本机注册表常驻 13 条 sdk-ts（ACP）残留条目，每次 scan（窗口轮询 3s 一轮）
//!   各失败一次 → `imagent_peer_registry_parse_fail_total` 以 ~4.3 次/秒持续
//!   缓涨——这是**噪声不是信号**。真实断链的主信号是
//!   `imagent_peer_registry_entries` gauge 归零：网关自身注册条目（本网关
//!   `register` 写入，含 messagingSocketPath）在 server 运行期间恒在场且恒可
//!   解析，entries 归零意味着连网关自己的条目都解析不出来（形状变更 / 目录
//!   异常），**不可能是「没开窗口」**——所以归零持续超阈即可判 degraded，
//!   天然避开 sdk-ts 噪声（它只涨 parse_fail、不动 entries）。
//! - parse_fail 只作辅助：它在 benign 基线下本来就持续增长（且随残留条目
//!   积累越来越快），**对绝对速率设阈值会随时间 / 机器漂移误报**——只用它
//!   区分两种断链形态（归零期间持续增长 = 目录里有文件但解析不出，含残留；
//!   不增长 = 目录被清空 / 条目扩展名变了），从不独立触发 degraded。
//! - hook 链路对账：matched = hook_report_total − unmatched。sdk-cli（网关
//!   自身会话）的上报天然 unmatched，属 benign——对账差量不直接触发判定，
//!   判定锚在时序关系上：TurnEnd 已观测（注册表轮询看见跑完一轮）而 matched
//!   上报迟迟不来 = Stop 钩子链路断（hook 事件改名 / peer-hook 客户端失联 /
//!   sessionId 反查链断了）。
//!
//! 降级口径（explorer 设计）：断链时看板显式 degraded（帧带状态字面量）+
//! 一次性 warn（恢复后重新武装，防日志风暴），计数器继续累计——**不静默
//! 空转**。出站投递维持既有 peer_unreachable 语义，不新造降级分支。

use std::sync::LazyLock;
use std::time::{Duration, Instant};

use serde::Serialize;
use tracing::warn;

use crate::metrics::METRICS;

/// entries 归零判定的持续窗：连续观察到归零超过此时长才算断链（不足 = 仍
/// 在「启动首扫前」的不可判定窗口）。取 10s = 3 轮窗口轮询（3s 一轮）的
/// 量：启动期自注册前的 scan（孤儿清理 / socket 目录发现，均在 register
/// 之前跑）最多把归零观测提前 ~3s，10s 有 3× 余量；而真实断链（条目形状
/// 变更）是持续态，多等 10s 无损发现速度。
pub(crate) const ENTRIES_ZERO_HOLD: Duration = Duration::from_secs(10);

/// hook 断链判定窗：TurnEnd 观测到之后，超过此时长仍没有任何 matched 上报
///（钩子上报总量都没动 / 来了但反查不到）→ `hook_stale`。正常 TurnEnd →
/// 钩子上报是亚秒级（Stop 钩子即时触发 + UDS 直投网关）；300s 给钩子客户端
/// 重试 / 慢机 / 限流留足余量，同时不把「窗口正常闲置几小时」误判成断链
///（没有 TurnEnd 就不计时）。真机若发现误报再上调（批2 遗留的「阈值待真机
/// 校准」项，此值是首个可辩护锚点）。
pub(crate) const HOOK_STALE_WINDOW: Duration = Duration::from_secs(300);

/// peer 通道健康状态（windows 帧 `peerChannelHealth.state` 与 `/health`
/// peer 段共用的四值契约 + starting，字面量即 serde 输出）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerChannelHealthState {
    /// 通道健康：注册表有条目（至少含网关自注册条目），hook 链路无时序矛盾。
    /// 注意「没有在线窗口」不是健康问题——items 空数组 + ok 就是它的权威表达。
    Ok,
    /// 注册表断链（形状变更候选）：entries 归零持续超阈，且归零期间
    /// parse_fail 在涨——目录里有条目状文件但解析不出（升级改了条目字段名 /
    /// 文件名规则；残留条目也在其中，但「连网关自注册条目都不在场」才是判定
    /// 依据）。对应启动探测「有 .json 文件但 0 条解析」warn 的运行期版本。
    RegistryParseDegraded,
    /// 注册表空断：entries 归零持续超阈且 parse_fail 不动——目录被清空 /
    /// 条目文件扩展名变了（scan 的文件名过滤天然忽略，不计 parse_fail）。
    NoEntries,
    /// hook 链路断链：钩子已安装（hookInstalled=true）且注册表健康（条目在
    /// 场——看板能看到窗口状态），但 TurnEnd 观测后 [`HOOK_STALE_WINDOW`]
    /// 内没有任何 matched 上报。轮询路径与钩子路径本就独立，此状态表达
    /// 「跑完一轮的自动同步不来了」而非「看板瞎了」。
    HookStale,
    /// 不可判定：entries 归零但持续不足 [`ENTRIES_ZERO_HOLD`]（启动首扫前
    /// 的短暂窗口）。windows 帧投影收敛为省略键（见
    /// [`PeerChannelHealth::to_frame`]）；`/health` 面向脚本需要原始值，保留。
    Starting,
}

/// peer 通道健康断面：判定结论 + 批1/批2 原始值投影（自网关进程启动起累计，
/// 与 /metrics 同口径；windows 帧与 `/health` peer 段共用此结构，字段名
/// 驼峰由 serde rename 提供）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerChannelHealth {
    /// 判定结论（见 [`PeerChannelHealthState`]）。
    pub state: PeerChannelHealthState,
    /// 最近一次 scan 解析成功的注册表条目数（`imagent_peer_registry_entries`）。
    pub registry_entries: i64,
    /// 注册表条目解析失败累计（`imagent_peer_registry_parse_fail_total`；
    /// benign 基线 ~4.3 次/秒，看趋势不看绝对值）。
    pub registry_parse_fail: u64,
    /// peer 入站帧解析失败累计（`imagent_peer_frame_malformed_total`；
    /// 对端帧契约变化信号，不参与判定）。
    pub frame_malformed: u64,
    /// Stop 钩子上报总量累计（`imagent_peer_hook_report_total`；对账基准）。
    pub hook_report_total: u64,
    /// 钩子上报对账 matched 累计 = total − unmatched（`saturating_sub`；
    /// benign 的 sdk-cli 无头会话上报天然 unmatched）。
    pub hook_matched: u64,
}

impl PeerChannelHealth {
    /// windows 帧投影：[`PeerChannelHealthState::Starting`]（不可判定）→
    /// None，帧省略键——SPA 契约只认四状态，缺席即旧形态帧（旧 SPA 容忍
    /// 未知字段、新 SPA 消费四值；方案C fp 字段同款加性先例）。`/health`
    /// peer 段不经此收敛（starting 态的原始值对脚本有意义）。
    pub fn to_frame(self) -> Option<Self> {
        match self.state {
            PeerChannelHealthState::Starting => None,
            _ => Some(self),
        }
    }
}

/// 观测簿（判定所需的时序锚点；进程级单例，全局 [`BOOK`] 持有）。字段全部
/// 由 [`observe_*`](self) 布点写入、[`HealthBook::verdict`] 纯读——方法不绑
/// 全局静态，单测直接构造本地实例驱动（与其它测试共享的全局态互不干扰）。
#[derive(Debug, Default)]
struct HealthBook {
    /// 最近一次观察到 entries 归零的时刻（恢复 >0 即清除）。
    entries_zero_since: Option<Instant>,
    /// 归零起点时的 parse_fail 值（区分两种断链形态的基线）。
    parse_fail_at_zero_start: u64,
    /// 最近一次窗口 TurnEnd 观测时刻（apply_snapshot 产物，push 与否都算）。
    last_turn_end: Option<Instant>,
    /// 最近一次钩子上报 matched（反查到窗口）时刻。
    last_matched_report: Option<Instant>,
    /// 最近一次已知的钩子安装态（PeerState::set_hook_installed 透传——启动
    /// 算一次 + 轮询按 HOOK_STATUS_REFRESH 重算）。
    hook_installed: bool,
    /// 本轮断链 episode 是否已 warn 过（恢复后重新武装——一次性告警口径）。
    degraded_warned: bool,
}

impl HealthBook {
    /// 喂入一次 scan 观测（entries gauge 与 parse_fail 同源同刻）。返回是否
    /// 应当发一次性 warn（断链 episode 首次确认）。entries > 0：清锚点 +
    /// 重新武装；= 0：首次见零记锚点，持续超 [`ENTRIES_ZERO_HOLD`] 且未
    /// warn 过 → 确认。
    fn apply_scan(&mut self, entries: i64, parse_fail_total: u64, now: Instant) -> bool {
        if entries > 0 {
            self.entries_zero_since = None;
            self.degraded_warned = false;
            return false;
        }
        let Some(t0) = self.entries_zero_since else {
            self.entries_zero_since = Some(now);
            self.parse_fail_at_zero_start = parse_fail_total;
            return false;
        };
        if now.saturating_duration_since(t0) >= ENTRIES_ZERO_HOLD && !self.degraded_warned {
            self.degraded_warned = true;
            return true;
        }
        false
    }

    /// 窗口 TurnEnd 观测（注册表轮询判定的跑完一轮，与推送闸门无关——
    /// push=false 也是真实的一轮结束）。
    fn apply_turn_end(&mut self, now: Instant) {
        self.last_turn_end = Some(now);
    }

    /// 钩子上报 matched（反查到窗口）观测。
    fn apply_matched_report(&mut self, now: Instant) {
        self.last_matched_report = Some(now);
    }

    /// 钩子安装态观测（每次重算都透传，值不变时也是幂等写）。
    fn apply_hook_installed(&mut self, installed: bool) {
        self.hook_installed = installed;
    }

    /// 判定（纯读）。优先级：注册表断链（entries 归零持续超阈）高于 hook
    /// 断链高于 ok；entries 归零不足阈 = starting。hook 断链只在钩子已安装
    /// 时判——未安装时 `hookInstalled=false` 已在看板可见，不该再叠一层 stale。
    fn verdict(&self, entries: i64, parse_fail_total: u64, now: Instant) -> PeerChannelHealthState {
        if entries <= 0 {
            return match self.entries_zero_since {
                Some(t0) if now.saturating_duration_since(t0) >= ENTRIES_ZERO_HOLD => {
                    if parse_fail_total > self.parse_fail_at_zero_start {
                        PeerChannelHealthState::RegistryParseDegraded
                    } else {
                        PeerChannelHealthState::NoEntries
                    }
                }
                _ => PeerChannelHealthState::Starting,
            };
        }
        if self.hook_installed && self.hook_stale(now) {
            return PeerChannelHealthState::HookStale;
        }
        PeerChannelHealthState::Ok
    }

    /// hook 断链判定：TurnEnd 之后没有 matched 上报、且已过
    /// [`HOOK_STALE_WINDOW`]。matched ≥ TurnEnd = 该轮的自动同步已到（钩子
    /// 链路工作正常）。
    fn hook_stale(&self, now: Instant) -> bool {
        let Some(turn_end) = self.last_turn_end else {
            return false;
        };
        if self
            .last_matched_report
            .is_some_and(|matched| matched >= turn_end)
        {
            return false;
        }
        now.saturating_duration_since(turn_end) >= HOOK_STALE_WINDOW
    }
}

/// 进程级观测簿单例（与 METRICS 同款全局口径——peer server 每进程至多一个，
/// 无跨实例歧义）。
static BOOK: LazyLock<parking_lot::Mutex<HealthBook>> =
    LazyLock::new(|| parking_lot::Mutex::new(HealthBook::default()));

/// scan 观测布点（[`PeerRegistry::scan`](super::PeerRegistry::scan) 的两条
/// 出口都喂：read_dir 失败早退与正常收集后）。断链 episode 首次确认时发
/// 一次性 warn（恢复后重新武装）。
pub(crate) fn observe_scan(entries: i64, parse_fail_total: u64, now: Instant) {
    let confirmed = BOOK.lock().apply_scan(entries, parse_fail_total, now);
    if confirmed {
        warn!(
            target: "imagent::core",
            entries,
            hold_secs = ENTRIES_ZERO_HOLD.as_secs(),
            parse_fail_total,
            "peer 注册表条目数持续归零——peer 通道疑似断链（Claude Code 升级改了注册表形状 \
             或目录异常），看板将显式 degraded；本告警每次断链只发一次（恢复后重新武装）。\
             原始值见 imagent_peer_registry_entries / imagent_peer_registry_parse_fail_total"
        );
    }
}

/// TurnEnd 观测布点（apply_snapshot 判定出 TurnEnd 事件处，push 与否都算）。
pub(crate) fn observe_turn_end(now: Instant) {
    BOOK.lock().apply_turn_end(now);
}

/// 钩子上报 matched 观测布点（handle_peer_report 反查到窗口处）。
pub(crate) fn observe_matched_report(now: Instant) {
    BOOK.lock().apply_matched_report(now);
}

/// 钩子安装态观测布点（PeerState::set_hook_installed 每次透传）。
pub(crate) fn observe_hook_installed(installed: bool) {
    BOOK.lock().apply_hook_installed(installed);
}

/// 评估当前 peer 通道健康断面（纯读：METRICS + 观测簿；`now` 注入便于单测
/// 与「评估时刻 = 消费时刻」的语义对齐）。windows 帧投影与 `/health` peer
/// 段共用——同一进程内两个出口永远看到同一份结论。
pub fn peer_channel_health(now: Instant) -> PeerChannelHealth {
    let entries = METRICS.peer_registry_entries.get();
    let parse_fail = METRICS.peer_registry_parse_fail.get();
    let hook_report_total = METRICS.peer_hook_report.get();
    let hook_matched = hook_report_total.saturating_sub(METRICS.peer_hook_report_unmatched.get());
    let state = BOOK.lock().verdict(entries, parse_fail, now);
    PeerChannelHealth {
        state,
        registry_entries: entries,
        registry_parse_fail: parse_fail,
        frame_malformed: METRICS.peer_frame_malformed.get(),
        hook_report_total,
        hook_matched,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// 时间锚：Instant 不能 const，每测取一次 now 再做加法推进。
    fn t0() -> Instant {
        Instant::now()
    }

    /// 正常基线 + benign 噪声不误报：entries ≥ 1（网关自注册条目在场）而
    /// parse_fail 以 ~4.3 次/秒（13 条残留 × 3s 一轮）持续缓涨——判定恒 ok。
    #[test]
    fn benign_noise_never_triggers_degraded() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_hook_installed(true);
        // 13 条 sdk-ts 残留 + 1 条网关自注册 + 2 个在线窗口 = 16 条可解析；
        // 每轮 scan parse_fail +13（残留各失败一次）。
        let mut parse_fail = 0u64;
        for round in 0..120u32 {
            parse_fail += 13;
            book.apply_scan(16, parse_fail, t + Duration::from_secs(3 * round as u64));
            assert_eq!(
                book.verdict(16, parse_fail, t + Duration::from_secs(3 * round as u64)),
                PeerChannelHealthState::Ok,
                "benign 噪声（parse_fail 持续增长）不得触发断链判定：round={round}"
            );
        }
    }

    /// entries 归零触发（主信号）：归零持续超阈 + parse_fail 在涨（目录里
    /// 还有文件在失败）→ registry_parse_degraded。
    #[test]
    fn entries_zero_held_with_parse_fail_movement_is_parse_degraded() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_scan(16, 400, t);
        book.apply_scan(0, 413, t + Duration::from_secs(3)); // 首见归零：记锚点
        assert_eq!(
            book.verdict(0, 413, t + Duration::from_secs(6)),
            PeerChannelHealthState::Starting,
            "持续不足 10s = starting（启动首扫前窗口同形态）"
        );
        book.apply_scan(0, 426, t + Duration::from_secs(9));
        assert_eq!(
            book.verdict(0, 426, t + Duration::from_secs(15)),
            PeerChannelHealthState::RegistryParseDegraded,
            "归零持续 ≥10s 且 parse_fail 在涨（426 > 400）= 形状断链"
        );
    }

    /// entries 归零触发（主信号）的第二形态：归零持续超阈但 parse_fail 不动
    ///（目录被清空 / 扩展名变了）→ no_entries。
    #[test]
    fn entries_zero_held_without_parse_fail_movement_is_no_entries() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_scan(16, 400, t);
        book.apply_scan(0, 400, t + Duration::from_secs(3));
        assert_eq!(
            book.verdict(0, 400, t + Duration::from_secs(20)),
            PeerChannelHealthState::NoEntries,
            "归零持续 ≥10s 且 parse_fail 不动 = 目录空断"
        );
    }

    /// 瞬时归零（单轮抖动，如条目文件原子改写瞬间读不到）在 10s 持续窗内
    /// 自愈 → 不得触发 degraded。
    #[test]
    fn transient_zero_within_hold_recovers_to_ok() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_scan(16, 400, t);
        book.apply_scan(0, 413, t + Duration::from_secs(3));
        // 归零持续 6s 后恢复 ≥1（下一轮 scan 解析出自注册条目）。
        book.apply_scan(16, 426, t + Duration::from_secs(9));
        assert_eq!(
            book.verdict(16, 426, t + Duration::from_secs(12)),
            PeerChannelHealthState::Ok
        );
        // 恢复后再次断链：重新从零计时（锚点已清，不会拿旧锚点秒判 degraded）。
        book.apply_scan(0, 439, t + Duration::from_secs(15));
        assert_eq!(
            book.verdict(0, 439, t + Duration::from_secs(18)),
            PeerChannelHealthState::Starting,
            "新 episode 必须重新攒满持续窗"
        );
    }

    /// 一次性 warn 口径：断链 episode 只在首次确认时返回 true，恢复后重新
    /// 武装（同一 episode 内不重复、跨 episode 再确认再报）。
    #[test]
    fn warn_fires_once_per_degraded_episode() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_scan(16, 0, t);
        book.apply_scan(0, 0, t + Duration::from_secs(3));
        assert!(
            !book.apply_scan(0, 0, t + Duration::from_secs(9)),
            "持续不足不 warn"
        );
        assert!(
            book.apply_scan(0, 0, t + Duration::from_secs(15)),
            "首次确认 warn"
        );
        assert!(
            !book.apply_scan(0, 0, t + Duration::from_secs(30)),
            "同 episode 不重复"
        );
        book.apply_scan(16, 0, t + Duration::from_secs(60)); // 恢复
        book.apply_scan(0, 0, t + Duration::from_secs(63));
        assert!(
            book.apply_scan(0, 0, t + Duration::from_secs(80)),
            "恢复后重新武装"
        );
    }

    /// hook 断链：钩子已安装 + TurnEnd 观测后 300s 无 matched 上报 →
    /// hook_stale；matched 到了（哪怕晚）即解除。
    #[test]
    fn turn_end_without_matched_report_goes_hook_stale() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_hook_installed(true);
        book.apply_scan(16, 0, t);
        book.apply_turn_end(t + Duration::from_secs(10));
        assert_eq!(
            book.verdict(16, 0, t + Duration::from_secs(200)),
            PeerChannelHealthState::Ok,
            "窗内（<300s）不判 stale"
        );
        assert_eq!(
            book.verdict(16, 0, t + Duration::from_secs(400)),
            PeerChannelHealthState::HookStale,
            "TurnEnd 后 300s 无 matched 上报 = hook_stale"
        );
        // 该轮上报迟到（matched > TurnEnd）→ 解除。
        book.apply_matched_report(t + Duration::from_secs(410));
        assert_eq!(
            book.verdict(16, 0, t + Duration::from_secs(500)),
            PeerChannelHealthState::Ok
        );
        // 新一轮 TurnEnd 后再次断链：matched < 新 TurnEnd，重新计时。
        book.apply_turn_end(t + Duration::from_secs(600));
        assert_eq!(
            book.verdict(16, 0, t + Duration::from_secs(700)),
            PeerChannelHealthState::Ok
        );
        assert_eq!(
            book.verdict(16, 0, t + Duration::from_secs(950)),
            PeerChannelHealthState::HookStale
        );
    }

    /// hook 断链的门：钩子未安装（hookInstalled=false）不判 stale——安装态
    /// 已在看板单独可见，缺 hook 不是「断链」而是「没装」。
    #[test]
    fn hook_stale_requires_hook_installed() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_hook_installed(false);
        book.apply_scan(16, 0, t);
        book.apply_turn_end(t);
        assert_eq!(
            book.verdict(16, 0, t + Duration::from_secs(600)),
            PeerChannelHealthState::Ok,
            "未安装钩子不判 stale"
        );
    }

    /// 无 TurnEnd 观测（窗口闲置 / 看板从未看见过窗口在跑）不判 stale：
    /// 没有预期流量就没有「断」可言。
    #[test]
    fn no_turn_end_never_stale() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_hook_installed(true);
        book.apply_scan(16, 0, t);
        assert_eq!(
            book.verdict(16, 0, t + Duration::from_secs(3600)),
            PeerChannelHealthState::Ok
        );
    }

    /// 注册表断链优先于 hook 断链：entries 归零时 matched 上报天然全灭
    ///（反查依赖解析出的条目），注册表态是更根本的信号，不被 hook 态遮蔽。
    ///（归零起点 parse_fail=0、其后残留继续失败涨到 13——形态=parse_degraded。）
    #[test]
    fn registry_degraded_takes_priority_over_hook_stale() {
        let t = t0();
        let mut book = HealthBook::default();
        book.apply_hook_installed(true);
        book.apply_scan(16, 0, t);
        book.apply_turn_end(t + Duration::from_secs(10));
        book.apply_scan(0, 0, t + Duration::from_secs(20));
        assert_eq!(
            book.verdict(0, 13, t + Duration::from_secs(400)),
            PeerChannelHealthState::RegistryParseDegraded,
            "注册表断链（entries 归零持续）优先"
        );
    }

    /// 帧投影：starting → None（帧省略键），其余四态 → Some 原样透传。
    #[test]
    fn to_frame_drops_starting_only() {
        let t = t0();
        let book = HealthBook::default();
        assert_eq!(book.verdict(0, 0, t), PeerChannelHealthState::Starting);
        let starting = PeerChannelHealth {
            state: PeerChannelHealthState::Starting,
            registry_entries: 0,
            registry_parse_fail: 0,
            frame_malformed: 0,
            hook_report_total: 0,
            hook_matched: 0,
        };
        assert!(starting.to_frame().is_none());
        let ok = PeerChannelHealth {
            state: PeerChannelHealthState::Ok,
            registry_entries: 3,
            registry_parse_fail: 142,
            frame_malformed: 0,
            hook_report_total: 57,
            hook_matched: 12,
        };
        assert_eq!(ok.clone().to_frame(), Some(ok));
    }

    /// serde 字面量契约：四状态 + starting 的 snake_case 输出逐字钉住
    ///（windows 帧 / /health 两出口共用，字面量漂移即 SPA 契约破坏）。
    #[test]
    fn state_literals_are_contractual() {
        let literal = |s: PeerChannelHealthState| serde_json::to_value(s).unwrap();
        assert_eq!(literal(PeerChannelHealthState::Ok), "ok");
        assert_eq!(
            literal(PeerChannelHealthState::RegistryParseDegraded),
            "registry_parse_degraded"
        );
        assert_eq!(literal(PeerChannelHealthState::NoEntries), "no_entries");
        assert_eq!(literal(PeerChannelHealthState::HookStale), "hook_stale");
        assert_eq!(literal(PeerChannelHealthState::Starting), "starting");
    }

    /// PeerChannelHealth 序列化键序与驼峰命名（windows 帧内嵌 / /health 段
    /// 共用同一份字段契约）。键序按**线上字节**断言（to_string 的声明序），
    /// 不走 to_value——serde_json Map 缺省按键排序，测不出声明序漂移。
    #[test]
    fn health_serializes_camel_case_in_declaration_order() {
        let json = serde_json::to_string(&PeerChannelHealth {
            state: PeerChannelHealthState::Ok,
            registry_entries: 3,
            registry_parse_fail: 142,
            frame_malformed: 0,
            hook_report_total: 57,
            hook_matched: 12,
        })
        .unwrap();
        assert_eq!(
            json,
            r#"{"state":"ok","registryEntries":3,"registryParseFail":142,"frameMalformed":0,"hookReportTotal":57,"hookMatched":12}"#
        );
    }
}
