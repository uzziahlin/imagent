//! 配置加载（`~/.imagent/config.toml`）。

use std::path::{Path, PathBuf};

use crate::error::{CoreError, Result};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PermissionMode {
    /// 按后端自动选档（2026-08 起为**缺省**）：claude-cli →
    /// [`PermissionMode::AutoClaude`]（透传 claude 原生 `--permission-mode auto`：
    /// CLI 独立分类器逐动作审查 + 危险工具经审批闭环走 IM，即 Claude Code 的
    /// 「auto 模式」）；codex-app → **保留 `Auto`**（不退 Off，见
    /// [`PermissionMode::resolve`]：批 1 的 CodexAppBackend 构造缺省
    /// approval_policy 即 `on-request`，auto=on-request 映射在构造层完成）；
    /// 其余后端 → [`PermissionMode::Off`]（(code-review v14)
    /// 语义统一为「网关不代答、交 agent 自身权限策略」：codex / gemini 无 IM
    /// 审批闭环，靠各自 sandbox / approval-mode 兜底；claude-acp **已是 FullLoop
    /// 闭环后端**，但 auto 的增值在原生 `--permission-mode auto` 透传，ACP 通道
    /// 无该注入点、auto 语义无法构造——需要 IM 审批闭环时显式配 ask，off × acp
    /// 象限的风险差异由能力矩阵警告披露）。启动 / SIGHUP / `/perm auto` 均先
    /// [`PermissionMode::resolve`] 成具体档再入运行时。
    #[default]
    Auto,
    /// **运行时专属档**（配置面不可直接写，仅由 `auto` 在 claude-cli 下解析产生）：
    /// 审批闭环照挂（分类器拦下的高危提示进 IM），另透传 claude 原生
    /// `--permission-mode auto`（2026 新档：独立分类器逐动作审查，安全操作自动
    /// 放行，高危动作才提示——比 [`PermissionMode::Ask`]（claude 判定需要审批
    /// 的动作都进 IM）少打扰）。透传值可由 `claude_permission_mode` 配置覆盖。
    #[serde(skip)]
    AutoClaude,
    /// 网关不代答权限请求，交 agent 自身策略（(code-review v14) 统一语义）：
    /// claude-cli 不挂审批通道（headless claude 对未批工具按自身策略直接拒绝，
    /// 见 `imagent-claude` backend.rs 的真机校准注释）；claude-acp 对
    /// `session/request_permission` 自动选 allow（风险更高——该路径
    /// allowed_tools 不生效，由能力矩阵警告披露）；codex / gemini 靠各自
    /// sandbox / approval-mode 兜底。三者殊途但都不经 IM 审批。
    Off,
    /// MCP server 永远 allow（不发 IM、不阻塞；快速放行模式）。
    Allow,
    /// MCP server 永远 deny（不发 IM、不阻塞；严格拦截模式）。
    Deny,
    /// 完整 IM approve/deny 闭环：发 IM 询问用户、等待回复路由回 MCP。
    Ask,
}

impl PermissionMode {
    /// 是否需要附加 --mcp-config / --permission-prompt-tool。
    /// 注意 `Auto` 须先 [`PermissionMode::resolve`]——未解析的 Auto 按未接线
    /// 处理（false），防半接状态。
    pub fn is_enabled(self) -> bool {
        matches!(
            self,
            Self::Allow | Self::Deny | Self::Ask | Self::AutoClaude
        )
    }

    /// 是否需要主进程的权限审批 socket（Ask 闭环类：Ask / AutoClaude）——
    /// dispatcher 启动 socket accept task 与 `/perm` 热切的「须重启」提示共用。
    pub fn needs_socket(self) -> bool {
        matches!(self, Self::Ask | Self::AutoClaude)
    }

    /// `Auto` 按后端解析成具体档（具体档原样返回）。
    ///
    /// - `claude-cli` → [`PermissionMode::AutoClaude`]（原生 auto 透传 + 审批闭环）；
    /// - `codex-app` → **保留 `Auto`**（唯一 resolve 后仍返回 Auto 的路径）：
    ///   auto=on-request 的映射在批 1 的 `CodexAppBackend::new` 构造缺省完成
    ///   （approval_policy 缺省 `on-request`——分类器筛 + 危险操作进审批），
    ///   运行时 IM 审批 hook 由 dispatcher `run()` 无条件注入（FullLoop 后端
    ///   恒 bind socket），Auto 档不在 reply 侧 force-deny 名单——「auto」
    ///   原样进运行时即完整 auto 语义，退 Off 反而丢失审批通道声明；
    /// - 其余（codex / gemini / claude-acp / 未知名）→ [`PermissionMode::Off`]；
    /// - 显式档（ask / allow / deny / off）原样返回——`Ask` 对 codex-app 合法
    ///   （FullLoop，走既有 needs_socket × FullLoop 启动校验）。
    pub fn resolve(self, agent: &str) -> Self {
        match self {
            Self::Auto if agent == "claude-cli" => Self::AutoClaude,
            Self::Auto if agent == "codex-app" => Self::Auto,
            Self::Auto => Self::Off,
            other => other,
        }
    }
    /// 小写标签，用于 MCP 子命令 --mode 参数与日志。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::AutoClaude => "auto-claude",
            Self::Off => "off",
            Self::Allow => "allow",
            Self::Deny => "deny",
            Self::Ask => "ask",
        }
    }
    pub fn from_str_lossy(s: &str) -> Self {
        match s.to_ascii_lowercase().as_str() {
            "auto" => Self::Auto,
            // MCP 子进程 --mode 往返（backend 经 as_str 写入 mcp 配置）。
            "auto-claude" => Self::AutoClaude,
            "allow" => Self::Allow,
            "deny" => Self::Deny,
            "ask" => Self::Ask,
            _ => Self::Off,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CotDetail {
    /// 不展示任何工具过程（只回最终结果）。
    Off,
    /// 简要工具摘要（默认：工具行 80 字符截断，最多 5 个）。
    #[default]
    Brief,
    /// 详细工具过程（240 字符截断，最多 10 个）。
    Detailed,
}

impl CotDetail {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Brief => "brief",
            Self::Detailed => "detailed",
        }
    }
    pub fn from_str_lossy(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "brief" => Some(Self::Brief),
            "detailed" => Some(Self::Detailed),
            _ => None,
        }
    }
    /// 工具摘要单行的字符截断上限（P8-1：截的是人可读摘要而非裸 JSON，
    /// 80 与 lcab 的 HEADER_SUMMARY_MAX 对齐）。
    pub fn input_trunc(self) -> usize {
        match self {
            Self::Off => 0,
            Self::Brief => 80,
            Self::Detailed => 240,
        }
    }
    /// 工具摘要最多展示条数。
    pub fn max_tools(self) -> usize {
        match self {
            Self::Off => 0,
            Self::Brief => 5,
            Self::Detailed => 10,
        }
    }
}

/// Wave B-4：免打扰时段（`quiet_hours = "22:00-08:00"`，**本地时区**）。
///
/// 窗口可跨天（22:00 → 次日 08:00）。只影响 **加急提醒**：审批过半催办在时段内
/// 降级为普通消息（不加 buzz 字段）；长任务完成强提醒在时段内不对卡片加急、纯文本会话同样降级为不加急的普通文本——**不影响消息内容、不影响普通消息的发送**。`None`（缺省）= 不启用。
/// start == end 表示空窗口（无任何效果）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuietHours {
    /// 起始时刻（当天 0:00 起的分钟数，0..=1439）。
    start: u32,
    /// 结束时刻（分钟数；start > end 表示跨天窗口）。
    end: u32,
}

impl QuietHours {
    /// 解析 `"HH:MM-HH:MM"`（含两端；结束时刻不含在窗口内——`22:00-08:00` 在
    /// 08:00 整点已结束）。非法格式（缺段 / 越界 / 非数字）返回 None。
    pub fn parse(raw: &str) -> Option<Self> {
        let (a, b) = raw.trim().split_once('-')?;
        let start = parse_hhmm(a)?;
        let end = parse_hhmm(b)?;
        Some(Self { start, end })
    }

    /// 时刻（当天 0:00 起的分钟数）是否落在窗口内：`start ≤ end` 常规窗口；
    /// `start > end` 跨天窗口（t ≥ start **或** t < end）。
    pub fn contains(&self, minute_of_day: u32) -> bool {
        if self.start == self.end {
            false
        } else if self.start < self.end {
            minute_of_day >= self.start && minute_of_day < self.end
        } else {
            minute_of_day >= self.start || minute_of_day < self.end
        }
    }

    /// 原文展示（/config 查看用）：`22:00-08:00`。
    pub fn display(&self) -> String {
        format!("{}-{}", fmt_hhmm(self.start), fmt_hhmm(self.end))
    }
}

/// `"HH:MM"` → 当天分钟数。
fn parse_hhmm(s: &str) -> Option<u32> {
    let (h, m) = s.trim().split_once(':')?;
    let h: u32 = h.parse().ok()?;
    let m: u32 = m.parse().ok()?;
    if h < 24 && m < 60 {
        Some(h * 60 + m)
    } else {
        None
    }
}

/// 分钟数 → `"HH:MM"`。
fn fmt_hhmm(mins: u32) -> String {
    format!("{:02}:{:02}", mins / 60, mins % 60)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReplyMode {
    /// 流式卡片（默认）：支持卡片的会话走 CardKit/整卡流式，无权限自动降级文本。
    #[default]
    Card,
    /// 纯文本：不建卡，流式走文本多发（偏好简单/无卡片权限的用户，P7-A4）。
    Text,
}

impl ReplyMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Card => "card",
            Self::Text => "text",
        }
    }
    pub fn from_str_lossy(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "card" => Some(Self::Card),
            "text" => Some(Self::Text),
            _ => None,
        }
    }
}

/// v1.20 /cron 停机补跑策略（`cron_catchup`）：
/// - `one`（默认，既有行为）：停机错过的到期只触发一次后顺延；
/// - `off`：错过超过一个周期的陈旧到期直接跳过（只重排不执行）——防重启后
///   旧任务突然全跑；
/// - `all`：逐周期补跑，单次上限 3 条（防雪崩），消息标注 (i/n)。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
pub enum CronCatchup {
    #[default]
    One,
    Off,
    All,
}

impl CronCatchup {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "one" => Some(Self::One),
            "off" => Some(Self::Off),
            "all" => Some(Self::All),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::One => "one",
            Self::Off => "off",
            Self::All => "all",
        }
    }
}

/// v1.20 webhook 入站条目（见 [`Config::webhooks`]）。
#[derive(Debug, Clone, serde::Deserialize)]
pub struct WebhookEntry {
    /// 路径鉴权 token（≥16 字符；建议 32+ 位随机 hex）。
    pub token: String,
    /// 投递会话（如 `feishu:oc_xxx` / `feishu:ou_xxx`，须在会话白名单）。
    pub conv: String,
    /// 展示名（注入消息的来源前缀 `【name】`，如 "ci" / "grafana"）。
    pub name: String,
    /// 可选 HMAC-SHA256 验签密钥（GitHub webhook secret 同款协议：请求头
    /// `X-Hub-Signature-256: sha256=<hex>` = HMAC(body)）。设置后签名不符
    /// 直接 401——公网/隧道部署下防止 token 泄漏被伪造事件。
    #[serde(default)]
    pub secret: Option<String>,
    /// 每 token 限速（请求/秒，缺省 10；0 = 不限）。洪泛源（重试风暴/
    /// 恶意刷）下保护 IM 侧不刷屏、不触发平台频控。
    #[serde(default)]
    pub rps: Option<f64>,
    /// v1.24 防重放（opt-in）：> 0 时启用自约定时间戳协议——请求须带
    /// `X-Imagent-Timestamp: <unix 秒>` 头，验签串从 `body` 改为 `{ts}.{body}`，
    /// 且 `|now - ts| > replay_window_secs` 即 401。须与 `secret` 同配
    ///（未签名的时间戳攻击者可随意刷新，无防护意义——启动校验拒绝）。
    /// GitHub 原生 webhook 签名不含时间戳、无法配合本协议（公网 + GitHub
    /// 场景靠签名去重 + HTTPS）；自建发送端建议开启。
    ///
    /// 启用本窗口时，第 1 层「签名去重」同时**持久化到 SQLite**（webhook_seen
    /// 表，v16——重启不失效；窗口即 SQLite 保留期，过期自动清理）；未启用时
    /// 去重仅进程内（LRU 1024 条 / TTL 10 分钟，重启后重开）。
    #[serde(default)]
    pub replay_window_secs: u64,
}

/// v1.31 委托编排条目（见 [`Config::delegates`]）。
#[derive(Debug, Clone, serde::Deserialize)]
pub struct DelegateEntry {
    /// 委托名（唯一、非空；agent 调 `delegate_run` / 用户敲 `/delegate` 用的键）。
    pub name: String,
    /// 副后端类型。MVP 限 one-shot 系：`codex` / `gemini` / `claude-cli`
    ///（长驻 ACP 系不适配「一次性副轮」语义，配了 load 期报错）。
    pub agent: String,
    /// 副后端工具白名单。**缺省只读三件套** `["Read","Grep","Glob"]`——委托的
    /// 安全缺省是只读助手（codex 映射 read-only 沙箱；claude-cli 映射
    /// `--allowedTools` 且 Off 档下危险工具被 CLI 直接拒绝）；要放宽显式列
    ///（如加 `"Bash"`），风险自负。`["*"]`/空 与主 backend 同义 = 全量。
    #[serde(default = "default_delegate_tools")]
    pub allowed_tools: Vec<String>,
    /// 副后端模型（`-m` / `--model`；None = CLI 默认）。
    #[serde(default)]
    pub model: Option<String>,
    /// 单次委托总预算（秒）。缺省 600；上限 3600。也是工具请求 `timeout_secs`
    /// 覆盖值的**上限**（agent 只能调低不能放大）。
    #[serde(default = "default_delegate_timeout_secs")]
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, serde::Deserialize)]
pub struct Config {
    /// agent 工作根目录（agent 的 cwd，**非沙箱**：仅决定工作目录，不限制可读路径；
    /// 危险操作用 permission_mode=ask 审批）。必填，缺失或非绝对路径 => Config 错误。
    pub default_workdir: PathBuf,
    #[serde(default)]
    pub allowed_senders: Vec<String>,
    /// 会话（群）白名单种子（P4-5）：存 conv_id 原样（如 `feishu:oc_xxx`）。
    /// 群消息「chat 放行 OR sender 放行」即过鉴权。运行时经 `/chat` 动态管理。
    #[serde(default)]
    pub allowed_chats: Vec<String>,
    /// 管理员 sender（可执行 /allow /disallow /config /perm /admin）。S2：空 =
    /// **无人**是管理员（IM 内管理命令不可用，须 CLI / setup 配置）；显式设置
    /// 以收敛授权面。
    #[serde(default)]
    pub admin_senders: Vec<String>,
    #[serde(default = "default_tools")]
    pub allowed_tools: Vec<String>,
    #[serde(default = "default_agent")]
    /// agent 后端名（claude-cli / claude-acp / acp / codex / codex-app /
    /// gemini）。**改动需
    /// 重启**：后端实现与运行参数在启动期装配，SIGHUP 不换后端（只热载参数），
    /// 重载后自动档权限解析仍按启动后端进行。
    pub agent: String,
    #[serde(default = "default_platform")]
    pub platform: String,
    /// M2.5 多平台并存列表（如 `["feishu", "web"]`）。**非空时优先于上面的
    /// `platform` 单值**（装配优先级：CLI `--platform` > 本列表 > 单值；单值
    /// 字段保留兼容，既有部署零改动）。元素须 ∈ {ilink, wecom, feishu, web,
    /// local} 且互异；长度 1 合法（等价单值，装配层直接用单平台、不包组合器）。
    /// 多平台由 [`crate::MultiPlatform`] 组合器合并（conv 前缀路由），Dispatcher
    /// 零改动。`local` = 本地终端（`imagent claude`，unix socket，零 config）。
    /// **改动需重启**：平台在启动期装配，SIGHUP 不换平台。
    #[serde(default)]
    pub platforms: Vec<String>,
    /// IM 权限审批模式（默认 Auto：按后端自动选档，见 [`PermissionMode::Auto`]）。
    #[serde(default)]
    pub permission_mode: PermissionMode,
    /// claude 审批传输通道（真机校准轮次新增）："control"（缺省）= canUseTool
    /// 双工协议（SDK 现行标准——prompt 经 stdin 投递、审批经 control_request/
    /// control_response，免 MCP 子进程/permission.sock 监听/每轮临时配置）；
    /// "mcp" = 旧 `--permission-prompt-tool` legacy 机制（回退通道）。SIGHUP 热切。
    #[serde(default = "default_claude_permission_channel")]
    pub claude_permission_channel: String,
    /// 审批集：ask/auto→ask 模式下**只有**清单内的工具走 IM 审批，其余权限
    /// 请求直接放行（记日志 + 指标）。空 = 现状（所有权限请求都过审）。
    /// 条目为工具名，支持尾部 `*` 前缀匹配（如 `mcp__*`）。仅 claude-cli 生效
    ///（其余后端无闭环；且 claude 自身默认放行的工具如 Read 不会发起请求，不受此影响）。
    #[serde(default)]
    pub approval_tools: Vec<String>,
    /// **后端原生权限模式透传**（各后端映射到自己的原生 flag）：
    /// - claude-cli → `--permission-mode`：default/manual | acceptEdits | plan |
    ///   **auto**（2026 新档：分类器自动放行安全操作，高危提示经 IM 审批闭环）|
    ///   dontAsk | bypassPermissions
    /// - codex / gemini / claude-acp → 暂不支持（启动时 warn 并忽略；后续接入
    ///   approval-policy / approval-mode 时复用本键，不再加新配置）
    ///
    /// **缺省 None**：permission_mode="auto" 在 claude-cli 下透传 `auto`，ask 档
    /// 不透传（全量进 IM）；显式设置则两档都遵从。值域按后端校验（claude 系白
    /// 名单；其余后端先存值、后端侧忽略）。旧版 claude CLI（<2.1.228）不认 auto
    /// 会静默回退 default（≈ask 档行为，降级安全）。
    #[serde(default)]
    pub backend_permission_mode: Option<String>,
    /// Prometheus 指标 / 健康检查 HTTP 监听地址（如 `"127.0.0.1:9100"`）。
    /// 默认 `None`（关闭——开源分发时不默认开启监听端口）；显式设置地址即开启。
    /// **改动需重启**：监听 socket 在启动期创建，SIGHUP 不重建。
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: Option<String>,
    /// v1.20 webhook 入站：事件（CI / 告警 / 定时系统）→ 会话注入的 HTTP 监听
    /// 地址（如 `"127.0.0.1:18443"`）。None/空 = 关闭。路由 `POST /hook/<token>`，
    /// 鉴权 = 路径中的 token 本身（与 [[webhook]] 表匹配）；非 loopback 部署
    /// 靠 token 防护（建议 32+ 位随机串）。**改动需重启**：监听 socket 与路由表
    /// 在启动期创建，SIGHUP 不重建。
    #[serde(default)]
    pub webhook_addr: Option<String>,
    /// v1.20：token → 投递会话映射表（可多条，TOML 形态 `[[webhook]]`）。
    /// 投递会话须过会话白名单（/chat allow）才会驱动 agent——与手打消息
    /// 同权，无旁路。**改动需重启**：路由表随 webhook server 启动期构建，
    /// SIGHUP 不重建。
    #[serde(default, rename = "webhook")]
    pub webhooks: Vec<WebhookEntry>,
    /// v1.20：/cron 停机补跑策略（见 [`CronCatchup`]；缺省 one）。**改动需
    /// 重启**：调度器在启动期读取，SIGHUP 不热载。
    #[serde(default)]
    pub cron_catchup: CronCatchup,
    /// 出站消息单条字符上限（Unicode char 计）。超长则由各 Platform 的 `send_text`
    /// 在内部分片——**三平台生效**（ilink / feishu / wecom，各平台再与自身协议
    /// 硬上限取 min：飞书 28000、企微 4000 字节）。`None` = 不按此配置分片
    /// （默认，仅用各平台协议上限）。
    #[serde(default)]
    pub message_max_len: Option<usize>,
    /// 分片之间发送间隔（毫秒），避免多条叠加触发 IM 限流。默认 400。
    #[serde(default = "default_fragment_interval_ms")]
    pub message_fragment_interval_ms: u64,
    /// 单次 agent 运行总超时（秒）。超时则中止该次 run（依赖 backend 的
    /// `kill_on_drop` 杀子进程）。默认 3600（1 小时）——墙钟总预算与 agent 是否
    /// 活跃无关，设得过长误杀长任务，设为 0 = 关闭（防挂死完全交给空闲看门狗）。
    /// **改动需重启**：预算在启动期注入运行时，SIGHUP 不热载。
    #[serde(default = "default_agent_timeout_secs")]
    pub agent_timeout_secs: u64,
    /// 权限审批（Ask 模式）等待用户回复的超时（秒），超时则 deny。默认 900
    /// （15 分钟——IM 异步场景 5 分钟常来不及批，/stats 真机实测 timeout 占 16%）。
    /// S-3：独立预算——审批等待不再挤占 `agent_timeout` 的执行预算（`agent_timeout`
    /// 覆盖审批 + 执行总和）。D8：`agent_timeout_secs` 非 0（启用总超时）时必须
    /// 小于它（否则慢审批撑满 agent 总预算、看门狗语义错乱），加载期强制校验、
    /// 违反拒绝启动；0（总超时关闭）时无此约束。
    #[serde(default = "default_permission_ask_timeout_secs")]
    pub permission_ask_timeout_secs: u64,
    /// 终端 agent 的 `ask_via_im` MCP 工具：询问默认投递的目标会话
    /// （如 `feishu:ou_xxx`）。None（默认）= 未启用，`imagent mcp-ask` 不暴露工具。
    #[serde(default)]
    pub ask_via_im_conv: Option<String>,
    /// `ask_via_im` 等待用户回复的超时（秒），可被工具调用的 timeout_secs 覆盖。
    /// 远程场景用户可能长时间不在，默认 1800（30 分钟），远大于审批的 900。
    #[serde(default = "default_ask_via_im_timeout_secs")]
    pub ask_via_im_timeout_secs: u64,
    /// 优雅退出（SIGINT/SIGTERM）drain in-flight task 的宽限期（秒）。超时则 abort
    /// 剩余（kill_on_drop 杀 agent 子进程）。默认 60。R-1：原硬编码 30s 偏短。
    #[serde(default = "default_shutdown_grace_secs")]
    pub shutdown_grace_secs: u64,
    /// 空闲看门狗（秒）：agent 连续该时长无任何输出（chunk）则终止本轮并杀子进程，
    /// 防 stream 僵死干等 agent_timeout 总预算。等待 IM 权限审批期间看门狗自动暂停
    /// （审批有独立的 permission_ask_timeout_secs 预算）。默认 1200（20 分钟——
    /// 单次长工具执行/后台子任务静默等待是合法场景，窗口过短会误杀长程任务）；
    /// 0 = 关闭。**改动需重启**：预算在启动期注入运行时，SIGHUP 不热载。
    #[serde(default = "default_agent_idle_timeout_secs")]
    pub agent_idle_timeout_secs: u64,
    /// 批处理窗口（毫秒）：runner 起跑前等待后续消息并入同一轮 prompt 的时长；
    /// 运行中到达的消息同样排队到下一轮合并（以 \n\n 拼接）。默认 1500；0 = 关闭。
    /// **改动需重启**：窗口在启动期注入运行时，SIGHUP 不热载。
    #[serde(default = "default_batch_window_ms")]
    pub batch_window_ms: u64,
    /// 工具过程（COT）展示档位（P4-6）：off / brief（默认）/ detailed。
    /// 控制「🔧 工具调用」摘要与流式卡片工具面板的粒度；可经 `/config` 热改。
    #[serde(default)]
    pub cot_detail: CotDetail,
    /// 若为 true，凭据必须写入 OS keyring；keyring 不可用时 **拒绝明文落盘**
    /// （`put_credential` 返回 Err，fail-closed）。默认 false（headless/CI 无 keychain
    /// 时明文回退 + warn，向后兼容）。安全敏感部署应设 true。
    #[serde(default)]
    pub require_keyring: bool,
    /// WeCom 智能机器人凭据（可选；仅 `platform = "wecom"` 时使用）。
    #[serde(default)]
    pub wecom_bot_id: Option<String>,
    /// WeCom 智能机器人 secret（可选）。
    ///
    /// ⚠️ S-4：secret 当前明文存于此文件（与 iLink bot_token 走 OS keyring 不一致）。
    /// 务必将 config.toml 收紧到 0600；完整 keyring 保护（含 bootstrap 命令）见
    /// docs/CODE_REVIEW_v4.md S-4（后续）。
    ///
    /// 建议改用 `imagent login wecom`（P3-h，code-review v14）：secret 交互录入后
    /// 走 store 凭据（OS keyring 优先、passphrase 加密回退），本键降级为兼容既有
    /// 部署的明文回退（启动读取顺序：store 优先 → 本键）。
    #[serde(default)]
    pub wecom_secret: Option<String>,
    /// 飞书自建应用 app_id（可选；仅 `platform = "feishu"` 时使用）。非敏感。
    #[serde(default)]
    pub feishu_app_id: Option<String>,
    /// 飞书 OpenAPI base_url（可选；默认 `https://open.feishu.cn`）。
    /// Lark 国际版用 `https://open.larksuite.com`（MVP 不覆盖）。
    #[serde(default)]
    pub feishu_base_url: Option<String>,
    /// 飞书群消息是否必须 @bot 才处理（P6-1；默认 true）。p2p 不受限。
    /// true 时客户端过滤未 @bot 的群消息（静默丢弃），并剥离正文里的 @bot 占位；
    /// bot id 取不到时退化为「消息内含任意 @」弱过滤。改此项需重启。
    #[serde(default = "default_feishu_require_mention_in_group")]
    pub feishu_require_mention_in_group: bool,
    /// 陌生人被 @ 提示（P7-A3；默认 false = 完全静默，防探测）。开启后：未过白名单
    /// 的群消息若 @ 了 bot，回一句「管理员可 /chat allow」引导（私聊始终静默）。
    /// **改动需重启**：启动偏好（prefs）在启动期注入 Dispatcher，SIGHUP 不热载。
    #[serde(default)]
    pub stranger_mention_hint: bool,
    /// 私聊陌生人引导（默认 true）：未过白名单的**私聊**消息回一句引导（含 sender
    /// id 与「联系管理员 /allow <id>」）。与 `stranger_mention_hint` 的区别：群内
    /// 默认静默是防探测（群成员构成敏感面）；私聊是用户**主动**找 bot，消息本就
    /// 一对一到达，无探测面可言——默认引导，帮首次使用者拿到自己的 id 完成授权。
    /// 关闭后私聊同样完全静默。**改动需重启**（同 prefs 注入时机）。
    #[serde(default = "default_stranger_p2p_hint")]
    pub stranger_p2p_hint: bool,
    /// Web 驾驶舱（M2，仅 `platform = "web"`）：relay 网关侧 WS 地址，形如
    /// `wss://<ecs>:8443/imagent/gateway`（公网入口由 Caddy TLS 终结并 strip
    /// `/imagent` 前缀；本地测试可 `ws://127.0.0.1:<port>/gateway`）。网关只发
    /// 出站连接，Mac 零监听端口。gateway 认证凭证（v1.3）**key 优先 token
    /// 回退**：密钥文件 `<imagent_home>/web-gateway-key` 首次启动自动生成
    /// ed25519 密钥对（0600，日志打印公钥——配到 relay 侧
    /// `IMAGENT_RELAY_GATEWAY_KEYS` 的本机 machine 名下）；环境变量
    /// `IMAGENT_WEB_GATEWAY_TOKEN`（与 relay 侧 `IMAGENT_RELAY_GATEWAY_TOKENS`
    /// 中本机 machine 绑定的 token 同值）降级为密钥文件损坏时的回退。
    #[serde(default)]
    pub web_relay_url: Option<String>,
    /// Web 驾驶舱：无 convId 的浏览器消息落到的默认会话名（conv 形如
    /// `web:<name>`）。缺省 "default"。
    #[serde(default)]
    pub web_default_session: Option<String>,
    /// Web 驾驶舱（M5 多终端，仅 platform 含 web 时读取）：本机在 relay 侧的
    /// machine 身份——多台 Mac 接同一 ECS relay 时区分终端（浏览器按 machine
    /// 切换管理；同 machine 新网关连接会顶替旧连接，每台机器单连接）。
    /// 缺省取 hostname 短名；取不到回退 "default"（单机旧形态）。值经
    /// 网关侧规范化：仅字母数字-_/≤32 char，非法字符替换为 '-'（协议约束，
    /// 见 `imagent_web::sanitize_machine_id`）。非敏感（列表帧会广播给浏览器）。
    #[serde(default)]
    pub web_machine_id: Option<String>,
    /// Web 驾驶舱出站 SOCKS5 代理（v1.53，仅 platform 含 web 时读取）：网关
    /// 出站 WS 经 SOCKS5 CONNECT 隧道建连的代理地址，形如 `host:port`
    ///（RFC1928 no-auth，不支持凭据段；relay 域名 CONNECT 由代理解析，本地
    /// 不解析——适合 relay 域名被本地 DNS 污染 / 网关仅能经代理出站的部署）。
    /// None = 直连（缺省，行为与未配置完全一致）。**改动需重启**（client 的
    /// 代理配置是启动期装配值，重连沿用）。
    #[serde(default)]
    pub web_socks5_proxy: Option<String>,
    /// Web 驾驶舱语音转写（v1.40 ASR）：whisper-cli 可执行文件路径。brew 装
    /// 法 `brew install whisper-cpp`（可执行名 `whisper-cli`，如
    /// `/opt/homebrew/bin/whisper-cli`；PATH 已含 brew bin 时直接写
    /// `whisper-cli`）。与 `whisper_model` **同时配置**才启用：SPA 录音经
    /// `asr_request` 业务帧上行，网关 spawn whisper-cli 转写回 `asr_result`
    /// 帧，workspaces 快照随带 `asr: true`（SPA 据此显示语音入口）。任一
    /// 未配置 = ASR 关闭（快照不带 asr 段，SPA 隐藏入口）。按次拉起进程
    /// 用完即退（不常驻）。非敏感（路径）。**改动需重启**。
    #[serde(default)]
    pub whisper_bin: Option<String>,
    /// Web 驾驶舱语音转写：whisper ggml 模型文件路径（medium 下法：
    /// `brew install whisper-cpp` 后
    /// `whisper-cli --download-ggml-model medium` 下载到当前目录，或手动取
    /// whisper.cpp models/download-ggml-model.sh 拉取的 `ggml-medium.bin`）。
    /// 中文识别建议 medium 及以上（small 中文可用但错字率高）。与
    /// `whisper_bin` 同时配置才启用（语义见上）。**改动需重启**。
    #[serde(default)]
    pub whisper_model: Option<String>,
    /// 回复形态偏好（P7-A4；默认 card）。text = 不建卡走纯文本流（/config 可热改）。
    /// **改动需重启**：启动偏好（prefs）在启动期注入 Dispatcher，SIGHUP 不热载
    ///（/config 的运行时热改不受影响）。
    #[serde(default)]
    pub reply_mode: ReplyMode,
    /// Wave B-4：免打扰时段（`"22:00-08:00"`，本地时区，可跨天；None = 不启用）。
    /// 只影响加急提醒：时段内审批过半催办、纯文本会话的完成提醒降级为普通消息（不加 buzz 字段），内容不变；
    /// 卡片会话的完成提醒不对卡片加急。
    /// 改动需重启（提醒发送在各平台实现侧，无热改句柄）。
    #[serde(default)]
    pub quiet_hours: Option<String>,
    /// Wave B-4：`quiet_hours` 的解析产物（load 期填充；serde 跳过——原始串才是
    /// 配置面，解析失败的串在 load 期直接报错，不会残留到该字段）。
    #[serde(skip)]
    pub quiet_hours_parsed: Option<QuietHours>,
    /// Wave B-8：话题群「近期活跃」免 @ 窗口（秒，仅 feishu 平台）：该话题在此
    /// 窗口内有过消息即豁免 require_mention（追问场景免于每条 @）。默认 1800
    /// （30 分钟）；0 = 关闭豁免。改动需重启。
    #[serde(default = "default_feishu_thread_active_window_secs")]
    pub feishu_thread_active_window_secs: u64,
    /// W1-2：claude 模型选择（claude 系后端 `--model`；None = CLI 自身默认/本机
    /// 配置）。`/model` 命令可运行时热改（进程内），重启/SIGHUP 恢复为本值。
    #[serde(default)]
    pub claude_model: Option<String>,
    /// W1-2：claude fallback 模型（`--fallback-model`，主模型不可用时自动回退）。
    /// 仅在 `claude_model` 同时设置时附加。
    #[serde(default)]
    pub claude_fallback_model: Option<String>,
    /// 模型菜单官方回退列表（**per-backend**，`[official_models]` 表
    /// `{claude = [...], codex = [...]}`）：Web 驾驶舱 /model 快捷 chips 动态化
    /// 的最末层——CLI 配置无映射/无实时目录（claude 系见
    /// `~/.claude/settings.json` env；codex-app 见 `~/.codex/config.toml` 与
    /// 实时 list_models）时，网关随 workspaces 快照下发的菜单项即本表对应
    /// 后端的列表。空列表 = 该后端不下发（SPA 回退内置列表）。serde 兼容旧
    /// 单列表形态（`official_models = ["a","b"]`，映射到 claude，历史消费面
    /// 只有 claude 系菜单）；缺省 claude=sonnet/opus/haiku、
    /// codex=gpt-5-codex/gpt-5.1-codex-mini。见 [`OfficialModels`]。
    #[serde(default = "default_official_models")]
    pub official_models: OfficialModels,
    /// W1-2：禁用工具清单（claude `--disallowedTools`；与 allowed_tools 独立：
    /// allowed 先收敛、disallowed 再剔除，黑名单优先）。空 = 不附加。
    #[serde(default)]
    pub disallowed_tools: Vec<String>,
    /// W1-3：用户 MCP servers 配置文件路径（标准 `.mcp.json` 形态，顶层
    /// `mcpServers` 表）。设置后每次 run 生成的审批用 mcp 配置会**合并**其中的
    /// servers（给 agent 挂用户工具，如飞书文档/消息读写）；名为 `imagent` 的
    /// 条目被跳过（审批闭环专用名，防覆盖）。load 期校验存在 + 可解析。
    #[serde(default)]
    pub mcp_config_path: Option<PathBuf>,
    /// W1-4：附加系统提示（claude `--append-system-prompt`）：网关人设 / 回复
    /// 格式约束等，追加在 agent 自身 system prompt 之后。改动需重启/SIGHUP。
    #[serde(default)]
    pub append_system_prompt: Option<String>,
    /// 快捷命令（v1.17）：`/name` → prompt 模板（`$args` = 命令剩余参数）。
    /// 例：`shortcuts = { deploy = "跑 ./scripts/deploy.sh 并汇报结果 $args" }`
    /// → `/deploy --dry-run`。命中前先查内置命令（不可覆盖 /stop 等）。
    #[serde(default)]
    pub shortcuts: std::collections::HashMap<String, String>,
    /// W2-5：自动 compact 阈值（tokens，**绝对值档**）——成功轮次的上下文水位
    /// （usage.input+cache_read）达到阈值即自动走 /compact 管道（生成摘要 +
    /// 重置，对齐 Claude Code 原生 auto-compact）。**默认 0 = 关闭**（v1.27.0
    /// 起自动压缩默认不启用——网关 token 口径与 CLI 估算有偏差，误触发代价高；
    /// 需要者显式配置开启）。注意：设置了比例档（`model_context_window_tokens`）
    /// 时本档被覆盖。
    #[serde(default = "default_auto_compact_threshold_tokens")]
    pub auto_compact_threshold_tokens: u64,
    /// v1.18：当前模型的上下文窗口大小（tokens，**比例档**开关）——设置后
    /// 自动压缩阈值 = 窗口 × `auto_compact_window_ratio`（覆盖绝对值档）。
    /// **默认 0 = 自动压缩整体关闭**（比例档与绝对值档均不激活；v1.27.0 起
    /// 默认不自动压缩、不主动提醒，需要者按所用模型显式开启：200k 窗口的
    /// Claude 系模型设 200000，1M 大窗模型（GLM 等）设 1000000）。
    /// ACP 路径的窗口自学习仅在比例档已激活（本值 > 0）时校准阈值，
    /// 关闭态不会被运行时学习值重新启用。
    #[serde(default = "default_model_context_window_tokens")]
    pub model_context_window_tokens: u64,
    /// v1.18：自动压缩的窗口比例（0 < r ≤ 1，缺省 0.8 = 80% 水位触发）。
    /// 仅 `model_context_window_tokens > 0` 时生效。
    #[serde(default = "default_auto_compact_window_ratio")]
    pub auto_compact_window_ratio: f64,
    /// W2-4：claude-acp 并发连接上限（每会话一条长驻子进程连接；超限拒绝）。
    /// 默认 8；仅 `agent = "claude-acp"` / `"acp"` 生效。改动需重启。
    #[serde(default = "default_acp_max_connections")]
    pub acp_max_connections: usize,
    /// W2-4：claude-acp 连接空闲回收时长（秒；窗口内无新 prompt 则断开子进程）。
    /// 默认 600；仅 `agent = "claude-acp"` / `"acp"` 生效。改动需重启。
    #[serde(default = "default_acp_idle_recycle_secs")]
    pub acp_idle_recycle_secs: u64,
    /// T9（v13 产品批 #1）：ACP 泛化接入——启动目标 ACP agent 的命令串（shell
    /// 风格拆分、支持参数，也接受 `IMAGENT_ACP_COMMAND` 的 JSON spec 形态）。
    /// - `agent = "acp"` 时**必填**（缺失/空白拒绝启动——无 claude 默认命令可
    ///   兜底），接入任意 ACP agent，如 `acp_command = "opencode-acp"` 或
    ///   `acp_command = "gemini --acp"`（`--experimental-acp` 为 gemini 的废弃
    ///   别名；**以目标 agent 的 ACP 接入文档为准**）；
    /// - `agent = "claude-acp"` 时可选：覆盖默认命令，优先级 = 本字段 >
    ///   环境变量 `IMAGENT_ACP_COMMAND` > 默认 `claude-agent-acp`。
    ///   泛化装配无 ~/.claude 存储假设（不做幽灵会话预检、/resume 无本机段、
    ///   /export 不可用）；审批闭环随 ACP 协议覆盖（permission_mode = "ask" 可用）。
    ///   改动需重启。
    #[serde(default)]
    pub acp_command: Option<String>,
    /// W4-1：per-sender 成本上限（美元，**滚动 24h 窗口**）——该发送者近 24h
    /// 累计成本达到上限后新轮次直接拒绝（回执说明）。多用户群部署的运营护栏。
    /// None（默认）= 不限制。统计依赖 run_stats.sender（v9 起记录；升级前的
    /// 历史行无 sender，不计入）。**改动需重启**：预算闸门在启动期注入运行时，
    /// SIGHUP 不热载。
    #[serde(default)]
    pub sender_daily_cost_limit_usd: Option<f64>,
    /// W3-1：飞书语音转文字（speech_to_text/v1/file_recognize，60s 内语音条）。
    /// 默认 true；需在飞书后台申请语音识别权限——无权限/识别失败时回退为
    /// 媒体错误提示（fail-soft，不影响其余消息）。仅 feishu 平台生效。
    #[serde(default = "default_feishu_asr_enabled")]
    pub feishu_asr_enabled: bool,
    /// 卡片 UX 批（v1.24）：审批/问题卡到达即应用内加急（urgent_app 弹通知）——
    /// 长任务挂后台时用户第一时间看到审批请求，而非等半小时超时 auto-deny。
    /// 免打扰时段（quiet_hours）内不加急。嫌吵可关。仅 feishu 平台。
    #[serde(default = "default_feishu_urgent_on_ask")]
    pub feishu_urgent_on_ask: bool,
    /// v1.21：飞书 per-conv 出站令牌桶速率（消息创建/秒；0 = 关闭）。缺省 5——
    /// 主动预算发送频率，把「挨 429 再被动退避」翻转为「不触发 429」。
    /// 等待上限 2s（超时放行，被动退避仍兜底）。仅 feishu 平台生效。
    #[serde(default = "default_feishu_send_rps")]
    pub feishu_send_rps: f64,
    /// T10：飞书群聊上下文注入条数（仅 feishu 平台）——群消息触发轮次时自动
    /// 拉取本群最近 N 条消息前置注入 prompt（agent 获得群聊记忆，「刚才讨论的
    /// 什么」类追问不再失忆）。默认 10；0 = 关闭；上限 50（越界 warn + 钳位）。
    /// 需要应用具备 `im:message` 读权限（与收消息/合并转发转录同源）——拉取
    /// fail-soft：权限不足/网络失败仅跳过注入，不阻塞轮次。改动需重启。
    #[serde(default = "default_feishu_group_context_messages")]
    pub feishu_group_context_messages: usize,
    /// T12（v13 产品批 #3）：飞书多维表格（Bitable）数据面——多维表格 app_token
    ///（URL `.../base/<app_token>` 段，`bascn` 开头）。与 `feishu_bitable_table_id`
    /// **两者齐备才启用**；启用后 agent（claude-cli，经 `imagent mcp` server）获得
    /// `bitable_list_fields` / `bitable_append_row` 两个 MCP 工具，可向该表写行。
    /// 仅 `platform = "feishu"` 生效（其它平台配置了则启动 warn 并忽略）；
    /// **claude-cli only**——ACP 后端的 MCP 配置不经 write_mcp_config，无此工具面。
    /// SIGHUP 热改生效（下一轮 spawn 挂载 / 撤销）。
    ///
    /// ⚠️ 安全：启用 = agent 可向该表**追加任意行**。建议用专用表（不要指向生产
    /// 台账）；需要审批的用户把 `mcp__imagent__bitable_append_row` 加进
    /// `approval_tools`（ask 类档位下该工具的每次写入都会过 IM 审批）。
    /// 需应用开通 `bitable:app` 读写权限。
    #[serde(default)]
    pub feishu_bitable_app_token: Option<String>,
    /// T12：多维表格数据表 id（URL `.../table/<table_id>` 段，`tbl` 开头）。
    /// 启用条件与安全注意见 [`Config::feishu_bitable_app_token`]。
    #[serde(default)]
    pub feishu_bitable_table_id: Option<String>,
    /// P2（code-review v13）：全局在飞 agent 轮数上限（跨 conv 信号量）。缺省 4
    /// ——NAS/小服务器多群部署的**生存护栏**：`running` 表只做 per-conv 串行，
    /// N 个 conv 在飞 = N 个 agent 子进程（ACP 连接池 8 有隐式封顶，CLI 无界），
    /// 多群/cron 齐点/webhook 风暴场景内存与 API 配额同炸。0 = 不限制。
    /// 超限的轮不报错、只排队（conv 串行语义不变）；SIGHUP 热改生效——只影响
    /// 后续 acquire，在飞轮与已排队等待者不受影响（见
    /// `Dispatcher::reload_max_concurrent_rounds`）。
    #[serde(default = "default_max_concurrent_rounds")]
    pub max_concurrent_rounds: usize,
    /// T7（code-review v13 §四.1，v1.28 安全批）：把 imagent 状态目录挡在 agent
    /// 读视野外（**默认 true**）。claude-cli 后端每轮 spawn 注入 `--settings` deny
    /// 规则——`Read`/`Edit`/`Write`/`Glob`/`Grep` 五条 `{imagent_home}/**` 绝对
    /// 路径 glob（profile 感知，路径取 `crate::paths::imagent_home()`），防提示
    /// 注入后的 agent 用默认免审只读工具直读 `imagent.db`（凭据/白名单/全部会话
    /// prompt）。设 false 关闭（极少数需要 agent 读自家状态的调试场景）。
    /// SIGHUP 热改生效（下一轮起）。仅 claude-cli 生效——ACP 命令行由
    /// `IMAGENT_ACP_COMMAND` 外部指定，无法可靠追加参数（见 SECURITY.md 已知
    /// 限制）；Bash 读取路径不受限（同 uid 进程边界，见威胁模型章）。
    #[serde(default = "default_hide_state_dir_from_agent")]
    pub hide_state_dir_from_agent: bool,
    /// v1.31 委托编排：`[[delegate]]` 条目表（可多条）。配置后两条暴露面：
    /// - agent 侧 MCP 工具 `delegate_run(delegate, prompt)`（仅 claude-cli 主后端
    ///   经 `imagent mcp` server 挂载——agent 在一轮内自行 fan-out 给副后端，
    ///   如 Claude 写完叫 codex 审）；
    /// - 用户侧斜杠命令 `/delegate <name> <prompt>`（任意主后端可用）。
    ///
    /// 副后端在 workdir 内一次性执行（无会话续接、无 IM 审批闭环——权限请求按
    /// 各自后端的 Off 档语义处理：claude-cli 直接拒危险工具、codex 落沙箱档），
    /// 输出截断后回传调用方。SIGHUP 热改生效（main 重建委托表）。
    #[serde(default, rename = "delegate")]
    pub delegates: Vec<DelegateEntry>,
    /// v1.32 OS 级 agent 沙箱（仅 claude-cli 后端接线；codex/gemini 有各自原生
    /// 沙箱，ACP 命令行外部指定不可控——同 `hide_state_dir_from_agent` 边界）：
    /// - `"auto"`（缺省）：Guarded 档——内核层定点 deny：状态目录（`~/.imagent`
    ///   读+写全 deny，`permission.sock`/`token`/每轮 `mcp_*.json` 例外放行——
    ///   审批闭环/数据面/委托工具不 break）+ 持久化热点写 deny（`~/.ssh`、shell
    ///   rc、LaunchAgents 等；读保留）。正常开发读写不受影响（零破坏面）。
    /// - `"strict"`：再把**写**收敛到 workdir / 临时目录 / `~/.claude` /
    ///   `agent_sandbox_extra_write`（包管理器缓存 `~/.npm`/`~/.cargo` 等不在
    ///   缺省清单，需要者显式加）。
    /// - `"off"`：不包装。
    ///
    /// 机制：macOS = sandbox-exec（Seatbelt）；Linux = bwrap（未安装降级 off +
    /// warn）。杀进程语义兼容（进程组 killpg 收割整组）。SIGHUP 热改。
    #[serde(default = "default_agent_sandbox")]
    pub agent_sandbox: String,
    /// strict 档的额外可写目录（绝对路径；SIGHUP 热改）。
    #[serde(default)]
    pub agent_sandbox_extra_write: Vec<PathBuf>,
    /// v1.41 网关伪装 Claude Code peer（驾驶舱⇄本地窗口双向通道）：启用后网关
    /// 启动时在 `~/.claude/sessions` 注册为 peer（写 `<pid>.json` + 在 cc-socks
    /// 目录 bind socket 0600），本地 claude 窗口可用原生 SendMessage 语义给网关
    /// 发消息（推驾驶舱 `peer:<窗口名>` 会话），驾驶舱回复经网关投回窗口（窗口
    /// 空闲时自动开新轮处理——claude 原生行为）。关闭（**缺省 false**，新功能
    /// 不改既有部署行为）零痕迹：不写注册表、不 bind socket。出站投递按窗口名
    /// 解析注册表 `messagingSocketPath`；窗口不在线回 SPA error 帧
    /// （`peer_unreachable`）。**仅 web 驾驶舱场景完整可用**（MultiPlatform 下
    /// `peer:` 会话出站主路由 web 子平台；只配 IM 平台时装配期 warn——IM 用户
    /// 仍可用 `/peers` + `/to` 查看/派活）。**改动需重启**。
    #[serde(default)]
    pub peer_enabled: bool,
    /// v1.41：网关注册为 peer 时对本地窗口显示的名字（驾驶舱 `peer:<名字>`
    /// 会话后缀、出站 envelope from-name、投递回执 from、`/peers` 里网关自身
    /// 同名）。缺省 "imagent"。改动需重启。
    #[serde(default = "default_peer_name")]
    pub peer_name: String,
}

/// v1.32 沙箱缺省 auto（安全缺省——Guarded 档零破坏面；要关须显式 `"off"`）。
fn default_agent_sandbox() -> String {
    "auto".to_string()
}

/// v1.41 peer 显示名缺省（驾驶舱/窗口侧看到的网关 peer 名）。
fn default_peer_name() -> String {
    "imagent".to_string()
}

fn default_feishu_send_rps() -> f64 {
    5.0
}
/// P2（v13）：并发护栏缺省 4——单机 NAS 部署（多群 + cron）实测安全档；
/// 详见 Config::max_concurrent_rounds 文档。
fn default_max_concurrent_rounds() -> usize {
    4
}

/// T7（v13 §四.1）：状态目录 deny 默认开启——安全缺省（要关须显式写
/// `hide_state_dir_from_agent = false`），详见 Config::hide_state_dir_from_agent。
fn default_hide_state_dir_from_agent() -> bool {
    true
}

/// v1.31 委托工具面安全缺省：只读三件套（委托是「副 agent 替主 agent 干活」，
/// 默认不赋予写/执行权；要放宽显式列）。codex 侧映射 read-only 沙箱。
fn default_delegate_tools() -> Vec<String> {
    vec!["Read".into(), "Grep".into(), "Glob".into()]
}

/// v1.31 委托单次运行预算缺省（10 分钟——委托轮是「子任务」量级，不该继承
/// 主轮的 1 小时缺省；上限见 [`DELEGATE_TIMEOUT_MAX_SECS`]）。
fn default_delegate_timeout_secs() -> u64 {
    600
}

/// v14 P1-7（委托预算同源化）：条目预算上限——`[[delegate]] timeout_secs`
/// 的 load 期校验上限（1..=此值，见下方校验块）。**同一常量被三处消费，
/// 改动此值必须同步核对另两处**（契约）：
/// - `dispatch/socket.rs` 硬预算 select 兜底 = 此值 + [`DELEGATE_REPLY_MARGIN_SECS`]；
/// - `mcp.rs` delegate 客户端读等待 = min(请求值或此值, 此值) + 余量——
///   与 runner 生效预算 `min(请求或条目缺省, 条目上限)`（delegate.rs）同构，
///   客户端不知道条目配置值，缺省/超上限都按此上限计。
pub const DELEGATE_TIMEOUT_MAX_SECS: u64 = 3600;

/// 预算到期回执写出 + socket 往返的宽限余量：runner 条目预算先到期回错误
/// 回执，消费方的等待须多留此余量保证回执先于己方超时到达。
pub const DELEGATE_REPLY_MARGIN_SECS: u64 = 120;

/// socket 侧硬预算 = 上限 + 回执余量 = 3720s：runner 侧 select 的最后一道
/// 兜底（实现侧超时未生效的 bug 兜底，先于客户端等待到期回错误回执）；
/// mcp 客户端读等待的封顶值与之同源。v14 P1-7：此前客户端缺省 600+120=720s
/// 与 runner 硬预算脱节，条目配长预算（如 1800s）且 agent 不带 timeout_secs
/// 时客户端先烧断 → stream drop → socket EOF 级联 abort 副轮（长任务 token
/// 白烧、结果丢弃）。
pub const DELEGATE_SOCK_HARD_BUDGET_SECS: u64 =
    DELEGATE_TIMEOUT_MAX_SECS + DELEGATE_REPLY_MARGIN_SECS;

/// 模型菜单官方回退列表（per-backend）：各 agent 后端的最末层菜单项。
/// claude 系消费 `claude`、codex-app 消费 `codex`（链路分发在 imagent-web
/// models 模块，按 `Backend::name()` 选边）。
#[derive(Debug, Clone, PartialEq, Default)]
pub struct OfficialModels {
    /// claude 系后端（claude-cli / claude-acp / acp 及历史单列表消费者）回退
    /// 列表。缺省 sonnet/opus/haiku。
    pub claude: Vec<String>,
    /// codex-app 后端回退列表（真实模型 id）。缺省 gpt-5-codex /
    /// gpt-5.1-codex-mini。
    pub codex: Vec<String>,
}

impl<'de> serde::Deserialize<'de> for OfficialModels {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        /// 双形态容纳（untagged 按序试解）：新表形态优先——表不会匹配
        /// Legacy（seq）、数组不会匹配 Map（table），互斥无歧义。
        #[derive(serde::Deserialize)]
        #[serde(untagged)]
        enum Raw {
            /// `[official_models]` 表：缺子键回该后端缺省；显式空列表保留
            /// 为空（= 该后端不下发，SPA 回退内置）——与旧单列表空数组
            /// 语义对齐。
            Map {
                #[serde(default = "default_claude_models")]
                claude: Vec<String>,
                #[serde(default = "default_codex_models")]
                codex: Vec<String>,
            },
            /// 旧单列表形态（存量部署零迁移）：整体映射到 claude——历史
            /// 消费面只有 claude 系菜单；codex 取缺省。
            Legacy(Vec<String>),
        }
        match Raw::deserialize(d)? {
            Raw::Map { claude, codex } => Ok(Self { claude, codex }),
            Raw::Legacy(claude) => Ok(Self {
                claude,
                codex: default_codex_models(),
            }),
        }
    }
}

/// claude 系官方回退列表缺省（官方别名三件套）。
fn default_claude_models() -> Vec<String> {
    vec!["sonnet".into(), "opus".into(), "haiku".into()]
}

/// codex-app 官方回退列表缺省（真实模型 id，2026-10 时点官方目录两件）。
fn default_codex_models() -> Vec<String> {
    vec!["gpt-5-codex".into(), "gpt-5.1-codex-mini".into()]
}

/// 模型菜单官方回退列表缺省（两后端各自缺省）。
fn default_official_models() -> OfficialModels {
    OfficialModels {
        claude: default_claude_models(),
        codex: default_codex_models(),
    }
}

fn default_feishu_urgent_on_ask() -> bool {
    true
}

/// 缺省工具集：读/检索/联网/文件编辑类（与 Edit 同风险级：workdir 内写或只读），
/// **不含执行类**——Bash 等显式 opt-in，配 permission_mode=ask 过 IM 审批。
/// 2026-08 起：**缺省 = 全部工具**（`["*"]` 语义——不指定即不收敛，各 backend
/// 取自身最宽档）。要收敛就显式列白名单（如 `["Read","Edit"]`）。执行类工具
/// 建议始终配合 `permission_mode = "ask"` 走 IM 审批。
fn default_claude_permission_channel() -> String {
    "control".to_string()
}

fn default_tools() -> Vec<String> {
    vec!["*".into()]
}
fn default_agent() -> String {
    "claude-cli".into()
}
fn default_platform() -> String {
    "ilink".into()
}
fn default_metrics_addr() -> Option<String> {
    None
}
fn default_feishu_require_mention_in_group() -> bool {
    true
}
fn default_stranger_p2p_hint() -> bool {
    true
}
fn default_feishu_thread_active_window_secs() -> u64 {
    30 * 60
}
fn default_feishu_group_context_messages() -> usize {
    10
}

/// v1.53：出站 SOCKS5 代理地址形态校验（`web_socks5_proxy` 的 load 期防线）。
/// 形态 `host:port`（RFC1928 no-auth——带 `user:pass@` 凭据段直接拒绝，诚实
/// 于实现面）；host 段不做深度校验（域名/IP 合法性交给建连期
/// `to_socket_addrs`，与 `web_relay_url` 拼错的反馈路径一致）。空白视为未
/// 设置（对齐 claude_model 的 trim 语义，防 `= ""` 附加空代理）。返回
/// `Ok(None)` = 未设置、`Ok(Some(规范值))`、`Err(人话原因)`（启动期拒启——
/// 走代理的部署通常本就 DNS/出网受限，拼错静默直连只会黑屏无日志，
/// fail-fast 优于事后排查）。
pub(crate) fn validate_socks5_proxy(raw: &str) -> std::result::Result<Option<String>, String> {
    let v = raw.trim();
    if v.is_empty() {
        return Ok(None);
    }
    let (host, port) = v
        .rsplit_once(':')
        .ok_or_else(|| format!("须为 \"host:port\" 形态（如 \"127.0.0.1:1080\"），当前 {v:?}"))?;
    if host.is_empty() {
        return Err(format!("缺 host 部分，须为 \"host:port\" 形态，当前 {v:?}"));
    }
    if host.contains('@') {
        return Err(format!(
            "RFC1928 no-auth 不支持凭据段（user:pass@host:port），当前 {v:?}"
        ));
    }
    let port: u16 = port
        .parse()
        .map_err(|_| format!("端口段非 1-65535 整数（如 \"127.0.0.1:1080\"），当前 {v:?}"))?;
    if port == 0 {
        return Err(format!("端口 0 无效（须 1-65535），当前 {v:?}"));
    }
    Ok(Some(v.to_string()))
}

/// P6-8：工作目录安全校验——拒绝过宽位置（agent 以 cwd 定位工作区，`/`、home 根、
/// 系统目录、temp 根等于放权全盘）。`/cd`、`/ws use`、`setup` 向导共用。
/// 返回 `Err(人话原因)`。
pub fn validate_workdir(p: &Path) -> std::result::Result<(), String> {
    if !p.is_absolute() {
        return Err(format!("工作目录必须是绝对路径：{}", p.display()));
    }
    if !p.is_dir() {
        return Err(format!("目录不存在或不是目录：{}", p.display()));
    }
    // 过宽位置黑名单——条目与输入**都**走 canonicalize 归一比较（macOS 的
    // /tmp→/private/tmp、/etc→/private/etc 等 symlink 形态两侧一致消解；
    // Linux 上不存在的条目 canonicalize 失败则保留原样，不影响命中）。
    // S6（v7 review）：补齐 canonicalize 后不再与任何条目相等的等价敏感根——
    // /private 本体，以及 /var/tmp（归一为 /private/var/tmp，不等于 /var）。
    const BROAD: &[&str] = &[
        "/tmp",
        "/private/tmp",
        "/var/tmp",
        "/private/var/tmp",
        "/private",
        "/var",
        "/etc",
        "/usr",
        "/bin",
        "/sbin",
        "/System",
        "/Library",
        "/Users",
        "/home",
        "/opt",
        "/srv",
        "/mnt",
        "/Volumes",
        "/proc",
        "/sys",
        "/dev",
        "/run",
    ];
    let canon = p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    let s = canon.to_string_lossy();
    if s == "/" {
        return Err("不允许用文件系统根 / 作为工作区（agent 将获得全盘上下文）".into());
    }
    let hit = BROAD.iter().any(|b| {
        let bc = std::path::Path::new(b)
            .canonicalize()
            .unwrap_or_else(|_| std::path::Path::new(b).to_path_buf());
        bc == canon
    });
    if hit {
        return Err(format!(
            "目录过于宽泛（{s}）：请指定具体项目子目录，而非系统/用户根级目录"
        ));
    }
    if let Some(home) = dirs::home_dir() {
        let home_canon = home.canonicalize().unwrap_or(home);
        if canon == home_canon {
            return Err("不允许用 home 根目录作为工作区，请指定项目子目录".into());
        }
    }
    Ok(())
}
fn default_fragment_interval_ms() -> u64 {
    400
}
fn default_agent_timeout_secs() -> u64 {
    3600
}
fn default_permission_ask_timeout_secs() -> u64 {
    900
}
fn default_ask_via_im_timeout_secs() -> u64 {
    1800
}
fn default_shutdown_grace_secs() -> u64 {
    60
}
fn default_agent_idle_timeout_secs() -> u64 {
    1200
}
fn default_batch_window_ms() -> u64 {
    1500
}
fn default_auto_compact_threshold_tokens() -> u64 {
    0
}
fn default_auto_compact_window_ratio() -> f64 {
    0.8
}
fn default_model_context_window_tokens() -> u64 {
    0
}
fn default_acp_max_connections() -> usize {
    8
}
fn default_acp_idle_recycle_secs() -> u64 {
    600
}
fn default_feishu_asr_enabled() -> bool {
    true
}

/// 自动压缩阈值下限（0 = 关闭；非 0 生效值须 ≥ 此值，防配出每轮必压的极小值）。
pub const AUTO_COMPACT_MIN: u64 = 10_000;

impl Config {
    /// v1.18：自动压缩**生效**阈值——比例档（窗口 × 比例）优先（窗口已声明
    /// 即激活），否则绝对值档（`auto_compact_threshold_tokens`，0 = 关闭）。
    /// 阈值语义：成功轮次的上下文水位（input + cache_read）达到即触发。
    pub fn effective_auto_compact_threshold(&self) -> u64 {
        if self.model_context_window_tokens > 0 {
            (self.model_context_window_tokens as f64 * self.auto_compact_window_ratio) as u64
        } else {
            self.auto_compact_threshold_tokens
        }
    }

    /// 默认配置文件路径：`<imagent_home>/config.toml`（P4-10：随 profile 隔离）。
    pub fn default_path() -> Option<PathBuf> {
        Some(crate::paths::imagent_home().join("config.toml"))
    }

    /// 读取并解析。文件不存在 => `CoreError::Config`。
    /// `default_workdir` 缺失或非绝对路径 => `CoreError::Config`（给出清晰提示）。
    pub fn load(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path).map_err(CoreError::Io)?;
        let mut cfg: Self = toml::from_str(&raw)
            .map_err(|e| CoreError::Config(format!("parse {}: {e}", path.display())))?;

        if cfg.default_workdir.as_os_str().is_empty() || !cfg.default_workdir.is_absolute() {
            return Err(CoreError::Config(format!(
                "default_workdir 必须是绝对路径，当前为 {:?}。请参考 EXAMPLE 模板。",
                cfg.default_workdir
            )));
        }

        // Wave B-10：default_workdir 失效探测（validate_workdir 含 is_dir 与过宽
        // 位置检查）——启动 **warn 不拒启**。取舍：目录可能由远程挂载/容器卷在
        // 启动后延迟就绪，拒启会把「暂时不可用」放大成「服务起不来」；运行期
        // run_round_inner 有同款 is_dir 预检兜底（目录恢复后下一轮自动可用）。
        if let Err(e) = validate_workdir(&cfg.default_workdir) {
            tracing::warn!(
                target: "imagent::core",
                workdir = %cfg.default_workdir.display(),
                reason = %e,
                "default_workdir 校验未通过（不拒启；每轮运行前有 is_dir 预检兜底）"
            );
        }

        // Wave B-4：quiet_hours 解析（格式错误启动期报错，防拼错静默失效）。
        cfg.quiet_hours_parsed = match cfg.quiet_hours.as_deref() {
            None => None,
            Some(raw) => Some(QuietHours::parse(raw).ok_or_else(|| {
                CoreError::Config(format!(
                    "quiet_hours 格式须为 \"HH:MM-HH:MM\"（如 \"22:00-08:00\"，可跨天），当前 {raw:?}"
                ))
            })?),
        };
        // v1.53：web_socks5_proxy 形态校验（host:port；空白 = 未设置；非法
        // 启动期报错，防拼错静默直连——走代理的部署通常本就 DNS/出网受限）。
        cfg.web_socks5_proxy = match cfg.web_socks5_proxy.as_deref() {
            None => None,
            Some(raw) => validate_socks5_proxy(raw)
                .map_err(|e| CoreError::Config(format!("web_socks5_proxy {e}")))?,
        };
        // Wave B-8：话题免 @ 窗口边界（0 = 关闭豁免；上限 24h 防拼错单位）。
        const THREAD_WINDOW_MAX_SECS: u64 = 86_400;
        if cfg.feishu_thread_active_window_secs > THREAD_WINDOW_MAX_SECS {
            return Err(CoreError::Config(format!(
                "feishu_thread_active_window_secs 上限 {THREAD_WINDOW_MAX_SECS}（当前 {}）；0 = 关闭话题免 @ 豁免",
                cfg.feishu_thread_active_window_secs
            )));
        }

        // T10：群聊上下文注入条数边界（0 = 关闭；上限 50 = 会话历史 API 的
        // page_size 上限，防一次拉爆配额/prompt）。与线程窗口的硬错不同，这里
        // 越界 **warn + 钳位**——上下文注入是 fail-soft 增强，不值得拒启。
        const FEISHU_GROUP_CONTEXT_MAX: usize = 50;
        if cfg.feishu_group_context_messages > FEISHU_GROUP_CONTEXT_MAX {
            tracing::warn!(
                target: "imagent::core",
                "feishu_group_context_messages 上限 {}（当前 {}）；已钳位，0 = 关闭群上下文注入",
                FEISHU_GROUP_CONTEXT_MAX,
                cfg.feishu_group_context_messages
            );
            cfg.feishu_group_context_messages = FEISHU_GROUP_CONTEXT_MAX;
        }

        // W1-2：模型串 trim，空白视为未设置（防 `claude_model = ""` 附加空 flag）。
        cfg.claude_model = cfg
            .claude_model
            .take()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty());
        cfg.claude_fallback_model = cfg
            .claude_fallback_model
            .take()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty());
        if cfg.claude_fallback_model.is_some() && cfg.claude_model.is_none() {
            return Err(CoreError::Config(
                "claude_fallback_model 需要 claude_model 同时设置（fallback 仅在主模型指定时有意义）".into(),
            ));
        }
        // W1-4：系统提示 trim，空白视为未设置。
        cfg.append_system_prompt = cfg
            .append_system_prompt
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        // W1-3：mcp_config_path 启动期校验——存在 + 顶层 mcpServers 是对象。
        // 显式配置的文件坏了应当立即报错，而不是每轮 run 静默丢工具。
        if let Some(p) = cfg.mcp_config_path.take() {
            let raw = std::fs::read_to_string(&p).map_err(|e| {
                CoreError::Config(format!("mcp_config_path 无法读取（{}）：{e}", p.display()))
            })?;
            let v: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
                CoreError::Config(format!(
                    "mcp_config_path（{}）不是合法 JSON：{e}",
                    p.display()
                ))
            })?;
            match v.get("mcpServers").and_then(|m| m.as_object()) {
                Some(_) => cfg.mcp_config_path = Some(p),
                None => {
                    return Err(CoreError::Config(format!(
                        "mcp_config_path（{}）缺少顶层 mcpServers 对象（标准 .mcp.json 形态：{{\"mcpServers\": {{…}}}}）",
                        p.display()
                    )))
                }
            }
        }

        // P8-4：后端原生权限模式透传值归一（trim + 小写）；值域按后端校验——
        // claude 系白名单（manual 是 default 的 CLI 别名；未知值启动期报错防拼出
        // 非法 flag），其余后端先存值（backend 侧忽略并 warn，接入时再收紧）。
        // canUseTool 通道取值校验（小写归一；SIGHUP/启动侧 set_permission_channel
        // 同词表）。
        // H3（code-review v8）：message_max_len 下界——wecom 分片对 ≤3 有零
        // 前进死循环风险（运行期另有 clamp 兜底），启动期直接拒绝把问题前置。
        // v1.20 webhook 入站校验：token 强度、conv 非空、token 唯一；
        // 配置了一半（addr 无条目 / 条目无 addr）给 warn 不阻启动。
        {
            const TOKEN_MIN: usize = 16;
            let mut seen = std::collections::HashSet::new();
            for w in &cfg.webhooks {
                if w.token.len() < TOKEN_MIN {
                    return Err(CoreError::Config(format!(
                        "webhook token 至少 {TOKEN_MIN} 字符（name={}）——路径即鉴权，过短可爆破",
                        w.name
                    )));
                }
                if w.conv.trim().is_empty() {
                    return Err(CoreError::Config(format!(
                        "webhook conv 不能为空（name={}）",
                        w.name
                    )));
                }
                if !seen.insert(w.token.as_str()) {
                    return Err(CoreError::Config(format!(
                        "webhook token 重复（name={}）",
                        w.name
                    )));
                }
                // v1.21 防护套件：secret 强度与 rps 边界。
                if let Some(s) = w.secret.as_deref() {
                    if s.len() < 8 {
                        return Err(CoreError::Config(format!(
                            "webhook secret 至少 8 字符（name={}）——过短可爆破",
                            w.name
                        )));
                    }
                }
                if let Some(rps) = w.rps {
                    if !(0.0..=1000.0).contains(&rps) {
                        return Err(CoreError::Config(format!(
                            "webhook rps 须在 [0, 1000]（name={}，当前 {rps}）；0 = 不限速",
                            w.name
                        )));
                    }
                }
                // v1.24：时间戳协议须与 secret 同配——未签名的 ts 攻击者可
                // 随意刷新，「启用但无防护」的静默假安全直接启动期拒绝。
                if w.replay_window_secs > 0 && w.secret.is_none() {
                    return Err(CoreError::Config(format!(
                        "webhook replay_window_secs > 0 须同时配置 secret（name={}）——\
                         未签名时间戳无防重放意义",
                        w.name
                    )));
                }
                // v1.23 review：send_rps 边界（负值/NaN 走关闭或怪路径）。
                if !(0.0..=100.0).contains(&cfg.feishu_send_rps) || cfg.feishu_send_rps.is_nan() {
                    return Err(CoreError::Config(format!(
                        "feishu_send_rps 须在 [0, 100]（当前 {}）；0 = 关限速",
                        cfg.feishu_send_rps
                    )));
                }
            }
            let addr_set = cfg
                .webhook_addr
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
            if addr_set && cfg.webhooks.is_empty() {
                tracing::warn!(target: "imagent::config", "webhook_addr 已配置但 [[webhook]] 表为空——server 会启动但所有请求 404");
            }
            if !addr_set && !cfg.webhooks.is_empty() {
                tracing::warn!(target: "imagent::config", "[[webhook]] 有条目但未配置 webhook_addr——webhook 入站未启用");
            }
        }
        if let Some(n) = cfg.message_max_len {
            if n < 4 {
                return Err(CoreError::Config(format!(
                    "message_max_len 至少为 4（当前 {n}；不设 = 仅用平台协议上限）"
                )));
            }
        }
        let ch = cfg.claude_permission_channel.trim().to_ascii_lowercase();
        if ch != "control" && ch != "mcp" {
            return Err(CoreError::Config(format!(
                "claude_permission_channel 只支持 control / mcp（当前：{}）",
                cfg.claude_permission_channel
            )));
        }
        cfg.claude_permission_channel = ch;
        if let Some(m) = cfg.backend_permission_mode.as_mut() {
            let raw = std::mem::take(m);
            let normalized = raw.trim().to_ascii_lowercase();
            if cfg.agent.starts_with("claude") {
                *m = normalize_claude_permission_mode(&normalized)?;
            } else {
                *m = normalized;
            }
        }

        // P5 快赢：数值下界/上限校验——错误前置到启动期，而非运行期静默劣化
        //（0 值超时 = 所有 run 瞬时失败/审批必拒；超大批窗口 = 每条回复显著延迟）。
        if cfg.permission_ask_timeout_secs == 0 {
            return Err(CoreError::Config(
                "permission_ask_timeout_secs 必须 ≥ 1（0 会让所有审批必然超时拒否）".into(),
            ));
        }
        // D8：审批等待预算必须小于 agent 总预算——慢审批不再挤占执行时间的前提；
        // 违反（≥）直接拒绝启动（此前仅注释建议，运行期才以超时形式暴露）。
        if cfg.agent_timeout_secs != 0 && cfg.permission_ask_timeout_secs >= cfg.agent_timeout_secs
        {
            return Err(CoreError::Config(format!(
                "permission_ask_timeout_secs（{}）必须小于 agent_timeout_secs（{}）：\
                 审批等待有独立预算，≥ 总预算会让慢审批撑满 agent 超时",
                cfg.permission_ask_timeout_secs, cfg.agent_timeout_secs
            )));
        }
        const ASK_VIA_IM_TIMEOUT_MAX_SECS: u64 = 86_400;
        if cfg.ask_via_im_timeout_secs == 0
            || cfg.ask_via_im_timeout_secs > ASK_VIA_IM_TIMEOUT_MAX_SECS
        {
            return Err(CoreError::Config(format!(
                "ask_via_im_timeout_secs 须在 1..={ASK_VIA_IM_TIMEOUT_MAX_SECS}（当前 {}）",
                cfg.ask_via_im_timeout_secs
            )));
        }
        if let Some(conv) = cfg.ask_via_im_conv.as_deref() {
            let c = conv.trim();
            if !c.starts_with("feishu:ou_") && !c.starts_with("feishu:oc_") {
                return Err(CoreError::Config(format!(
                    "ask_via_im_conv 须为飞书会话 id（feishu:ou_xxx 私聊 / feishu:oc_xxx 群），当前 {c:?}"
                )));
            }
        }
        if cfg.shutdown_grace_secs == 0 {
            return Err(CoreError::Config(
                "shutdown_grace_secs 必须 ≥ 1（0 会让退出 drain 立即 abort 在飞任务）".into(),
            ));
        }
        const BATCH_WINDOW_MAX_MS: u64 = 10_000;
        if cfg.batch_window_ms > BATCH_WINDOW_MAX_MS {
            return Err(CoreError::Config(format!(
                "batch_window_ms 上限 {BATCH_WINDOW_MAX_MS}（当前 {}）——超大窗口会让每条回复都延迟一个窗口",
                cfg.batch_window_ms
            )));
        }
        // W2-5：自动 compact 阈值边界（0 = 关闭；非 0 须 ≥ 10k，防把阈值配成
        // 每轮必压的极小值）。
        if cfg.auto_compact_threshold_tokens != 0
            && cfg.auto_compact_threshold_tokens < AUTO_COMPACT_MIN
        {
            return Err(CoreError::Config(format!(
                "auto_compact_threshold_tokens 须为 0（关闭）或 ≥ {AUTO_COMPACT_MIN}（当前 {}）",
                cfg.auto_compact_threshold_tokens
            )));
        }
        // v1.18：比例档校验——窗口声明即激活比例档；窗口/比例/生效阈值各有
        // 边界（生效阈值同样须 ≥ AUTO_COMPACT_MIN，防小窗 × 比例配出必压值）。
        if cfg.model_context_window_tokens != 0 {
            if cfg.model_context_window_tokens < AUTO_COMPACT_MIN {
                return Err(CoreError::Config(format!(
                    "model_context_window_tokens 须为 0（未声明）或 ≥ {AUTO_COMPACT_MIN}（当前 {}）",
                    cfg.model_context_window_tokens
                )));
            }
            if !(0.0..=1.0).contains(&cfg.auto_compact_window_ratio)
                || cfg.auto_compact_window_ratio <= 0.0
            {
                return Err(CoreError::Config(format!(
                    "auto_compact_window_ratio 须在 (0, 1]（当前 {}）",
                    cfg.auto_compact_window_ratio
                )));
            }
            let effective = cfg.effective_auto_compact_threshold();
            if effective != 0 && effective < AUTO_COMPACT_MIN {
                return Err(CoreError::Config(format!(
                    "比例档生效阈值（窗口 {} × 比例 {} = {effective}）低于最小值 {AUTO_COMPACT_MIN}",
                    cfg.model_context_window_tokens, cfg.auto_compact_window_ratio
                )));
            }
            // v1.18 review（agent-1 #5 补充）：ratio = 1.0 时阈值 == 窗口硬上限，
            // 水位通常先撞 API 上下文溢出——自动压缩形同虚设且无 0 的「关闭」
            // 语义，明确警示。
            if cfg.auto_compact_window_ratio >= 1.0 {
                tracing::warn!(
                    target: "imagent::config",
                    "auto_compact_window_ratio = 1.0：阈值等于模型窗口硬上限，自动压缩大概率永不触发（建议 0.8~0.9；确要关闭请把 model_context_window_tokens 设 0 走绝对值档）"
                );
            }
        }
        // W4-1：成本上限须为正数（0 / 负数视为配置错误而非「立即全拒」）。
        if let Some(l) = cfg.sender_daily_cost_limit_usd {
            if l <= 0.0 {
                return Err(CoreError::Config(
                    "sender_daily_cost_limit_usd 须为正数（当前非正；不限制请删除该配置项）".into(),
                ));
            }
        }
        // W2-4：ACP 连接参数边界。
        if cfg.acp_max_connections == 0 {
            return Err(CoreError::Config(
                "acp_max_connections 必须 ≥ 1（0 会让所有 claude-acp 会话被拒绝）".into(),
            ));
        }
        const ACP_IDLE_MIN_SECS: u64 = 60;
        if cfg.acp_idle_recycle_secs < ACP_IDLE_MIN_SECS {
            return Err(CoreError::Config(format!(
                "acp_idle_recycle_secs 须 ≥ {ACP_IDLE_MIN_SECS}（当前 {}；过短会让连接频繁重建，失去长驻意义）",
                cfg.acp_idle_recycle_secs
            )));
        }
        // T9：acp_command 归一（trim；空白即视为缺失）+ 泛化装配必填校验——
        // `agent = "acp"` 无 claude 默认命令可兜底，缺失即启动报错（fail-fast，
        // 文案给出可操作例子；main 装配侧另有同语义兜底防御）。
        cfg.acp_command = cfg
            .acp_command
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if cfg.agent == "acp" && cfg.acp_command.is_none() {
            return Err(CoreError::Config(
                "agent = \"acp\" 需要配置 acp_command（启动目标 ACP agent 的命令，\
                 如 acp_command = \"opencode-acp\" 或 \"gemini --acp\"，\
                 以目标 agent 的 ACP 接入文档为准）"
                    .into(),
            ));
        }

        // T12：bitable 配置 trim，空白视为未设置（与 claude_model 同款归一——
        // 空串按缺一处理会落入「配置了一半」的 warn 而非静默半启用）。
        cfg.feishu_bitable_app_token = cfg
            .feishu_bitable_app_token
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        cfg.feishu_bitable_table_id = cfg
            .feishu_bitable_table_id
            .take()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        // M2.5：多平台列表校验——元素须在四平台名单内且互异（重复名 = 组合器
        // conv 前缀路由歧义，启动期直接拒绝）。长度 1 合法（等价单值路径）。
        {
            let mut seen = std::collections::HashSet::new();
            for p in &cfg.platforms {
                if !matches!(p.as_str(), "ilink" | "wecom" | "feishu" | "web" | "local") {
                    return Err(CoreError::Config(format!(
                        "未知 platform={p}（platforms 列表），支持 ilink | wecom | feishu | web | local"
                    )));
                }
                if !seen.insert(p.as_str()) {
                    return Err(CoreError::Config(format!(
                        "platforms 列表出现重复平台 {p}——多平台并存要求名字互异（conv 前缀路由）"
                    )));
                }
            }
        }

        // T7：workdir 落在状态目录（生效 home 或基座 ~/.imagent）内 + deny 开启
        // → agent 对工作区的文件读取会被 --settings deny 逐次拦下，轮次事实性
        // 不可用。warn 不拒启：罕见误配、运行期症状明显，拒启反而挡住「确实要
        // 在状态目录旁调试」的特殊场景（此时可显式 hide_state_dir_from_agent
        // = false）。
        if cfg.hide_state_dir_from_agent {
            let mut deny_roots = vec![crate::paths::imagent_home()];
            if let Some(h) = dirs::home_dir() {
                let base = h.join(".imagent");
                if !deny_roots.contains(&base) {
                    deny_roots.push(base);
                }
            }
            if deny_roots
                .iter()
                .any(|r| cfg.default_workdir.starts_with(r))
            {
                tracing::warn!(
                    target: "imagent::config",
                    workdir = %cfg.default_workdir.display(),
                    "default_workdir 位于 imagent 状态目录内，hide_state_dir_from_agent 的 deny 规则会拦下 agent 对工作区的读取——请挪出工作区，或显式设 hide_state_dir_from_agent = false"
                );
            }
        }

        // v1.31 委托编排校验：名称归一 + 唯一、后端白名单（one-shot 系）、
        // 预算边界、模型 trim。fail-fast 与 [[webhook]] 同款（配置拼错立即报错，
        // 不静默半启用——agent 靠工具描述里的名单调用，坏名 = 静默 404）。
        // 预算上限用模块级 DELEGATE_TIMEOUT_MAX_SECS（v14 P1-7 同源化：与
        // socket 硬预算 / mcp 客户端读等待共用一份，值与旧局部常量一致）。
        {
            let mut seen = std::collections::HashSet::new();
            for d in &mut cfg.delegates {
                d.name = d.name.trim().to_string();
                if d.name.is_empty() {
                    return Err(CoreError::Config(
                        "delegate name 不能为空（[[delegate]] 条目缺 name 或为空白）".into(),
                    ));
                }
                if !seen.insert(d.name.as_str()) {
                    return Err(CoreError::Config(format!(
                        "delegate name 重复（{}）——agent / 用户按名调用，重名无法路由",
                        d.name
                    )));
                }
                match d.agent.trim() {
                    "codex" | "gemini" | "claude-cli" => {}
                    other => {
                        return Err(CoreError::Config(format!(
                            "delegate {} 的 agent 仅支持 one-shot 系 codex | gemini | claude-cli \
                             （当前 {other:?}；长驻 ACP 系不适配一次性副轮语义）",
                            d.name
                        )));
                    }
                }
                d.agent = d.agent.trim().to_string();
                d.model = d
                    .model
                    .take()
                    .map(|m| m.trim().to_string())
                    .filter(|m| !m.is_empty());
                if d.timeout_secs == 0 || d.timeout_secs > DELEGATE_TIMEOUT_MAX_SECS {
                    return Err(CoreError::Config(format!(
                        "delegate {} 的 timeout_secs 须在 1..={DELEGATE_TIMEOUT_MAX_SECS} \
                         （当前 {}；子任务量级预算，防挂死）",
                        d.name, d.timeout_secs
                    )));
                }
            }
        }

        // v1.32 沙箱：档位值域校验（fail-fast，防拼错静默退化为字串比较不中）；
        // extra_write 须绝对路径（相对路径在沙箱挂载语义里锚点不明）。缺失目录
        // 不拒启（workdir 同款取舍：可能晚就绪），warn 提示。
        {
            let tier = crate::sandbox::SandboxTier::parse(&cfg.agent_sandbox).ok_or_else(|| {
                CoreError::Config(format!(
                    "agent_sandbox 只支持 auto | strict | off（当前 {:?}）",
                    cfg.agent_sandbox
                ))
            })?;
            let _ = tier;
            cfg.agent_sandbox_extra_write.retain(|p| {
                let abs = p.is_absolute();
                if !abs {
                    tracing::warn!(
                        target: "imagent::config",
                        path = %p.display(),
                        "agent_sandbox_extra_write 须为绝对路径，已忽略该条"
                    );
                }
                abs
            });
            for p in &cfg.agent_sandbox_extra_write {
                if !p.is_dir() {
                    tracing::warn!(
                        target: "imagent::config",
                        path = %p.display(),
                        "agent_sandbox_extra_write 指向的目录当前不存在（strict 档挂载时按缺省跳过，目录晚就绪可 SIGHUP 重载）"
                    );
                }
            }
        }

        // v1.41：peer 显示名归一（trim；空白视为未设置→回退缺省——空串会把
        // envelope from-name / 回执 from 写成空，注册表 name 也不可有空白语义）。
        let peer_name = std::mem::take(&mut cfg.peer_name);
        cfg.peer_name = if peer_name.trim().is_empty() {
            default_peer_name()
        } else {
            peer_name.trim().to_string()
        };

        Ok(cfg)
    }

    /// P5-7（安全）：组合探测——`allowed_chats`（群放行）非空但 `admin_senders`
    /// 为空。S2 收紧后 admins 为空 = **无人**是管理员（不再「全员可管」），组合
    /// 的危害已从「群内任意成员具备管理能力」降为「群部署下管理命令完全不可用
    /// （含 /chat deny 收回群授权）」——保留探测供启动告警提醒补配 admin_senders。
    pub fn admin_gap_with_chat_allowlist(&self) -> bool {
        !self.allowed_chats.is_empty() && self.admin_senders.is_empty()
    }

    /// T12：Bitable 数据面是否启用——`feishu_bitable_app_token` 与
    /// `feishu_bitable_table_id` **齐备** 且 platform 为 feishu（`platform` 入参
    /// 取实际生效值——CLI `--platform` 覆盖时由 main 传入覆盖后的名字）。
    /// 启用矩阵见测试 `bitable_enable_matrix`。
    pub fn bitable_enabled_for(&self, platform: &str) -> bool {
        platform == "feishu"
            && self.feishu_bitable_app_token.is_some()
            && self.feishu_bitable_table_id.is_some()
    }

    /// v1.32：沙箱档位（load 期已校验值域；此处兜底 Auto 不 panic）。
    pub fn sandbox_tier(&self) -> crate::sandbox::SandboxTier {
        crate::sandbox::SandboxTier::parse(&self.agent_sandbox).unwrap_or_default()
    }

    /// T12：未启用的原因文案（启动 / SIGHUP warn 用；`None` = 已启用或无需提示）：
    /// - 只配置一半 → 提示补齐（缺一即整组不生效）；
    /// - 两者齐备但 platform 非 feishu → 提示仅飞书生效、已忽略。
    pub fn bitable_disable_reason(&self, platform: &str) -> Option<String> {
        let has_token = self.feishu_bitable_app_token.is_some();
        let has_table = self.feishu_bitable_table_id.is_some();
        if has_token != has_table {
            return Some(
                "feishu_bitable_app_token 与 feishu_bitable_table_id 需同时配置才启用 \
                 Bitable 数据面（当前只配置了一半，整体不生效）"
                    .to_string(),
            );
        }
        if has_token && platform != "feishu" {
            return Some(format!(
                "feishu_bitable_* 仅在 platform = \"feishu\" 时生效（当前 {platform}），已忽略"
            ));
        }
        None
    }

    /// 供首次使用打印的模板字符串（default_workdir 用占位，不写死任何机器路径）。
    pub const EXAMPLE: &'static str = r#"# ~/.imagent/config.toml
default_workdir = "/absolute/path/to/agent/workspace"   # 必填，agent 的 cwd（非沙箱：不限制可读路径，靠 allowed_tools + permission_mode 兜底）
allowed_senders = []        # 留空 = 发现模式（只打日志记录入站 sender，不驱动 agent）
# allowed_chats = ["feishu:oc_xxx"]   # 会话(群)白名单：群消息 chat 放行 OR sender 放行即过（/chat 可动态管理）
# admin_senders = []          # 可 /allow 等管理命令的管理员 sender；空=无人是管理员(IM 内管理命令不可用，须 CLI/setup 配置)
# allowed_tools = ["*"]                      # 缺省=全部工具（不收敛）；要白名单显式列（如 ["Read","Edit"]）；执行类建议配 permission_mode="ask"
agent = "claude-cli"         # claude-cli(默认) | claude-acp(Claude ACP长驻子进程) | acp(任意ACP agent,配acp_command) | codex(codex exec) | codex-app(app-server 双工,审批闭环/steering 全量可用) | gemini
platform = "ilink"   # ilink(默认,扫码登录) | wecom(企业微信机器人) | feishu(飞书,配 feishu_app_id + 环境变量 IMAGENT_FEISHU_APP_SECRET) | web(网页驾驶舱,配 web_relay_url;认证 v1.3 起 key 优先,~/.imagent/web-gateway-key 首启自动生成,IMAGENT_WEB_GATEWAY_TOKEN 为回退) | local(本地终端,零配置)
# platforms = ["feishu", "web"]   # 多平台并存（非空时覆盖上面的 platform 单值）；IM 做通知兜底 + web 做驾驶舱
# platforms = ["web", "local"]    # 例：web 驾驶舱 + 本地终端(imagent claude,~/.imagent/local.sock,0600+peer uid 即凭证,sender local:user 自动白名单)
# web_relay_url = "wss://your-ecs:8443/imagent/gateway"   # 仅 platform="web"：ECS relay 网关端点（Caddy TLS 终结 + strip /imagent 前缀）；gateway 认证 v1.3 起 ed25519 key 优先（~/.imagent/web-gateway-key 首启自动生成,把日志打印的公钥配到 relay 侧 IMAGENT_RELAY_GATEWAY_KEYS）,IMAGENT_WEB_GATEWAY_TOKEN 为密钥文件损坏时的回退；web 消息 sender 恒为 web:user，需加入 allowed_senders（或 admin_senders）白名单才会被处理
# web_default_session = "default"   # 仅 platform="web"：无 convId 的浏览器消息落到的默认会话名（conv 形如 web:<name>）
# web_machine_id = "home-mac"       # 仅 platform="web"：本机 machine 身份（多台 Mac 接同一 relay 时区分终端，浏览器按 machine 切换管理；缺省取 hostname 短名；同 machine 新连接会顶替旧连接）
# web_socks5_proxy = "127.0.0.1:1080"  # 仅 platform="web"：出站 WS 经 SOCKS5 代理建连（RFC1928 no-auth,host:port,不支持凭据段;relay 域名 CONNECT 由代理解析;不设=直连,改动需重启）
# whisper_bin = "/opt/homebrew/bin/whisper-cli"  # 仅 platform="web"：语音转写 whisper-cli 可执行路径（brew install whisper-cpp；与 whisper_model 同时配置才启用——workspaces 快照带 asr:true，SPA 显示语音入口）
# whisper_model = "~/.imagent/models/ggml-medium.bin"  # 语音转写 ggml 模型路径（whisper-cli --download-ggml-model medium 下载；中文建议 medium 及以上）
# feishu_app_id = "cli_xxx"            # 飞书自建应用 app_id（仅 platform="feishu"；app_secret 走环境变量，keyring 为后续 P2）
# feishu_base_url = "https://open.feishu.cn"  # 可选，默认 https://open.feishu.cn；Lark 国际版 https://open.larksuite.com（MVP 不覆盖）
# feishu_require_mention_in_group = true       # 群消息须 @bot 才处理（默认 true：客户端过滤 + 剥离 @bot 占位；false=全收，过滤交给事件订阅 scope）
# stranger_mention_hint = false                # 未放行群里被 @ 时回一句引导（默认 false 完全静默防探测；私聊始终静默）
# stranger_p2p_hint = true                     # 未放行用户的私聊回引导（默认 true：私聊是主动来找 bot 的，无探测面；含 sender id 与 /allow 指引）
# reply_mode = "card"                          # 回复形态：card(默认,流式卡片) | text(纯文本)；/config 可热改
# quiet_hours = "22:00-08:00"                  # 免打扰时段(本地时区,可跨天)：时段内审批催办降级为普通消息、完成提醒不加急卡片；不设=不启用，改动需重启
# feishu_thread_active_window_secs = 1800      # 话题群免@窗口(秒,仅feishu)：话题内近期有消息则豁免群消息须@bot；默认30分钟，0=关闭，改动需重启
permission_mode = "auto"    # 缺省=auto：claude-cli=透传 claude 原生 auto 模式(分类器自动放行安全操作,高危进 IM)+审批闭环；codex-app=保留 auto(审批档缺省 on-request,同样分类器筛+高危进 IM)；其余后端=off；显式 ask=claude/codex-app 需审批的动作都进 IM(只读工具内建免批,真机校准 2026-08)
# claude_permission_channel = "control"  # 审批通道：control(缺省)=canUseTool 双工(SDK 现行标准)；mcp=旧 --permission-prompt-tool(回退,真机有问题时切回)；SIGHUP 热切
# backend_permission_mode = "auto" # 后端原生权限模式透传(claude→--permission-mode；可覆盖 auto 档缺省)：default|acceptEdits|plan|auto|dontAsk|bypassPermissions；codex/codex-app/gemini 暂不支持透传(warn 忽略；codex-app 审批档走构造缺省 on-request)
# approval_tools = ["Bash", "WebFetch", "mcp__*"]  # 审批集：ask 模式下只有这些工具过 IM 审批，其余直接放行；空=全部过审
# [official_models]   # /model 菜单官方回退列表（per-backend 表；旧单列表形态 official_models=["a","b"] 仍兼容,自动映射到 claude）
# claude = ["sonnet", "opus", "haiku"]            # claude 系无第三方映射时的最末层回退（缺省=此三件）
# codex = ["gpt-5-codex", "gpt-5.1-codex-mini"]   # codex-app 的最末层回退（缺省=此两件；实时 model/list 与 ~/.codex/config.toml 目录优先）
# metrics_addr = "127.0.0.1:9100"   # 默认关闭；设为 "ip:port" 开启 /metrics + /health HTTP server
# message_max_len = 2000              # 单条出站消息字符上限（Unicode char，三平台生效：ilink/feishu/wecom 各与自身协议上限取 min）；不设 = 仅用平台协议上限
# message_fragment_interval_ms = 400  # 分片间发送间隔（ms）
# agent_timeout_secs = 3600           # 单次运行总超时(秒)；默认 3600(1小时)；0=关闭(防挂死全靠 idle 看门狗)
# agent_idle_timeout_secs = 1200      # 空闲看门狗(秒)：连续无输出则终止本轮；默认 1200(20分钟)；0=关闭
# batch_window_ms = 1500              # 批处理窗口(ms)：连发消息合并为一轮 prompt；0=关闭
# cot_detail = "brief"                # 工具过程展示：off | brief(默认) | detailed（/config 可热改）
# permission_ask_timeout_secs = 900   # Ask 模式等用户回复超时(秒，独立预算，不挤占 agent 超时；默认 15 分钟)
# ask_via_im_conv = "feishu:ou_xxx"   # 终端 agent 的 ask_via_im 工具投递目标会话（设了才启用；配合 `imagent mcp-ask` 挂到任意终端 agent 的 MCP 配置）
# ask_via_im_timeout_secs = 1800      # ask_via_im 等待回复超时(秒，默认 30 分钟，可被调用覆盖)
# shutdown_grace_secs = 60            # 优雅退出 drain 宽限(秒)；超时 abort 在飞 task
# require_keyring = false        # 默认 false(headless 明文回退+warn); true=keyring 不可用时拒绝明文落盘(fail-closed，安全部署建议)
# claude_model = "sonnet"        # claude 模型（--model；不设 = CLI 默认）；/model 命令可运行时热改（重启恢复本值）
# claude_fallback_model = "haiku"  # fallback 模型（--fallback-model；须与 claude_model 同时设置）
# disallowed_tools = ["WebSearch"]  # 禁用工具黑名单（--disallowedTools；与 allowed_tools 独立，黑名单优先）
# mcp_config_path = "~/.claude/mcp.json"  # 用户 MCP servers 合并进每次 run（给 agent 挂工具；imagent 条目名保留）
# append_system_prompt = "你在飞书里服务团队，回复保持简洁中文"  # 附加系统提示（--append-system-prompt）
# 自动 compact（v1.18 比例档缺省生效）：水位达模型窗口 × 80% 触发压缩。
# model_context_window_tokens = 1000000   # 模型上下文窗口（缺省 1M 大窗假定；200k 窗口的 Claude 系模型请显式写 200000）
# auto_compact_window_ratio = 0.8         # 触发比例（缺省 0.8）
# auto_compact_threshold_tokens = 120000  # 绝对值档：仅窗口设 0 时生效（0=关闭）
# acp_max_connections = 8      # ACP 并发连接上限（仅 agent="claude-acp"/"acp"）
# acp_idle_recycle_secs = 600  # ACP 连接空闲回收（秒；仅 agent="claude-acp"/"acp"）
# acp_command = "opencode-acp" # agent="acp" 必填：启动目标 ACP agent 的命令（如 "opencode-acp" /
#                              #   "gemini --acp"，以目标 agent 的 ACP 接入文档为准；claude-acp 可选覆盖默认命令）
# feishu_asr_enabled = true     # 飞书语音转文字（需后台申请语音识别权限；失败回退提示，仅 feishu）
# feishu_group_context_messages = 10  # 群消息触发轮次时拉本群最近 N 条消息前置注入 prompt（需 im:message 读权限，fail-soft）；默认10，0=关闭，上限50
# feishu_bitable_app_token = "bascnXXX"  # 飞书多维表格数据面：app_token + table_id 齐备才启用（仅 feishu + claude-cli）；agent 获得 bitable_list_fields/bitable_append_row 工具可向该表写行——建议专用表，需审批把 mcp__imagent__bitable_append_row 加进 approval_tools
# feishu_bitable_table_id = "tblXXX"     # 同上（缺省关闭；SIGHUP 热改生效）
# sender_daily_cost_limit_usd = 5.0  # per-sender 成本上限（美元，滚动 24h 窗口；不设 = 不限）
# hide_state_dir_from_agent = true   # 状态目录 deny（默认开，仅 claude-cli）：每轮注入 --settings deny 把 ~/.imagent 挡在 agent 读视野外（Read/Edit/Write/Glob/Grep）；false=关闭（调试用）
# peer_enabled = true   # 网关注册为 Claude Code peer（驾驶舱⇄本地窗口双向通道）：本地 claude 窗口原生 SendMessage 给网关推驾驶舱 peer:<窗口名> 会话，驾驶舱回复投回窗口（空闲自动开新轮）；关闭零痕迹（缺省 false；出站需 web 平台；改动需重启）
# peer_name = "imagent" # 网关在窗口侧显示的 peer 名（peer:<名字> 会话后缀 / envelope from-name / 回执 from；缺省 imagent）
# 委托编排（v1.31）：配置后 agent（claude-cli）获得 delegate_run 工具、用户可用 /delegate 命令，
# 把子任务 fan-out 给副后端（如 Claude 写完叫 codex 审）。副轮缺省只读（Read/Grep/Glob）、
# 无 IM 审批、无会话续接，输出截断回传；要放宽显式列 allowed_tools（风险自负）。
# [[delegate]]
# name = "review"              # 委托名（唯一；delegate_run / /delegate 按名调用）
# agent = "codex"              # 副后端：codex | gemini | claude-cli（one-shot 系）
# allowed_tools = ["Read", "Grep", "Glob"]   # 缺省只读三件套；codex 映射 read-only 沙箱
# model = "gpt-5-codex"        # 可选模型（-m / --model）
# timeout_secs = 600           # 单次预算（秒，缺省 600，上限 3600；也是工具覆盖值的上限）
# OS 级 agent 沙箱（v1.32，仅 claude-cli）：缺省 auto = 内核层 deny 状态目录(~/.imagent，审批 sock/token/mcp json 例外)
# + 持久化热点写(~/.ssh、shell rc、LaunchAgents)，正常开发读写不受影响；strict = 再把写收敛到
# workdir/临时目录/~/.claude/下方清单；off = 关闭。macOS=sandbox-exec，Linux=bwrap(未装降级 off+warn)。SIGHUP 热改。
# agent_sandbox = "auto"                  # auto(缺省) | strict | off
# agent_sandbox_extra_write = ["/Users/me/.npm", "/Users/me/.cargo"]  # strict 档额外可写目录（绝对路径）
"#;
}
/// claude `--permission-mode` 合法值归一（入参已小写化）：manual→default
///（CLI 别名）；未知值 Err（启动期失败，防拼出非法 flag）。
fn normalize_claude_permission_mode(raw: &str) -> Result<String> {
    let m = if raw == "manual" {
        "default".to_string()
    } else {
        raw.to_string()
    };
    match m.as_str() {
        "default" | "acceptedits" | "plan" | "auto" | "dontask" | "bypasspermissions" => {
            Ok(m)
        }
        _ => Err(CoreError::Config(format!(
            "claude_permission_mode 非法值 {raw:?}：可用 default(manual) | acceptEdits | plan | auto | dontAsk | bypassPermissions"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn tmp_path(name: &str, body: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "imagent_core_cfg_{}_{}.toml",
            std::process::id(),
            name
        ));
        let _ = std::fs::File::create(&p).and_then(|mut f| f.write_all(body.as_bytes()));
        p
    }

    fn cleanup(p: &Path) {
        let _ = std::fs::remove_file(p);
    }

    #[test]
    fn permission_mode_default_auto_and_resolve() {
        let p = tmp_path(
            "cfg_perm_default",
            "default_workdir = \"/tmp/ws\"\nallowed_tools = [\"Read\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        // 2026-08 起缺省 auto；resolve 按 backend 选档（claude-cli → AutoClaude：
        // 原生 acceptEdits + IM 闭环；codex-app → 保留 Auto（auto=on-request，
        // 构造缺省即此）；其余 → Off）。
        assert_eq!(cfg.permission_mode, PermissionMode::Auto);
        assert_eq!(
            PermissionMode::Auto.resolve("claude-cli"),
            PermissionMode::AutoClaude
        );
        // codex-app：Auto 保留（不退 Off）——审批档 on-request 映射在 backend
        // 构造层完成，运行时 hook 无条件注入，Auto 原样即完整 auto 语义。
        assert_eq!(
            PermissionMode::Auto.resolve("codex-app"),
            PermissionMode::Auto
        );
        assert_eq!(PermissionMode::Auto.resolve("codex"), PermissionMode::Off);
        assert_eq!(PermissionMode::Auto.resolve("gemini"), PermissionMode::Off);
        assert_eq!(
            PermissionMode::Auto.resolve("claude-acp"),
            PermissionMode::Off
        );
        assert_eq!(
            PermissionMode::Auto.resolve("unknown-agent"),
            PermissionMode::Off,
            "未知 agent 仍回 Off"
        );
        // 具体档原样透传；Ask 对 codex-app 合法（FullLoop，走既有启动校验）。
        assert_eq!(PermissionMode::Ask.resolve("codex"), PermissionMode::Ask);
        assert_eq!(
            PermissionMode::Ask.resolve("codex-app"),
            PermissionMode::Ask
        );
        assert!(!PermissionMode::Auto.is_enabled());
        assert!(PermissionMode::Ask.is_enabled());
        // P8-4：AutoClaude 是运行时档——enabled/needs_socket/as_str/from_str 往返；
        // 配置面 serde 拒绝直写。
        assert!(PermissionMode::AutoClaude.is_enabled());
        assert!(PermissionMode::AutoClaude.needs_socket());
        assert!(!PermissionMode::Auto.needs_socket());
        assert_eq!(PermissionMode::AutoClaude.as_str(), "auto-claude");
        assert_eq!(
            PermissionMode::from_str_lossy("auto-claude"),
            PermissionMode::AutoClaude
        );
        let p2 = tmp_path(
            "cfg_perm_auto_edits_reject",
            "default_workdir = \"/tmp/ws\"\npermission_mode = \"auto-claude\"\n",
        );
        assert!(
            Config::load(&p2).is_err(),
            "auto-claude 是运行时档，配置面不可直写"
        );
        cleanup(&p2);
        cleanup(&p);
    }

    #[test]
    fn permission_mode_parses() {
        for (raw, expect) in [
            ("ask", PermissionMode::Ask),
            ("allow", PermissionMode::Allow),
            ("deny", PermissionMode::Deny),
            ("off", PermissionMode::Off),
            ("auto", PermissionMode::Auto),
        ] {
            let p = tmp_path(
                "cfg_perm",
                &format!("default_workdir = \"/tmp/ws\"\npermission_mode = \"{raw}\"\n"),
            );
            let cfg = Config::load(&p).expect("parse");
            assert_eq!(cfg.permission_mode, expect, "raw={raw}");
            cleanup(&p);
        }
    }

    #[test]
    fn parses_full() {
        let p = tmp_path(
            "full",
            r#"default_workdir = "/tmp/ws"
allowed_senders = ["u1"]
allowed_tools = ["Read"]
agent = "claude-cli"
platform = "ilink"
"#,
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.allowed_senders, vec!["u1".to_string()]);
        assert_eq!(cfg.allowed_tools, vec!["Read".to_string()]);
        assert_eq!(cfg.agent, "claude-cli");
        cleanup(&p);
    }

    #[test]
    fn applies_defaults() {
        let p = tmp_path("def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("ok");
        assert!(cfg.allowed_senders.is_empty());
        // 2026-08 缺省语义：不写 allowed_tools = 全部工具（["*"]）。
        assert_eq!(cfg.allowed_tools, vec!["*".to_string()]);
        assert_eq!(cfg.platform, "ilink");
        assert_eq!(cfg.agent, "claude-cli");
        assert_eq!(cfg.platform, "ilink");
        // T9：acp_command 缺省 None（claude-acp 装配无新增约束）。
        assert!(cfg.acp_command.is_none());
        cleanup(&p);
    }

    /// M2.5：platforms 多平台列表——缺省空（单值路径，既有部署零改动）；
    /// 合法（含单元素）通过；非法名 / 重复拒绝。
    #[test]
    fn platforms_list_parse_and_validate() {
        // 缺省 = 空。
        let p = tmp_path("pl_default", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.platforms.is_empty());
        assert_eq!(cfg.platform, "ilink");
        cleanup(&p);
        // 合法列表 + 单元素列表（等价单值，装配层不包组合器）。
        let p = tmp_path(
            "pl_ok",
            r#"default_workdir = "/tmp/ws"
platforms = ["feishu", "web"]
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.platforms, vec!["feishu".to_string(), "web".to_string()]);
        cleanup(&p);
        let p = tmp_path(
            "pl_single",
            r#"default_workdir = "/tmp/ws"
platforms = ["feishu"]
"#,
        );
        assert!(Config::load(&p).is_ok(), "单元素列表合法（等价单值）");
        cleanup(&p);
        // local（本地终端，imagent claude）在名单内。
        let p = tmp_path(
            "pl_local",
            r#"default_workdir = "/tmp/ws"
platforms = ["web", "local"]
"#,
        );
        assert!(Config::load(&p).is_ok(), "local 应在 platforms 名单内");
        cleanup(&p);
        // 非法名。
        let p = tmp_path(
            "pl_bad_name",
            r#"default_workdir = "/tmp/ws"
platforms = ["telegram"]
"#,
        );
        let err = Config::load(&p).unwrap_err().to_string();
        assert!(err.contains("未知 platform=telegram"), "{err}");
        cleanup(&p);
        // 重复名（组合器前缀路由歧义）。
        let p = tmp_path(
            "pl_dup",
            r#"default_workdir = "/tmp/ws"
platforms = ["feishu", "feishu"]
"#,
        );
        let err = Config::load(&p).unwrap_err().to_string();
        assert!(err.contains("重复"), "{err}");
        cleanup(&p);
    }

    /// M5 多终端：`web_machine_id` 字段解析——缺省 None（装配期回退 hostname
    /// 短名）；显式配置原样透传（值的协议规范化在网关侧
    /// `imagent_web::resolve_machine_id`，core 不重复协议知识）。
    #[test]
    fn web_machine_id_config_parse() {
        let p = tmp_path("web_machine_default", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.web_machine_id.is_none(), "缺省不配置");
        cleanup(&p);
        let p = tmp_path(
            "web_machine_set",
            r#"default_workdir = "/tmp/ws"
platform = "web"
web_machine_id = "home-mac"
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.web_machine_id.as_deref(), Some("home-mac"));
        cleanup(&p);
    }

    /// v1.53：`web_socks5_proxy` 字段解析与 load 期形态校验——缺省 None；合法
    /// `host:port` 原样透传；空白串视为未设置（trim 语义）；无端口 / 端口非
    /// 数字 / 端口 0 / 凭据段（no-auth 不支持）启动期报错拒启。
    #[test]
    fn web_socks5_proxy_config_parse_and_reject() {
        let p = tmp_path("socks5_default", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.web_socks5_proxy.is_none(), "缺省不配置");
        cleanup(&p);
        let p = tmp_path(
            "socks5_set",
            r#"default_workdir = "/tmp/ws"
platform = "web"
web_socks5_proxy = "127.0.0.1:1080"
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.web_socks5_proxy.as_deref(), Some("127.0.0.1:1080"));
        cleanup(&p);
        // 空白串 = 未设置（对齐 claude_model 的 trim 语义）。
        let p = tmp_path(
            "socks5_blank",
            r#"default_workdir = "/tmp/ws"
web_socks5_proxy = "  "
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.web_socks5_proxy.is_none(), "空白视为未设置");
        cleanup(&p);
        for (label, raw) in [
            ("no_port", r#"web_socks5_proxy = "127.0.0.1""#),
            ("bad_port", r#"web_socks5_proxy = "127.0.0.1:socks""#),
            ("zero_port", r#"web_socks5_proxy = "127.0.0.1:0""#),
            (
                "credentials",
                r#"web_socks5_proxy = "user:pass@127.0.0.1:1080""#,
            ),
        ] {
            let p = tmp_path(label, &format!("default_workdir = \"/tmp/ws\"\n{raw}\n"));
            let err = Config::load(&p).expect_err(label);
            assert!(
                err.to_string().contains("web_socks5_proxy"),
                "{label}：报错须点名字段——{err}"
            );
            cleanup(&p);
        }
    }

    /// v1.40 ASR：`whisper_bin` / `whisper_model` 字段解析——缺省双 None
    ///（ASR 关闭）；显式配置原样透传（路径存在性/可执行性不在 config 层
    /// 校验——泵 spawn 失败回 asr_failed，与「装了却写错路径」同归运行期
    /// 反馈，启动期不阻断）。
    #[test]
    fn whisper_config_parse() {
        let p = tmp_path("whisper_default", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(
            cfg.whisper_bin.is_none() && cfg.whisper_model.is_none(),
            "缺省双 None"
        );
        cleanup(&p);
        let p = tmp_path(
            "whisper_set",
            r#"default_workdir = "/tmp/ws"
whisper_bin = "whisper-cli"
whisper_model = "/opt/models/ggml-medium.bin"
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.whisper_bin.as_deref(), Some("whisper-cli"));
        assert_eq!(
            cfg.whisper_model.as_deref(),
            Some("/opt/models/ggml-medium.bin")
        );
        cleanup(&p);
    }

    /// T9（ACP 泛化）：`agent = "acp"` 必配 `acp_command`——缺失/空白拒绝启动
    /// 且文案可操作（带例子）；配了则 trim 归一后放行。
    #[test]
    fn acp_agent_requires_acp_command() {
        let missing = tmp_path(
            "acp_no_cmd",
            r#"default_workdir = "/tmp/ws"
agent = "acp"
"#,
        );
        let err = Config::load(&missing).unwrap_err().to_string();
        assert!(err.contains("acp_command"), "文案应点名配置项: {err}");
        assert!(err.contains("opencode-acp"), "文案应带可操作例子: {err}");
        cleanup(&missing);

        // 空白串同样视为缺失。
        let blank = tmp_path(
            "acp_blank_cmd",
            r#"default_workdir = "/tmp/ws"
agent = "acp"
acp_command = "   "
"#,
        );
        assert!(
            Config::load(&blank)
                .unwrap_err()
                .to_string()
                .contains("acp_command"),
            "空白 acp_command 应视为缺失"
        );
        cleanup(&blank);

        // 正常路径：命令 trim 归一；claude-acp 不配 acp_command 照常通过。
        let ok = tmp_path(
            "acp_ok",
            r#"default_workdir = "/tmp/ws"
agent = "acp"
acp_command = "  gemini --acp  "
"#,
        );
        let cfg = Config::load(&ok).expect("agent=acp + acp_command 应通过");
        assert_eq!(cfg.acp_command.as_deref(), Some("gemini --acp"));
        cleanup(&ok);
        let claude_acp = tmp_path(
            "acp_claude",
            r#"default_workdir = "/tmp/ws"
agent = "claude-acp"
"#,
        );
        assert!(Config::load(&claude_acp).is_ok());
        cleanup(&claude_acp);
    }

    #[test]
    fn rejects_relative_workdir() {
        let p = tmp_path("rel", r#"default_workdir = "relative/path""#);
        let err = Config::load(&p).unwrap_err();
        assert!(matches!(err, CoreError::Config(_)), "{err:?}");
        cleanup(&p);
    }

    #[test]
    fn missing_file_is_err() {
        let mut nope = std::env::temp_dir();
        nope.push("imagent_core_cfg_does_not_exist.toml");
        let err = Config::load(&nope).unwrap_err();
        assert!(matches!(err, CoreError::Io(_)), "{err:?}");
    }

    /// v1.20 webhook 入站配置：条目解析 + 三类校验拒绝。
    #[test]
    fn webhook_config_parse_and_validate() {
        let p = tmp_path(
            "wh_ok",
            r#"default_workdir = "/tmp/ws"
webhook_addr = "127.0.0.1:18443"
[[webhook]]
token = "0123456789abcdef0123456789abcdef"
conv = "feishu:oc_g"
name = "ci"
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.webhooks.len(), 1);
        assert_eq!(cfg.webhooks[0].name, "ci");
        assert_eq!(cfg.webhook_addr.as_deref(), Some("127.0.0.1:18443"));
        cleanup(&p);
        // 短 token 拒绝。
        let mk = |body: &str| {
            let p = tmp_path("wh_bad", body);
            let r = Config::load(&p);
            cleanup(&p);
            r
        };
        let err = mk(
            "default_workdir = \"/tmp/ws\"\n[[webhook]]\ntoken = \"short\"\nconv = \"c\"\nname = \"x\"\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("token 至少"), "{err}");
        let err = mk(
            "default_workdir = \"/tmp/ws\"\n[[webhook]]\ntoken = \"aaaaaaaaaaaaaaaa\"\nconv = \"\"\nname = \"x\"\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("conv 不能为空"), "{err}");
        let err = mk(
            "default_workdir = \"/tmp/ws\"\n[[webhook]]\ntoken = \"aaaaaaaaaaaaaaaa\"\nconv = \"c\"\nname = \"x\"\n[[webhook]]\ntoken = \"aaaaaaaaaaaaaaaa\"\nconv = \"c2\"\nname = \"y\"\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("重复"), "{err}");
    }

    /// v1.24：replay_window_secs 解析（缺省 0 = 不启用）+ 「> 0 须配 secret」
    /// 启动期拒绝。
    #[test]
    fn webhook_replay_window_config() {
        // 缺省 = 0（时间戳协议不启用，行为与 v1.21 完全一致）。
        let p = tmp_path(
            "wh_rw_default",
            r#"default_workdir = "/tmp/ws"
[[webhook]]
token = "0123456789abcdef0123456789abcdef"
conv = "feishu:oc_g"
name = "ci"
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.webhooks[0].replay_window_secs, 0);
        cleanup(&p);
        // 显式配置 + secret：解析通过。
        let p = tmp_path(
            "wh_rw_ok",
            r#"default_workdir = "/tmp/ws"
[[webhook]]
token = "0123456789abcdef0123456789abcdef"
conv = "feishu:oc_g"
name = "ci"
secret = "topsecret-0123456789"
replay_window_secs = 300
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.webhooks[0].replay_window_secs, 300);
        cleanup(&p);
        // > 0 但无 secret：拒绝启动（未签名时间戳无防护意义）。
        let p = tmp_path(
            "wh_rw_no_secret",
            r#"default_workdir = "/tmp/ws"
[[webhook]]
token = "0123456789abcdef0123456789abcdef"
conv = "feishu:oc_g"
name = "ci"
replay_window_secs = 300
"#,
        );
        let err = Config::load(&p).unwrap_err();
        assert!(err.to_string().contains("须同时配置 secret"), "{err}");
        cleanup(&p);
    }

    /// v1.18：自动压缩比例档——窗口声明即激活，阈值 = 窗口 × 比例（覆盖绝对值档）。
    #[test]
    fn auto_compact_ratio_mode_effective_threshold() {
        let p = tmp_path(
            "ac_ratio",
            r#"default_workdir = "/tmp/ws"
model_context_window_tokens = 1000000
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        // 缺省比例 0.8 → 800k（v1.27.0 起窗口须显式声明才激活比例档）。
        assert_eq!(cfg.effective_auto_compact_threshold(), 800_000);
        cleanup(&p);
    }

    /// 显式 window=0 → 绝对值档（配置值）；缺省（不写任何相关键）→ 关闭。
    #[test]
    fn auto_compact_absolute_fallback_and_default_off() {
        let p = tmp_path(
            "ac_abs",
            r#"default_workdir = "/tmp/ws"
auto_compact_threshold_tokens = 300000
model_context_window_tokens = 0
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.effective_auto_compact_threshold(), 300_000);
        cleanup(&p);
        // v1.27.0：缺省 = 0（自动压缩默认关闭，不自动压缩也不提醒）。
        let p = tmp_path("ac_default", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.effective_auto_compact_threshold(), 0);
        cleanup(&p);
    }

    /// 比例档校验：比例越界 / 窗口过小 / 生效阈值过小均拒绝。
    #[test]
    fn auto_compact_ratio_validation() {
        let mk = |body: &str| {
            let p = tmp_path("ac_bad", body);
            let r = Config::load(&p);
            cleanup(&p);
            r
        };
        let err = mk(
            "default_workdir = \"/tmp/ws\"\nmodel_context_window_tokens = 100000\nauto_compact_window_ratio = 1.5\n",
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("auto_compact_window_ratio"),
            "{err}"
        );
        let err =
            mk("default_workdir = \"/tmp/ws\"\nmodel_context_window_tokens = 5000\n").unwrap_err();
        assert!(
            err.to_string().contains("model_context_window_tokens"),
            "{err}"
        );
        // 窗口 10k × 比例 0.5 = 5k < AUTO_COMPACT_MIN → 拒绝。
        let err = mk(
            "default_workdir = \"/tmp/ws\"\nmodel_context_window_tokens = 10000\nauto_compact_window_ratio = 0.5\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("低于最小值"), "{err}");
    }

    #[test]
    fn metrics_addr_defaults_to_none() {
        let p = tmp_path("metrics_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.metrics_addr, None);
        cleanup(&p);
    }

    #[test]
    fn metrics_addr_empty_disables() {
        let p = tmp_path(
            "metrics_empty",
            r#"default_workdir = "/tmp/ws"
metrics_addr = ""
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        // 解析得到空串；main 侧把 None / 空串都视为关闭。
        assert_eq!(cfg.metrics_addr.as_deref(), Some(""));
        cleanup(&p);
    }

    #[test]
    fn metrics_addr_custom() {
        let p = tmp_path(
            "metrics_custom",
            r#"default_workdir = "/tmp/ws"
metrics_addr = "0.0.0.0:9999"
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.metrics_addr.as_deref(), Some("0.0.0.0:9999"));
        cleanup(&p);
    }

    #[test]
    fn message_max_len_default_none() {
        let p = tmp_path("msg_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.message_max_len, None);
        cleanup(&p);
    }

    /// 私聊陌生人引导：默认 true（与群内 stranger_mention_hint 默认 false 相反——
    /// 私聊无探测面）；显式 false 可关闭。
    #[test]
    fn stranger_p2p_hint_default_true_and_custom() {
        let p = tmp_path("p2p_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.stranger_p2p_hint, "私聊引导默认开启");
        assert!(!cfg.stranger_mention_hint, "群内提示默认静默");
        cleanup(&p);
        let p = tmp_path(
            "p2p_off",
            r#"default_workdir = "/tmp/ws"
stranger_p2p_hint = false
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(!cfg.stranger_p2p_hint);
        cleanup(&p);
    }

    #[test]
    fn message_max_len_custom() {
        let p = tmp_path(
            "msg_custom",
            r#"default_workdir = "/tmp/ws"
message_max_len = 100
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.message_max_len, Some(100));
        cleanup(&p);
    }

    #[test]
    fn fragment_interval_default_400() {
        let p = tmp_path("frag_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.message_fragment_interval_ms, 400);
        cleanup(&p);
    }

    #[test]
    fn fragment_interval_custom() {
        let p = tmp_path(
            "frag_custom",
            r#"default_workdir = "/tmp/ws"
message_fragment_interval_ms = 250
"#,
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.message_fragment_interval_ms, 250);
        cleanup(&p);
    }

    #[test]
    fn require_keyring_default_false() {
        let p = tmp_path("reqkr_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(!cfg.require_keyring);
        cleanup(&p);
    }

    #[test]
    fn require_keyring_parses_true() {
        let p = tmp_path(
            "reqkr_true",
            "default_workdir = \"/tmp/ws\"\nrequire_keyring = true\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.require_keyring);
        cleanup(&p);
    }

    /// T7（v13 §四.1）：hide_state_dir_from_agent 缺省 true（安全缺省，claude-cli
    /// per-run 注入 --settings deny）；显式 false 可关（agent 读自家状态的调试
    /// 场景）。
    #[test]
    fn hide_state_dir_from_agent_default_true_and_explicit_false() {
        let p = tmp_path("hide_sd_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.hide_state_dir_from_agent, "缺省应开启");
        cleanup(&p);
        let p = tmp_path(
            "hide_sd_off",
            "default_workdir = \"/tmp/ws\"\nhide_state_dir_from_agent = false\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(!cfg.hide_state_dir_from_agent, "显式 false 应关闭");
        cleanup(&p);
    }

    #[test]
    fn cot_detail_default_brief_and_parse() {
        // 默认 brief。
        let p = tmp_path("cot_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.cot_detail, CotDetail::Brief);
        assert_eq!(cfg.cot_detail.input_trunc(), 80);
        assert_eq!(cfg.cot_detail.max_tools(), 5);
        cleanup(&p);
        // 三档解析 + 档位参数。
        for (raw, expect) in [
            ("off", CotDetail::Off),
            ("brief", CotDetail::Brief),
            ("detailed", CotDetail::Detailed),
        ] {
            let p = tmp_path(
                "cot_parse",
                &format!("default_workdir = \"/tmp/ws\"\ncot_detail = \"{raw}\"\n"),
            );
            let cfg = Config::load(&p).expect("parse");
            assert_eq!(cfg.cot_detail, expect, "raw={raw}");
            cleanup(&p);
        }
        assert_eq!(CotDetail::Detailed.input_trunc(), 240);
        assert_eq!(CotDetail::Detailed.max_tools(), 10);
        assert_eq!(CotDetail::Off.input_trunc(), 0);
        // 非法值 lossy 解析为 None（/config 输入校验用）。
        assert!(CotDetail::from_str_lossy("bogus").is_none());
    }

    #[test]
    fn allowed_chats_default_empty_and_parse() {
        let p = tmp_path("chats_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.allowed_chats.is_empty());
        cleanup(&p);
        let p = tmp_path(
            "chats_parse",
            "default_workdir = \"/tmp/ws\"\nallowed_chats = [\"feishu:oc_a\", \"feishu:oc_b\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.allowed_chats.len(), 2);
        cleanup(&p);
    }

    #[test]
    fn idle_timeout_and_batch_window_default() {
        let p = tmp_path("idle_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.agent_idle_timeout_secs, 1200);
        assert_eq!(cfg.batch_window_ms, 1500);
        cleanup(&p);
    }

    /// v1.41 peer 配置：缺省关闭零痕迹 + 名字缺省；显式空串/空白回退缺省。
    #[test]
    fn peer_fields_default_and_normalize() {
        // 缺省：关闭 + imagent（新功能不改既有部署行为）。
        let p = tmp_path("peer_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(!cfg.peer_enabled, "缺省关闭");
        assert_eq!(cfg.peer_name, "imagent");
        cleanup(&p);
        // 显式开启 + 名字归一（trim）；空白名字回退缺省。
        let p = tmp_path(
            "peer_custom",
            "default_workdir = \"/tmp/ws\"\npeer_enabled = true\npeer_name = \" my-gw \"\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.peer_enabled);
        assert_eq!(cfg.peer_name, "my-gw");
        cleanup(&p);
        let p = tmp_path(
            "peer_blank",
            "default_workdir = \"/tmp/ws\"\npeer_name = \"   \"\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.peer_name, "imagent", "空白名字回退缺省");
        cleanup(&p);
    }

    #[test]
    fn idle_timeout_and_batch_window_custom() {
        let p = tmp_path(
            "idle_custom",
            "default_workdir = \"/tmp/ws\"\nagent_idle_timeout_secs = 90\nbatch_window_ms = 0\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.agent_idle_timeout_secs, 90);
        assert_eq!(cfg.batch_window_ms, 0);
        cleanup(&p);
    }

    /// P5 快赢：数值边界校验——0 值超时/超大批窗口在启动期报错。
    #[test]
    fn numeric_bounds_rejected() {
        for (tag, extra) in [
            ("ask0", "permission_ask_timeout_secs = 0\n"),
            ("grace0", "shutdown_grace_secs = 0\n"),
            ("window_huge", "batch_window_ms = 600000\n"),
        ] {
            let p = tmp_path(tag, &format!("default_workdir = \"/tmp/ws\"\n{extra}"));
            let err = Config::load(&p).expect_err("越界配置应报错");
            assert!(
                format!("{err}").contains("必须") || format!("{err}").contains("上限"),
                "应给出清晰指引: {err}"
            );
            cleanup(&p);
        }
        // 合法边界：批窗口上限值本身可用；idle 0 = 关闭（文档语义）。
        let p = tmp_path(
            "bounds_ok",
            "default_workdir = \"/tmp/ws\"\nbatch_window_ms = 10000\nagent_idle_timeout_secs = 0\n",
        );
        assert!(Config::load(&p).is_ok());
        cleanup(&p);
        // agent_timeout_secs = 0 = 关闭总超时（默认；防挂死靠 idle 看门狗）。
        let p = tmp_path(
            "bounds_timeout_off",
            "default_workdir = \"/tmp/ws\"\nagent_timeout_secs = 0\npermission_ask_timeout_secs = 300\n",
        );
        assert!(Config::load(&p).is_ok());
        cleanup(&p);
    }

    /// D8：permission_ask_timeout_secs 必须 < agent_timeout_secs，违反拒绝启动。
    #[test]
    fn permission_ask_timeout_must_be_less_than_agent_timeout() {
        // 违反：等于 / 大于都拒绝。
        for (tag, extra) in [
            (
                "eq",
                "agent_timeout_secs = 300\npermission_ask_timeout_secs = 300\n",
            ),
            (
                "gt",
                "agent_timeout_secs = 60\npermission_ask_timeout_secs = 300\n",
            ),
        ] {
            let p = tmp_path(tag, &format!("default_workdir = \"/tmp/ws\"\n{extra}"));
            let err = Config::load(&p).expect_err("违反预算关系应拒绝启动");
            assert!(
                format!("{err}").contains("必须小于"),
                "应说明预算关系: {err}"
            );
            cleanup(&p);
        }
        // 合法：显式小于通过；默认组合（总超时 3600 > 审批 300）满足预算关系。
        let p = tmp_path("lt_ok", "default_workdir = \"/tmp/ws\"\nagent_timeout_secs = 301\npermission_ask_timeout_secs = 300\n");
        assert!(Config::load(&p).is_ok());
        let p = tmp_path("off_ok", "default_workdir = \"/tmp/ws\"\n");
        assert!(Config::load(&p).is_ok());
        assert_eq!(default_agent_timeout_secs(), 3600);
        assert_eq!(default_permission_ask_timeout_secs(), 900);
        cleanup(&p);
        // 默认总超时 3600 非 0：显式超大审批超时（≥ 默认总超时）且未显式配
        // agent_timeout_secs 的存量配置，升级后会被 D8 拒绝——需显式提高总超时或置 0。
        let p = tmp_path(
            "ask_over_default_total",
            "default_workdir = \"/tmp/ws\"\npermission_ask_timeout_secs = 7200\n",
        );
        let err = Config::load(&p).expect_err("审批超时 ≥ 默认总超时应拒绝");
        assert!(format!("{err}").contains("必须小于"));
        cleanup(&p);
    }

    /// ask_via_im 配置：默认未启用；conv 前缀与超时边界校验。
    #[test]
    fn ask_via_im_config_default_and_validation() {
        let p = tmp_path("askvi_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.ask_via_im_conv, None);
        assert_eq!(cfg.ask_via_im_timeout_secs, 1800);
        cleanup(&p);
        // 合法：飞书 conv + 自定义超时。
        let p = tmp_path(
            "askvi_ok",
            "default_workdir = \"/tmp/ws\"\nask_via_im_conv = \"feishu:ou_x\"\nask_via_im_timeout_secs = 60\n",
        );
        assert!(Config::load(&p).is_ok());
        cleanup(&p);
        // 非法 conv / 超时越界。
        for (tag, extra) in [
            ("askvi_conv_bad", "ask_via_im_conv = \"wecom:x\"\n"),
            ("askvi_t0", "ask_via_im_timeout_secs = 0\n"),
            ("askvi_huge", "ask_via_im_timeout_secs = 100000\n"),
        ] {
            let p = tmp_path(tag, &format!("default_workdir = \"/tmp/ws\"\n{extra}"));
            assert!(Config::load(&p).is_err(), "{tag} 应报错");
            cleanup(&p);
        }
    }

    /// P5-7：群放行 + admin_senders 为空的组合探测（群内全员 = 事实管理员）。
    #[test]
    fn admin_gap_with_chat_allowlist_detects_combo() {
        // 组合命中：有群放行、无管理员。
        let p = tmp_path(
            "gap_hit",
            "default_workdir = \"/tmp/ws\"\nallowed_chats = [\"feishu:oc_a\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.admin_gap_with_chat_allowlist());
        cleanup(&p);
        // 设了管理员 → 不告警。
        let p = tmp_path(
            "gap_admin_set",
            "default_workdir = \"/tmp/ws\"\nallowed_chats = [\"feishu:oc_a\"]\nadmin_senders = [\"me\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(!cfg.admin_gap_with_chat_allowlist());
        cleanup(&p);
        // 无群放行：空 admins 是单用户既有语义，不告警。
        let p = tmp_path("gap_no_chat", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(!cfg.admin_gap_with_chat_allowlist());
        cleanup(&p);
    }

    /// P8-4：backend_permission_mode 校验与归一（manual→default；未知值启动期报错）。
    #[test]
    fn backend_permission_mode_validate_and_normalize() {
        let p_ok = tmp_path(
            "cfg_claude_perm_ok",
            "default_workdir = \"/tmp/ws\"\nbackend_permission_mode = \"Manual\"\n",
        );
        let cfg = Config::load(&p_ok).expect("parse");
        assert_eq!(cfg.backend_permission_mode.as_deref(), Some("default"));
        cleanup(&p_ok);

        for v in [
            "acceptEdits",
            "plan",
            "auto",
            "dontAsk",
            "bypassPermissions",
        ] {
            let p = tmp_path(
                &format!("cfg_claude_perm_{v}"),
                &format!("default_workdir = \"/tmp/ws\"\nbackend_permission_mode = \"{v}\"\n"),
            );
            let cfg = Config::load(&p).unwrap_or_else(|_| panic!("{v} 应合法"));
            assert_eq!(
                cfg.backend_permission_mode.as_deref(),
                Some(v.to_ascii_lowercase().as_str())
            );
            cleanup(&p);
        }

        let p_bad = tmp_path(
            "cfg_claude_perm_bad",
            "default_workdir = \"/tmp/ws\"\nbackend_permission_mode = \"yolo\"\n",
        );
        assert!(Config::load(&p_bad).is_err(), "未知值应启动期报错");
        cleanup(&p_bad);

        // 缺省 None。
        let p_def = tmp_path("cfg_claude_perm_def", "default_workdir = \"/tmp/ws\"\n");
        assert_eq!(Config::load(&p_def).unwrap().backend_permission_mode, None);
        cleanup(&p_def);
    }

    /// canUseTool 通道：缺省 control、归一校准、非法值拒启。
    #[test]
    fn claude_permission_channel_validation() {
        let p = tmp_path(
            "cfg_perm_channel_default",
            "default_workdir = \"/tmp/ws\"\nallowed_tools = [\"Read\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.claude_permission_channel, "control", "缺省 control");
        cleanup(&p);

        let p2 = tmp_path(
            "cfg_perm_channel_norm",
            "default_workdir = \"/tmp/ws\"\nclaude_permission_channel = \"MCP\"\n",
        );
        assert_eq!(
            Config::load(&p2).unwrap().claude_permission_channel,
            "mcp",
            "小写归一"
        );
        cleanup(&p2);

        let p3 = tmp_path(
            "cfg_perm_channel_bad",
            "default_workdir = \"/tmp/ws\"\nclaude_permission_channel = \"carrier_pigeon\"\n",
        );
        assert!(Config::load(&p3).is_err(), "非法通道值拒启");
        cleanup(&p3);
    }

    #[test]
    fn approval_tools_default_empty_and_parse() {
        let p = tmp_path("appr_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.approval_tools.is_empty(), "缺省空 = 全部过审");
        cleanup(&p);
        let p = tmp_path(
            "appr_parse",
            "default_workdir = \"/tmp/ws\"\napproval_tools = [\"Bash\", \"mcp__*\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(cfg.approval_tools.len(), 2);
        cleanup(&p);
    }

    /// Wave B-4：quiet_hours 解析与跨天窗口判定（纯函数）。
    #[test]
    fn quiet_hours_parse_and_contains() {
        // 跨天窗口：22:00-08:00 → 22:00 起到次日 08:00 前。
        let q = QuietHours::parse("22:00-08:00").expect("合法格式");
        assert!(q.contains(22 * 60)); // 起点含
        assert!(q.contains(23 * 60 + 59));
        assert!(q.contains(0)); // 次日 00:00 在窗口内
        assert!(q.contains(7 * 60 + 59));
        assert!(!q.contains(8 * 60)); // 终点不含
        assert!(!q.contains(12 * 60));
        assert!(!q.contains(21 * 60 + 59));
        assert_eq!(q.display(), "22:00-08:00");
        // 常规窗口：09:00-18:00。
        let q = QuietHours::parse("09:00-18:00").expect("合法格式");
        assert!(q.contains(9 * 60));
        assert!(q.contains(17 * 60 + 59));
        assert!(!q.contains(18 * 60));
        assert!(!q.contains(8 * 60 + 59));
        // start == end：空窗口（无效果）。
        assert!(!QuietHours::parse("22:00-22:00").unwrap().contains(22 * 60));
        // 非法格式。
        for bad in [
            "22:00",
            "22:00-",
            "-08:00",
            "25:00-08:00",
            "22:60-08:00",
            "a:b-c:d",
            "",
            " ",
            "22:00-08:00-06:00",
        ] {
            assert!(QuietHours::parse(bad).is_none(), "应拒绝: {bad:?}");
        }
        // 首尾空白容忍。
        assert!(QuietHours::parse(" 22:00-08:00 ").is_some());
    }

    /// Wave B-4：config 面——quiet_hours 缺省 None；合法解析进 quiet_hours_parsed；
    /// 非法格式启动期报错。
    #[test]
    fn quiet_hours_config_default_parse_and_reject() {
        let p = tmp_path("quiet_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.quiet_hours, None);
        assert_eq!(cfg.quiet_hours_parsed, None);
        cleanup(&p);
        let p = tmp_path(
            "quiet_ok",
            "default_workdir = \"/tmp/ws\"\nquiet_hours = \"22:00-08:00\"\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.quiet_hours.as_deref(), Some("22:00-08:00"));
        assert_eq!(
            cfg.quiet_hours_parsed.map(|q| q.display()),
            Some("22:00-08:00".to_string())
        );
        assert!(cfg.quiet_hours_parsed.unwrap().contains(23 * 60));
        cleanup(&p);
        for (tag, raw) in [
            ("bad_fmt", "quiet_hours = \"22-08\"\n"),
            ("bad_hour", "quiet_hours = \"24:00-08:00\"\n"),
        ] {
            let p = tmp_path(tag, &format!("default_workdir = \"/tmp/ws\"\n{raw}"));
            assert!(Config::load(&p).is_err(), "{tag} 应报错");
            cleanup(&p);
        }
    }

    /// Wave B-8：话题免 @ 窗口——默认 1800；可自定义（0 = 关闭）；超 24h 拒绝。
    #[test]
    fn thread_active_window_default_custom_and_bounds() {
        let p = tmp_path("tw_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.feishu_thread_active_window_secs, 1800);
        cleanup(&p);
        let p = tmp_path(
            "tw_custom",
            "default_workdir = \"/tmp/ws\"\nfeishu_thread_active_window_secs = 600\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.feishu_thread_active_window_secs, 600);
        cleanup(&p);
        // 0 = 关闭豁免；上限 86400 本身合法。
        let p = tmp_path(
            "tw_zero",
            "default_workdir = \"/tmp/ws\"\nfeishu_thread_active_window_secs = 0\n",
        );
        assert!(Config::load(&p).is_ok());
        cleanup(&p);
        let p = tmp_path(
            "tw_huge",
            "default_workdir = \"/tmp/ws\"\nfeishu_thread_active_window_secs = 90000\n",
        );
        assert!(Config::load(&p).is_err(), "超 24h 应报错");
        cleanup(&p);
    }

    /// T10：群聊上下文注入条数——默认 10；可自定义（0 = 关闭）；越界 warn + 钳 50
    ///（fail-soft 增强不拒启，与话题窗口的硬错取舍不同）。
    #[test]
    fn feishu_group_context_messages_default_zero_and_clamp() {
        let p = tmp_path("gc_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.feishu_group_context_messages, 10);
        cleanup(&p);
        let p = tmp_path(
            "gc_custom",
            "default_workdir = \"/tmp/ws\"\nfeishu_group_context_messages = 5\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.feishu_group_context_messages, 5);
        cleanup(&p);
        // 0 = 关闭；上限 50 本身合法。
        let p = tmp_path(
            "gc_zero",
            "default_workdir = \"/tmp/ws\"\nfeishu_group_context_messages = 0\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.feishu_group_context_messages, 0);
        cleanup(&p);
        let p = tmp_path(
            "gc_max",
            "default_workdir = \"/tmp/ws\"\nfeishu_group_context_messages = 50\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.feishu_group_context_messages, 50);
        cleanup(&p);
        // 越界钳位 50（warn 不拒启）。
        let p = tmp_path(
            "gc_huge",
            "default_workdir = \"/tmp/ws\"\nfeishu_group_context_messages = 500\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.feishu_group_context_messages, 50, "越界应钳位 50");
        cleanup(&p);
    }

    /// T12：bitable 启用矩阵——齐备（feishu）/缺一/非 feishu 平台/全缺；空白串
    /// 归一为未设置（缺一 warn 而非静默半启用）。
    #[test]
    fn bitable_enable_matrix() {
        // ① 齐备 + feishu → 启用，无告警。
        let p = tmp_path(
            "bitable_on",
            "default_workdir = \"/tmp/ws\"\nplatform = \"feishu\"\n\
             feishu_bitable_app_token = \"bascnXXX\"\nfeishu_bitable_table_id = \"tblXXX\"\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert!(cfg.bitable_enabled_for("feishu"));
        assert_eq!(cfg.bitable_disable_reason("feishu"), None);
        cleanup(&p);

        // ② 缺 table_id（含空白串归一）→ 不启用 + 提示补齐。
        for (name, body) in [
            (
                "bitable_half",
                "default_workdir = \"/tmp/ws\"\nplatform = \"feishu\"\n\
                 feishu_bitable_app_token = \"bascnXXX\"\n",
            ),
            (
                "bitable_blank",
                "default_workdir = \"/tmp/ws\"\nplatform = \"feishu\"\n\
                 feishu_bitable_app_token = \"bascnXXX\"\nfeishu_bitable_table_id = \"  \"\n",
            ),
        ] {
            let p = tmp_path(name, body);
            let cfg = Config::load(&p).expect("ok");
            assert!(!cfg.bitable_enabled_for("feishu"), "{name} 不应启用");
            let reason = cfg.bitable_disable_reason("feishu").expect("缺一应有提示");
            assert!(
                reason.contains("同时配置"),
                "{name} 提示应指向补齐: {reason}"
            );
            cleanup(&p);
        }

        // ③ 齐备但 platform 非 feishu → 不启用 + 提示已忽略。
        let p = tmp_path(
            "bitable_other_platform",
            "default_workdir = \"/tmp/ws\"\nplatform = \"wecom\"\n\
             feishu_bitable_app_token = \"bascnXXX\"\nfeishu_bitable_table_id = \"tblXXX\"\n",
        );
        let cfg = Config::load(&p).expect("ok");
        assert!(!cfg.bitable_enabled_for("wecom"));
        let reason = cfg
            .bitable_disable_reason("wecom")
            .expect("非 feishu 应提示");
        assert!(
            reason.contains("feishu") && reason.contains("忽略"),
            "{reason}"
        );
        cleanup(&p);

        // ④ 全缺 → 不启用、无告警（静默关闭是缺省态）。
        let p = tmp_path("bitable_off", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("ok");
        assert!(!cfg.bitable_enabled_for("ilink"));
        assert_eq!(cfg.bitable_disable_reason("ilink"), None);
        cleanup(&p);
    }

    /// Wave B-10：default_workdir 失效（不存在）只 warn 不拒启——load 仍 Ok，
    /// 运行期预检兜底（取舍见 load 内注释）。
    #[test]
    fn invalid_workdir_warns_but_loads() {
        let p = tmp_path(
            "wd_gone",
            "default_workdir = \"/definitely/not/exist/ws\"\n",
        );
        let cfg = Config::load(&p).expect("目录失效应 warn 而非拒启");
        assert_eq!(
            cfg.default_workdir,
            PathBuf::from("/definitely/not/exist/ws")
        );
        cleanup(&p);
    }

    /// W1-2/W1-3/W1-4：claude 运行参数配置——默认值、trim、fallback 约束与
    /// mcp_config_path 校验。
    #[test]
    fn claude_runtime_opts_defaults_validation_and_mcp_path() {
        // 默认：全部未设置。
        let p = tmp_path("w1_def", r#"default_workdir = "/tmp/ws""#);
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.claude_model, None);
        assert_eq!(cfg.claude_fallback_model, None);
        assert!(cfg.disallowed_tools.is_empty());
        assert_eq!(cfg.mcp_config_path, None);
        assert_eq!(cfg.append_system_prompt, None);
        cleanup(&p);

        // 模型/fallback/黑名单/系统提示正常解析 + 空白 trim 为 None。
        let p = tmp_path(
            "w1_parse",
            r#"default_workdir = "/tmp/ws"
claude_model = " sonnet "
claude_fallback_model = "haiku"
disallowed_tools = ["WebSearch", "Bash"]
append_system_prompt = " 你在飞书里服务团队 "
"#,
        );
        let cfg = Config::load(&p).expect("ok");
        assert_eq!(cfg.claude_model.as_deref(), Some("sonnet"));
        assert_eq!(cfg.claude_fallback_model.as_deref(), Some("haiku"));
        assert_eq!(cfg.disallowed_tools.len(), 2);
        assert_eq!(
            cfg.append_system_prompt.as_deref(),
            Some("你在飞书里服务团队")
        );
        cleanup(&p);

        let p = tmp_path(
            "w1_blank",
            r#"default_workdir = "/tmp/ws"
claude_model = "   "
append_system_prompt = ""
"#,
        );
        let cfg = Config::load(&p).expect("空白视同未设置");
        assert_eq!(cfg.claude_model, None);
        assert_eq!(cfg.append_system_prompt, None);
        cleanup(&p);

        // fallback 单独设置 → 启动期报错。
        let p = tmp_path(
            "w1_fb_only",
            "default_workdir = \"/tmp/ws\"\nclaude_fallback_model = \"haiku\"\n",
        );
        assert!(Config::load(&p).is_err(), "fallback 须与主模型同时设置");
        cleanup(&p);

        // mcp_config_path：合法文件（顶层 mcpServers 对象）通过；缺失/坏 JSON/
        // 缺 mcpServers 启动期报错。
        let dir = std::env::temp_dir();
        let good = dir.join(format!("imagent_mcp_good_{}.json", std::process::id()));
        std::fs::write(&good, r#"{"mcpServers":{"fetch":{"command":"uvx"}}}"#).unwrap();
        let p = tmp_path(
            "w1_mcp_ok",
            &format!(
                "default_workdir = \"/tmp/ws\"\nmcp_config_path = {:?}\n",
                good.display()
            ),
        );
        let cfg = Config::load(&p).expect("合法 mcp 配置应通过");
        assert_eq!(cfg.mcp_config_path.as_deref(), Some(good.as_path()));
        cleanup(&p);
        let _ = std::fs::remove_file(&good);

        let missing = dir.join("imagent_mcp_definitely_missing.json");
        let p = tmp_path(
            "w1_mcp_missing",
            &format!(
                "default_workdir = \"/tmp/ws\"\nmcp_config_path = {:?}\n",
                missing.display()
            ),
        );
        assert!(Config::load(&p).is_err(), "文件不存在应报错");
        cleanup(&p);

        let bad = dir.join(format!("imagent_mcp_bad_{}.json", std::process::id()));
        std::fs::write(&bad, r#"{"mcpServers": "not-an-object"}"#).unwrap();
        let p = tmp_path(
            "w1_mcp_bad",
            &format!(
                "default_workdir = \"/tmp/ws\"\nmcp_config_path = {:?}\n",
                bad.display()
            ),
        );
        assert!(Config::load(&p).is_err(), "mcpServers 非对象应报错");
        cleanup(&p);
        let _ = std::fs::remove_file(&bad);
    }

    /// P6-8：工作目录安全校验——过宽位置拒绝、正常项目目录放行。
    #[test]
    fn validate_workdir_rejects_broad() {
        // 相对路径 / 不存在。
        assert!(validate_workdir(Path::new("relative/x")).is_err());
        assert!(validate_workdir(Path::new("/definitely/not/exist")).is_err());
        // 系统根级目录（canonicalize 归一后命中黑名单；/tmp 在 macOS 归一为
        // /private/tmp，仍应被拒——用真实存在的系统目录探测）。
        for broad in ["/usr", "/etc", "/Library", "/System"] {
            assert!(
                validate_workdir(Path::new(broad)).is_err(),
                "{broad} 应被拒绝"
            );
        }
        // home 根拒绝；home 下的项目子目录放行。
        let home = dirs::home_dir().expect("home");
        assert!(validate_workdir(&home).is_err(), "home 根应被拒绝");
        let proj = home.join("Work"); // 测试机环境存在；不存在则跳过该断言
        if proj.is_dir() {
            assert!(validate_workdir(&proj).is_ok(), "{proj:?} 应放行");
        }
    }
    /// H3（code-review v8）：message_max_len < 4 启动期拒绝。
    #[test]
    fn message_max_len_min_bound() {
        let p = tmp_path(
            "cfg_msglen_bad",
            "default_workdir = \"/tmp/ws\"\nmessage_max_len = 3\n",
        );
        assert!(Config::load(&p).is_err(), "<4 应拒启");
        cleanup(&p);
        let p2 = tmp_path(
            "cfg_msglen_ok",
            "default_workdir = \"/tmp/ws\"\nmessage_max_len = 4\n",
        );
        assert!(Config::load(&p2).is_ok(), "4 应通过");
        cleanup(&p2);
    }

    /// v1.31 [[delegate]]：合法配置解析 + 安全缺省（只读三件套 / 600s 预算）。
    #[test]
    fn delegate_entry_defaults_and_parse() {
        let p = tmp_path(
            "cfg_delegate_ok",
            r#"default_workdir = "/tmp/ws"
[[delegate]]
name = "review"
agent = "codex"
"#,
        );
        let cfg = Config::load(&p).expect("合法配置应通过");
        assert_eq!(cfg.delegates.len(), 1);
        let d = &cfg.delegates[0];
        assert_eq!(d.name, "review");
        assert_eq!(d.agent, "codex");
        assert_eq!(
            d.allowed_tools,
            vec!["Read".to_string(), "Grep".to_string(), "Glob".to_string()],
            "缺省工具面 = 只读三件套"
        );
        assert_eq!(d.timeout_secs, 600, "缺省预算 10 分钟");
        assert!(d.model.is_none());
        cleanup(&p);
    }

    /// v1.31：非法 [[delegate]]（重名 / 非法后端 / 超时越界 / 空名）逐项拒启。
    #[test]
    fn delegate_entry_validation_rejects() {
        let cases: &[(&str, &str, &str)] = &[
            (
                "dup_name",
                "name 重复",
                r#"
[[delegate]]
name = "a"
agent = "codex"
[[delegate]]
name = "a"
agent = "gemini"
"#,
            ),
            (
                "bad_agent",
                "ACP 系后端",
                r#"
[[delegate]]
name = "a"
agent = "acp"
"#,
            ),
            (
                "timeout_zero",
                "预算为 0",
                r#"
[[delegate]]
name = "a"
agent = "codex"
timeout_secs = 0
"#,
            ),
            (
                "timeout_over",
                "预算超上限",
                r#"
[[delegate]]
name = "a"
agent = "codex"
timeout_secs = 3601
"#,
            ),
            (
                "blank_name",
                "空白名",
                r#"
[[delegate]]
name = "  "
agent = "codex"
"#,
            ),
        ];
        for (tag, why, body) in cases {
            let p = tmp_path(
                &format!("cfg_delegate_bad_{tag}"),
                &format!("default_workdir = \"/tmp/ws\"\n{body}"),
            );
            assert!(Config::load(&p).is_err(), "{why} 应拒启（{tag}）");
            cleanup(&p);
        }
    }

    /// v1.32 agent_sandbox：缺省 auto；三档解析；未知值拒启；extra_write 相对
    /// 路径被过滤（warn）、绝对路径保留。
    #[test]
    fn agent_sandbox_config_parse_and_validate() {
        let p = tmp_path("cfg_sandbox_default", "default_workdir = \"/tmp/ws\"\n");
        let cfg = Config::load(&p).expect("缺省应通过");
        assert_eq!(cfg.agent_sandbox, "auto", "安全缺省 auto");
        assert_eq!(cfg.sandbox_tier(), crate::sandbox::SandboxTier::Auto);
        cleanup(&p);

        for (raw, tier) in [
            ("strict", crate::sandbox::SandboxTier::Strict),
            ("off", crate::sandbox::SandboxTier::Off),
        ] {
            let p = tmp_path(
                &format!("cfg_sandbox_{raw}"),
                &format!("default_workdir = \"/tmp/ws\"\nagent_sandbox = \"{raw}\"\n"),
            );
            assert_eq!(Config::load(&p).expect("合法档位").sandbox_tier(), tier);
            cleanup(&p);
        }

        let p = tmp_path(
            "cfg_sandbox_bad",
            "default_workdir = \"/tmp/ws\"\nagent_sandbox = \"on\"\n",
        );
        assert!(Config::load(&p).is_err(), "未知档位应拒启");
        cleanup(&p);

        let p = tmp_path(
            "cfg_sandbox_extra",
            "default_workdir = \"/tmp/ws\"\nagent_sandbox = \"strict\"\nagent_sandbox_extra_write = [\"/tmp\", \"relative/x\"]\n",
        );
        let cfg = Config::load(&p).expect("应通过");
        assert_eq!(
            cfg.agent_sandbox_extra_write,
            vec![PathBuf::from("/tmp")],
            "相对路径被过滤，绝对路径保留"
        );
        cleanup(&p);
    }

    /// 模型菜单官方回退列表（per-backend 化）：缺省两后端各自缺省；新表形态
    /// 覆盖；**旧单列表形态兼容**（映射到 claude、codex 取缺省）；空列表语义
    /// （= 该后端不下发 models 段，SPA 回退内置）在新旧形态下均保留。
    #[test]
    fn official_models_default_and_override() {
        let p = tmp_path(
            "cfg_official_models_default",
            "default_workdir = \"/tmp/ws\"\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(
            cfg.official_models,
            OfficialModels {
                claude: vec![
                    "sonnet".to_string(),
                    "opus".to_string(),
                    "haiku".to_string()
                ],
                codex: vec!["gpt-5-codex".to_string(), "gpt-5.1-codex-mini".to_string()],
            },
            "缺省：claude 官方别名三件套 + codex 官方 id 两件"
        );
        cleanup(&p);

        // 新表形态：per-backend 覆盖。
        let p = tmp_path(
            "cfg_official_models_override",
            "default_workdir = \"/tmp/ws\"\n[official_models]\nclaude = [\"glm-4.6\"]\ncodex = [\"gpt-5.1\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(
            cfg.official_models,
            OfficialModels {
                claude: vec!["glm-4.6".to_string()],
                codex: vec!["gpt-5.1".to_string()],
            }
        );
        cleanup(&p);

        // 旧单列表形态（存量部署零迁移）：整体映射到 claude，codex 取缺省。
        let p = tmp_path(
            "cfg_official_models_legacy",
            "default_workdir = \"/tmp/ws\"\nofficial_models = [\"glm-4.6\", \"glm-4.5-air\"]\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert_eq!(
            cfg.official_models,
            OfficialModels {
                claude: vec!["glm-4.6".to_string(), "glm-4.5-air".to_string()],
                codex: default_codex_models(),
            },
            "旧单列表映射到 claude（历史消费面只有 claude 系菜单）"
        );
        cleanup(&p);

        // 空列表：旧形态空数组 → claude 空（不下发）+ codex 缺省；
        // 新形态显式空子键 → 该后端空、另一后端不受影响。
        let p = tmp_path(
            "cfg_official_models_empty",
            "default_workdir = \"/tmp/ws\"\nofficial_models = []\n",
        );
        let cfg = Config::load(&p).expect("空列表合法（不下发）");
        assert!(cfg.official_models.claude.is_empty());
        assert_eq!(cfg.official_models.codex, default_codex_models());
        cleanup(&p);

        let p = tmp_path(
            "cfg_official_models_map_empty_claude",
            "default_workdir = \"/tmp/ws\"\n[official_models]\nclaude = []\n",
        );
        let cfg = Config::load(&p).expect("parse");
        assert!(cfg.official_models.claude.is_empty(), "显式空 = 不下发");
        assert_eq!(
            cfg.official_models.codex,
            default_codex_models(),
            "缺席子键取缺省"
        );
        cleanup(&p);
    }
}
