//! [`AcpBackend`]：基于 ACP 协议（JSON-RPC over stdio）的 agent 执行器。
//!
//! 与 [`crate::ClaudeBackend`]（CLI 模式 `claude -p`）同 `impl Backend`，内部换用 ACP
//! 协议：imagent 作 Client，spawn ACP agent 作 Agent 子进程，通过 stdin/stdout
//! 的 JSON-RPC 通信。两种装配（T9，v13 产品批 #1——ACP 是协议不是单 agent，
//! gemini-cli / opencode / cursor 等均有（或有）ACP 适配器）：
//!
//! - `agent = "claude-acp"`：默认 spawn `claude-agent-acp`（可被环境变量
//!   `IMAGENT_ACP_COMMAND` 或 config `acp_command` 覆盖），本机会话存储走
//!   `~/.claude`（[`ClaudeStorage`]）——行为与本 crate 历史版本一致；
//! - `agent = "acp"`：接入**任意** ACP agent——启动命令来自 config `acp_command`
//!   （必填，config 层校验），零 claude 存储假设（[`NoStorage`]：不做幽灵会话
//!   预检、不参与 /resume 本机扫描与 /export）。审批闭环（`request_permission`
//!   → IM 审批卡）随协议自动覆盖。
//!
//! ## 协议映射
//!
//! - `initialize` → 协商版本/能力（crate 内部 transport 自动驱动）。
//! - `session/new`（`session=None`）/ `session/load`（`session=Some`）→ 拿到/续接
//!   `sessionId`，`cwd` 锁定为调用方传入的 `workdir`（绝对路径）。
//! - `session/prompt` → 触发一个 turn，期间 Agent 通过 `session/update` 通知流式推送
//!   文本/工具调用/工具结果，本 backend 转成 [`AgentChunk`] 推入 chunks 通道。
//! - `session/request_permission` → Agent 反向调用 Client 请求工具权限，本 backend 按
//!   [`PermissionMode`] 自动响应；Ask 档经注入的 [`ImPermissionHook`]（B3）把审批卡
//!   发进 IM 等用户 y/n，超时 deny（与 claude-cli 的 MCP 闭环同一 PermissionRouter
//!   通道）。审批等待经 SDK 的 `cx.spawn` 移出 dispatch loop（P2-13）——回调内联
//!   await 最长 900s 会把流式通知与后续请求全部积压在连接上。
//!
//! ## 连接模型（B2 / roadmap P5-14：per-conv 长驻连接）
//!
//! 每个 conv（IM 会话）一条独立长驻连接（spawn 一个 `claude-agent-acp` 子进程），
//! 惰性建立（首次 run 时）、空闲 [`CONN_IDLE_RECYCLE`] 回收、并发上限
//! [`MAX_CONCURRENT_CONNS`]（超限拒绝并回可读错误）。单会话的超时 cancel /
//! LoadSession 失败只杀**该会话的**连接（旧实现全局单连接 + 串行主循环，A 的长任务
//! 让 B 排队烧 agent_timeout，A 的 cancel 殃及所有会话——P5-14）。
//!
//! ## 子进程收割（(code-review v14) P2 曾为已知限制，SDK 2.2.0 起解除）
//!
//! connection drop 时 SDK 的 `ChildGuard` 会 SIGKILL **整棵进程组**：agent-client-
//! protocol 2.2.0 起 `spawn_process` 在 Unix 上显式 `process_group(0)`（子进程自
//! 成组长——注释点名正是为覆盖 `npx → node`、`uvx → python` 这类包装器孙进程，
//! 即本仓的 `claude-agent-acp(node) → claude CLI → MCP/Bash` 子树），`ChildGuard::
//! terminate` 经 rustix `kill_process_group` 收割全组（ESRCH 视为已退出，回退单
//! pid kill 兜底）。1.0.1 时代「只杀直接子进程、孙进程存活为孤儿」的限制随升级
//! 消除——本仓生产路径 `connect_with(ConnectionTo)` 恰是 SDK 文档声明的「装进程
//! 组 guard」路径。（v14 记档背景与当时不可得的证据：spawn 封闭无注入点、Child
//! 句柄不外露、async-process 无 process_group API——上游已从根上解决。）
//!
//! [`AgentChunk`]: imagent_core::AgentChunk

use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use agent_client_protocol::schema::v1::{
    ContentBlock, InitializeRequest, LoadSessionRequest, NewSessionRequest, PermissionOption,
    PermissionOptionId, PermissionOptionKind, PlanEntryStatus, PromptRequest,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, SessionNotification, SessionUpdate, StopReason, TextContent,
};
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::{AcpAgent, Client, ConnectionTo};
use async_trait::async_trait;
use imagent_core::{
    AgentChunk, Backend, CoreError, ImPermissionAsk, ImPermissionHook, LocalSession,
    PermissionCapability, PermissionMode, Result, RoundContext, RunOutcome, SessionId, TodoItem,
    TodoStatus, UsageStats,
};
use parking_lot::RwLock;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

/// ACP backend（claude-acp 装配）的固定名称。
const NAME: &str = "claude-acp";

/// T9：泛化 ACP backend（`agent = "acp"` 装配）的固定名称。
const GENERIC_NAME: &str = "acp";

/// 默认 spawn 的 agent 命令（PATH 可见的 `claude-agent-acp`）。
const DEFAULT_AGENT_CMD: &str = "claude-agent-acp";

/// 代理族键（HTTP_PROXY…NO_PROXY 及小写共 8 键）：`sanitized_agent_command`
/// 消毒时**同门同命**（[`imagent_core::agent_process::AGENT_RUNTIME_ENV`]
/// v1.22 文档明文契约——族内任一键值未过 [`imagent_core::agent_process::env_value_safe`]
/// 即整族跳过，杜绝「有代理无排除」半注入态把回环流量强推进代理）。清单须与
/// AGENT_RUNTIME_ENV 的代理段一致，由测试
/// `proxy_family_all_safe_injects_and_keys_pinned` 的漂移钉看护。
const PROXY_FAMILY_KEYS: [&str; 8] = [
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "no_proxy",
];

/// T9（v13 产品批 #1）：ACP 后端的本机存储适配——claude 特有的会话存储假设
/// 从协议实现中隔离（crate 内部抽象，不进 core）。
///
/// 此前 ghost 会话预检与 /resume 本机扫描直接调 `crate::sessions`（扫
/// `~/.claude/projects`），对非 claude 的 ACP agent 是错误假设：其 session id
/// 在 `~/.claude` 里必然不存在——续接会被误判为幽灵会话、每轮弃用续接开新
/// 会话。claude-acp 装配挂 [`ClaudeStorage`]（行为与抽取前一致），泛化装配
/// （`agent = "acp"`）挂 [`NoStorage`]（全空 = 不预检、不扫描、不导出）。
trait AcpStorage: Send + Sync {
    /// 续接前预检 session 是否真实存在（防幽灵会话）；false = 视为幽灵
    /// （弃用续接、降级 NewSession）。无本机存储概念的实现恒 true（直接续接，
    /// 幽灵判定交回 agent 自身的 session/load 失败语义）。
    fn session_exists(&self, workdir: &Path, session_id: &str) -> bool;
    /// /resume 的本机会话列表（💻 段数据源）；空 = 该 agent 无本机扫描概念。
    fn list_local_sessions(&self, workdir: &Path) -> Vec<LocalSession>;
    /// W4-2 /export 的会话转录导出；None = 无本机可读存储。
    fn export_session_markdown(&self, workdir: &Path, session_id: &str) -> Option<String>;
}

/// claude-acp 的存储适配：`~/.claude/projects` 布局（与 claude-cli 的 --resume
/// 同一存储）。
struct ClaudeStorage;

impl AcpStorage for ClaudeStorage {
    fn session_exists(&self, workdir: &Path, session_id: &str) -> bool {
        crate::sessions::session_exists(workdir, session_id)
    }

    fn list_local_sessions(&self, workdir: &Path) -> Vec<LocalSession> {
        crate::sessions::scan_for_backend(workdir)
    }

    fn export_session_markdown(&self, workdir: &Path, session_id: &str) -> Option<String> {
        crate::sessions::export_session_md(workdir, session_id)
    }
}

/// 泛化 ACP agent（`agent = "acp"`）的空适配：无本机会话存储概念——不预检
/// （续接直接发 session/load，成败由 agent 自身回答）、不参与 /resume 本机
/// 扫描与 /export（/resume 自动退化为纯 IM 历史）。
struct NoStorage;

impl AcpStorage for NoStorage {
    fn session_exists(&self, _workdir: &Path, _session_id: &str) -> bool {
        true
    }

    fn list_local_sessions(&self, _workdir: &Path) -> Vec<LocalSession> {
        Vec::new()
    }

    fn export_session_markdown(&self, _workdir: &Path, _session_id: &str) -> Option<String> {
        None
    }
}

/// B2/P5-14：per-conv 连接的并发上限（= 同时存活的 claude-agent-acp 子进程数）。
/// 超限直接拒绝（回可读错误）而非排队——排队会把排队时长烧进 agent_timeout
/// （正是 P5-14 要修的问题），拒绝让用户侧显式重试/减少并发。
/// cost 基线 map 上限（v1.18 review：超限整体清空，防长生命周期泄漏）。
const COST_BASELINE_CAP: usize = 512;

const MAX_CONCURRENT_CONNS: usize = 8;

/// B2/P5-14：连接空闲回收时长：该 conv 的连接在此窗口内没有任何新 prompt，则断开
/// 连接（子进程由 ChildGuard kill）、从 map 移除。防低频会话长期占用子进程名额
/// （泄漏回收保底；shutdown 时 [`AcpBackend::shutdown`] 全量清理）。
const CONN_IDLE_RECYCLE: std::time::Duration = std::time::Duration::from_secs(600);

/// ACP 长驻子进程 Backend（ACP/JSON-RPC）。
///
/// 持有共享的 [`PermissionMode`] 句柄（与 [`crate::ClaudeBackend`] 一致，支持 SIGHUP
/// 热重载）。连接按 conv 惰性建立、长驻复用（见模块级「连接模型」）。两种装配
/// 见模块级文档（T9）：claude-acp（默认命令 + [`ClaudeStorage`]）/ 泛化 acp
/// （[`AcpBackend::with_agent_command`] + [`NoStorage`]）。
pub struct AcpBackend {
    permission_mode: Arc<RwLock<PermissionMode>>,
    /// B3：dispatcher 注入的 IM 审批闭环回调（run() 启动时注入一次；None =
    /// 未注入（独立使用/测试），Ask 档 fail-closed）。
    hook: RwLock<Option<ImPermissionHook>>,
    /// W2-4：运行时模型——spawn 子进程时以 `ANTHROPIC_MODEL`
    /// 前导 env 注入（`AcpAgent::from_str` 支持 NAME=value 前导语法）。
    /// v1.38：实例默认基准（config 注入/SIGHUP 重置）；会话级 /model 覆盖经
    /// RoundContext.model 优先（仅作用于新建连接，既有连接不追改），本字段
    /// 只承担未覆盖会话的兜底。
    model: RwLock<Option<String>>,
    /// B2/P5-14：conv_id → 长驻连接 map（惰性建立；task 退出时自摘除）。
    conns: Arc<Mutex<HashMap<String, Arc<LongLivedAcp>>>>,
    /// v1.18 review（agent-1 #6）：cost 基线 **backend 级** per-session map
    ///（sid → 上次轮末累计 cost）。此前基线挂在连接上，空闲回收（缺省 600s）
    /// 重建连接即丢——下一轮走「无基线→记整段累计」分支，把会话累计全额记
    /// 成单轮成本，叠加进 per-sender 24h 滚动预算（W4-1），可误触发预算拒绝。
    /// 进程生命周期内存活；上限 [`COST_BASELINE_CAP`] 防泄漏（超限整体清空，
    /// 代价是下轮各会话保守记整段一次）。
    cost_baselines: Arc<Mutex<HashMap<String, f64>>>,
    /// 并发连接上限（默认 [`MAX_CONCURRENT_CONNS`]；`with_conn_limits` 可配）。
    /// W2-4：经 main 从 config（`acp_max_connections`）注入。
    max_conns: usize,
    /// 连接空闲回收时长（默认 [`CONN_IDLE_RECYCLE`]；`with_conn_limits` 可配）。
    /// W2-4：经 main 从 config（`acp_idle_recycle_secs`）注入。
    conn_idle_recycle: std::time::Duration,
    /// T9：backend 名（错误前缀 / `Backend::name`）——claude-acp 装配为
    /// [`NAME`]，泛化装配（`with_agent_command`）为 [`GENERIC_NAME`]。
    name: &'static str,
    /// T9：本机存储适配（幽灵会话预检 / /resume 本机扫描 / /export）。
    /// claude-acp = [`ClaudeStorage`]（~/.claude），泛化 = [`NoStorage`]。
    storage: Arc<dyn AcpStorage>,
    /// T9：config `acp_command` 的启动命令覆盖（泛化装配必填、claude-acp 可选
    /// 覆盖默认命令）。命令选择优先级：本字段 > `IMAGENT_ACP_COMMAND` >
    /// [`DEFAULT_AGENT_CMD`]（见 [`AcpBackend::agent_command`]）。
    command: Option<String>,
    /// 测试专用：mock transport 工厂（in-process 假 agent，替代 spawn 子进程）。
    #[cfg(test)]
    mock_factory: Option<Arc<dyn Fn() -> agent_client_protocol::Channel + Send + Sync>>,
}

impl AcpBackend {
    /// 默认构造（`PermissionMode::Off`——ACP 侧 Off = 自动放行 agent 的权限
    /// 请求；与 CLI 侧 Off（不挂审批通道、headless 自拒）殊途且风险更高，见
    /// [`permission_outcome`] 的语义说明）。
    pub fn new() -> Self {
        Self::claude_default(Arc::new(RwLock::new(PermissionMode::Off)))
    }

    /// builder 风格配置连接上限/空闲回收时长（默认 [`MAX_CONCURRENT_CONNS`] /
    /// [`CONN_IDLE_RECYCLE`]）。core 构造方不动，后续接 config 后由此注入。
    pub fn with_conn_limits(
        mut self,
        max_conns: usize,
        conn_idle_recycle: std::time::Duration,
    ) -> Self {
        self.max_conns = max_conns;
        self.conn_idle_recycle = conn_idle_recycle;
        self
    }

    /// T9（ACP 泛化）：以任意 ACP agent 命令构造——name 报 [`GENERIC_NAME`]
    ///（`"acp"`）、挂 [`NoStorage`]（无 ~/.claude 假设：不预检 / 不本机扫描 /
    /// 不导出）、启动命令取 `command`（来自 config `acp_command`，main 装配，
    /// config 层已校验必填）。与 `with_conn_limits` 同为 builder，可链式调用。
    pub fn with_agent_command(mut self, command: String) -> Self {
        self.name = GENERIC_NAME;
        self.storage = Arc::new(NoStorage);
        self.command = Some(command);
        self
    }

    /// 用指定权限模式构造。
    pub fn with_permission_mode(mode: PermissionMode) -> Self {
        Self::claude_default(Arc::new(RwLock::new(mode)))
    }

    /// 用外部共享句柄构造——与 `Dispatcher` 共享同一 `Arc<RwLock<PermissionMode>>`，
    /// 使 SIGHUP 热重载对 backend 即时生效（每次 `run` 取最新值）。
    pub fn with_permission_mode_shared(mode: Arc<RwLock<PermissionMode>>) -> Self {
        Self::claude_default(mode)
    }

    /// claude-acp 缺省装配（三个 pub 构造共用，防字段漂移）：name =
    /// [`NAME`]、[`ClaudeStorage`] 存储、无 config 命令覆盖（走
    /// `IMAGENT_ACP_COMMAND` / 默认命令兜底）。
    fn claude_default(permission_mode: Arc<RwLock<PermissionMode>>) -> Self {
        Self {
            permission_mode,
            hook: RwLock::new(None),
            model: RwLock::new(None),
            conns: Arc::new(Mutex::new(HashMap::new())),
            cost_baselines: Arc::new(Mutex::new(HashMap::new())),
            max_conns: MAX_CONCURRENT_CONNS,
            conn_idle_recycle: CONN_IDLE_RECYCLE,
            name: NAME,
            storage: Arc::new(ClaudeStorage),
            command: None,
            #[cfg(test)]
            mock_factory: None,
        }
    }

    /// 测试专用：注入 mock transport 工厂（每个新建连接调用一次）。
    #[cfg(test)]
    fn with_mock_factory(
        mut self,
        f: Arc<dyn Fn() -> agent_client_protocol::Channel + Send + Sync>,
    ) -> Self {
        self.mock_factory = Some(f);
        self
    }

    /// 解析要 spawn 的 agent 命令字符串（T9 后为实例方法）。
    ///
    /// 优先级：config `acp_command`（[`Self::with_agent_command`] 注入，泛化
    /// 装配必填）> 环境变量 `IMAGENT_ACP_COMMAND`（便于切版本/加参数，保持
    /// 兼容）> [`DEFAULT_AGENT_CMD`]。支持 shell 风格拆分（由 crate 的
    /// `AcpAgent::from_str` 处理）。
    fn agent_command(&self) -> String {
        if let Some(cmd) = &self.command {
            return cmd.clone();
        }
        std::env::var("IMAGENT_ACP_COMMAND").unwrap_or_else(|_| DEFAULT_AGENT_CMD.into())
    }

    /// B2/P5-14：取（或启动）该 conv 的长驻连接。存活（prompt_tx 未关闭）则复用；
    /// 僵尸条目顺手清理；新建受 [`MAX_CONCURRENT_CONNS`] 上限约束（超限拒绝）。
    /// `model` 为本轮解析的模型（ctx.model 优先 → 实例默认回退，run 入口已并
    /// 合）；仅作用于**新建**连接的 ANTHROPIC_MODEL env，既有连接不追改。
    async fn long_lived(&self, conv: &str, model: Option<String>) -> Result<Arc<LongLivedAcp>> {
        let mut g = self.conns.lock().await;
        // 顺手清理僵尸条目（task 已退出的连接），让上限计数只算活连接。
        g.retain(|_, v| !v.prompt_tx.is_closed());
        if let Some(ll) = g.get(conv) {
            return Ok(ll.clone());
        }
        if g.len() >= self.max_conns {
            return Err(CoreError::Backend(
                self.name,
                format!(
                    "ACP 并发连接已达上限 {}（每会话一条长驻子进程连接），\
                     本会话请求被拒绝；请减少并发会话，或等待空闲连接回收（约 {} 分钟）\
                     后重试",
                    self.max_conns,
                    self.conn_idle_recycle.as_secs() / 60
                ),
            ));
        }
        let hook = self.hook.read().clone();
        let idle = self.conn_idle_recycle;
        let ll = match self.spawn_transport(model).await? {
            // 存储适配随 transport 选型：真机用 backend 的 per-agent 存储
            //（claude-acp = ClaudeStorage 扫 ~/.claude；泛化 acp = NoStorage
            // 不预检）；mock 通道的会话语义由测试自定义（sid 不必真实存在），
            // 挂 NoStorage 跳过预检。
            Transport::Real(agent) => LongLivedAcp::spawn(
                agent,
                Arc::clone(&self.permission_mode),
                hook,
                conv.to_string(),
                Arc::clone(&self.conns),
                Arc::clone(&self.cost_baselines),
                idle,
                self.name,
                Arc::clone(&self.storage),
            )?,
            #[cfg(test)]
            Transport::Mock(ch) => LongLivedAcp::spawn(
                ch,
                Arc::clone(&self.permission_mode),
                hook,
                conv.to_string(),
                Arc::clone(&self.conns),
                Arc::clone(&self.cost_baselines),
                idle,
                self.name,
                Arc::new(NoStorage),
            )?,
        };
        g.insert(conv.to_string(), ll.clone());
        Ok(ll)
    }

    /// 防御性清理：若 map 中该 conv 的条目与 `ll` 是**同一连接**（same_channel），
    /// 则显式移除。正常情况下 task 退出时会自摘除，且 insert 与 task spawn 同在
    /// `long_lived` 的锁临界区内（自摘除必然发生在 insert 之后），「task 先退出、
    /// insert 后到」的窗口理论上不存在——但自摘除依赖 task 侧逻辑跑到收尾，此方法
    /// 供 run 的 send-Err 重试路径兜底：确证旧连接已死时立刻让出名额，不等下一轮
    /// `long_lived` 的 retain。
    async fn remove_conn_if_same(&self, conv: &str, ll: &Arc<LongLivedAcp>) {
        let mut g = self.conns.lock().await;
        if g.get(conv)
            .is_some_and(|cur| cur.prompt_tx.same_channel(&ll.prompt_tx))
        {
            g.remove(conv);
        }
    }

    /// 建立 transport：真机走 `AcpAgent`（spawn claude-agent-acp 子进程），测试可注入。
    ///
    /// M2（code-review v8，已评估未修）：SDK 内部读子进程 stdout 用无上限
    /// `lines()`、stderr 连接生命周期内无上限累积——CLI 路径的单行 8MB/stderr
    /// 64KB 双层上限在 ACP 不生效（「cat 大文件」类超长流 OOM 面）。SDK 无
    /// 传输层注入点（`SchemaMcpServer` 是命令 spec），修复需 (a) 中继进程封装
    /// 或 (b) 上游 PR——记 follow-up（docs/CODE_REVIEW_v8 §M2），当前接受该
    /// 限制（ACP 非主链路，claude-cli 已有完整上限）。
    /// in-process mock（见 [`Self::with_mock_factory`]）。W2-4：设置了运行时模型时，
    /// 命令串前导注入 `ANTHROPIC_MODEL=<model>` env（`AcpAgent::from_str` 的
    /// NAME=value 前导语法；子进程内 claude CLI 读取该 env）。v1.38：model 由
    /// run 入口解析传入（ctx.model 优先 → 实例默认回退——None 时此处再读实例，
    /// 兼容测试直调 long_lived 的路径）。
    async fn spawn_transport(&self, model: Option<String>) -> Result<Transport> {
        #[cfg(test)]
        if let Some(f) = &self.mock_factory {
            return Ok(Transport::Mock(f()));
        }
        let cmd = self.sanitized_agent_command(model.or_else(|| self.model.read().clone()));
        let agent = AcpAgent::from_str(&cmd)
            .map_err(|e| CoreError::Backend(self.name, format!("解析 agent 命令失败: {e}")))?;
        Ok(Transport::Real(agent))
    }

    /// H2（code-review v8）：S-2 env 消毒对齐——SDK 的 `spawn_process` 只做
    /// `cmd.env()` 增量、**无 env_clear**，ACP 子进程（及它内部再 spawn 的
    /// claude CLI）会继承部署环境全部变量（DATABASE_URL / CI secret / 其它
    /// token），可经 `Bash env` 或 `/proc/self/environ` 读走回传 IM。
    ///
    /// 修法：命令前导 `/usr/bin/env -i NAME=value …`——`env` 作为被 exec 程序
    /// （SDK `from_str` 走 shell_words::split 后直接 exec argv），`-i` 清空环境
    /// 后仅注入白名单（对齐 CLI 路径 [`imagent_core::backend_common::ALWAYS_PASSTHROUGH_ENV`]
    /// 以及凭据键——claude 三键 + gemini 两键）。值含空白/引号/元字符时跳过
    /// 该键（赋值经 shell_words 再切分会破形；白名单键的常规值——路径/键/
    /// locale——均无此类字符）。
    /// 自定义 `IMAGENT_ACP_COMMAND` / config `acp_command` 同样经此消毒（需要
    /// 额外 env 的场景可在命令里自带 `env NAME=value` 前缀）。
    fn sanitized_agent_command(&self, model: Option<String>) -> String {
        let base = self.agent_command();
        let mut assignments: Vec<String> = Vec::new();
        // v1.18 迭代：基础运行时白名单与值校验改用 core 共享定义（与 CLI 路径
        // spawn_cli_backend 同一事实来源，防单边漂移）；凭据类 key = claude 三键
        // + gemini 两键（本批 gemini ACP：gemini 经 agent = "acp" 泛化装配时，
        // ACP 子进程即 gemini CLI，需 Google 凭据认证）。
        let safe = imagent_core::agent_process::env_value_safe;
        // 代理族 fate-binding 两阶段：族内键的读取与判定先收拢（单键 match
        // 臂内无法定夺——后续族键可能翻案），出循环后统一合流命运。
        let mut family_assignments: Vec<String> = Vec::new();
        let mut family_rejected: Vec<&'static str> = Vec::new();
        for key in imagent_core::agent_process::AGENT_RUNTIME_ENV
            .iter()
            .copied()
            // v1.21 review：补 ANTHROPIC_AUTH_TOKEN——用 auth_token（而非 API
            // key）登录的 Claude 经 env -i 后静默无法认证，错误表现为笼统的
            // 连接失败（CLI 路径 passthrough 同步增补）。
            .chain([
                "ANTHROPIC_API_KEY",
                "ANTHROPIC_BASE_URL",
                "ANTHROPIC_AUTH_TOKEN",
                // gemini（Google）凭据：与 gemini headless 路径的凭据透传清单
                // 同源（crates/gemini/src/backend.rs spawn_cli_backend 仅透传
                // 这两键）——两处键集改动需保持一致（headless 路径零改动，
                // 泛化 acp 装配面在此回填）。
                "GEMINI_API_KEY",
                "GOOGLE_API_KEY",
            ])
        {
            if PROXY_FAMILY_KEYS.contains(&key) {
                match std::env::var(key) {
                    Ok(v) if safe(&v) => family_assignments.push(format!("{key}={v}")),
                    Ok(_v) => family_rejected.push(key),
                    Err(_) => {}
                }
                continue;
            }
            match std::env::var(key) {
                Ok(v) if safe(&v) => assignments.push(format!("{key}={v}")),
                Ok(_v) => tracing::warn!(
                    target: "claude-acp",
                    key,
                    "ACP env 白名单值含非常规字符，跳过注入"
                ),
                Err(_) => {}
            }
        }
        // 代理族命运合流：任一键被拒 → 整族跳过（已收拢的合法赋值一并撤）
        // 并 warn 点名族与被拒者。逐键独立命运的残余风险：含空白 NO_PROXY
        // 手写形态（如 "127.0.0.1, localhost"——host_list_shape 段内禁空白）
        // 被拒而 https_proxy 照注 → 半注入态复发（v1.61.0 修的 ACP 回环
        // gateway 502 同机制）。
        if family_rejected.is_empty() {
            assignments.extend(family_assignments);
        } else {
            tracing::warn!(
                target: "claude-acp",
                rejected = ?family_rejected,
                "ACP env 代理族键值未过消毒，同门同命整族跳过（HTTP_PROXY/HTTPS_PROXY/\
                 ALL_PROXY/NO_PROXY 及小写）——防「有代理无排除」半注入态"
            );
        }
        if let Some(m) = model {
            if safe(&m) {
                assignments.push(format!("ANTHROPIC_MODEL={m}"));
            }
        }
        // R12（code-review v9）：JSON 形态命令（SDK `AcpAgent::from_str` 的
        // spec 分支，自带 command/args/env 字段）不加 /usr/bin/env 前导——
        // env 会把 `{...}` 整体当可执行文件名 exec，spec 分支永远走不通。
        // 需要隔离/注入 env 的 JSON 场景在 spec 的 env 字段内自带（model
        // 同理，spec 形态下忽略运行时 model）。
        if base.trim_start().starts_with('{') {
            return base;
        }
        format!("/usr/bin/env -i {} {base}", assignments.join(" "))
    }

    /// B2：shutdown 全量清理——断开全部 per-conv 连接（map 清空后最后一个 sender
    /// drop → 长驻 task 的 recv 返回 None → connect_with 闭包返回 → connection
    /// drop → SDK ChildGuard SIGKILL 整棵进程组（SDK 2.2.0 起，见模块头「子进程
    /// 收割」）。独立部署（非 dispatcher 注入）时由持有方调用；进程退出路径
    /// 由空闲回收 + OS 清理兜底。
    pub async fn shutdown(&self) {
        let conns: Vec<Arc<LongLivedAcp>> =
            self.conns.lock().await.drain().map(|(_, v)| v).collect();
        drop(conns); // 释放 map 内的 sender 克隆（task 侧 rx 随之关闭）
        info!(target: "claude-acp", "ACP 连接已全量清理（shutdown）");
    }
}

/// Drop 时兜底清理：[`AcpBackend::shutdown`] 尚未被 main/core 侧接线调用（不能改
/// 其他 crate），最后持有方 drop backend 时在此释放全部连接条目——map 内的
/// sender 克隆 drop 后，长驻 task 的 recv 返回 None / 空闲回收超时退出 →
/// connection drop → SDK ChildGuard kill 直接子进程（孙进程限制见模块头）。
///
/// Drop 不是 async：用 `try_lock` 非阻塞拿 map（拿不到说明并发 run 正持锁，
/// 记 warn 放弃——空闲回收 + OS 清理兜底；绝不阻塞/嵌套 runtime）。
impl Drop for AcpBackend {
    fn drop(&mut self) {
        match self.conns.try_lock() {
            Ok(mut g) => {
                let n = g.len();
                g.clear();
                if n > 0 {
                    info!(target: "claude-acp", n, "AcpBackend drop：释放 {n} 条 ACP 连接（shutdown 未被显式调用的兜底）");
                }
            }
            Err(_) => {
                warn!(
                    target: "claude-acp",
                    "AcpBackend drop 时 conns map 被并发持有，跳过兜底清理（空闲回收/OS 清理兜底）；\
                     建议 main 侧显式接线 AcpBackend::shutdown"
                );
            }
        }
    }
}

/// 长驻连接的 transport 来源（真机子进程 / 测试 in-process mock）。
enum Transport {
    Real(AcpAgent),
    #[cfg(test)]
    Mock(agent_client_protocol::Channel),
}

impl Default for AcpBackend {
    fn default() -> Self {
        Self::new()
    }
}

/// turn 期间在 notification handler 与 `run` 主体之间共享的流式状态。
///
/// - `chunks`：core 传入的通道（克隆一份给 handler，handler 直接推 `AgentChunk`）。
/// - `agent_text`：累计 `AgentMessageChunk` 文本——ACP 的 `session/prompt` 响应只带
///   `stop_reason`，最终回复文本必须从流式 `AgentMessageChunk` 累积。
/// - `usage`：W2-4——`UsageUpdate` 通知的**最新**会话水位（used = 轮末最后一次
///   请求的完整上下文规模，替换而非求和），turn 结束时并入 RunOutcome.usage。
/// - `cost_baseline`：P0-2（v1.17 审计）——cost 累计水位记账基线（上次轮末的
///   `(session_id, 累计cost)`）。RunOutcome 落库的是**本轮增量**（累计差，负值
///   钳 0），否则每轮把会话累计当单轮成本记账、run_stats 求和严重虚高（per-
///   sender 日上限失效）。连接重建/进程重启后基线丢失，首轮保守记整段（仅此
///   一轮，旧实现是每轮都虚高）。换会话（--resume 到别处）基线不命中同理。
#[derive(Clone)]
struct StreamState {
    chunks: tokio::sync::mpsc::Sender<AgentChunk>,
    agent_text: Arc<Mutex<String>>,
    /// (code-review v14) P3-b：agent_text 总量帽（16MB，与 CLI 路径 final_text
    /// 同款 [`imagent_core::backend_common::push_text_capped`]）的截断标志。
    agent_text_truncated: Arc<Mutex<bool>>,
    usage: Arc<Mutex<Option<UsageStats>>>,
    cost_baseline: Arc<Mutex<Option<(String, f64)>>>,
}

impl StreamState {
    fn new(chunks: tokio::sync::mpsc::Sender<AgentChunk>) -> Self {
        Self {
            chunks,
            agent_text: Arc::new(Mutex::new(String::new())),
            agent_text_truncated: Arc::new(Mutex::new(false)),
            usage: Arc::new(Mutex::new(None)),
            cost_baseline: Arc::new(Mutex::new(None)),
        }
    }

    /// 累计 usage → 本轮增量 usage（P0-2）。cost 按基线差值；tokens 语义上是
    /// 上下文水位（ACP 不提供每轮 token），保持透传。
    async fn round_delta_usage(&self, sid: &str, cumulative: UsageStats) -> UsageStats {
        let mut bl = self.cost_baseline.lock().await;
        let round_cost = match &*bl {
            Some((bsid, base)) if bsid == sid => {
                cumulative.total_cost_usd.map(|c| (c - base).max(0.0))
            }
            _ => cumulative.total_cost_usd,
        };
        if let Some(c) = cumulative.total_cost_usd {
            *bl = Some((sid.to_string(), c));
        }
        UsageStats {
            total_cost_usd: round_cost,
            ..cumulative
        }
    }
}

/// 长驻 AcpAgent/connection：单 conv 的跨 run 复用（B2/P5-14）。
struct LongLivedAcp {
    prompt_tx: tokio::sync::mpsc::Sender<PromptReq>,
    /// 连接建立/握手失败的最近原因：`connect_with` 的 Err 此前被 `let _ =`
    /// 吞掉且无日志，run() 只能报笼统「长驻 ACP task 无响应」。存此供
    /// run() 在 task 无响应时折叠真实原因。
    connect_error: Arc<Mutex<Option<String>>>,
    _task: tokio::task::JoinHandle<()>,
}

/// `run()` → 长驻 task 的单次 prompt 请求。
struct PromptReq {
    prompt: String,
    session: Option<String>,
    cwd: std::path::PathBuf,
    chunks: tokio::sync::mpsc::Sender<AgentChunk>,
    resp: tokio::sync::oneshot::Sender<Result<RunOutcome>>,
    /// P1-E：cancel 信号——run future drop（dispatch 超时）时 sender drop，
    /// 长驻 task select 检测后 break → 杀**本 conv 的**连接（B2：不再殃及他 conv）。
    cancel: tokio::sync::oneshot::Receiver<()>,
}

impl LongLivedAcp {
    /// task 无响应时折叠真实原因：优先连接建立阶段记录的错误（此前被
    /// `let _ =` 吞掉、只能报笼统「无响应」），否则用调用方给的兜底文案。
    fn dead_reason(&self, fallback: &str) -> String {
        self.connect_error
            .try_lock()
            .ok()
            .and_then(|g| g.clone())
            .unwrap_or_else(|| fallback.to_string())
    }

    /// spawn 单 conv 的长驻 task：`connect_with` 建连接（spawn ACP agent 子进程；
    /// SDK `ChildGuard` 在 connection drop 时 SIGKILL 整棵进程组——SDK 2.2.0 起，
    /// 见模块头「子进程收割」），main_fn 内 loop 接收 prompt 跨 run
    /// 复用同一子进程 + connection。`storage` 为 T9 的 per-agent 本机存储适配
    /// （幽灵会话预检走它），`name` 用于错误前缀。
    ///
    /// 泛型 `T`：真机为 `AcpAgent`（子进程 stdio）；测试为 in-process `Channel`
    /// （假 agent，见 tests）。
    #[allow(clippy::too_many_arguments)] // v1.18 review：cost_baselines 进程级基线句柄入参（参数面随防线增长，聚 struct 收益低）
    fn spawn<T>(
        transport: T,
        perm_mode: Arc<RwLock<PermissionMode>>,
        hook: Option<ImPermissionHook>,
        conv: String,
        conns: Arc<Mutex<HashMap<String, Arc<LongLivedAcp>>>>,
        cost_baselines: Arc<Mutex<HashMap<String, f64>>>,
        idle_recycle: std::time::Duration,
        name: &'static str,
        storage: Arc<dyn AcpStorage>,
    ) -> Result<Arc<LongLivedAcp>>
    where
        T: agent_client_protocol::ConnectTo<Client> + 'static,
    {
        let (prompt_tx, mut prompt_rx) = tokio::sync::mpsc::channel::<PromptReq>(8);
        // 自摘除用：与返回的 LongLivedAcp.prompt_tx 同一 channel（same_channel 比对，
        // 防误删已被重建替代的新条目）。
        let tx_for_cleanup = prompt_tx.clone();
        let current: Arc<Mutex<Option<StreamState>>> = Arc::new(Mutex::new(None));
        let current_for_notif = current.clone();
        let current_for_main = current.clone();
        // P0-2 收尾：cost 基线跨轮共享——此前每轮 StreamState::new 新建，上一轮
        // 末写入的基线随 st 一起销毁，下一轮永远走「无基线→记整段累计」分支，
        // 轮次增量记账从未生效（单测复用同一 st，恰好掩盖了该集成缝隙）。
        // v1.18 review（agent-1 #6）：基线再提升到 **backend 级** per-session
        // map——连接空闲回收重建后仍在，避免「回收后首轮把会话累计全额记进
        // per-sender 24h 预算」的误触发。进程重启后仍按首轮保守记整段。
        let connect_error: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let connect_error_for_task = connect_error.clone();
        let perm_for_handler = perm_mode;
        let conv_for_handler = conv.clone();
        let _task = tokio::spawn(async move {
            let connect_result = Client
                .builder()
                .on_receive_notification(
                    async move |notification: SessionNotification, _cx: ConnectionTo<_>| {
                        // 先 clone StreamState 并立即 drop guard，再跨 await 转发：
                        // forward_update 内部 send 带最长 30s 超时，若持锁跨 await，
                        // 期间主循环（session 建立 / turn 收尾清 current）会在同一
                        // Mutex 上阻塞，极端时互相等。
                        let st = current_for_notif.lock().await.clone();
                        if let Some(st) = st {
                            forward_update(&st, notification.update).await;
                        }
                        Ok(())
                    },
                    agent_client_protocol::on_receive_notification!(),
                )
                .on_receive_request(
                    async move |request: RequestPermissionRequest,
                                responder,
                                cx: ConnectionTo<_>| {
                        // P2-13：审批等待移出 SDK dispatch loop。SDK 源码
                        //（agent-client-protocol jsonrpc.rs「Handlers Must Not
                        // Block」/on_receive_request 的 Ordering 注释）明示：
                        // 回调内联 await 会阻塞该连接的全部后续消息——Ask 档
                        // 的 IM 审批等待（最长 permission_ask_timeout，默认
                        // 900s）期间 session/update 流式通知与后续请求全部
                        // 积压、一轮多审批强制串行。经 SDK 正规逃生门
                        // `cx.spawn` 把「await hook → respond」移入并发任务，
                        // 本回调立即返回（Handled::Yes）。
                        //
                        // 任务持有 responder（owned，随连接存活）与所需状态
                        //（conv / 权限档句柄 / hook 的克隆）——不依赖
                        // StreamState，turn 收尾清 current 不影响审批收尾；
                        // 连接断开时任务随连接销毁（SDK Task 生命周期）。
                        // spawn 失败（连接正在关闭，task_tx 已关）上抛 Err 终
                        // 止——连接已死，无需也无法应答。
                        let conv = conv_for_handler.clone();
                        let perm = Arc::clone(&perm_for_handler);
                        let hook = hook.clone();
                        cx.spawn(async move {
                            // B3：Ask/AutoClaude 档经注入的 IM 审批闭环回调（与
                            // claude-cli 的 MCP → socket → PermissionRouter 同一
                            // 通道）；超时 deny 由 hook 内部
                            //（permission_ask_timeout）兜底。spawn 化后同轮多个
                            // 权限请求并行审批（CLI 路径的 M3 串行取舍不适用
                            // 于 ACP：通知不再陪审批等待）。
                            let outcome = permission_outcome(&request, &conv, &perm, hook.as_ref())
                                .await;
                            responder.respond(RequestPermissionResponse::new(outcome))
                        })?;
                        Ok(())
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_with(transport, |connection: ConnectionTo<_>| async move {
                    // v1.21 review（P1，连接建立看门狗）：initialize 握手此前无任何
                    // 超时——子进程 spawn 成功但对握手永不应答时闭包永久挂起：
                    // connect_error 永不写入、prompt_tx 永久存活、占满 8 个连接
                    // 槽位即全局拒绝服务（用户等满 idle_timeout 拿「无响应」且
                    // 永不自愈）。60s 超时后闭包返回 Err → 连接销毁、槽位释放、
                    // run() 经 dead_reason 拿到真实原因。
                    const CONNECT_HANDSHAKE_TIMEOUT: std::time::Duration =
                        std::time::Duration::from_secs(60);
                    match tokio::time::timeout(
                        CONNECT_HANDSHAKE_TIMEOUT,
                        connection
                            .send_request(InitializeRequest::new(ProtocolVersion::V1))
                            .block_task(),
                    )
                    .await
                    {
                        Ok(res) => {
                            res?;
                        }
                        Err(_) => {
                            return Err(agent_client_protocol::Error::new(
                                -32000,
                                format!(
                                    "acp initialize 握手 {CONNECT_HANDSHAKE_TIMEOUT:?} 无应答（agent 子进程僵死），断开重试"
                                ),
                            ));
                        }
                    }
                    // P5-4：会话选择以 req.session（dispatch 从 store 读出的权威值）为
                    // 准。此前的 per-conv sessions 缓存命中即用、无视 req.session，导致
                    // /new（store 已删映射）后仍续接旧会话、/resume /switch 接管后仍跑
                    // 在旧上下文。这里仅跟踪**连接当前已 load 的 session**（同 sid 连续
                    // 轮次免重复 LoadSession 的纯优化），无 per-conv 状态。
                    let mut loaded: Option<String> = None;
                    // L7（code-review v8）：连接已 load 的 cwd——/cd 切目录后同
                    // session 的下一轮须重发 LoadSession（缓存只比 sid 不比 cwd
                    // 会让新 cwd 不传递，与「已切到 X，下条消息生效」承诺相悖）。
                    let mut loaded_cwd: Option<std::path::PathBuf> = None;
                    // B2/P5-14：每轮用 sleep_until 实现空闲回收——完成一个 turn 后
                    // 重新起算 CONN_IDLE_RECYCLE 窗口，窗口内无新 prompt 则退出
                    //（connection drop → ChildGuard kill 子进程，名额让出）。
                    loop {
                        let deadline = tokio::time::Instant::now() + idle_recycle;
                        let req = tokio::select! {
                            _ = tokio::time::sleep_until(deadline) => {
                                info!(
                                    target: "claude-acp",
                                    idle_secs = idle_recycle.as_secs(),
                                    "连接空闲回收：断开本 conv 的 ACP 连接"
                                );
                                break;
                            }
                            r = prompt_rx.recv() => match r {
                                Some(r) => r,
                                None => break, // 所有 sender drop（shutdown 清理）
                            },
                        };
                        let st = StreamState::new(req.chunks.clone());
                        // 注入 backend 级共享 cost 基线（见 spawn 处注释）：
                        // 预填该会话上次轮末的累计值（无记录 = None，首轮保守
                        // 记整段——与连接重建语义一致）。
                        {
                            let baselines = cost_baselines.lock().await;
                            if let Some(base) = baselines.get(&req.session.clone().unwrap_or_default()) {
                                *st.cost_baseline.lock().await = Some((
                                    req.session.clone().unwrap_or_default(),
                                    *base,
                                ));
                            }
                        }
                        *current_for_main.lock().await = Some(st.clone());
                        let cwd = req.cwd.clone();
                        // 幽灵会话预检（与 CLI 路径 backend.rs:429-442 同源防御）：
                        // 本地不存在的 sid 走 LoadSession 必失败——失败路径回错并
                        // 断连接、不产 SessionStarted，store 里的失效 sid 永不更新，
                        // 该 conv 每条消息重复毒化直到 /new。预检不存在即降级
                        // NewSession，靠下方 SessionStarted 落库替换失效 sid。
                        //（缓存命中分支免预检：能在本连接 load 成功过，agent
                        //  进程内仍持该会话状态。预检经 T9 的 storage 适配：
                        //  ClaudeStorage 扫 ~/.claude；NoStorage 恒 true——泛化
                        //  agent 无本机存储概念，幽灵判定交回 agent 自身 load
                        //  失败语义；mock 传输同挂 NoStorage，测试自定义会话语义。）
                        let want_load = match req.session.clone() {
                            Some(s)
                                if loaded.as_deref() == Some(s.as_str())
                                    && loaded_cwd.as_deref() == Some(cwd.as_path()) =>
                            {
                                Some((s, true))
                            }
                            Some(s) if storage.session_exists(&cwd, &s) => {
                                Some((s, false))
                            }
                            Some(s) => {
                                warn!(
                                    target: "claude-acp",
                                    session_id = %s,
                                    "续接的 session 在 ~/.claude 本地存储不存在（幽灵会话），弃用续接开新会话"
                                );
                                None
                            }
                            None => None,
                        };
                        let sid = match want_load {
                            Some((s, true)) => s,
                            // v1.21 review（P1，会话建立看门狗）：load/new 此前
                            // 裸 await 无超时——dispatch 超时 drop run future 时
                            // cancel oneshot 只 select 在 prompt 阶段，session 建立
                            // 阶段被丢弃后任务若卡死即永久阻塞：连接与子进程泄漏、
                            // 该 conv 每条消息重复「排队→等满 idle_timeout→失败」。
                            // 60s 超时走既有 Err 分支（回真实原因 + 断连自愈）。
                            Some((s, false)) => {
                                const SESSION_SETUP_TIMEOUT: std::time::Duration =
                                    std::time::Duration::from_secs(60);
                                match tokio::time::timeout(
                                    SESSION_SETUP_TIMEOUT,
                                    connection
                                        .send_request(LoadSessionRequest::new(
                                            s.clone(),
                                            cwd.clone(),
                                        ))
                                        .block_task(),
                                )
                                .await
                                {
                                    Ok(Ok(_)) => {
                                        loaded = Some(s.clone());
                                        loaded_cwd = Some(cwd.clone());
                                        s
                                    }
                                    Ok(Err(e)) => {
                                        // 会话续接失败必须把真实原因写回 req.resp——
                                        // 此前 `?` 直接上抛闭包错误，而外层 `let _ =`
                                        // 丢弃 Err 且 resp 从不 send，run 侧只拿到
                                        // 笼统的「长驻 ACP task 无响应」。杀掉本连接
                                        //（会话状态已不可信）但让调用方看到真实错误。
                                        let _ = req.resp.send(Err(CoreError::Backend(
                                            name,
                                            format!("acp load session 失败: {e}"),
                                        )));
                                        break;
                                    }
                                    Err(_) => {
                                        let _ = req.resp.send(Err(CoreError::Backend(
                                            name,
                                            format!(
                                                "acp load session {SESSION_SETUP_TIMEOUT:?} 无应答（agent 子进程僵死），已断开本会话连接"
                                            ),
                                        )));
                                        break;
                                    }
                                }
                            }
                            None => {
                                const SESSION_SETUP_TIMEOUT: std::time::Duration =
                                    std::time::Duration::from_secs(60);
                                match tokio::time::timeout(
                                    SESSION_SETUP_TIMEOUT,
                                    connection
                                        .send_request(NewSessionRequest::new(cwd.clone()))
                                        .block_task(),
                                )
                                .await
                                {
                                    Ok(Ok(resp)) => {
                                        let sid = resp.session_id.to_string();
                                        loaded = Some(sid.clone());
                                        // R9（code-review v9）：NewSession 也更新
                                        // loaded_cwd——只设 sid 会让旧 cwd 残留，
                                        // 空闲窗内 /cd 往返后双比缓存假命中，
                                        // prompt 跑在错误目录。
                                        loaded_cwd = Some(cwd.clone());
                                        sid
                                    }
                                    Ok(Err(e)) => {
                                        let _ = req.resp.send(Err(CoreError::Backend(
                                            name,
                                            format!("acp new session 失败: {e}"),
                                        )));
                                        break;
                                    }
                                    Err(_) => {
                                        let _ = req.resp.send(Err(CoreError::Backend(
                                            name,
                                            format!(
                                                "acp new session {SESSION_SETUP_TIMEOUT:?} 无应答（agent 子进程僵死），已断开本会话连接"
                                            ),
                                        )));
                                        break;
                                    }
                                }
                            }
                        };
                        // P5-5：session 一经建立/续接即通知 dispatch——被 /stop 或超时
                        // 中断的轮次拿不到 RunOutcome，靠它落库续接。
                        // v1.21 review：与 forward_update 同款 30s 超时（通道满 +
                        // 消费方失联时不许永久挂起 turn 主循环）。超时即 sid 不
                        // 落库（崩溃/中断的续接兜底缺失），必须 warn 留痕。
                        if tokio::time::timeout(
                            std::time::Duration::from_secs(30),
                            st.chunks.send(AgentChunk::SessionStarted(sid.clone())),
                        )
                        .await
                        .is_err()
                        {
                            warn!(
                                target: "claude-acp",
                                session_id = %sid,
                                "SessionStarted 推送 30s 超时（通道满/消费方失联），sid 未落库——崩溃续接兜底缺失"
                            );
                        }
                        let blocks = vec![ContentBlock::Text(TextContent::new(req.prompt.clone()))];
                        let prompt_fut = connection
                            .send_request(PromptRequest::new(
                                agent_client_protocol::schema::v1::SessionId::new(sid.clone()),
                                blocks,
                            ))
                            .block_task();
                        tokio::pin!(prompt_fut);
                        // P1-E：run future 被 cancel（dispatch agent_timeout 超时 drop）时，
                        // cancel sender drop → select 命中 cancel 分支 → break 退出
                        // loop → connect_with 闭包返回 → connection drop → SDK
                        // ChildGuard kill 子进程。B2：per-conv 连接，只杀本会话。
                        tokio::select! {
                            res = &mut prompt_fut => match res {
                                Ok(resp) => {
                                    let final_text = st.agent_text.lock().await.clone();
                                    // W2-4：stop_reason（MaxTokens/Refusal 等）
                                    // + usage（UsageUpdate 最新值→P0-2 本轮增量）。
                                    let stop_reason = stop_reason_str(&resp.stop_reason);
                                    let usage = match *st.usage.lock().await {
                                        Some(u) => Some(st.round_delta_usage(&sid, u).await),
                                        None => None,
                                    };
                                    // v1.18 review：轮末新基线回写 backend 级 map
                                    //（连接回收后下轮预填，防整段重复记账触发
                                    // per-sender 预算误拒；超限整体清空防泄漏）。
                                    let baseline_out = st.cost_baseline.lock().await.clone();
                                    if let Some((bsid, base)) = baseline_out {
                                        let mut baselines = cost_baselines.lock().await;
                                        if baselines.len() >= COST_BASELINE_CAP {
                                            baselines.clear();
                                        }
                                        baselines.insert(bsid, base);
                                    }
                                    let _ = st.chunks.send(AgentChunk::Final(final_text.clone())).await;
                                    let _ = req.resp.send(Ok(RunOutcome {
                                        session_id: SessionId(sid),
                                        final_text,
                                        terminal: true,
                                        usage,
                                        stop_reason,
                                        background_incomplete: None,
                                    }));
                                }
                                Err(e) => {
                                    let _ = req.resp.send(Err(CoreError::Backend(
                                        name,
                                        format!("acp prompt 失败: {e}"),
                                    )));
                                    // prompt 失败 = agent 自报会话状态有问题（区别于
                                    // 传输错误）。此前 loaded 原样保留、下一轮跳过
                                    // LoadSession 直怼同一会话，反复失败到空闲回收
                                    // ——与 LoadSession 失败断连的策略不一致。清缓存
                                    // 强制下一轮重 Load（配合幽灵预检，失效则自动
                                    // 降级 NewSession）。
                                    loaded = None;
                                    loaded_cwd = None;
                                }
                            },
                            _ = req.cancel => {
                                let _ = req.resp.send(Err(CoreError::Backend(
                                    name,
                                    "acp prompt 被 cancel（run 超时/drop，已杀本会话连接）".into(),
                                )));
                                break;
                            }
                        }
                        // P5-6：turn 结束即清 current。StreamState 持有 chunks sender 的
                        // 克隆，残留会让 dispatch 的 chunk 循环等不到通道关闭，挂到空闲
                        // 看门狗才退出——此前每轮回复被拖满 agent_idle_timeout。
                        // （cancel 分支 break 跳过此处，但连接随之销毁，sender 一并释放。）
                        *current_for_main.lock().await = None;
                    }
                    Ok(())
                })
                .await;
            if let Err(e) = connect_result {
                // 连接建立失败（claude-agent-acp 未安装 / env 消毒后 PATH 断 /
                // 初始化握手失败）：落日志 + 存原因。排队/后续请求的 resp_tx
                // 随 task 退出被 drop，run() 据 connect_error 报真实原因。
                warn!(target: "claude-acp", error = %e, "ACP 连接建立失败（spawn/握手）");
                *connect_error_for_task.lock().await = Some(format!("ACP 连接建立失败: {e}"));
            }
            // 连接断开（子进程退出/崩溃/空闲回收/cancel）：长驻 task 结束。B2：从
            // map 自摘除（same_channel 防误删已被重建替代的新条目）；prompt_tx 随之
            // 关闭，下次 run() 检测后重建。
            let mut g = conns.lock().await;
            let is_mine = g
                .get(&conv)
                .is_some_and(|cur| cur.prompt_tx.same_channel(&tx_for_cleanup));
            if is_mine {
                g.remove(&conv);
            }
        });
        Ok(Arc::new(LongLivedAcp {
            prompt_tx,
            connect_error,
            _task,
        }))
    }
}

#[async_trait]
impl Backend for AcpBackend {
    /// T9：claude-acp 装配报 [`NAME`]（`"claude-acp"`），泛化装配
    /// （[`AcpBackend::with_agent_command`]）报 [`GENERIC_NAME`]（`"acp"`）。
    /// core 以此做 agent_kind 会话路由（跨后端切换不复用旧 session）与
    /// 能力面文案。
    fn name(&self) -> &'static str {
        self.name
    }

    /// W2-4：/model 热设——本会话已有连接不追改（子进程 env 已定），下一次建连
    /// （新 conv / 空闲回收后）以 `ANTHROPIC_MODEL` 前导 env 生效。
    fn set_model(&self, model: Option<String>) {
        *self.model.write() = model;
    }

    fn model(&self) -> Option<String> {
        self.model.read().clone()
    }

    fn supports_model_selection(&self) -> bool {
        true
    }

    /// B3：Ask/AutoClaude 档经注入的 ImPermissionHook 走 IM 审批闭环
    /// （session/request_permission → 审批卡 → y/n / 超时 deny）。
    fn permission_capability(&self) -> PermissionCapability {
        PermissionCapability::FullLoop
    }

    /// T4（P1-3）：ACP 协议（session/new）无 `--allowedTools` 等价的工具白名单
    /// 字段——allowed_tools 在本后端不生效（run 开头的 debug log 说明依赖
    /// cwd 锁定 + 权限审批收敛），core 据此能力位在启动/SIGHUP//perm 告警。
    fn supports_tool_allowlist(&self) -> bool {
        false
    }

    /// B3：dispatcher `run()` 启动时注入 IM 审批闭环回调（新连接 spawn 时读取）。
    fn set_im_permission_hook(&self, hook: Option<ImPermissionHook>) {
        *self.hook.write() = hook;
    }

    /// P4-11：本机会话列表（/resume 的 💻 段）——经 T9 存储适配路由：claude-acp
    /// 扫 `~/.claude`（LoadSession 与 CLI 的 --resume 同一存储）；泛化 acp 无
    /// 本机扫描概念（空，/resume 自动退化为纯 IM 历史）。
    async fn list_local_sessions(&self, workdir: &std::path::Path) -> Vec<LocalSession> {
        // (code-review v14) P3-c：扫描是同步阻塞 IO（目录遍历 + 每文件 64KB 头
        // 读），裸跑 async 会卡 tokio worker——下放 blocking 池（对齐 codex 与
        // claude-cli 先例）。storage 适配是 sync trait，包裹放实现侧。JoinError
        //（panic）按空列表兜底：扫描失败只影响 💻 段缺省，不阻断 /resume。
        let wd = workdir.to_path_buf();
        let storage = Arc::clone(&self.storage);
        tokio::task::spawn_blocking(move || storage.list_local_sessions(&wd))
            .await
            .unwrap_or_default()
    }

    /// W4-2：会话转录导出（/export）——claude-acp 走 ~/.claude jsonl；泛化 acp
    /// 无本机可读存储（None）。
    async fn export_session_markdown(
        &self,
        workdir: &std::path::Path,
        session_id: &str,
    ) -> Option<String> {
        self.storage.export_session_markdown(workdir, session_id)
    }

    /// 进程退出接线（main 在 dispatcher.run() 返回后统一调用）：断开全部
    /// per-conv 连接，长驻 task 退出 → connection drop → ChildGuard kill 子
    /// 进程。语义与固有 [`AcpBackend::shutdown`] 相同，经 trait 暴露给
    /// `Arc<dyn Backend>` 调用方。
    async fn shutdown(&self) {
        AcpBackend::shutdown(self).await
    }

    async fn run(
        &self,
        ctx: RoundContext<'_>,
        prompt: &str,
        session: Option<&SessionId>,
        chunks: tokio::sync::mpsc::Sender<AgentChunk>,
    ) -> Result<RunOutcome> {
        // v1.38 P1-a：本轮执行环境自 RoundContext 解构（任务种子/转向通道本后端
        // 不消费，保持原忽略语义；P1-b 的 effort/permission_mode 无对应注入点，
        // 忽略——ACP 权限走 session/request_permission 闭环）。
        let RoundContext {
            conv_id,
            workdir,
            allowed_tools,
            initial_todos: _,
            model: model_override,
            effort: _,
            permission_mode: _,
            steer: _,
        } = ctx;
        // allowed_tools 暂无 ACP 直接映射（session/new 无工具白名单字段），依赖 cwd
        // 锁定 + claude 自身工具策略 + 权限审批收敛。
        if !allowed_tools.is_empty() {
            debug!(
                target: "claude-acp",
                ?workdir,
                tools = ?allowed_tools,
                "allowed_tools 暂无 ACP 直接映射，依赖 cwd 锁定 + 权限审批收敛"
            );
        }

        // v1.38 会话级模型：ctx.model（KV `model:<conv>` 命中）优先，None 回退
        // 实例默认。建连时经 ANTHROPIC_MODEL env 注入——既有连接不追改（子进程
        // env 已定，下一次建连生效，与旧 /model set_model 语义一致；v1.38 起作用
        // 域收敛为会话级，实例默认只承担「未覆盖会话」的基准）。
        let model = model_override
            .map(str::to_string)
            .or_else(|| self.model.read().clone());

        // B2/P5-14：取（或启动）本 conv 的长驻连接（惰性建立、并发上限）。
        let mut ll = self.long_lived(conv_id, model.clone()).await?;
        for attempt in 0..2 {
            let (resp_tx, resp_rx) = tokio::sync::oneshot::channel();
            // P1-E：cancel_tx 随 run future 生命周期——run 正常完成或被 drop（超时）时
            // drop，触发长驻 task select 的 cancel 分支（杀本会话连接，防子进程泄漏）。
            let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
            let send = ll.prompt_tx.send(PromptReq {
                prompt: prompt.to_string(),
                session: session.map(|s| s.0.clone()),
                cwd: workdir.to_path_buf(),
                chunks: chunks.clone(),
                resp: resp_tx,
                cancel: cancel_rx,
            });
            match send.await {
                Ok(()) => {
                    let _cancel_guard = cancel_tx;
                    match resp_rx.await {
                        Ok(res) => return res,
                        // 发送成功但 task 在响应前死亡（task 已决意退出、channel
                        // 尚未关闭的窗口——空闲回收/上一轮 LoadSession 失败 break/
                        // 连接死亡）：与 SendError 同款重建重试一次，否则用户看到
                        // 的是一次本可自愈的失败。
                        Err(_) if attempt == 0 => {
                            warn!(
                                target: "claude-acp",
                                conv_id,
                                "长驻 ACP task 响应前退出（竞态），重建连接重试一次"
                            );
                            self.remove_conn_if_same(conv_id, &ll).await;
                            ll = self.long_lived(conv_id, model.clone()).await?;
                        }
                        Err(_) => {
                            return Err(CoreError::Backend(
                                self.name,
                                ll.dead_reason("长驻 ACP task 无响应（重建后仍无响应）"),
                            ));
                        }
                    }
                }
                Err(_) if attempt == 0 => {
                    // 发送失败 = 连接刚好退出（空闲回收/崩溃竞态）：先显式移除 map 中
                    // 该 conv 的旧条目（防御性：正常自摘除/retain 已清，此处确证旧连接
                    // 已死，立即让出名额，不等下一轮 long_lived 的 retain），再重建一次。
                    warn!(
                        target: "claude-acp",
                        conv_id,
                        "长驻 ACP task 已退出（竞态），重建连接重试一次"
                    );
                    self.remove_conn_if_same(conv_id, &ll).await;
                    ll = self.long_lived(conv_id, model.clone()).await?;
                }
                Err(_) => {
                    return Err(CoreError::Backend(
                        self.name,
                        ll.dead_reason("长驻 ACP task 已退出（重建后仍失败，下次 run 将再重建）"),
                    ));
                }
            }
        }
        unreachable!("重试循环最多两轮")
    }
}

/// 把一个 [`SessionUpdate`] 转成对应的 [`AgentChunk`] 推入 core 通道，并把 agent 文本
/// 累积到共享状态（供 final_text）。
///
/// 映射策略（best-effort，未知变体忽略并 debug 记录）：
/// - `AgentMessageChunk`（文本）→ `AgentChunk::Text`（仅 Agent 文本累计）；
///   `UserMessageChunk` 是用户消息回放，忽略（M7）。
/// - `AgentThoughtChunk`（W2-1）→ `AgentChunk::Thought`（与正文分离，卡片折叠展示）。
/// - `ToolCall` → `AgentChunk::ToolUse`（title 首 token 作 tool 名，raw_input 作输入，
///   tool_call_id 作配对 id——W2-3）。
/// - `ToolCallUpdate`（带输出）→ `AgentChunk::ToolResult`（带 tool_call_id）。
/// - `Plan`（W2-2）→ `AgentChunk::TodoList`（任务清单，全量替换语义）。
/// - `UsageUpdate`（W2-4）→ 累计进共享 usage（不推 chunk；turn 结束并入 RunOutcome）。
///
/// B4：异步 send().await + 超时（替代原 `try_send` 通道满即静默丢事件）。发送点在
/// notification handler（async 闭包）里，await 不会死锁 run 主体——chunks 消费方
/// （dispatch 的 chunk 循环）独立并发收；超时兜底防 dispatch 长期不收时把 agent
/// 连接卡死。agent_text 累计仍为同步 try_lock（在 send 之前），即使推送超时，
/// final_text 也不丢。
async fn forward_update(state: &StreamState, update: SessionUpdate) {
    let chunk = match update {
        SessionUpdate::AgentMessageChunk(chunk) => {
            if let Some(text) = text_of(&chunk.content) {
                // 累计 agent 文本。v1.21 review：try_lock 失败即丢该段文本
                //（final_text 缺口，零日志零补偿）——主循环对 agent_text 的持锁
                // 全是微秒级 clone/读，改 lock().await 等待无害且零丢失。
                // (code-review v14) P3-b：累积改经 16MB 总量帽（SDK 传输层读
                // stdout 无上限（M2 已记限制），OOM 兜底只能做在累积侧；超限
                // 截断 + 一次性标记，Text chunk 流照推）。
                {
                    let mut acc = state.agent_text.lock().await;
                    let mut truncated = state.agent_text_truncated.lock().await;
                    imagent_core::backend_common::push_text_capped(
                        &mut acc,
                        "",
                        &text,
                        &mut truncated,
                    );
                }
                Some(AgentChunk::Text(text))
            } else {
                None
            }
        }
        // M7（code-review v8）：UserMessageChunk 是 agent 对用户消息的**回放**，
        // 不是 agent 产出——此前映射 AgentChunk::Text 使每轮流式卡以用户原话
        // 开头（展示层污染）。忽略（final_text 只累计 AgentMessageChunk，不受影响）。
        SessionUpdate::UserMessageChunk(_) => None,
        SessionUpdate::AgentThoughtChunk(chunk) => {
            // W2-1：推理文本独立透出（Thought）——不进 agent_text / 正文流，
            // 由卡片侧折叠展示（cot 档位控制）。
            text_of(&chunk.content).map(AgentChunk::Thought)
        }
        SessionUpdate::ToolCall(call) => {
            let input = call
                .raw_input
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap_or_else(|_| v.to_string()))
                .unwrap_or_default();
            // W2-3：tool 名取 title 首 token（与 CLI 工具名口径一致，卡片工具行
            // 「Bash — git status」由 input 摘要补全）；id = tool_call_id。
            let tool = call
                .title
                .split_whitespace()
                .next()
                .unwrap_or(&call.title)
                .to_string();
            let id = call.tool_call_id.to_string();
            Some(AgentChunk::ToolUse {
                tool,
                input,
                id: Some(id),
            })
        }
        SessionUpdate::ToolCallUpdate(update) => {
            // 优先用 raw_output；无输出时忽略（仅状态/标题更新无信息量）。
            // W2-3：id = tool_call_id（与 ToolUse 精确配对）；tool 名取 title 首
            // token（此前用 id 冒充 tool 名，CLI/ACP 两边语义不一致）。
            let tool = tool_name_of(&update);
            let id = update.tool_call_id.to_string();
            update.fields.raw_output.as_ref().map(|output| {
                let out = serde_json::to_string(output).unwrap_or_else(|_| output.to_string());
                AgentChunk::ToolResult {
                    tool,
                    output: out,
                    id: Some(id),
                }
            })
        }
        SessionUpdate::Plan(plan) => {
            // W2-2：任务清单——协议为全量替换语义，直接映射最新状态。
            let items: Vec<TodoItem> = plan
                .entries
                .iter()
                .filter_map(|e| {
                    let text = e.content.trim();
                    if text.is_empty() {
                        return None;
                    }
                    let status = match e.status {
                        PlanEntryStatus::Completed => TodoStatus::Completed,
                        PlanEntryStatus::InProgress => TodoStatus::InProgress,
                        PlanEntryStatus::Pending => TodoStatus::Pending,
                        // non_exhaustive：未知状态按未开始。
                        _ => TodoStatus::Pending,
                    };
                    Some(TodoItem {
                        id: None,
                        text: text.to_string(),
                        status,
                    })
                })
                .collect();
            (!items.is_empty()).then_some(AgentChunk::TodoList { items })
        }
        SessionUpdate::UsageUpdate(u) => {
            // W2-4：上下文水位 + 累计成本。ACP 的 used 是**轮末最后一次主对话
            // 请求的完整上下文规模**（适配器 0.70 语义：input+output+cache_read+
            // cache_creation——即会话当前水位而非每轮增量，替换而非求和；真机
            // 2026-09-25 GLM 网关双调用探针验证：两次调用只报末次 ~22k，不求和）；
            // cost 是会话累计成本。仅记入共享状态，turn 结束并入 RunOutcome
            //（不推 chunk，不是 IM 可读内容）。
            let cost = u
                .cost
                .as_ref()
                .filter(|c| c.currency.eq_ignore_ascii_case("USD"))
                .map(|c| c.amount);
            // v1.21 review：此前 try_lock 失败静默丢弃整条 UsageUpdate——cost 基线
            // 缺口（轮末增量记错）+ 窗口学习丢失。主循环对 usage 的持锁均微秒级，
            // lock().await 等待零丢失。
            *state.usage.lock().await = Some(UsageStats {
                input_tokens: u.used,
                output_tokens: 0,
                cached_tokens: None,
                total_cost_usd: cost,
                // v1.20 窗口自学习：ACP `UsageUpdate.size` = 模型上下文
                // 窗口——经 RunOutcome 上抛 dispatcher 校准自动压缩比例档
                //（200k 模型部署不再依赖手配 model_context_window_tokens）。
                context_window: (u.size > 0).then_some(u.size),
            });
            None
        }
        other => {
            debug!(target: "claude-acp", ?other, "忽略 SessionUpdate 变体");
            None
        }
    };

    if let Some(chunk) = chunk {
        // B4：await send（通道满时挂起等待而非丢弃）；30s 超时兜底防消费方长期
        // 不收时卡死 notification handler。超时丢弃时 warn（agent_text 已同步
        // 累计，final_text 不受影响）。
        match tokio::time::timeout(std::time::Duration::from_secs(30), state.chunks.send(chunk))
            .await
        {
            Ok(Ok(())) => {}
            Ok(Err(_)) => debug!(target: "claude-acp", "chunks 通道已关闭，停止推送"),
            Err(_) => {
                warn!(target: "claude-acp", "chunks 推送超时（消费方未收），丢弃该 chunk");
            }
        }
    }
}

/// 从 [`ContentBlock`] 中提取文本（仅 Text 变体）；其它变体返回 None。
fn text_of(block: &ContentBlock) -> Option<String> {
    match block {
        ContentBlock::Text(t) => Some(t.text.clone()),
        _ => None,
    }
}

/// W2-4：`PromptResponse.stop_reason` → 人读终止原因（None = 正常结束）。
/// dispatch 据此给「输出被截断 / 被拒绝」类提示。
fn stop_reason_str(reason: &StopReason) -> Option<String> {
    match reason {
        StopReason::EndTurn => None,
        StopReason::MaxTokens => Some("max_tokens".into()),
        StopReason::MaxTurnRequests => Some("max_turn_requests".into()),
        StopReason::Refusal => Some("refusal".into()),
        StopReason::Cancelled => Some("cancelled".into()),
        // non_exhaustive：未知变体按正常处理。
        _ => None,
    }
}

/// 从权限请求的 tool_call 提取与 core `needs_approval`（工具名精确/前缀匹配）语义
/// 对齐的工具名：title 首个 token（如 "Bash git status" → "Bash"）；无 title 回退
/// tool_call_id。**安全关键**：若取 title 全串，approval_tools=["Bash"] 之类永不
/// 命中，高危工具会被自动放行。
/// M4（code-review v8）：title 缺失时不再裸回退 tool_call_id——那种形态在
/// 审批集语义下「清单外放行」= 无询问自动放行（fail-open）。哨兵前缀使
/// [`crate::permission::needs_approval`] 恒命中（fail-closed：必过 IM 审批）。
pub const UNTITLED_TOOL_SENTINEL: &str = "imagent:untitled-tool";

fn tool_name_of(tool_call: &agent_client_protocol::schema::v1::ToolCallUpdate) -> String {
    tool_call
        .fields
        .title
        .as_deref()
        .and_then(|t| t.split_whitespace().next())
        .map(str::to_string)
        .unwrap_or_else(|| format!("{UNTITLED_TOOL_SENTINEL}:{}", tool_call.tool_call_id))
}

/// 按字符截断到 n（审批卡 input 摘要用），超出加省略号。
fn truncate_chars(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        let t: String = s.chars().take(n).collect();
        format!("{t}…")
    }
}

/// 按 [`PermissionMode`] 计算 `session/request_permission` 的响应 outcome。
///
/// - `Allow` / `Off`（默认）→ **自动放行，恒选 AllowOnce 选项**（与 Ask 档放行
///   同源走 [`ask_allow_outcome`]）。(code-review v14) P1 语义校正：ACP 侧的
///   Off = **自动放行 agent 的权限请求**（网关不代答），与 CLI 侧的 Off（不挂
///   审批通道、headless claude 对未批工具自拒）**殊途**——两者都不经 IM 审批，
///   但 ACP 路径 `allowed_tools` 不生效（[`AcpBackend::supports_tool_allowlist`]
///   = false，工具白名单收敛缺失），风险更高；该差异由能力矩阵的 off × acp
///   象限警告披露，此处不再错误宣称「等同 CLI 的 Off」。v14 修复批 D-ACP 起
///   自动放行不再「取首个 Allow\*」：claude 真机探针证实 plan 退出形态把
///   allow_always 排在首位（工具类虽 AllowOnce 居中，但 gemini 序 Always 居首
///   的取证见 [`ask_allow_outcome`]），取首个会把自动放行静默升级为 always/
///   save 放权，且 `permission_mode` 是跨轮共享句柄（/perm ask 热收紧不可达
///   ACP 长驻连接），放权记忆一旦写入 agent 进程便不随档位收紧回滚。
/// - `Deny` → 选一个 reject 类选项；若无则 Cancelled。
/// - `Ask` / `AutoClaude`（IM 审批闭环）→ B3：经注入的 [`ImPermissionHook`] 把审批
///   卡发进 IM、等待 y/n（超时 deny，由 hook 内部的 permission_ask_timeout 兜底），
///   放行恒选 AllowOnce 选项（[`ask_allow_outcome`]，绝不自动选中 always/save
///   语义）、拒绝选 reject 类选项；hook 未注入（独立使用）时 fail-closed 拒绝。
async fn permission_outcome(
    request: &RequestPermissionRequest,
    conv: &str,
    mode: &RwLock<PermissionMode>,
    hook: Option<&ImPermissionHook>,
) -> RequestPermissionOutcome {
    let mode = *mode.read();
    match mode {
        PermissionMode::Deny => reject_outcome(&request.options),
        PermissionMode::Allow | PermissionMode::Off => ask_allow_outcome(&request.options),
        // (code-review v14) P1：Auto 不应到达运行时（main / SIGHUP / /perm 均先
        // resolve 折算成具体档）——真到达说明某条装配路径漏了 resolve，此时档位
        // 语义未知，防御性 fail-closed 拒绝（此前 allow_outcome 是 fail-open：
        // 半接状态下的未知档直接放行高危工具）。
        PermissionMode::Auto => reject_outcome(&request.options),
        PermissionMode::Ask | PermissionMode::AutoClaude => {
            let Some(hook) = hook else {
                // B3：hook 未注入（backend 被独立使用、未经 Dispatcher::run 注入）时
                // 无 IM 闭环可用，fail-closed 拒绝（绝不静默放行）。
                warn!(
                    target: "claude-acp",
                    "Ask 权限模式但 IM 审批回调未注入（backend 未挂到 Dispatcher？），fail-closed 拒绝该次权限请求"
                );
                return reject_outcome(&request.options);
            };
            // 映射到现有审批卡渲染：tool_name 用工具调用 title 的**首个 token**
            // （title 是人读全串如 "Bash git status"，取首词才与 core
            // needs_approval 的工具名精确/前缀匹配语义对齐，否则 approval_tools
            // = ["Bash"] 永不命中、高危工具被自动放行）；无 title 回退
            // tool_call_id。input 摘要取 raw_input JSON（截断 2000，与 socket
            // 闭环同口径）。
            let tool_name = tool_name_of(&request.tool_call);
            let input_summary = truncate_chars(
                &request
                    .tool_call
                    .fields
                    .raw_input
                    .as_ref()
                    .map(|v| serde_json::to_string(v).unwrap_or_else(|_| v.to_string()))
                    .unwrap_or_default(),
                2000,
            );
            let request_id = format!("acp-{}", request.tool_call.tool_call_id);
            // v1.47：hook 返回完整 PermissionReply。ACP 只有权限语义，只读
            // `allow`——结构化答案（Answered，问题卡提交）对权限请求恒 deny
            //（dispatch 侧已收敛并剥掉 answers 载荷，此处 allow=false 即 reject，
            // 语义与 bool 时代逐字节一致）。
            let reply = hook(ImPermissionAsk {
                conv_id: conv.to_string(),
                request_id,
                tool_name,
                input_summary,
                questions: None,
            })
            .await;
            if reply.allow {
                // 本批（gemini ACP）：IM 审批放行恒选 AllowOnce 选项——gemini 的
                // 选项序把 allow_always 排首位（见 ask_allow_outcome），沿用
                // allow_outcome 的「取首个 Allow\*」会把单次批准静默升级为
                // 会话级自动放权。
                ask_allow_outcome(&request.options)
            } else {
                // 用户拒绝 / 超时 deny（hook 内部已收敛 pending 与询问卡）。
                reject_outcome(&request.options)
            }
        }
    }
}

/// 选一个 reject 类选项构造 outcome；无 reject 选项则 Cancelled（fail-closed）。
fn reject_outcome(options: &[PermissionOption]) -> RequestPermissionOutcome {
    select_option(options, false)
        .map(|id| RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(id)))
        .unwrap_or(RequestPermissionOutcome::Cancelled)
}

/// 放行时的选项选取（Ask 档经 [`ImPermissionHook`] 的 IM 审批闭环放行，以及
/// v14 修复批 D-ACP 起的 `Allow`/`Off` 自动放行档——三档同源）：**恒选
/// AllowOnce**。
///
/// 陷阱依据（gemini ACP 取证 + v14 批 D-ACP claude 真机探针）：gemini 的权限
/// 选项序把 allow_always（"Allow for this session"）排首位、allow_once 排最后
/// （gemini-cli acpUtils.ts）；claude-agent-acp 0.70.0 真机实测 Bash 写文件 /
/// Write / Edit 三类工具权限请求的序为 `[reject_once("Deny"), allow_once
/// ("Allow Once"), allow_always("Always Allow")]`（AllowOnce 居中，AllowAlways
/// 携 policy_rule 落盘载荷），plan 退出形态更是把 allow_always 排在首位
///（"Yes, and bypass permissions"）——「取首个 Allow\*」在两序下都会把单次
/// 放行/自动放行静默升级为 always/save 放权。故本函数按
/// [`PermissionOptionKind`] 精确判定：只认 AllowOnce；allow_always/always+save
/// 语义的选项**绝不自动选中**（ACP 档无 settings 持久化面，`reply.always`
/// 亦不映射——若要支持「始终允许」是显式的产品决策，不是选项序带来的副作用）。
/// options 无 AllowOnce（未知 agent / 未知形态）时 Cancelled fail-closed 兜底：
/// 宁可作废单次放行，不越权放权。
fn ask_allow_outcome(options: &[PermissionOption]) -> RequestPermissionOutcome {
    match options
        .iter()
        .find(|o| matches!(o.kind, PermissionOptionKind::AllowOnce))
    {
        Some(o) => {
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(o.option_id.clone()))
        }
        None => {
            warn!(
                target: "claude-acp",
                "放行（Ask/Allow/Off）但 options 无 AllowOnce 选项（always/save 语义绝不自动选中），Cancelled fail-closed 兜底"
            );
            RequestPermissionOutcome::Cancelled
        }
    }
}

/// 在权限选项中找一个目标 kind 的选项：`allow=true` 找 Allow*，否则找 Reject*。
/// 找不到返回 None（调用方决定兜底语义）。
fn select_option(options: &[PermissionOption], allow: bool) -> Option<PermissionOptionId> {
    let want = |k: PermissionOptionKind| match k {
        PermissionOptionKind::AllowOnce | PermissionOptionKind::AllowAlways => allow,
        PermissionOptionKind::RejectOnce | PermissionOptionKind::RejectAlways => !allow,
        // PermissionOptionKind 为 non_exhaustive，未知变体按非目标处理。
        _ => false,
    };
    options
        .iter()
        .find(|o| want(o.kind))
        .map(|o| o.option_id.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::schema::v1::{
        AgentCapabilities, ContentChunk, InitializeResponse, LoadSessionRequest,
        LoadSessionResponse, NewSessionRequest, NewSessionResponse, PromptResponse, StopReason,
        ToolCall, ToolCallId, ToolCallUpdate, ToolCallUpdateFields,
    };
    use agent_client_protocol::{Agent, Channel};
    use imagent_core::PermissionReply;
    use std::time::Duration;

    /// v1.38 P1-a：测试 ctx 快捷口（默认形态：空工具白名单 / 无模型覆盖；特殊
    /// 场景内联构造 RoundContext）。steer 传调用方构造的通道（`closed_steer`
    /// 局部闭包或内联块）。
    fn run_ctx<'a>(
        conv: &'a str,
        wd: &'a std::path::Path,
        steer: tokio::sync::mpsc::Receiver<String>,
    ) -> RoundContext<'a> {
        RoundContext {
            conv_id: conv,
            workdir: wd,
            allowed_tools: &[],
            initial_todos: &[],
            model: None,
            effort: None,
            permission_mode: PermissionMode::Off,
            steer,
        }
    }

    /// P0-2（v1.17）：cost 累计水位 → 本轮增量。首轮=整段；同会话后续=差值；
    /// 会话累计回落（换会话/重置）→ 钳 0；换 session id → 基线不命中重新整段。
    #[tokio::test]
    async fn acp_cost_delta_round_accounting() {
        let (tx, _rx) = tokio::sync::mpsc::channel::<AgentChunk>(8);
        let st = StreamState::new(tx);
        let u = |cost: f64| UsageStats {
            input_tokens: 1000,
            output_tokens: 0,
            cached_tokens: None,
            total_cost_usd: Some(cost),
            context_window: None,
        };
        // 首轮：无基线 → 整段（新会话语义正确）。
        assert_eq!(
            st.round_delta_usage("s1", u(0.10)).await.total_cost_usd,
            Some(0.10)
        );
        // 同会话第二轮：差值（浮点近似）。
        let delta2 = st.round_delta_usage("s1", u(0.35)).await.total_cost_usd;
        assert!((delta2.unwrap() - 0.25).abs() < 1e-9, "delta={delta2:?}");
        // 累计回落（水位重置）→ 钳 0，不产负成本。
        assert_eq!(
            st.round_delta_usage("s1", u(0.05)).await.total_cost_usd,
            Some(0.0)
        );
        // 换会话：基线不命中 → 重新整段。
        assert_eq!(
            st.round_delta_usage("s2", u(0.40)).await.total_cost_usd,
            Some(0.40)
        );
    }

    /// P0-2 收尾回归（集成级）：同一连接连续两轮，第二轮 cost 必须按基线差
    /// 记增量。此前 StreamState（含 cost_baseline）随每轮 `StreamState::new`
    /// 重建，基线从未跨轮存活——本测试驱动真实 spawn 路径（mock Channel +
    /// 长驻 task loop），恰好覆盖上面单测复用同一 st 时测不到的集成缝隙。
    /// mock agent：每轮 prompt 先推 UsageUpdate（会话累计 0.10 / 0.35 USD）
    /// 再回 EndTurn。
    #[tokio::test]
    async fn acp_two_turns_cost_delta_integration() {
        use agent_client_protocol::schema::v1::{Cost, UsageUpdate};
        let (agent_side, client_side) = Channel::duplex();
        let sid = "cost-s1".to_string();
        let sid_for_prompt = sid.clone();
        let turn = Arc::new(std::sync::Mutex::new(0u32));
        tokio::spawn(async move {
            let _ = Agent
                .builder()
                .name("mock-cost")
                .on_receive_request(
                    async move |req: InitializeRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(
                            InitializeResponse::new(req.protocol_version)
                                .agent_capabilities(AgentCapabilities::new()),
                        )
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: NewSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(NewSessionResponse::new(sid.clone()))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: LoadSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(LoadSessionResponse::new())
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: PromptRequest, responder, cx: ConnectionTo<_>| {
                        let cumulative = {
                            let mut g = turn.lock().unwrap();
                            *g += 1;
                            // 会话累计成本：轮 1 = 0.10，轮 2 = 0.35（增量 0.25）。
                            [0.10_f64, 0.35][(*g - 1) as usize]
                        };
                        cx.send_notification(SessionNotification::new(
                            sid_for_prompt.clone(),
                            SessionUpdate::UsageUpdate(
                                UsageUpdate::new(100, 1000).cost(Cost::new(cumulative, "USD")),
                            ),
                        ))?;
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_side)
                .await;
        });
        let chan = std::sync::Mutex::new(Some(client_side));
        let backend = AcpBackend::new().with_mock_factory(Arc::new(move || {
            chan.lock()
                .unwrap()
                .take()
                .expect("mock 通道只建连一次（同 conv 复用长驻连接）")
        }));
        let wd = std::env::temp_dir();
        let closed_steer = || {
            let (sx, rx) = tokio::sync::mpsc::channel(1);
            drop(sx);
            rx
        };

        // 轮 1：无基线 → 保守记整段 0.10。
        let (tx1, _rx1) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let out1 = backend
            .run(
                run_ctx("conv-cost", &wd, closed_steer()),
                "turn1",
                None,
                tx1,
            )
            .await
            .expect("轮 1 应成功");
        assert_eq!(out1.session_id.0, "cost-s1");
        let c1 = out1.usage.expect("轮 1 应带 usage").total_cost_usd;
        assert!((c1.unwrap() - 0.10).abs() < 1e-9, "轮1={c1:?}");
        // v1.20 窗口自学习：UsageUpdate.size 透传到 RunOutcome.usage。
        assert_eq!(out1.usage.unwrap().context_window, Some(1000));

        // 轮 2：同连接（缓存命中免 LoadSession）→ 基线差 0.35 - 0.10 = 0.25。
        let (tx2, _rx2) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let out2 = backend
            .run(
                run_ctx("conv-cost", &wd, closed_steer()),
                "turn2",
                Some(&out1.session_id),
                tx2,
            )
            .await
            .expect("轮 2 应成功");
        let c2 = out2.usage.expect("轮 2 应带 usage").total_cost_usd;
        assert!((c2.unwrap() - 0.25).abs() < 1e-9, "轮2={c2:?}");
    }

    #[test]
    fn name_is_claude_acp() {
        assert_eq!(AcpBackend::new().name(), "claude-acp");
        assert_eq!(AcpBackend::default().name(), "claude-acp");
    }

    #[test]
    fn capability_is_full_loop() {
        // B3：ACP 接入 PermissionRouter（ImPermissionHook）后声明 FullLoop
        //（启动期 ask/auto-claude 档放行）。
        assert_eq!(
            AcpBackend::new().permission_capability(),
            PermissionCapability::FullLoop
        );
    }

    #[test]
    fn tool_allowlist_is_unsupported() {
        // T4（P1-3）：ACP 协议无 --allowedTools 等价机制——如实声明 false，
        // core 据此对「allowed_tools 非全量」配置告警（P1-3：两个 FullLoop
        // 后端间安全配置静默分叉的裂缝）。
        assert!(!AcpBackend::new().supports_tool_allowlist());
    }

    /// T9：命令选择优先级——config `acp_command` > 环境变量
    /// `IMAGENT_ACP_COMMAND` > 默认 `claude-agent-acp`（claude-acp 装配的 env
    /// 覆盖行为保持兼容）。
    #[test]
    #[serial_test::serial]
    fn agent_command_priority_config_env_default() {
        std::env::remove_var("IMAGENT_ACP_COMMAND");
        // 默认档。
        assert_eq!(AcpBackend::new().agent_command(), DEFAULT_AGENT_CMD);

        // env 覆盖默认。
        std::env::set_var(
            "IMAGENT_ACP_COMMAND",
            "npx -y @zed-industries/claude-code-acp@latest",
        );
        assert_eq!(
            AcpBackend::new().agent_command(),
            "npx -y @zed-industries/claude-code-acp@latest"
        );

        // config（with_agent_command 注入）压过 env。
        let generic = AcpBackend::new().with_agent_command("opencode-acp".into());
        assert_eq!(generic.agent_command(), "opencode-acp");
        std::env::remove_var("IMAGENT_ACP_COMMAND");
    }

    #[test]
    fn acp_agent_parses_default_command() {
        // 验证 crate 的 AcpAgent::from_str 能解析默认命令（不 spawn）。
        assert!(AcpAgent::from_str(DEFAULT_AGENT_CMD).is_ok());
    }

    #[test]
    fn text_of_extracts_text_block() {
        let t = ContentBlock::Text(TextContent::new("hello"));
        assert_eq!(text_of(&t).as_deref(), Some("hello"));
    }

    /// 【安全回归】tool_name 必须取 title 首个 token：core needs_approval 对
    /// approval_tools 做工具名精确/前缀匹配，取 title 全串（"Bash git status"）会让
    /// approval_tools=["Bash"] 永不命中、高危工具全部自动放行。
    #[test]
    fn tool_name_takes_first_token_of_title() {
        // M4（code-review v8）：title 缺失改为哨兵前缀（fail-closed），不再裸
        // 回退 tool_call_id（清单外放行 = 无询问自动放行）。
        let mut tc = ToolCallUpdate::new("tc-1", ToolCallUpdateFields::default());
        tc.fields.title = Some("Bash git status".into());
        assert_eq!(tool_name_of(&tc), "Bash");
        // 无 title：哨兵前缀 + 恒过审。
        let tc = ToolCallUpdate::new("tc-9", ToolCallUpdateFields::default());
        let name = tool_name_of(&tc);
        assert!(name.starts_with(UNTITLED_TOOL_SENTINEL), "哨兵前缀: {name}");
        assert!(
            imagent_core::needs_approval(&["Bash".to_string()], &name),
            "哨兵形态必过审（fail-closed）"
        );
    }

    /// 【可配置连接上限】with_conn_limits 覆盖默认上限。
    #[tokio::test]
    async fn conn_limits_are_configurable() {
        let backend = AcpBackend::new().with_conn_limits(1, Duration::from_secs(60));
        let (chan_a, release_a) = spawn_mock_agent("lim-a");
        let (chan_b, _release_b) = spawn_mock_agent("lim-b");
        let which = std::sync::Mutex::new(std::collections::VecDeque::from(vec![chan_a, chan_b]));
        let backend = backend.with_mock_factory(Arc::new(move || {
            which.lock().unwrap().pop_front().expect("mock 通道")
        }));
        let backend = std::sync::Arc::new(backend);
        let workdir = std::env::temp_dir();

        // conv-a 占用唯一名额（挂起，闸门不放行）。
        let (tx_a, _rx_a) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let a = backend.clone();
        let wd = workdir.clone();
        let run_a = tokio::spawn(async move {
            let _ = a
                .run(
                    run_ctx("lim-a", &wd, {
                        let (sx, rx) = tokio::sync::mpsc::channel(1);
                        drop(sx);
                        rx
                    }),
                    "slow",
                    None,
                    tx_a,
                )
                .await;
        });
        tokio::time::sleep(Duration::from_millis(300)).await;

        // 上限 1：第二个 conv 被拒，且错误提示可读。
        let (tx_b, _rx_b) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let err = backend
            .run(
                run_ctx("lim-b", &workdir, {
                    let (sx, rx) = tokio::sync::mpsc::channel(1);
                    drop(sx);
                    rx
                }),
                "fast",
                None,
                tx_b,
            )
            .await
            .expect_err("上限 1 时第二个 conv 应被拒绝");
        assert!(err.to_string().contains("上限"), "错误应说明上限: {err}");

        // 清理。
        let _ = release_a.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), run_a).await;
    }

    fn dummy_perm_request(options: Vec<PermissionOption>) -> RequestPermissionRequest {
        let mut tc = ToolCallUpdate::new("tc-1", ToolCallUpdateFields::default());
        tc.fields.title = Some("Read src/main.rs".into());
        RequestPermissionRequest::new("s", tc, options)
    }

    fn perm_option(id: &str, kind: PermissionOptionKind) -> PermissionOption {
        PermissionOption::new(PermissionOptionId::new(id), id.to_string(), kind)
    }

    #[tokio::test]
    async fn forward_update_agent_message_accumulates_text() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<AgentChunk>(16);
        let state = StreamState::new(tx);

        forward_update(
            &state,
            SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new("hi "),
            ))),
        )
        .await;
        forward_update(
            &state,
            SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                TextContent::new("there"),
            ))),
        )
        .await;

        // 累计文本（同步 try_lock，立即生效）。
        let acc = state.agent_text.try_lock().unwrap().clone();
        assert_eq!(acc, "hi there");

        let c1 = rx.try_recv().unwrap();
        let c2 = rx.try_recv().unwrap();
        match (c1, c2) {
            (AgentChunk::Text(a), AgentChunk::Text(b)) => {
                assert_eq!((a, b), ("hi ".to_string(), "there".to_string()))
            }
            other => panic!("期望两个 Text chunk，得到 {other:?}"),
        }
    }

    /// (code-review v14) P3-b 回归：agent_text 总量帽——16MB（与 CLI 路径
    /// final_text 同款 [`imagent_core::backend_common::push_text_capped`]）。
    /// 超限截断 + 一次性标记；Text chunk 流照推（流式卡片不受影响）。
    /// SDK 传输层读 stdout 无上限（M2 已记限制），OOM 兜底只能做在累积侧。
    #[tokio::test]
    async fn forward_update_agent_text_accumulation_is_capped() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let state = StreamState::new(tx);
        let mb = "x".repeat(1024 * 1024);
        for _ in 0..17 {
            forward_update(
                &state,
                SessionUpdate::AgentMessageChunk(ContentChunk::new(ContentBlock::Text(
                    TextContent::new(mb.clone()),
                ))),
            )
            .await;
        }
        let acc = state.agent_text.lock().await.clone();
        assert!(
            acc.len() <= imagent_core::backend_common::MAX_FINAL_TEXT_BYTES,
            "总量有界: {}",
            acc.len()
        );
        assert!(
            acc.ends_with("…[输出超长已截断]"),
            "应以截断标记收尾: {}",
            &acc[acc.len() - 48..]
        );
        // chunk 流照推：17 条 Text 全部到达。
        let mut texts = 0usize;
        while let Ok(c) = rx.try_recv() {
            if matches!(c, AgentChunk::Text(_)) {
                texts += 1;
            }
        }
        assert_eq!(texts, 17, "截断不影响 chunk 流");
    }

    #[tokio::test]
    async fn forward_update_tool_call_emits_tool_use() {
        let (tx, _rx) = tokio::sync::mpsc::channel::<AgentChunk>(16);
        let state = StreamState::new(tx);

        let mut call = ToolCall::new(ToolCallId::new("tc-1"), "Read".to_string());
        call.raw_input = Some(serde_json::json!({"path": "/tmp/a"}));
        forward_update(&state, SessionUpdate::ToolCall(call)).await;
        // ToolUse 已 send（通道容量足够，不 panic 即通过）。
    }

    #[tokio::test]
    async fn forward_update_tool_call_update_with_output_emits_result() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<AgentChunk>(16);
        let state = StreamState::new(tx);

        let upd = ToolCallUpdate::new(
            "tc-2",
            ToolCallUpdateFields::default().raw_output(serde_json::json!({"lines": 3})),
        );
        forward_update(&state, SessionUpdate::ToolCallUpdate(upd)).await;

        match rx.try_recv().unwrap() {
            AgentChunk::ToolResult { tool, output, .. } => {
                assert!(tool.starts_with(UNTITLED_TOOL_SENTINEL), "M4 哨兵: {tool}");
                assert!(output.contains("lines"));
            }
            other => panic!("期望 ToolResult，得到 {other:?}"),
        }
    }

    #[tokio::test]
    async fn permission_outcome_deny_picks_reject() {
        let request = dummy_perm_request(vec![
            perm_option("allow", PermissionOptionKind::AllowOnce),
            perm_option("reject", PermissionOptionKind::RejectOnce),
        ]);
        let mode = RwLock::new(PermissionMode::Deny);
        match permission_outcome(&request, "c", &mode, None).await {
            RequestPermissionOutcome::Selected(sel) => {
                assert_eq!(sel.option_id.0.as_ref(), "reject")
            }
            _ => panic!("Deny 应选中 reject 选项"),
        }
    }

    #[tokio::test]
    async fn permission_outcome_allow_picks_allow_once() {
        // v14 批 D-ACP（P1-6）：Allow/Off 自动放行与 Ask 档放行同源，恒选
        // AllowOnce。options 用 claude-agent-acp 0.70.0 真机探针实测序
        //（Bash 写文件 / Write / Edit 三形态一致）：Deny → Allow Once → Always
        // Allow——旧「取首个 Allow\*」在本序下恰好也选中 AllowOnce，但在 gemini
        // 序（Always 居首）与 claude plan 退出序（Always 居首）下会静默升级为
        // 会话级放权（详见 ask_allow_outcome 文档）。
        let request = dummy_perm_request(vec![
            perm_option("reject", PermissionOptionKind::RejectOnce),
            perm_option("allow_once", PermissionOptionKind::AllowOnce),
            perm_option("allow_always", PermissionOptionKind::AllowAlways),
        ]);
        let mode = RwLock::new(PermissionMode::Allow);
        match permission_outcome(&request, "c", &mode, None).await {
            RequestPermissionOutcome::Selected(sel) => {
                assert_eq!(
                    sel.option_id.0.as_ref(),
                    "allow_once",
                    "Allow 自动放行应恒选 AllowOnce"
                )
            }
            _ => panic!("Allow 应选中 AllowOnce 选项"),
        }
    }

    #[tokio::test]
    async fn permission_outcome_off_picks_allow_once() {
        // Off 档与 Allow 档同源：恒选 AllowOnce，不因档位不同改变选项语义。
        let request = dummy_perm_request(vec![
            perm_option("allow_always", PermissionOptionKind::AllowAlways),
            perm_option("allow_once", PermissionOptionKind::AllowOnce),
        ]);
        let mode = RwLock::new(PermissionMode::Off);
        match permission_outcome(&request, "c", &mode, None).await {
            RequestPermissionOutcome::Selected(sel) => {
                assert_eq!(
                    sel.option_id.0.as_ref(),
                    "allow_once",
                    "Off 自动放行应恒选 AllowOnce（Always 在前也不选中）"
                )
            }
            _ => panic!("Off 应选中 AllowOnce 选项"),
        }
    }

    #[tokio::test]
    async fn permission_outcome_allow_without_allow_once_cancels() {
        // v14 批 D-ACP（P1-6）回归：options 无 AllowOnce 时 fail-closed Cancelled，
        // 不再「取首个 Allow\*」——旧逻辑会把 [reject_once, allow_always] 放行成
        // Always 选项（会话级放权，且 /perm ask 热收紧对该放权记忆不可达）。
        let request = dummy_perm_request(vec![
            perm_option("reject", PermissionOptionKind::RejectOnce),
            perm_option("allow_always", PermissionOptionKind::AllowAlways),
        ]);
        let mode = RwLock::new(PermissionMode::Allow);
        assert!(matches!(
            permission_outcome(&request, "c", &mode, None).await,
            RequestPermissionOutcome::Cancelled
        ));
        let mode = RwLock::new(PermissionMode::Off);
        assert!(matches!(
            permission_outcome(&request, "c", &mode, None).await,
            RequestPermissionOutcome::Cancelled
        ));
    }

    #[tokio::test]
    async fn permission_outcome_off_reject_only_options_cancel() {
        // 无 allow 选项且仅有 Reject 类选项时，Off 档不得静默选中拒绝（此前
        // 「取首个兜底」会反转档位语义）——应 Cancelled，交由 agent fail-closed。
        let request = dummy_perm_request(vec![
            perm_option("reject", PermissionOptionKind::RejectOnce),
            perm_option("reject_always", PermissionOptionKind::RejectAlways),
        ]);
        let mode = RwLock::new(PermissionMode::Off);
        assert!(matches!(
            permission_outcome(&request, "c", &mode, None).await,
            RequestPermissionOutcome::Cancelled
        ));
    }

    #[tokio::test]
    async fn permission_outcome_empty_options_cancels() {
        let request = dummy_perm_request(vec![]);
        let mode = RwLock::new(PermissionMode::Allow);
        assert!(matches!(
            permission_outcome(&request, "c", &mode, None).await,
            RequestPermissionOutcome::Cancelled
        ));
    }

    #[tokio::test]
    async fn permission_outcome_ask_without_hook_fails_closed() {
        // Ask + hook 未注入：fail-closed——有 reject 选项时必选 reject，绝不放行。
        let request = dummy_perm_request(vec![
            perm_option("allow", PermissionOptionKind::AllowOnce),
            perm_option("reject", PermissionOptionKind::RejectOnce),
        ]);
        let mode = RwLock::new(PermissionMode::Ask);
        match permission_outcome(&request, "c", &mode, None).await {
            RequestPermissionOutcome::Selected(sel) => {
                assert_eq!(
                    sel.option_id.0.as_ref(),
                    "reject",
                    "Ask 无 hook 必须 fail-closed 选 reject"
                )
            }
            RequestPermissionOutcome::Cancelled => { /* 无 reject 时 cancel 也算 fail-closed */
            }
            _ => panic!("Ask 应 fail-closed：Selected(reject) 或 Cancelled"),
        }
    }

    #[tokio::test]
    async fn permission_outcome_ask_without_reject_cancels() {
        // 回归保护：Ask 模式 fail-closed，无 Reject* 时应 Cancelled，绝不放行。
        let request = dummy_perm_request(vec![
            perm_option("allow1", PermissionOptionKind::AllowOnce),
            perm_option("allow2", PermissionOptionKind::AllowAlways),
        ]);
        let mode = RwLock::new(PermissionMode::Ask);
        assert!(matches!(
            permission_outcome(&request, "c", &mode, None).await,
            RequestPermissionOutcome::Cancelled
        ));
    }

    #[tokio::test]
    async fn permission_outcome_deny_without_reject_cancels() {
        // 回归保护：Deny 模式下若 options 只含 Allow*（无 Reject*），
        // 修复前会被 select_option 的无条件 fallback 击穿为 Selected(Allow)。
        let request = dummy_perm_request(vec![
            perm_option("allow1", PermissionOptionKind::AllowOnce),
            perm_option("allow2", PermissionOptionKind::AllowAlways),
        ]);
        let mode = RwLock::new(PermissionMode::Deny);
        assert!(matches!(
            permission_outcome(&request, "c", &mode, None).await,
            RequestPermissionOutcome::Cancelled
        ));
    }

    /// (code-review v14) P1 回归：未解析的 Auto 到达运行时属装配缺陷（main/
    /// SIGHUP///perm 均先 resolve），防御分支必须 fail-closed——有 reject 选项
    /// 时选 reject、否则 Cancelled，绝不放行（此前 allow_outcome 是 fail-open）。
    #[tokio::test]
    async fn permission_outcome_auto_fails_closed() {
        // 有 reject 选项：选 reject。
        let request = dummy_perm_request(vec![
            perm_option("allow", PermissionOptionKind::AllowOnce),
            perm_option("reject", PermissionOptionKind::RejectOnce),
        ]);
        let mode = RwLock::new(PermissionMode::Auto);
        match permission_outcome(&request, "c", &mode, None).await {
            RequestPermissionOutcome::Selected(sel) => {
                assert_eq!(
                    sel.option_id.0.as_ref(),
                    "reject",
                    "Auto 防御分支应 fail-closed 选 reject"
                )
            }
            _ => panic!("Auto 防御分支应为 Selected(reject)"),
        }
        // 无 reject 选项：Cancelled（交由 agent 处理取消），也不放行。
        let request = dummy_perm_request(vec![
            perm_option("allow1", PermissionOptionKind::AllowOnce),
            perm_option("allow2", PermissionOptionKind::AllowAlways),
        ]);
        let mode = RwLock::new(PermissionMode::Auto);
        assert!(matches!(
            permission_outcome(&request, "c", &mode, None).await,
            RequestPermissionOutcome::Cancelled
        ));
    }

    /// B3：Ask + hook 注入——hook 放行 → allow 类选项；hook 拒绝/超时 → reject 类。
    #[tokio::test]
    async fn permission_outcome_ask_via_hook_allow_and_deny() {
        let request = dummy_perm_request(vec![
            perm_option("allow", PermissionOptionKind::AllowOnce),
            perm_option("reject", PermissionOptionKind::RejectOnce),
        ]);
        let mode = RwLock::new(PermissionMode::Ask);

        let allow_hook: ImPermissionHook = Arc::new(|ask| {
            Box::pin(async move {
                // 映射检查：title 首 token → tool_name，request_id 带 acp- 前缀；
                // 权限类 ask 无 questions 载荷（问题卡护栏判别字段）。
                assert_eq!(ask.tool_name, "Read");
                assert!(ask.request_id.starts_with("acp-"));
                assert!(ask.questions.is_none());
                PermissionReply {
                    allow: true,
                    always: false,
                    message: None,
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            })
        });
        match permission_outcome(&request, "c", &mode, Some(&allow_hook)).await {
            RequestPermissionOutcome::Selected(sel) => {
                assert_eq!(sel.option_id.0.as_ref(), "allow", "hook 放行应选 allow")
            }
            _ => panic!("hook allow 应选中 allow 选项"),
        }

        let deny_hook: ImPermissionHook = Arc::new(|_| {
            Box::pin(async move {
                PermissionReply {
                    allow: false,
                    always: false,
                    message: None,
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            })
        });
        match permission_outcome(&request, "c", &mode, Some(&deny_hook)).await {
            RequestPermissionOutcome::Selected(sel) => {
                assert_eq!(sel.option_id.0.as_ref(), "reject", "hook 拒绝应选 reject")
            }
            _ => panic!("hook deny 应选中 reject 选项"),
        }
    }

    /// 本批（gemini ACP）：gemini 形态选项序（allow_always 首位、allow_once
    /// 末位，acpUtils.ts 取证）下，Ask 档 IM 审批放行**恒选 AllowOnce**——
    /// 绝不沿用「取首个 Allow\*」静默选中首位的会话级放权选项。
    #[tokio::test]
    async fn permission_outcome_ask_allow_selects_allow_once_in_gemini_order() {
        let request = dummy_perm_request(vec![
            perm_option("allow_always", PermissionOptionKind::AllowAlways),
            perm_option("allow_once", PermissionOptionKind::AllowOnce),
            perm_option("reject", PermissionOptionKind::RejectOnce),
        ]);
        let mode = RwLock::new(PermissionMode::Ask);
        let hook: ImPermissionHook = Arc::new(|_| {
            Box::pin(async move {
                PermissionReply {
                    allow: true,
                    always: false,
                    message: None,
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            })
        });
        match permission_outcome(&request, "c", &mode, Some(&hook)).await {
            RequestPermissionOutcome::Selected(sel) => assert_eq!(
                sel.option_id.0.as_ref(),
                "allow_once",
                "Ask 档放行应选 allow_once（gemini 选项序陷阱）"
            ),
            other => panic!("应选中 allow_once 选项: {other:?}"),
        }
    }

    /// Ask 档放行但 options 无 AllowOnce（未知 agent）：Cancelled fail-closed，
    /// 绝不退选 AllowAlways——always/save 语义在 Ask 档绝不自动选中。
    #[tokio::test]
    async fn permission_outcome_ask_allow_without_allow_once_cancels() {
        let request = dummy_perm_request(vec![
            perm_option("allow_always", PermissionOptionKind::AllowAlways),
            perm_option("reject", PermissionOptionKind::RejectOnce),
        ]);
        let mode = RwLock::new(PermissionMode::Ask);
        let hook: ImPermissionHook = Arc::new(|_| {
            Box::pin(async move {
                PermissionReply {
                    allow: true,
                    always: false,
                    message: None,
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            })
        });
        assert!(matches!(
            permission_outcome(&request, "c", &mode, Some(&hook)).await,
            RequestPermissionOutcome::Cancelled
        ));
    }

    /// 本批（gemini ACP）：mock agent 审批往返——请求按 gemini 选项序给出
    /// （allow_always 首位），Ask 档 + IM 审批放行应答 **allow_once** 的
    /// optionId（全链路：on_receive_request → permission_outcome → respond）。
    #[tokio::test]
    async fn permission_roundtrip_gemini_order_selects_allow_once() {
        let (agent_side, client_side) = Channel::duplex();
        let sid = "gemini-s1".to_string();
        let sid_for_new = sid.clone();
        let outcome_seen: Arc<std::sync::Mutex<Option<RequestPermissionOutcome>>> =
            Arc::new(std::sync::Mutex::new(None));
        let outcome_cell = outcome_seen.clone();
        tokio::spawn(async move {
            let _ = Agent
                .builder()
                .name("mock-gemini-acp")
                .on_receive_request(
                    async move |req: InitializeRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(
                            InitializeResponse::new(req.protocol_version)
                                .agent_capabilities(AgentCapabilities::new()),
                        )
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: NewSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(NewSessionResponse::new(sid_for_new.clone()))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: PromptRequest, responder, cx: ConnectionTo<_>| {
                        let sid_req = sid.clone();
                        let cell = outcome_cell.clone();
                        // gemini 选项序：allow_always 在前、allow_once 在后。
                        let options = vec![
                            perm_option("allow_always", PermissionOptionKind::AllowAlways),
                            perm_option("allow_once", PermissionOptionKind::AllowOnce),
                            perm_option("reject_once", PermissionOptionKind::RejectOnce),
                        ];
                        let mut tc =
                            ToolCallUpdate::new("tc-gemini", ToolCallUpdateFields::default());
                        tc.fields.title = Some("Bash rm -rf /tmp/x".into());
                        let sent =
                            cx.send_request(RequestPermissionRequest::new(sid_req, tc, options));
                        // 后台等审批响应并记录（不能内联 await：堵死 dispatch
                        // loop 会路由不进客户端响应，见 permission_wait 测试）。
                        cx.spawn(async move {
                            let resp: RequestPermissionResponse = sent.block_task().await?;
                            *cell.lock().unwrap() = Some(resp.outcome);
                            Ok(())
                        })?;
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_side)
                .await;
        });

        // IM 审批放行（即刻应答）。
        let hook: ImPermissionHook = Arc::new(|_| {
            Box::pin(async move {
                PermissionReply {
                    allow: true,
                    always: false,
                    message: None,
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            })
        });
        let backend = AcpBackend::with_permission_mode(PermissionMode::Ask);
        backend.set_im_permission_hook(Some(hook));
        let chan = std::sync::Mutex::new(Some(client_side));
        let backend = backend.with_mock_factory(Arc::new(move || {
            chan.lock()
                .unwrap()
                .take()
                .expect("mock 通道只建连一次（同 conv 复用长驻连接）")
        }));
        let workdir = std::env::temp_dir();
        let (tx, _rx) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        backend
            .run(
                run_ctx("conv-gemini", &workdir, {
                    let (sx, rx) = tokio::sync::mpsc::channel(1);
                    drop(sx);
                    rx
                }),
                "hi",
                None,
                tx,
            )
            .await
            .expect("run 应成功");
        // 等审批响应经 spawn 任务记录（run 已完成，连接长驻）。
        for _ in 0..250 {
            if outcome_seen.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // 先 bind 再 match：MutexGuard 临时值不能活到 match 结束（借用悬垂）。
        let outcome = outcome_seen.lock().unwrap().take();
        match outcome {
            Some(RequestPermissionOutcome::Selected(sel)) => {
                assert_eq!(
                    sel.option_id.0.as_ref(),
                    "allow_once",
                    "Ask 档审批放行应答 allow_once（绝不误选首位的 allow_always）"
                );
            }
            other => panic!("审批响应应选中 allow_once 选项: {other:?}"),
        }
    }

    // ------------------------------------------------------------------
    // B2/P5-14：per-conv 连接行为测试（in-process 假 agent，无子进程）。
    //
    // 假 agent = SDK `Agent` role 挂在 `Channel::duplex()` 一端：处理
    // initialize/session/new/session/load/session/prompt，prompt 到达后先推一条
    // AgentMessageChunk 通知，再等 release 闸门放行才回 PromptResponse——用闸门
    // 模拟「长任务」，验证两 conv 不互相阻塞、单 conv cancel 不杀另一 conv。
    // ------------------------------------------------------------------

    /// 起一个假 agent，返回 client 侧 Channel 端点 + prompt 完成闸门
    /// （watch：send(true) 放行本轮 turn）。
    fn spawn_mock_agent(
        session_prefix: &'static str,
    ) -> (Channel, tokio::sync::watch::Sender<bool>) {
        let (agent_side, client_side) = Channel::duplex();
        let (release_tx, mut release_rx) = tokio::sync::watch::channel(false);
        let sid = format!("{session_prefix}-s1");
        let sid_for_prompt = sid.clone();
        tokio::spawn(async move {
            let _ = Agent
                .builder()
                .name(format!("mock-{session_prefix}"))
                .on_receive_request(
                    async move |req: InitializeRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(
                            InitializeResponse::new(req.protocol_version)
                                .agent_capabilities(AgentCapabilities::new()),
                        )
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: NewSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(NewSessionResponse::new(sid.clone()))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: LoadSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(LoadSessionResponse::new())
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |req: PromptRequest, responder, cx: ConnectionTo<_>| {
                        // 先推一条流式文本（走 session/update 通知路径）。
                        cx.send_notification(SessionNotification::new(
                            sid_for_prompt.clone(),
                            SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                ContentBlock::Text(TextContent::new(format!(
                                    "echo:{}",
                                    req.prompt.first().and_then(text_of).unwrap_or_default()
                                ))),
                            )),
                        ))?;
                        // 等闸门放行（模拟长任务）。
                        while !*release_rx.borrow_and_update() {
                            if release_rx.changed().await.is_err() {
                                break;
                            }
                        }
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_side)
                .await;
        });
        (client_side, release_tx)
    }

    /// 按注入顺序给每个新 conv 分发一条 mock 通道。
    fn backend_with_mocks(a: Channel, b: Channel) -> AcpBackend {
        let which = std::sync::Mutex::new(std::collections::VecDeque::from(vec![a, b]));
        AcpBackend::new().with_mock_factory(Arc::new(move || {
            which
                .lock()
                .unwrap()
                .pop_front()
                .expect("mock 通道按 conv 建连顺序注入")
        }))
    }

    /// P5-14：conv A 挂长任务期间，conv B 不被 head-of-line 阻塞、独立完成；
    /// 两 conv 各持一条独立连接。
    #[tokio::test]
    async fn conv_b_completes_while_conv_a_hangs() {
        let (chan_a, release_a) = spawn_mock_agent("a");
        let (chan_b, release_b) = spawn_mock_agent("b");
        let backend = std::sync::Arc::new(backend_with_mocks(chan_a, chan_b));
        let workdir = std::env::temp_dir();

        // A 先跑且挂起（闸门不放行）。注意 future 是惰性的：必须 tokio::spawn
        // 驱动，连接才会真正建立、消费工厂里的第一条 mock 通道。
        let (tx_a, _rx_a) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let a = backend.clone();
        let wd = workdir.clone();
        let run_a = tokio::spawn(async move {
            let _ = a
                .run(
                    run_ctx("conv-a", &wd, {
                        let (sx, rx) = tokio::sync::mpsc::channel(1);
                        drop(sx);
                        rx
                    }),
                    "slow",
                    None,
                    tx_a,
                )
                .await;
        });
        tokio::time::sleep(Duration::from_millis(300)).await;

        // B 起跑并立即放行其闸门——旧全局单连接串行模型下 B 的 prompt 排在 A
        // 之后，即便闸门开了也拿不到响应；per-conv 模型下 B 应立即完成。
        let (tx_b, _rx_b) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let run_b = backend.run(
            run_ctx("conv-b", &workdir, {
                let (sx, rx) = tokio::sync::mpsc::channel(1);
                drop(sx);
                rx
            }),
            "fast",
            None,
            tx_b,
        );
        let mut run_b = std::pin::pin!(run_b);
        let _ = release_b.send(true);
        let out_b = tokio::time::timeout(Duration::from_secs(5), run_b.as_mut())
            .await
            .expect("B 不应被 A 的长任务阻塞（head-of-line）")
            .expect("B run 应成功");
        assert_eq!(out_b.final_text, "echo:fast");

        // 两条连接独立存在（A 挂着、B 仍存活）。
        {
            let conns = backend.conns.lock().await;
            let a = conns.get("conv-a").expect("A 连接应存在");
            let b = conns.get("conv-b").expect("B 连接应存在");
            assert_ne!(Arc::as_ptr(a), Arc::as_ptr(b), "两 conv 应各持独立连接");
        }

        // 清理：放行 A 让其完成，防 task 泄漏。
        let _ = release_a.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), run_a).await;
    }

    /// P5-14：单 conv cancel（run future drop，模拟 dispatch agent_timeout）只杀
    /// 该会话连接；另一 conv 照常完成。
    #[tokio::test]
    async fn cancel_conv_a_does_not_kill_conv_b() {
        let (chan_a, _release_a) = spawn_mock_agent("a"); // A 永不放行
        let (chan_b, release_b) = spawn_mock_agent("b");
        let backend_for_a = std::sync::Arc::new(backend_with_mocks(chan_a, chan_b));
        let workdir = std::env::temp_dir();

        // A 挂起后被 cancel（abort run task = cancel_tx drop，模拟 dispatch
        // agent_timeout drop run future）。future 惰性，须 spawn 驱动建立连接。
        let (tx_a, _rx_a) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let a = backend_for_a.clone();
        let wd = workdir.clone();
        let run_a = tokio::spawn(async move {
            let _ = a
                .run(
                    run_ctx("conv-a", &wd, {
                        let (sx, rx) = tokio::sync::mpsc::channel(1);
                        drop(sx);
                        rx
                    }),
                    "slow",
                    None,
                    tx_a,
                )
                .await;
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        run_a.abort(); // 等 A 进入 prompt 后 cancel
                       // 等 A 的连接自摘除（cancel → break → task 退出 → map 自摘除）。
        for _ in 0..200 {
            if !backend_for_a.conns.lock().await.contains_key("conv-a") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            !backend_for_a.conns.lock().await.contains_key("conv-a"),
            "cancel 后 A 的连接应被回收"
        );

        // B 不受影响：照常完成。
        let (tx_b, _rx_b) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let run_b = backend_for_a.run(
            run_ctx("conv-b", &workdir, {
                let (sx, rx) = tokio::sync::mpsc::channel(1);
                drop(sx);
                rx
            }),
            "fast",
            None,
            tx_b,
        );
        let mut run_b = std::pin::pin!(run_b);
        let _ = release_b.send(true);
        let out_b = tokio::time::timeout(Duration::from_secs(5), run_b.as_mut())
            .await
            .expect("B 不应受 A cancel 影响")
            .expect("B run 应成功");
        assert_eq!(out_b.final_text, "echo:fast");
    }

    /// P2-13 回归：审批等待不得阻塞 SDK dispatch loop。mock agent 在 prompt 轮内
    /// 依次：① 发 request_permission（客户端 hook 挂起等闸门，不放行）；② 发一条
    /// 流式文本通知（排在权限请求**之后**——若 handler 内联 await，该通知与后续
    /// PromptResponse 全部积压）；③ spawn 后台任务等审批响应并记录；④ 立即回
    /// PromptResponse。修复前 run() 会被审批等待拖死（终态排在积压队列尾）；
    /// 修复后（cx.spawn）通知照常到达、run() 正常返回。放行闸门后另断言审批
    /// 响应正确送达（spawn 的任务完成了 respond 闭环）。
    #[tokio::test]
    async fn permission_wait_does_not_block_dispatch_loop() {
        let (agent_side, client_side) = Channel::duplex();
        let sid = "perm-s1".to_string();
        let sid_for_new = sid.clone();
        let (release_tx, release_rx) = tokio::sync::watch::channel(false);
        let release_for_hook = release_rx.clone();
        let outcome_seen: Arc<std::sync::Mutex<Option<RequestPermissionOutcome>>> =
            Arc::new(std::sync::Mutex::new(None));
        let outcome_cell = outcome_seen.clone();
        tokio::spawn(async move {
            let _ = Agent
                .builder()
                .name("mock-perm")
                .on_receive_request(
                    async move |req: InitializeRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(
                            InitializeResponse::new(req.protocol_version)
                                .agent_capabilities(AgentCapabilities::new()),
                        )
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: NewSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(NewSessionResponse::new(sid_for_new.clone()))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: LoadSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(LoadSessionResponse::new())
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: PromptRequest, responder, cx: ConnectionTo<_>| {
                        // AsyncFnMut 可能多次调用：嵌套 spawn 任务只能捕获
                        // 本次调用的克隆（从闭包捕获态 clone 到调用局部）。
                        let sid_req = sid.clone();
                        let sid_notif = sid.clone();
                        let cell = outcome_cell.clone();
                        // ① 权限请求（先入队；Ask 档 hook 将挂起等闸门）。
                        let mut tc =
                            ToolCallUpdate::new("tc-perm", ToolCallUpdateFields::default());
                        tc.fields.title = Some("Bash rm -rf /tmp/x".into());
                        let options = vec![
                            perm_option("allow", PermissionOptionKind::AllowOnce),
                            perm_option("reject", PermissionOptionKind::RejectOnce),
                        ];
                        let sent =
                            cx.send_request(RequestPermissionRequest::new(sid_req, tc, options));
                        // ② 流式文本通知：排在权限请求之后——修复前会被内联的
                        //    审批等待积压，永远到不了客户端。
                        cx.send_notification(SessionNotification::new(
                            sid_notif,
                            SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                ContentBlock::Text(TextContent::new("during-perm".to_string())),
                            )),
                        ))?;
                        // ③ 后台等审批响应并记录（不能内联 await：会堵死本 agent
                        //    的 dispatch loop，客户端的响应永远路由不进来）。
                        cx.spawn(async move {
                            let resp: RequestPermissionResponse = sent.block_task().await?;
                            *cell.lock().unwrap() = Some(resp.outcome);
                            Ok(())
                        })?;
                        // ④ 立即回 PromptResponse——断言核心：客户端不被审批
                        //    等待拖住。
                        responder.respond(PromptResponse::new(StopReason::EndTurn))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_side)
                .await;
        });

        // 审批 hook：等闸门放行才回答（allow = 放行）。watch::Receiver 可 Clone，
        // hook（Fn）每次调用持自己的克隆。
        let hook: ImPermissionHook = Arc::new(move |_ask| {
            let mut rx = release_for_hook.clone();
            Box::pin(async move {
                while !*rx.borrow_and_update() {
                    if rx.changed().await.is_err() {
                        // 发送端全丢（测试异常）：deny 兜底
                        return PermissionReply {
                            allow: false,
                            always: false,
                            message: None,
                            raw_text: None,
                            cancelled: false,
                            answers: None,
                        };
                    }
                }
                PermissionReply {
                    allow: true,
                    always: false,
                    message: None,
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            })
        });
        let backend = AcpBackend::with_permission_mode(PermissionMode::Ask);
        backend.set_im_permission_hook(Some(hook));
        let chan = std::sync::Mutex::new(Some(client_side));
        let backend = backend.with_mock_factory(Arc::new(move || {
            chan.lock()
                .unwrap()
                .take()
                .expect("mock 通道只建连一次（同 conv 复用长驻连接）")
        }));
        let workdir = std::env::temp_dir();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<AgentChunk>(64);

        // 闸门未放行（审批挂着）——run() 必须照常完成（5s 上限，修复前必超时）。
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            backend.run(
                run_ctx("conv-perm", &workdir, {
                    let (sx, rx) = tokio::sync::mpsc::channel(1);
                    drop(sx);
                    rx
                }),
                "hi",
                None,
                tx,
            ),
        )
        .await
        .expect("run() 不应被审批等待阻塞（P2-13：审批已 cx.spawn 出 dispatch loop）")
        .expect("run 应成功");
        // 权限请求之后的流式通知未被积压：进正文与 chunk 流。
        assert!(
            out.final_text.contains("during-perm"),
            "通知应穿透审批等待: {}",
            out.final_text
        );
        let mut saw_text = false;
        while let Ok(c) = rx.try_recv() {
            if matches!(&c, AgentChunk::Text(t) if t == "during-perm") {
                saw_text = true;
            }
        }
        assert!(saw_text, "during-perm 应作为 Text chunk 推达");

        // 放行闸门 → hook 放行 → spawn 的审批任务应答 allow 选项（respond 闭环）。
        let _ = release_tx.send(true);
        for _ in 0..250 {
            if outcome_seen.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let outcome = outcome_seen.lock().unwrap().take();
        match outcome {
            Some(RequestPermissionOutcome::Selected(sel)) => {
                assert_eq!(
                    sel.option_id.0.as_ref(),
                    "allow",
                    "hook 放行应送达 allow 选项"
                );
            }
            other => panic!("审批响应应经 spawn 任务正确送达: {other:?}"),
        }
    }

    /// B2：并发上限——超 [`MAX_CONCURRENT_CONNS`] 的新 conv 直接拒绝（可读错误），
    /// 已有 conv 不受影响。
    #[tokio::test]
    async fn concurrent_conn_cap_rejects() {
        let backend = AcpBackend::new().with_mock_factory(Arc::new(|| {
            // 此测试只验证 map 上限逻辑，不需要能说话的通道。
            let (client_side, _agent_side) = Channel::duplex();
            client_side
        }));
        // 预填 map 到上限：轻量连接（prompt_tx 存活的空 task，模拟活连接）。
        {
            let mut conns = backend.conns.lock().await;
            for i in 0..MAX_CONCURRENT_CONNS {
                let (tx, mut rx) = tokio::sync::mpsc::channel::<PromptReq>(8);
                tokio::spawn(async move { while rx.recv().await.is_some() {} });
                conns.insert(
                    format!("conv-{i}"),
                    Arc::new(LongLivedAcp {
                        prompt_tx: tx,
                        connect_error: Arc::new(Mutex::new(None)),
                        _task: tokio::spawn(async {}),
                    }),
                );
            }
        }
        // 超限：新 conv 被拒绝；已有 conv 复用不受影响。
        let err = match backend.long_lived("conv-extra", None).await {
            Err(e) => e,
            Ok(_) => panic!("超限的新 conv 应被拒绝"),
        };
        assert!(
            err.to_string().contains("上限"),
            "错误应说明并发上限: {err}"
        );
        assert!(
            backend.long_lived("conv-0", None).await.is_ok(),
            "已有 conv 应复用连接"
        );
    }

    /// 【错误不被吞】LoadSession 失败时，真实错误必须经 resp 写回 run 调用方
    /// （而非笼统的「长驻 ACP task 无响应」）。
    #[tokio::test]
    async fn load_session_failure_reports_real_error() {
        // 假 agent 只处理 initialize / session/new——session/load 未注册，
        // 客户端 LoadSession 请求会收到错误响应。
        let (agent_side, client_side) = Channel::duplex();
        tokio::spawn(async move {
            let _ = Agent
                .builder()
                .name("mock-no-load")
                .on_receive_request(
                    async move |req: InitializeRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(
                            InitializeResponse::new(req.protocol_version)
                                .agent_capabilities(AgentCapabilities::new()),
                        )
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: NewSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(NewSessionResponse::new("never-s1".to_string()))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_side)
                .await;
        });
        let chan = std::sync::Mutex::new(std::collections::VecDeque::from(vec![client_side]));
        let backend = AcpBackend::new().with_mock_factory(Arc::new(move || {
            chan.lock().unwrap().pop_front().expect("mock 通道")
        }));
        let workdir = std::env::temp_dir();
        let (tx, _rx) = tokio::sync::mpsc::channel::<AgentChunk>(64);

        let err = backend
            .run(
                run_ctx("conv-load-fail", &workdir, {
                    let (sx, rx) = tokio::sync::mpsc::channel(1);
                    drop(sx);
                    rx
                }),
                "hi",
                Some(&SessionId("old-sid".into())),
                tx,
            )
            .await
            .expect_err("LoadSession 失败应返回错误");
        let msg = err.to_string();
        assert!(
            msg.contains("load session"),
            "错误应携带真实原因（load session 失败）: {msg}"
        );
    }

    /// 【僵尸连接防御清理】remove_conn_if_same：仅当 map 条目与给定连接同 channel
    /// 时移除（不误删已被重建替代的新条目）。
    #[tokio::test]
    async fn remove_conn_if_same_only_removes_matching_entry() {
        let backend = AcpBackend::new();
        let (old_tx, _old_rx) = tokio::sync::mpsc::channel::<PromptReq>(8);
        let (new_tx, _new_rx) = tokio::sync::mpsc::channel::<PromptReq>(8);
        let old_ll = Arc::new(LongLivedAcp {
            prompt_tx: old_tx,
            connect_error: Arc::new(Mutex::new(None)),
            _task: tokio::spawn(async {}),
        });

        // map 中是 old_ll：同 channel → 移除。
        backend
            .conns
            .lock()
            .await
            .insert("conv-x".into(), old_ll.clone());
        backend.remove_conn_if_same("conv-x", &old_ll).await;
        assert!(
            !backend.conns.lock().await.contains_key("conv-x"),
            "同 channel 的旧条目应被移除"
        );

        // map 中已被重建的新条目：不同 channel → 不动。
        let rebuilt = Arc::new(LongLivedAcp {
            prompt_tx: new_tx,
            connect_error: Arc::new(Mutex::new(None)),
            _task: tokio::spawn(async {}),
        });
        backend
            .conns
            .lock()
            .await
            .insert("conv-x".into(), rebuilt.clone());
        backend.remove_conn_if_same("conv-x", &old_ll).await;
        assert!(
            backend.conns.lock().await.contains_key("conv-x"),
            "不同 channel（重建后的新条目）不应被误删"
        );
    }

    /// 【shutdown 无人调用的兜底】Drop for AcpBackend 释放 map 内全部连接条目
    /// （shutdown 未被 main 接线前的最小本 crate 方案）。
    #[tokio::test]
    async fn drop_releases_conn_entries() {
        let backend = AcpBackend::new();
        let conns = backend.conns.clone();
        let (tx, _rx) = tokio::sync::mpsc::channel::<PromptReq>(8);
        conns.lock().await.insert(
            "conv-z".into(),
            Arc::new(LongLivedAcp {
                prompt_tx: tx,
                connect_error: Arc::new(Mutex::new(None)),
                _task: tokio::spawn(async {}),
            }),
        );
        assert!(conns.lock().await.contains_key("conv-z"));
        drop(backend);
        assert!(
            conns.lock().await.is_empty(),
            "drop backend 后连接条目应被清空"
        );
    }

    // ---------------------------------------------------------------------
    // 真机集成测试（需 claude-agent-acp 已安装 + Claude 已认证），默认跳过：
    //   cargo test --package imagent-claude -- --ignored acp_e2e
    // ---------------------------------------------------------------------
    #[tokio::test]
    // serial：探针在进程内 set NO_PROXY（env 为进程全局，与其它动 env 的测试互斥）。
    #[serial_test::serial]
    #[ignore = "需 claude-agent-acp + Claude 认证；待真机校准"]
    async fn acp_e2e_say_hi() {
        // 探针环境注（v14 批 D-ACP 真机校准时确证）：宿主代理环境（https_proxy
        // 已设）下 sanitized_agent_command 的 env 消毒按 env_value_safe 逐键注入，
        // 宿主 NO_PROXY 常含逗号（如 "127.0.0.1,localhost,::1"）被判定不安全而
        // 跳过，https_proxy（无逗号）却正常注入——ACP 子进程对回环 gateway
        //（ANTHROPIC_BASE_URL=http://127.0.0.1:3425，经 ~/.claude settings.json
        // env 生效）的请求被强推入本地代理，流被掐断（真机上表现为上游 502 /
        // prompt cancelled，而宿主直连 gateway 一切正常）。探针进程内注入无逗号
        // 的 NO_PROXY=127.0.0.1（可通过 env_value_safe 校验）恢复回环直连。
        // v1.22：上述根因已在 core env_value_safe 修复（逗号 host 列表放行，
        // 见 agent_process.rs）——此 set_var 保留为显式回环保险，探针不依赖
        // 宿主 NO_PROXY 形态，逗号/无逗号宿主下均确定性直连。
        std::env::set_var("NO_PROXY", "127.0.0.1");
        // 端到端：spawn claude-agent-acp，session/new + session/prompt "say hi in one word"，
        // 断言收到非空 final_text。
        let backend = AcpBackend::new();
        let workdir = std::env::current_dir().unwrap();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let outcome = backend
            .run(
                run_ctx("e2e", &workdir, {
                    let (sx, rx) = tokio::sync::mpsc::channel(1);
                    drop(sx);
                    rx
                }),
                "Reply with exactly: hi",
                None,
                tx,
            )
            .await
            .expect("acp run 应成功");
        assert!(!outcome.final_text.is_empty(), "final_text 不应为空");
        // 至少收到一个 Final chunk。
        let mut got_final = false;
        while let Ok(chunk) = rx.try_recv() {
            if matches!(chunk, AgentChunk::Final(_)) {
                got_final = true;
            }
        }
        assert!(got_final, "应推送 Final chunk");
    }

    /// 真机探针（v14 批 D-ACP）：触发一次 `session/request_permission` 闭环并验证
    /// 权限放行真的发生——prompt 令 agent 用 Write 工具在沙盒内落一个文件，断言
    /// run 成功 + 沙盒文件存在（放行后工具才会执行）。跑在 Off 档（run_ctx 默认）
    /// 下，恰好回归验证「Off 自动放行恒选 AllowOnce」（acp.rs 裁决处）在真机
    /// options 上的表现：claude-agent-acp 0.70.0 实测 Bash 写/Write/Edit 序为
    /// `[reject_once, allow_once, allow_always]`、plan 退出为
    /// `[allow_always ×3, allow_once, reject_once]`（四形态均含 AllowOnce，取证
    /// 过程用带外 JSON-RPC 探针脚本完成，本测试是可复测的真机 harness 面）。
    /// 若未来 agent 版本改变 options 序致无 AllowOnce → Cancelled → 工具不执行
    /// → 文件缺失，本测试即抓住该形态漂移。
    ///
    /// 运行（与 say_hi 同需认证环境；沙盒固定 /tmp/acp_sandbox）：
    ///   cargo test --package imagent-claude -- --ignored acp_e2e_permission_probe --nocapture
    #[tokio::test]
    #[serial_test::serial]
    #[ignore = "需 claude-agent-acp + Claude 认证；真机权限闭环探针"]
    async fn acp_e2e_permission_probe() {
        // NO_PROXY 注入缘由见 acp_e2e_say_hi 探针环境注（回环 gateway 直连）。
        std::env::set_var("NO_PROXY", "127.0.0.1");
        let sandbox = std::path::PathBuf::from("/tmp/acp_sandbox");
        std::fs::create_dir_all(&sandbox).expect("沙盒目录应可创建");
        let target = sandbox.join("rs-probe.txt");
        let _ = std::fs::remove_file(&target);
        let backend = AcpBackend::new();
        let (tx, _rx) = tokio::sync::mpsc::channel::<AgentChunk>(64);
        let outcome = backend
            .run(
                run_ctx("e2e-perm", &sandbox, {
                    let (sx, rx) = tokio::sync::mpsc::channel(1);
                    drop(sx);
                    rx
                }),
                "Use the Write tool to create the file /tmp/acp_sandbox/rs-probe.txt \
                 with content: permission-probe-ok",
                None,
                tx,
            )
            .await
            .expect("acp run 应成功（权限请求应经 Off 档自动放行闭环完成）");
        assert!(!outcome.final_text.is_empty(), "final_text 不应为空");
        assert!(
            target.exists(),
            "Write 工具应在权限放行后真实落盘 {target:?}——若缺失说明 request_permission \
             闭环被 Cancelled（options 序漂移、无 AllowOnce）"
        );
        let content = std::fs::read_to_string(&target).expect("探针文件应可读");
        assert!(
            content.contains("permission-probe-ok"),
            "文件内容应含探针标记: {content}"
        );
    }
    /// H2（code-review v8）：ACP 命令消毒——env -i + 白名单前导；model 注入；
    /// 白名单之外的继承被物理切断。T9：config `acp_command` 与 env 同走消毒。
    #[test]
    #[serial_test::serial]
    fn sanitized_agent_command_env_isolation() {
        // R10（code-review v9）：宿主机设了 IMAGENT_ACP_COMMAND（生产配置项）
        // 时此前确定性失败——先清再断言；serial：env 是进程全局，与同文件的
        // agent_command_priority_config_env_default 互斥。
        std::env::remove_var("IMAGENT_ACP_COMMAND");
        // 无 model：env -i 前导 + 基础命令殿后。
        let cmd = AcpBackend::new().sanitized_agent_command(None);
        assert!(cmd.starts_with("/usr/bin/env -i "), "{cmd}");
        assert!(cmd.ends_with("claude-agent-acp"), "{cmd}");
        // PATH 在真实环境中必然存在且安全 → 一定被注入。
        assert!(cmd.contains("PATH="), "{cmd}");
        // 有 model：ANTHROPIC_MODEL 注入。
        let cmd2 = AcpBackend::new().sanitized_agent_command(Some("glm-5.3[1M]".into()));
        assert!(cmd2.contains("ANTHROPIC_MODEL=glm-5.3[1M]"), "{cmd2}");
        // 值含空格的键在真实环境难保证存在——形态由 safe 闭包保证（间接）：
        // 命令不含未加引号的空白赋值段。v1.22：赋值段值形态改经 core 共享
        // [`imagent_core::agent_process::env_value_safe`] 判定（按 K=V 拆键，
        // 值过闸即合法，NO_PROXY=127.0.0.1,localhost,::1 逗号 host 列表自此
        // 属合法赋值段）——原此处内联复刻旧字符集，与生产校验单边漂移，
        // v1.22 放行逗号后本测试误报「异常赋值段」，正是 v8-H2「同一防线
        // 两份清单」教训的测试面重演，故收敛到同一事实来源。
        for seg in cmd2.split_whitespace() {
            if seg.contains('=') {
                assert!(
                    seg.starts_with("/usr/bin/env")
                        || seg.starts_with("claude")
                        || seg.split_once('=').is_some_and(|(_, v)| {
                            imagent_core::agent_process::env_value_safe(v)
                        }),
                    "异常赋值段: {seg}"
                );
            }
        }
        // v1.22 对照面（真元字符仍拒）：值含空白的白名单键须被消毒跳过——
        // 命令中不得出现该赋值段。修复前 NO_PROXY 逗号形态走的就是这条跳过
        // 路径（半注入态根因），放行逗号列表后用真不安全值锚定「跳过」语义
        // 未被放宽。
        let saved_tmpdir = std::env::var("TMPDIR").ok();
        std::env::set_var("TMPDIR", "a b");
        let cmd_guard = AcpBackend::new().sanitized_agent_command(None);
        match saved_tmpdir {
            Some(v) => std::env::set_var("TMPDIR", v),
            None => std::env::remove_var("TMPDIR"),
        }
        assert!(!cmd_guard.contains("TMPDIR="), "{cmd_guard}");
        // 自定义 shell 形态：env 前导照包、自定义串殿后。
        std::env::set_var("IMAGENT_ACP_COMMAND", "custom-agent --flag");
        let cmd3 = AcpBackend::new().sanitized_agent_command(None);
        assert!(cmd3.starts_with("/usr/bin/env -i "), "{cmd3}");
        assert!(cmd3.ends_with("custom-agent --flag"), "{cmd3}");
        // R12：JSON spec 形态不加 env 前导（原样透传给 SDK 解析）。
        std::env::set_var(
            "IMAGENT_ACP_COMMAND",
            r#"{"command":"npx","args":["-y","claude-agent-acp"]}"#,
        );
        let cmd4 = AcpBackend::new().sanitized_agent_command(None);
        assert!(cmd4.trim_start().starts_with('{'), "{cmd4}");
        assert!(!cmd4.contains("/usr/bin/env"), "{cmd4}");
        std::env::remove_var("IMAGENT_ACP_COMMAND");
        // T9：config 命令（with_agent_command）与 env 同走消毒——env -i 前导 +
        // 配置命令殿后（config 优先级高于 env，见 agent_command_priority）。
        std::env::set_var("IMAGENT_ACP_COMMAND", "from-env");
        let generic = AcpBackend::new().with_agent_command("opencode-acp --flag".into());
        let cmd5 = generic.sanitized_agent_command(None);
        assert!(cmd5.starts_with("/usr/bin/env -i "), "{cmd5}");
        assert!(cmd5.ends_with("opencode-acp --flag"), "{cmd5}");
        assert!(!cmd5.contains("from-env"), "{cmd5}");
        std::env::remove_var("IMAGENT_ACP_COMMAND");
    }

    /// 本批（gemini ACP）：env 白名单覆盖 Google 凭据两键（与 crates/gemini/
    /// src/backend.rs 的凭据透传清单同源）——gemini 经泛化 acp 装配时子进程
    /// 可认证；无关 env 仍被剥（S-2 隔离语义不变）；claude 三键不受影响。
    #[test]
    #[serial_test::serial]
    fn sanitized_agent_command_whitelists_gemini_credentials() {
        std::env::remove_var("IMAGENT_ACP_COMMAND");
        // 先存后清再设：env 进程全局（serial 互斥同文件其余 env 测试），结束恢复
        // 原值，不污染宿主机既有凭据态。
        const KEYS: [&str; 6] = [
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_AUTH_TOKEN",
            "GEMINI_API_KEY",
            "GOOGLE_API_KEY",
            "IMAGENT_ACP_TEST_UNRELATED_SECRET",
        ];
        let saved: Vec<(&str, String)> = KEYS
            .iter()
            .filter_map(|k| std::env::var(k).ok().map(|v| (*k, v)))
            .collect();
        for k in KEYS {
            std::env::remove_var(k);
        }
        std::env::set_var("ANTHROPIC_API_KEY", "test-anthropic-key");
        std::env::set_var("ANTHROPIC_BASE_URL", "https://api.test.local");
        std::env::set_var("ANTHROPIC_AUTH_TOKEN", "test-auth-token");
        std::env::set_var("GEMINI_API_KEY", "test-gemini-key");
        std::env::set_var("GOOGLE_API_KEY", "test-google-key");
        std::env::set_var("IMAGENT_ACP_TEST_UNRELATED_SECRET", "must-not-leak");

        let cmd = AcpBackend::new().sanitized_agent_command(None);
        assert!(cmd.starts_with("/usr/bin/env -i "), "{cmd}");
        // gemini（Google）两键存活。
        assert!(cmd.contains("GEMINI_API_KEY=test-gemini-key"), "{cmd}");
        assert!(cmd.contains("GOOGLE_API_KEY=test-google-key"), "{cmd}");
        // claude 三键不受影响。
        assert!(
            cmd.contains("ANTHROPIC_API_KEY=test-anthropic-key"),
            "{cmd}"
        );
        assert!(
            cmd.contains("ANTHROPIC_BASE_URL=https://api.test.local"),
            "{cmd}"
        );
        assert!(
            cmd.contains("ANTHROPIC_AUTH_TOKEN=test-auth-token"),
            "{cmd}"
        );
        // 白名单之外的 env 仍被物理切断。
        assert!(!cmd.contains("IMAGENT_ACP_TEST_UNRELATED_SECRET"), "{cmd}");

        // 恢复宿主机原值。
        for k in KEYS {
            std::env::remove_var(k);
        }
        for (k, v) in saved {
            std::env::set_var(k, v);
        }
    }

    /// 代理族 8 键的 env 存档与清空（返回原值供测试尾恢复——env 进程全局，
    /// serial 用例间互斥，亦不得污染宿主机部署态）。清单直接引用生产面
    /// [`PROXY_FAMILY_KEYS`]，测试面不再另抄一份 8 键清单。
    fn save_and_clear_proxy_family() -> Vec<(&'static str, String)> {
        let saved: Vec<(&'static str, String)> = PROXY_FAMILY_KEYS
            .iter()
            .filter_map(|k| std::env::var(k).ok().map(|v| (*k, v)))
            .collect();
        for k in PROXY_FAMILY_KEYS {
            std::env::remove_var(k);
        }
        saved
    }

    /// [`save_and_clear_proxy_family`] 的恢复对（先存后清，收尾原样回填）。
    fn restore_proxy_family(saved: Vec<(&'static str, String)>) {
        for (k, v) in saved {
            std::env::set_var(k, v);
        }
    }

    /// 代理族 fate-binding 回归钉（agent_process.rs AGENT_RUNTIME_ENV v1.22
    /// 「同门同命」契约的调用侧落地）：含空白 NO_PROXY 手写形态
    /// （`"127.0.0.1, localhost"`——host_list_shape 段内禁空白，被拒）与合法
    /// https_proxy 并存时，**整族不注入**。修复前逐键独立命运会把
    /// https_proxy 照注成「有代理无排除」半注入态（v1.61.0 修的 ACP 回环
    /// gateway 502 同机制）。serial：env 进程全局，与同文件其余 env 用例互斥。
    #[test]
    #[serial_test::serial]
    fn proxy_family_binding_rejects_partial_family() {
        std::env::remove_var("IMAGENT_ACP_COMMAND");
        let saved = save_and_clear_proxy_family();
        std::env::set_var("NO_PROXY", "127.0.0.1, localhost");
        std::env::set_var("https_proxy", "http://127.0.0.1:8118");

        let cmd = AcpBackend::new().sanitized_agent_command(None);

        // 整族跳过：8 键赋值段一律不出现（被拒的 NO_PROXY 与同门的
        // https_proxy 均不得漏网）。
        for k in PROXY_FAMILY_KEYS {
            let needle = format!("{k}=");
            assert!(!cmd.contains(&needle), "代理族键 {k} 应被整族跳过: {cmd}");
        }
        // fate-binding 不牵连族外键：PATH 照注、env -i 前导不变。
        assert!(cmd.starts_with("/usr/bin/env -i "), "{cmd}");
        assert!(cmd.contains("PATH="), "{cmd}");

        restore_proxy_family(saved);
    }

    /// fate-binding 对照面：全族 8 键合法 → 全族注入（不误伤）；附带清单
    /// 漂移钉——AGENT_RUNTIME_ENV 的代理键须恰为 [`PROXY_FAMILY_KEYS`]
    /// （agent_process.rs 常量区增删代理键时本测试红，提醒同步本文件）。
    #[test]
    #[serial_test::serial]
    fn proxy_family_all_safe_injects_and_keys_pinned() {
        std::env::remove_var("IMAGENT_ACP_COMMAND");
        let saved = save_and_clear_proxy_family();
        // 小写代理走同一族清单（同门同命对大小写键一视同仁）；NO_PROXY 为
        // v1.61.0 放行的逗号 host 列表形态。
        std::env::set_var("HTTP_PROXY", "http://proxy.local:8080");
        std::env::set_var("HTTPS_PROXY", "http://proxy.local:8443");
        std::env::set_var("ALL_PROXY", "socks5://proxy.local:1080");
        std::env::set_var("NO_PROXY", "127.0.0.1,localhost,::1");
        std::env::set_var("http_proxy", "http://proxy.local:8080");
        std::env::set_var("https_proxy", "http://proxy.local:8443");
        std::env::set_var("all_proxy", "socks5://proxy.local:1080");
        std::env::set_var("no_proxy", "127.0.0.1,localhost,::1");

        let cmd = AcpBackend::new().sanitized_agent_command(None);
        assert!(cmd.contains("HTTP_PROXY=http://proxy.local:8080"), "{cmd}");
        assert!(cmd.contains("HTTPS_PROXY=http://proxy.local:8443"), "{cmd}");
        assert!(cmd.contains("ALL_PROXY=socks5://proxy.local:1080"), "{cmd}");
        assert!(cmd.contains("NO_PROXY=127.0.0.1,localhost,::1"), "{cmd}");
        assert!(cmd.contains("http_proxy=http://proxy.local:8080"), "{cmd}");
        assert!(cmd.contains("https_proxy=http://proxy.local:8443"), "{cmd}");
        assert!(cmd.contains("all_proxy=socks5://proxy.local:1080"), "{cmd}");
        assert!(cmd.contains("no_proxy=127.0.0.1,localhost,::1"), "{cmd}");

        restore_proxy_family(saved);

        // 清单漂移钉：AGENT_RUNTIME_ENV 中代理键（键名 case-insensitive 含
        // "proxy"）恰为本文件代理族 8 键。
        let mut in_list: Vec<&str> = imagent_core::agent_process::AGENT_RUNTIME_ENV
            .iter()
            .copied()
            .filter(|k| k.to_ascii_lowercase().contains("proxy"))
            .collect();
        let mut family = PROXY_FAMILY_KEYS.to_vec();
        in_list.sort_unstable();
        family.sort_unstable();
        assert_eq!(
            in_list, family,
            "AGENT_RUNTIME_ENV 代理段与本文件 PROXY_FAMILY_KEYS 漂移"
        );
    }

    // ------------------------------------------------------------------
    // T9（v13 产品批 #1）：泛化 ACP 装配（`agent = "acp"` + acp_command）。
    // ------------------------------------------------------------------

    /// 泛化装配的可见面：name 报 "acp"；NoStorage 直接放行任意 sid、本机扫描
    /// 为空、无转录导出（零 claude 假设）。
    #[test]
    fn no_storage_allows_every_session_and_scans_nothing() {
        let s = NoStorage;
        let wd = Path::new("/nonexistent-workdir");
        assert!(s.session_exists(wd, "any-session-id"));
        assert!(s.list_local_sessions(wd).is_empty());
        assert!(s.export_session_markdown(wd, "any-session-id").is_none());
    }

    /// 泛化装配的 Backend 可见面：name = "acp"（claude-acp 装配仍报
    /// "claude-acp"，见 name_is_claude_acp 回归锚）；/resume 本机段为空、
    /// /export None；能力位与 claude-acp 一致（FullLoop——审批闭环随协议走）。
    #[tokio::test]
    async fn generic_acp_backend_surface() {
        let b = AcpBackend::new().with_agent_command("opencode-acp".into());
        assert_eq!(b.name(), "acp");
        let wd = std::env::temp_dir();
        assert!(b.list_local_sessions(&wd).await.is_empty());
        assert!(b.export_session_markdown(&wd, "whatever").await.is_none());
        assert_eq!(b.permission_capability(), PermissionCapability::FullLoop);
        assert!(!b.supports_tool_allowlist());
        // claude-acp 装配（回归锚）：name 不受 builder 影响。
        assert_eq!(AcpBackend::new().name(), "claude-acp");
    }

    /// 泛化装配不做幽灵会话预检：传入一个 ~/.claude 里必然不存在的 sid，
    /// 仍直接发 session/load（mock 未注册 load 处理器 → 报真实 load 错误）。
    /// 若误用 ClaudeStorage 预检，此处会静默降级 session/new 而成功返回——
    /// 断言错误即证明走的是 NoStorage（不扫 ~/.claude）。
    #[tokio::test]
    async fn generic_acp_skips_claude_ghost_precheck() {
        let (agent_side, client_side) = Channel::duplex();
        tokio::spawn(async move {
            let _ = Agent
                .builder()
                .name("mock-no-load")
                .on_receive_request(
                    async move |req: InitializeRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(
                            InitializeResponse::new(req.protocol_version)
                                .agent_capabilities(AgentCapabilities::new()),
                        )
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .on_receive_request(
                    async move |_req: NewSessionRequest, responder, _cx: ConnectionTo<_>| {
                        responder.respond(NewSessionResponse::new("never-s1".to_string()))
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_to(agent_side)
                .await;
        });
        let chan = std::sync::Mutex::new(Some(client_side));
        let backend = AcpBackend::new().with_agent_command("opencode-acp".into());
        let backend = backend.with_mock_factory(Arc::new(move || {
            chan.lock()
                .unwrap()
                .take()
                .expect("mock 通道只建连一次（同 conv 复用长驻连接）")
        }));
        let workdir = std::env::temp_dir();
        let (tx, _rx) = tokio::sync::mpsc::channel::<AgentChunk>(64);

        let err = backend
            .run(
                run_ctx("conv-generic", &workdir, {
                    let (sx, rx) = tokio::sync::mpsc::channel(1);
                    drop(sx);
                    rx
                }),
                "hi",
                Some(&SessionId("ghost-sid-not-in-claude-dir".into())),
                tx,
            )
            .await
            .expect_err("NoStorage 不预检 → LoadSession 直达 mock（无 load 处理器必失败）");
        let msg = err.to_string();
        assert!(
            msg.contains("load session"),
            "应真实发出 session/load 而非降级 new: {msg}"
        );
        assert!(msg.contains("acp)"), "错误前缀应为泛化 name（acp）: {msg}");
    }
}
