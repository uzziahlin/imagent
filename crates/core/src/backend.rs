//! Agent 后端抽象 trait。

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::config::PermissionMode;
use crate::error::Result;
use crate::types::{AgentChunk, ConvId, LocalSession, RunOutcome, SessionId, TodoItem};

/// B3：backend 的权限审批能力档位（能力协商，dispatcher 启动时校验）。
///
/// - `FullLoop`：完整 IM 审批闭环（审批卡进 IM、等 y/n、超时 deny）——claude-cli
///   （MCP 回调）与 claude-acp（session/request_permission 经 [`ImPermissionHook`]
///   进 IM）；
/// - `NativeOnly`：只透传原生 CLI 档位（无 IM 闭环，但有原生 approval 参数可
///   映射 allowed_tools 收敛）——gemini（`--approval-mode`）；
/// - `Unsupported`：既无 IM 闭环也无可用原生审批参数——codex（exec 模式无
///   `--ask-for-approval`，仅有拒绝映射的 bypass 参数）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionCapability {
    /// IM 审批闭环（`permission_mode = ask/auto-claude` 可用）。
    FullLoop,
    /// 仅原生 CLI 档位透传（ask 档不可用）。
    NativeOnly,
    /// 无权限审批能力（ask 档不可用）。
    Unsupported,
}

impl PermissionCapability {
    /// 能力矩阵日志/错误信息用的短名。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullLoop => "full-loop(IM 审批闭环)",
            Self::NativeOnly => "native-only(仅原生 CLI 档位)",
            Self::Unsupported => "unsupported(无审批能力)",
        }
    }
}

/// T4（P1-3）：能力面矩阵判定——`allowed_tools` 为非全量白名单（非空且非
/// `["*"]` 语义，见 [`crate::backend_common::tools_unrestricted`]）× 后端不支持
/// 逐工具白名单（[`Backend::supports_tool_allowlist`] = false）→ 应告警：工具
/// 清单在该后端不按条目生效，工具面实际由后端自身机制决定（P1-3：两个
/// FullLoop 后端间安全配置静默分叉——CLI 收敛、ACP 全量）。
pub(crate) fn tool_allowlist_diverges(tools: &[String], supports_allowlist: bool) -> bool {
    !crate::backend_common::tools_unrestricted(tools) && !supports_allowlist
}

/// T4（P3-3）：`permission_mode = allow/deny` × 后端权限能力非
/// [`PermissionCapability::FullLoop`] → 应告警：该档位在此后端**无执行点**
/// （deny/allow 的执行位置在审批回调的固定答复，NativeOnly/Unsupported 后端
/// 没有审批回调），实际边界 = allowed_tools / 后端沙箱。ask/auto-claude 档位
/// 由启动 fail-closed 直接拒绝（不进告警面）；off 档位本就无 IM 侧决策。
pub(crate) fn perm_mode_lacks_execution(
    mode: crate::config::PermissionMode,
    capability: PermissionCapability,
) -> bool {
    matches!(
        mode,
        crate::config::PermissionMode::Allow | crate::config::PermissionMode::Deny
    ) && capability != PermissionCapability::FullLoop
}

/// B3：backend → dispatcher 的 IM 审批请求（与 claude-cli MCP 闭环同一语义通道；
/// ACP 的 `session/request_permission` 映射到此处）。
#[derive(Debug, Clone)]
pub struct ImPermissionAsk {
    /// 审批卡要投递的 IM 会话。
    pub conv_id: String,
    /// 路由用请求 id（router pending key）。
    pub request_id: String,
    /// 工具名（审批卡标题）。
    pub tool_name: String,
    /// 工具输入摘要（审批卡正文，调用方负责截断）。
    pub input_summary: String,
    /// v1.47 问题卡泛化（方案C 切片 1）：结构化问题载荷（AUQ 形态，
    /// [`crate::question::Question`]）。仅 codex `item/tool/requestUserInput`
    /// （合成 AUQ 出站）填充；`None` = 权限类请求，照旧走审批流。与
    /// `tool_name == [`crate::question::QUESTION_TOOL`]` **双条件绑定**构成
    /// dispatcher 侧问题卡护栏（`build_im_permission_hook`：仅该组合绕过审批集
    /// 过滤与会话 allow-set）——权限类请求无 questions 载荷，借道无效。
    pub questions: Option<Vec<crate::question::Question>>,
}

/// IM 审批回调：返回用户的完整表态 [`crate::permission::PermissionReply`]——
/// `allow=true` 放行；结构化答案（`answers`，问题卡提交）仅提问类请求
///（[`ImPermissionAsk::questions`] 非 None）有语义，后端适配层据此回填
/// （codex requestUserInput → `{"answers": {...}}`）。权限类请求只读 `allow`：
/// dispatcher 侧已把 Answered（答案不带放行）收敛为 deny 并剥掉 answers 载荷
///（fail-closed，见 `build_im_permission_hook`），后端不必自行防御。
/// dispatcher 注入（复用 PermissionRouter + platform 发卡），backend 在权限/
/// 提问请求到达时调用并阻塞等待用户表态。
pub type ImPermissionHook = Arc<
    dyn Fn(
            ImPermissionAsk,
        ) -> futures::future::BoxFuture<'static, crate::permission::PermissionReply>
        + Send
        + Sync,
>;

/// per-conv 引擎覆盖键前缀（批 A/2 多引擎 Dispatcher）：`/backend` 命令写入，
/// [`Dispatcher::resolve_backend`](crate::dispatch::Dispatcher) 在 run 入口解析。
/// 与 `workdir:<conv>` 同一张 store config KV 表；本模块是键名事实源——
/// core 命令层与 web 驾驶舱（批 B 视图子命令接入时）都从这里取读写辅助，
/// 杜绝键名漂移。
pub const BACKEND_KV_PREFIX: &str = "backend:";

/// per-conv 引擎覆盖的 config 键：`backend:<conv_id>`。值 = 注册表内的引擎名
///（如 `claude-cli` / `codex-app`）；不存在 = 跟随 config 默认引擎。
pub fn backend_key(conv_id: &str) -> String {
    format!("{BACKEND_KV_PREFIX}{conv_id}")
}

/// per-conv 会话级模型覆盖键前缀（v1.38 P1-a）：`/model` 命令写入，run 入口
/// 解析进 [`RoundContext::model`]。与 `backend:<conv>` 同一张 store config KV
/// 表、同风格键名；本模块是键名事实源。值 = 模型名（对该引擎非法时直接透传
/// ——引擎报错走既有失败卡）；不存在 / 空 = 引擎实例默认。
pub const MODEL_KV_PREFIX: &str = "model:";

/// per-conv 会话级模型覆盖的 config 键：`model:<conv_id>`。
pub fn model_key(conv_id: &str) -> String {
    format!("{MODEL_KV_PREFIX}{conv_id}")
}

/// per-conv 会话级思考深度覆盖键前缀（v1.38 P1-b）：`/effort` 命令写入，run
/// 入口解析进 [`RoundContext::effort`]。与 `model:<conv>` 同一张 store config
/// KV 表、同风格键名；本模块是键名事实源。值 = 引擎侧思考深度档（codex-app
/// 为 `low|medium|high`，`/effort` 白名单收敛）；不存在 / 空 = 引擎默认。
pub const EFFORT_KV_PREFIX: &str = "effort:";

/// per-conv 会话级思考深度覆盖的 config 键：`effort:<conv_id>`。
pub fn effort_key(conv_id: &str) -> String {
    format!("{EFFORT_KV_PREFIX}{conv_id}")
}

/// 单轮 agent 执行上下文（v1.38 P1-a：`Backend::run` 参数收敛）——**本轮定死、
/// 不随会话漂移**的执行环境参数整体收拢，`run` 本体只留语义核心三参（prompt /
/// session / chunks，见 [`Backend::run`]）。
///
/// 后续会话级执行面配置（如 effort / 审批档）在此追加字段即可，`run` 签名
/// 不再膨胀。
pub struct RoundContext<'a> {
    /// 当前会话标识（backend 用它给 MCP server 子进程标注当前 conv，以便权限
    /// 审批路由回正确的 IM 会话）。
    pub conv_id: &'a str,
    /// agent 工作根目录（cwd，非沙箱）。
    pub workdir: &'a Path,
    /// 允许的工具白名单（如 `["Read","Edit"]`）。
    pub allowed_tools: &'a [String],
    /// TaskList 预热种子（会话既有任务快照，含真实任务 id）。CLI 系 backend
    /// 把它作为待办累积器初值（跨轮 TaskUpdate 按 id 匹配 + 开局面板）；不关心
    /// 的 backend 忽略。
    pub initial_todos: &'a [TodoItem],
    /// 本轮模型覆盖（会话级 KV `model:<conv>` 的解析结果；None = 引擎实例默认
    /// ——config 基准 / CLI 自身默认）。消费点一律 ctx 优先、None 回退实例默认。
    pub model: Option<&'a str>,
    /// 本轮思考深度（v1.38 P1-b：会话级 KV `effort:<conv>` 的解析结果；None =
    /// 引擎默认——跟随引擎/账号配置）。消费点一律 ctx 优先、None 不下发（保持
    /// 现状字节）；本轮引擎不支持（[`Backend::supports_effort`] = false）时
    /// dispatcher 侧已被 `/effort` 挡下，backend 侧忽略即可。
    pub effort: Option<&'a str>,
    /// 本轮生效权限档位（v1.38 P1-b）= raw config 档 × 本轮引擎名
    /// （`effective_permission_mode`，run 入口现算——与 per-conv capability 门
    /// 同源同值，直接复用组装）。自带权限链的后端（claude-cli 的实例句柄 /
    /// 原生档）忽略本字段、行为零变化；codex-app 据此映射 thread/start|resume
    /// 的 `approvalPolicy`（`/perm` 全局热切 → raw 档变 → 下一条消息 run 入口
    /// 现算进 ctx → codex 会话免重启生效）。
    pub permission_mode: PermissionMode,
    /// 运行中转向通道（v1.17）——dispatcher 把运行中到达的用户消息经此注入
    /// 当轮（CLI 系 backend 转写 stdin user 行；实验校准：CLI 在下个工具边界
    /// 交付）。不支持的 backend 直接 drop（dispatcher 依
    /// [`Backend::supports_steering`] 决定是否启用）。
    pub steer: mpsc::Receiver<String>,
}

/// agent 后端抽象（无状态执行器）。
///
/// core 传入 `session`（续接）或 `None`（新建），Backend 执行并流式产出
/// chunks，返回 `RunOutcome`（含本次 session_id）。由 `claude` 等 crate 实现，
/// 注入到 `Dispatcher`。
#[async_trait]
pub trait Backend: Send + Sync {
    /// 执行一次 agent 调用。
    ///
    /// - `ctx`：本轮执行环境（会话标识 / 工作目录 / 工具白名单 / 任务种子 /
    ///   模型覆盖 / 转向通道），字段说明见 [`RoundContext`]；
    /// - `prompt`：用户文本；
    /// - `session`：`None` 新建，`Some(id)` 续接已存在会话；
    /// - `chunks`：流式分块通道，core 消费。
    ///
    /// v1.38 P1-a：原 8 个环境参数收敛为 [`RoundContext`]（历史演化提醒已
    /// 落地）；prompt / session / chunks 语义核心保持独立参数。
    async fn run(
        &self,
        ctx: RoundContext<'_>,
        prompt: &str,
        session: Option<&SessionId>,
        chunks: mpsc::Sender<AgentChunk>,
    ) -> Result<RunOutcome>;

    /// 是否支持运行中转向（v1.17）：dispatcher 据此决定运行中消息是注入当轮
    /// 还是排队下一轮。默认 false；claude-cli（control 通道）覆写 true。
    fn supports_steering(&self) -> bool {
        false
    }

    /// 优雅中断在飞 run：引擎级协议中断，超时兜底仍由调用方 abort。
    ///
    /// v1.37（P0）：`/stop` 先调本方法请求协议层中断（如 codex-app 对当前
    /// 在飞 turn 发 `turn/interrupt`，turn 回 interrupted 终态后 run 自然
    /// 返回，已产出文本照常落库）；调用方对 run 任务做**有界等待**，超时才
    /// abort（既有硬中断兜底，语义不变）。
    ///
    /// 默认 no-op：无协议中断通道的后端（claude-cli 的 ACP cancel 接线留
    /// 后续）直接走调用方超时 abort 兜底；无在飞 run 时实现应为 no-op。
    async fn interrupt_run(&self, _conv: &ConvId) {}

    /// v1.37：是否具备**有实效的**优雅中断能力（与 [`Backend::interrupt_run`]
    /// 配对的能力位）。默认 `false`——interrupt_run 为 no-op 的后端不得声明；
    /// dispatcher /stop 据此分流：`true` = 先 interrupt_run 再有界等待自然
    /// 结束（超时才 abort 兜底）；`false` = 保持既有**立即 abort**（无协议
    /// 中断通道时等待纯属白等，属 /stop UX 回退）。codex-app 覆写 `true`；
    /// claude-cli 接 ACP cancel 时与 interrupt_run 一并覆写。
    fn supports_graceful_interrupt(&self) -> bool {
        false
    }

    /// agent 类型，如 `"claude-cli"`。
    fn name(&self) -> &'static str;

    /// TaskList 预热冷启动（2026-09-01）：无持久化快照（sessions.task_todos 为
    /// NULL——/resume 恢复的电脑端会话 / 升级首轮 / 上轮中断）时，从 backend
    /// 本地存储推导该会话的任务终态（claude 系为 ~/.claude/projects 转录回放）。
    /// 返回 None = 无本地转录概念（core 降级为空种子）。同步调用，须无副作用。
    fn derive_task_todos(
        &self,
        _session_id: &str,
        _workdir: &std::path::Path,
    ) -> Option<Vec<TodoItem>> {
        None
    }

    /// P8-4：backend 原生权限模式透传覆盖（如 claude 的 `--permission-mode`）。
    /// None = 按档缺省（见各 backend）；Some = 显式值。默认 no-op（不支持原生
    /// 透传的后端忽略）；SIGHUP 热重载调用。
    fn set_native_permission_mode(&self, _mode: Option<String>) {}

    /// P8-4：是否支持原生权限模式透传（main 据此对「已配置但不支持」warn，
    /// 不静默忽略）。默认 false；claude-cli 覆写 true。
    fn supports_native_permission_mode(&self) -> bool {
        false
    }

    /// W1-2：运行时模型选择（`/model` 命令热设；None = backend/CLI 自身默认）。
    /// 进程内生效，重启/SIGHUP 恢复为 config 基准值（main 注入）。默认 no-op
    /// （不支持的后端忽略）；claude-cli（`--model`）与 claude-acp
    /// （ANTHROPIC_MODEL env）覆写。
    fn set_model(&self, _model: Option<String>) {}

    /// W1-2：当前生效的运行时模型（`/model` 展示用；None = 默认模型）。
    fn model(&self) -> Option<String> {
        None
    }

    /// v1.26 /mcp 热管理：热更新用户 MCP servers（值形如 {"mcpServers": {...}}，
    /// 与 mcp_config_path 文件源同构）。claude 系实现合并进每次 spawn 的
    /// --mcp-config；其余后端默认 no-op（无 MCP 通道）。
    fn set_user_mcp_servers(&self, _servers: serde_json::Value) {}

    /// W1-2：是否支持模型选择（不支持的后端 `/model` 回明确提示而非静默无效）。
    fn supports_model_selection(&self) -> bool {
        false
    }

    /// v1.38 P1-b：是否支持思考深度调节（`/effort` 命令；协议面为 codex
    /// app-server `turn/start` 的 `effort` 参数——0.166 schema 实证，见
    /// codex crate 侧注释）。默认 `false`；本批仅 codex-app 覆写 `true`。
    /// claude 的 thinking 预算透传留后续（headless spawn 参数面另有接线点，
    /// 不与本能力位共用）；gemini / codex-exec 无对应透传参数，`cmd_effort`
    /// 已按本能力位挡下、backend 侧无需防御。
    fn supports_effort(&self) -> bool {
        false
    }

    /// B3：权限审批能力声明（能力协商）。dispatcher 启动时校验：
    /// `permission_mode = ask/auto-claude`（needs_socket 闭环类档）而本能力非
    /// `FullLoop` 时 fail-closed 拒绝启动。默认 `Unsupported`，各 backend
    /// 如实覆写（claude-cli / claude-acp = FullLoop，gemini = NativeOnly）。
    fn permission_capability(&self) -> PermissionCapability {
        PermissionCapability::Unsupported
    }

    /// T4（P1-3）：是否支持 `allowed_tools` 的**逐工具白名单**收敛。
    /// `false` = 该后端不按清单逐工具限制工具面（配置完全不生效，或仅粗粒度
    /// 映射到后端自身机制）——core 据此在启动 / SIGHUP 热载 / `/perm` 热切时
    /// 告警（见 dispatch 的能力面矩阵告警）。默认 `false`；claude-cli 覆写
    /// `true`（`--allowedTools` 透传）。事实依据：claude-acp 无 ACP 等价机制
    /// （session/new 无工具白名单字段）；codex / gemini 仅把 allowed_tools
    /// 粗粒度收敛到 sandbox / approval-mode 档位（非逐工具白名单），均取默认。
    fn supports_tool_allowlist(&self) -> bool {
        false
    }

    /// B3：注入 IM 审批闭环回调（dispatcher `run()` 启动时调用一次）。
    /// 默认 no-op（无闭环的后端忽略）；claude-acp 接线后覆写。
    fn set_im_permission_hook(&self, _hook: Option<ImPermissionHook>) {}

    /// 列出与该 workdir 同项目的本机会话（P4-11 统一 `/resume`：电脑端开的
    /// agent 会话与 IM 会话合并展示）。默认空——无本机存储概念的 backend
    /// （codex/gemini）不参与合并，`/resume` 自动退化为纯 IM 历史。
    async fn list_local_sessions(&self, _workdir: &Path) -> Vec<LocalSession> {
        Vec::new()
    }

    /// W4-2：会话转录导出为 Markdown（`/export` 数据源）。返回 None = 该后端
    /// 不支持（codex/gemini 无本机可读存储或未接）。默认 None；claude 系覆写
    /// （`~/.claude/projects/<编码>/<id>.jsonl` → 人读对话转录）。
    async fn export_session_markdown(&self, _workdir: &Path, _session_id: &str) -> Option<String> {
        None
    }

    /// 进程退出前的显式清理（dispatcher.run() 返回后由 main 调用一次）。
    /// 默认 no-op；持有长驻资源的后端覆写（如 claude-acp 断开全部 per-conv
    /// 连接、kill ACP 子进程）。此前仅靠 Drop 兜底——Arc 泄漏/静态持有场景
    /// 下子进程会活到 OS 清理，显式接线让退出路径确定。
    async fn shutdown(&self) {}

    /// v1.32：OS 级沙箱状态（`/doctor` 安全维度展示；None = 该后端无沙箱
    /// 接线——codex/gemini 靠各自原生沙箱、ACP 不覆盖，见 SECURITY.md）。
    /// claude-cli 覆写（返回装配的 [`crate::sandbox::SandboxPlan`] 的
    /// status_line）。
    fn sandbox_status(&self) -> Option<String> {
        None
    }
}

#[cfg(test)]
mod backend_key_tests {
    use super::*;

    /// 键名布局钉住（/backend 命令写入与 run 入口解析的互通契约；web 批 B
    /// 视图子命令接入时同键复用）。
    #[test]
    fn backend_key_layout() {
        assert_eq!(BACKEND_KV_PREFIX, "backend:");
        assert_eq!(backend_key("feishu:ou_x"), "backend:feishu:ou_x");
        assert_eq!(backend_key("local:work"), "backend:local:work");
    }

    /// 会话级模型 KV 键名布局钉住（v1.38 P1-a：/model 命令写入与 run 入口
    /// 解析的互通契约；与 backend_key 同风格同表）。
    #[test]
    fn model_key_layout() {
        assert_eq!(MODEL_KV_PREFIX, "model:");
        assert_eq!(model_key("feishu:ou_x"), "model:feishu:ou_x");
        assert_eq!(model_key("local:work"), "model:local:work");
    }

    /// 会话级思考深度 KV 键名布局钉住（v1.38 P1-b：/effort 命令写入与 run 入口
    /// 解析的互通契约；与 model_key 同风格同表）。
    #[test]
    fn effort_key_layout() {
        assert_eq!(EFFORT_KV_PREFIX, "effort:");
        assert_eq!(effort_key("feishu:ou_x"), "effort:feishu:ou_x");
        assert_eq!(effort_key("local:work"), "effort:local:work");
    }
}
