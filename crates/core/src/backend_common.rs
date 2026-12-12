//! Backend 共享工具：三 CLI backend（claude/codex/gemini）共用的脚手架与常量，
//! 消除 `run()` 重复（见 `docs/internal/CODE_REVIEW.md` P1-1）。
//!
//! 设计：三 backend 的 `run()` 收缩为「构造 cmd + 适配闭包（自己的 parse_line →
//! [`CliEvent`]）+ 调 [`spawn_cli_backend`]」。各 backend 的 `stream::parse_line`
//! 保持不变（各自 `ParsedEvent`），由 backend 的适配闭包映射到统一的 [`CliEvent`]。

use std::process::Stdio;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncWriteExt, BufReader};

use crate::error::{CoreError, Result};
use crate::lineio::read_line_capped;
use crate::types::{
    AgentChunk, BackgroundTaskIssue, RunOutcome, SessionId, TodoItem, TodoStatus, UsageStats,
};

/// 三 CLI backend 的 stdout 行解析统一事件。各 backend 的适配闭包把自己的
/// `ParsedEvent` 映射到它。
#[derive(Debug, Clone)]
pub enum CliEvent {
    /// 纯 session 捕获（首次有效；如 claude Other/codex ThreadStarted/gemini Init）。
    Session(String),
    /// 中间文本（best-effort 推 IM；codex AgentMessage / gemini AssistantMessage /
    /// claude assistant 文本 B8）。同时作为 final_text 候选（按序拼接，见 B9）。
    Text(String),
    /// 同一条消息的**增量片段**（gemini stream-json 的 `delta:true`，T20 碎化
    /// 修复）：推 IM 的 chunk 语义与 [`CliEvent::Text`] 相同（流式卡片逐段
    /// append），但 final_text 累积**直接续接、不插 `\n\n`**——B9 的空行
    /// 分隔是给「多条完整消息」的，碎片之间补空行会把一句话拆成空行分隔的
    /// 碎段（真机症状：流式卡与 final_text 按碎片空行分隔）。
    TextDelta(String),
    /// W2-1：思考过程（claude assistant 的 thinking 块）——与 Text 分离，
    /// 不进 final_text、不进正文流，仅推 Thought chunk（卡片折叠展示）。
    Thought(String),
    /// 工具调用。`session` 供尽早捕获 session_id（如 claude ToolUse 带 session）。
    ToolUse {
        tool: String,
        input: String,
        session: Option<String>,
        /// W2-3：调用 id（与 ToolResult 精确配对）；后端拿不到为 None。
        id: Option<String>,
    },
    /// 工具结果。
    ToolResult {
        tool: String,
        output: String,
        /// W2-3：对应调用的 id（claude `tool_result.tool_use_id`）。
        id: Option<String>,
    },
    /// W2-2：任务清单（Claude Code TodoWrite 的结构化解析产物；全量替换语义）。
    TodoList { items: Vec<TodoItem> },
    /// 终止 + 最终文本（claude `result` 非 error）。`origin_kind` =
    /// Some("task-notification") 标识后台子任务完成通知轮（真机校准
    /// 2026-08-31）——读循环在活跃后台任务未清零时不因 Final 提前终止。
    Final {
        text: String,
        session: Option<String>,
        origin_kind: Option<String>,
    },
    /// background_tasks_changed：当前活跃后台任务数（真机校准 2026-08-31）。
    BgTasksChanged { active: usize },
    /// 明确的后台任务启动/转后台信号（如 claude `system/task_started` 且
    /// `is_backgrounded == true && awaited != true`，或 `system/task_updated` 且
    /// `patch.is_backgrounded == true`）。收到该信号而尚未收到此后权威快照
    /// `BgTasksChanged` 时，主轮 Final 不得立即停读或关 stdin。
    BgTaskHint,
    /// 终止 + 错误（claude `result` is_error / codex TurnFailed / gemini Error）。
    Error {
        text: String,
        session: Option<String>,
    },
    /// 终止信号无文本（codex TurnCompleted / gemini Result）；final 取最后 Text。
    Terminal { session: Option<String> },
    /// canUseTool 控制请求（claude `--input-format stream-json` 双工协议）：claude
    /// 需要工具审批时经 stdout 发出，宿主须回写 `control_response` 到 stdin（见
    /// [`ControlIo`]）。`input` 为工具入参原始 JSON；`subtype` 未知形态也透传
    /// （ responder 对非 can_use_tool 回 error，防 claude 挂起）。
    ControlRequest {
        request_id: String,
        subtype: String,
        tool_name: String,
        input: String,
    },
    /// token 用量/成本（claude result / codex turn.completed / gemini result 附带）。
    /// 由 spawn_cli_backend 累积合并进 RunOutcome.usage；多事件合并语义见
    /// [`UsageStats::merge`]（input/output 求和、cost 取最后非 None）。
    /// 注意：与终止事件同批（Multi）时应排在终止事件**之前**——终止事件会
    /// break 读取循环，排在后的 Usage 会被丢弃。
    Usage(UsageStats),
    /// 非致命 error 事件（codex 顶层 `error`，可能瞬时重连；B10）。不中断流，
    /// 仅记录内容——若最终无任何 final 文本，作为失败原因呈现。
    TransientError(String),
    /// 一行产出多个事件（B7：claude 一条 assistant/user 消息的 content[] 可含
    /// 多个并行 tool_use / tool_result 与文本，需全部产出）。由
    /// [`spawn_cli_backend`] 展开逐个处理；各 backend 适配闭包按需构造。
    Multi(Vec<CliEvent>),
    /// 非 JSON / 噪声，跳过。
    Skip,
}

/// 把 [`CliEvent::Multi`] 展平成事件序列（Multi 不嵌套，一层即可）。
fn flatten_event(ev: CliEvent, out: &mut Vec<CliEvent>) {
    match ev {
        CliEvent::Multi(evs) => out.extend(evs),
        other => out.push(other),
    }
}

/// 检测「Write 工具写图片文件」：tool 为 Write 且 input JSON 的 file_path
/// 扩展名是图片（png/jpg/jpeg/gif/webp/bmp），返回该路径；否则 None。
/// input 是 stream-json 的工具入参 JSON 字符串；非法 JSON / 缺 file_path 一律 None。
pub(crate) fn image_write_path(tool: &str, input: &str) -> Option<String> {
    if tool != "Write" {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(input).ok()?;
    let path = v.get("file_path")?.as_str()?;
    let lower = path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    const IMG_EXTS: [&str; 6] = ["png", "jpg", "jpeg", "gif", "webp", "bmp"];
    IMG_EXTS.contains(&lower.as_str()).then(|| path.to_string())
}

/// W2-2：解析 Claude Code 的 TodoWrite 工具入参为任务清单。input 形如
/// `{"todos":[{"content":"…","status":"pending|in_progress|completed", …}]}`。
/// 非 TodoWrite / 非法 JSON / 空 todos 返回 None（调用方按普通 ToolUse 处理）。
pub fn todo_write_items(tool: &str, input: &str) -> Option<Vec<TodoItem>> {
    if tool != "TodoWrite" {
        return None;
    }
    let v: serde_json::Value = serde_json::from_str(input).ok()?;
    let todos = v.get("todos")?.as_array()?;
    if todos.is_empty() {
        return None;
    }
    let items = todos
        .iter()
        .filter_map(|t| {
            let text = t.get("content")?.as_str()?.trim().to_string();
            if text.is_empty() {
                return None;
            }
            let status = match t.get("status").and_then(|s| s.as_str()) {
                Some("completed") => TodoStatus::Completed,
                Some("in_progress") => TodoStatus::InProgress,
                _ => TodoStatus::Pending,
            };
            Some(TodoItem {
                id: None,
                text,
                status,
            })
        })
        .collect::<Vec<_>>();
    (!items.is_empty()).then_some(items)
}

/// unix 进程组 kill 守卫（B5）：spawn 时 `process_group(0)` 把 CLI 子进程放进
/// 独立进程组；本守卫在 drop（run future 被 cancel / 超时 / Err 提前返回）时对
/// 整组 `killpg(SIGKILL)`，连孙进程（MCP server、Bash 工具）一并收割。正常
/// `wait` 成功后调用 [`GroupKillGuard::disarm`]（防 pid 复用误杀无关进程组）。
#[cfg(unix)]
struct GroupKillGuard {
    pgid: i32,
    armed: bool,
}

#[cfg(unix)]
#[allow(unsafe_code)] // 同上 Drop impl：libc::kill 局部豁免
impl GroupKillGuard {
    fn new(pgid: u32) -> Self {
        Self {
            pgid: pgid as i32,
            armed: true,
        }
    }

    /// 主动组杀 + disarm：终态超时路径用（孙进程持有 stderr 管道）。
    #[cfg(unix)]
    #[allow(unsafe_code)]
    fn killpg(&mut self) {
        if self.armed {
            // SAFETY：负 pid = 整组 SIGKILL，best-effort。
            unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
            self.armed = false;
        }
    }

    /// 正常退出路径解除武装。
    fn disarm(&mut self) {
        self.armed = false;
    }
}

#[cfg(unix)]
#[allow(unsafe_code)] // 局部豁免，先例同 instance.rs flock / dispatch::socket::peer_uid
impl Drop for GroupKillGuard {
    fn drop(&mut self) {
        if self.armed {
            // SAFETY：libc::kill 是 POSIX 简单系统调用，负 pid = 整个进程组，
            // best-effort（组已消散时 ESRCH，忽略返回值）。
            unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
        }
    }
}

/// 泛型 run 脚手架：spawn cmd → kill_on_drop + stdin null → 并发 stderr →
/// 读 stdout 循环（调 `parse` 映射到 [`CliEvent`]）→ session/final/error 收集 →
/// RunOutcome。三 CLI backend 共用，零行为差异（仅去重）。
///
/// `cmd` 由调用方构造好（cwd/args 已设；本函数统一加 stdin/stdout/stderr/kill_on_drop）。
/// `parse` 是各 backend 的「行 → CliEvent」适配闭包（T20 起 `FnMut`——gemini 的
/// delta 增量缓冲需要跨行状态，见 [`CliEvent::TextDelta`]）。`backend_name` 用于错误信息。
/// `passthrough_env`：S-2——本函数会先 `env_clear()`，再仅透传 [`ALWAYS_PASSTHROUGH_ENV`]
/// 以及调用方声明的这些 key（各 backend 传自己的 API key，最小授权）。传 `&[]` 则只透传
/// 运行时必需变量（PATH/HOME/...）。
/// canUseTool 控制通道上下文（claude 独有；其余 CLI 传 None）。审批决策经
/// [`crate::mcp::ask_via_socket`] 复用既有 permission.sock 路由（含 token 握手、
/// IM 审批卡、👍、always、超时 fail-closed——core 侧零改动）。
/// W2-2 扩展（真机校准 2026-08-30）：claude 2.x 用 Task* 工具族替代 TodoWrite
/// （实测形态：TaskCreate `{subject, description?, activeForm?}` 无 id——序号即
/// 创建顺序；TaskUpdate `{taskId, status?}`，status 语义与 [`TodoStatus`] 同构）。
/// 增量维护 (id, TodoItem) 列表，返回是否变化（变化即发全量 TodoList chunk）。
fn apply_task_tool(list: &mut Vec<(String, TodoItem)>, tool: &str, input_json: &str) -> bool {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(input_json) else {
        return false;
    };
    match tool {
        "TaskCreate" => {
            let Some(subject) = v.get("subject").and_then(|s| s.as_str()) else {
                return false;
            };
            // 真实任务 id 是**会话级连续编号**（真机校准 2026-08-30：--resume 后
            // 新任务 #3 而非 #1），创建时未知——先占位（空 id），由创建调用的
            // 工具结果（"Task #N created"）经 tool_use id 配对回填（见
            // [`resolve_task_create_result`]）。占位期间 TaskUpdate 匹配不到
            // 是安全的：模型引用 id 必然晚于创建结果返回。
            list.push((
                String::new(),
                TodoItem {
                    id: None,
                    text: subject.to_string(),
                    status: TodoStatus::Pending,
                },
            ));
            true
        }
        "TaskUpdate" => {
            let Some(task_id) = v.get("taskId").and_then(|t| t.as_str()) else {
                return false;
            };
            let status = v.get("status").and_then(|s| s.as_str());
            let subject = v.get("subject").and_then(|s| s.as_str());
            // 真机校准（2026-09-01 实测）：status=deleted 把任务从权威视图移除
            //（后续 TaskList 不再列出）——面板同步删行，而非回落 Pending。
            if status == Some("deleted") {
                let before = list.len();
                list.retain(|(id, _)| id != task_id);
                return list.len() != before;
            }
            let Some(entry) = list.iter_mut().find(|(id, _)| id == task_id) else {
                return false;
            };
            let mut changed = false;
            if let Some(s) = status {
                let mapped = match s {
                    "completed" => TodoStatus::Completed,
                    "in_progress" => TodoStatus::InProgress,
                    _ => TodoStatus::Pending,
                };
                if entry.1.status != mapped {
                    entry.1.status = mapped;
                    changed = true;
                }
            }
            if let Some(sub) = subject {
                if entry.1.text != sub {
                    entry.1.text = sub.to_string();
                    changed = true;
                }
            }
            changed
        }
        _ => false,
    }
}

/// Task\* 工具族的待办累积状态机（TaskList 预热重构，2026-09-01）。
/// 读循环（增量）与转录回放（冷启动兜底）**共用同一实现**——此前回放若另写
/// 一份逻辑必然漂移。语义与真机校准一致：
/// - Create 占位空 id → 结果 "Task #N created" 按 tool_use id 回填真实 id；
/// - Update 按真实 id 翻状态（`status=deleted` 删行）；
/// - List 的 USE 不改清单但记账，结果按 `#N [status] subject` 整表替换；
/// - ToolResult 事件无工具名（解析层恒空串），一律按 tool_use id 配对。
pub struct TaskTodosState {
    list: Vec<(String, TodoItem)>,
    /// TaskCreate 的 tool_use id → 占位行 index（结果到达回填真实 id）。
    pending_creates: std::collections::HashMap<String, usize>,
    /// TaskList 的 tool_use id（结果到达即整表替换）。
    pending_lists: std::collections::HashSet<String>,
}

impl TaskTodosState {
    /// `initial` 为播种快照（TaskList 预热；空 = 全新累积）。
    pub fn new(initial: Vec<TodoItem>) -> Self {
        Self {
            list: initial
                .into_iter()
                .map(|it| (it.id.clone().unwrap_or_default(), it))
                .collect(),
            pending_creates: std::collections::HashMap::new(),
            pending_lists: std::collections::HashSet::new(),
        }
    }

    /// 该 tool_use id 的结果是否需要本状态机消费（结果臂路由判据）。
    pub fn cares_about(&self, tool_use_id: &str) -> bool {
        self.pending_creates.contains_key(tool_use_id) || self.pending_lists.contains(tool_use_id)
    }

    fn snapshot(&self) -> Vec<TodoItem> {
        self.list
            .iter()
            .map(|(id, it)| TodoItem {
                id: (!id.is_empty()).then(|| id.clone()),
                ..it.clone()
            })
            .collect()
    }

    /// Task\* 的 ToolUse 到达。返回 Some(全量快照) = 有变化需发 chunk
    ///（TaskList 的 USE 恒 None——只记账，等结果整表替换）。
    pub fn on_tool_use(
        &mut self,
        tool: &str,
        input: &str,
        tool_use_id: Option<&str>,
    ) -> Option<Vec<TodoItem>> {
        let before = self.list.len();
        let applied = apply_task_tool(&mut self.list, tool, input);
        // TaskList 的 USE 不改清单（apply_task_tool 对其恒 false），但它的结果
        // 要做整表替换——记账必须独立于 applied（真机校准 2026-08-31 V3：
        // 原先 insert 写在 applied 分支内不可达）。
        if tool == "TaskList" {
            if let Some(t) = tool_use_id {
                self.pending_lists.insert(t.to_string());
            }
        }
        if applied {
            if tool == "TaskCreate" && before < self.list.len() {
                if let Some(t) = tool_use_id {
                    self.pending_creates.insert(t.to_string(), before);
                }
            }
            return Some(self.snapshot());
        }
        None
    }

    /// Task\* 的 ToolResult 到达（无工具名，按 tool_use id 配对；同一 id 二次
    /// 到达自然 no-op——记账已消费）。返回 Some(全量快照) = 有变化需发 chunk。
    pub fn on_tool_result(
        &mut self,
        tool_use_id: Option<&str>,
        output: &str,
    ) -> Option<Vec<TodoItem>> {
        let tuid = tool_use_id?;
        if let Some(index) = self.pending_creates.remove(tuid) {
            // TaskCreate 结果：回填真实 id（失败则移除占位行）。
            return resolve_task_create_result(&mut self.list, index, output)
                .then(|| self.snapshot());
        }
        if self.pending_lists.remove(tuid) {
            // TaskList 结果：全量权威快照整表替换（含桌面端历史任务）。
            if let Some(snap) = parse_task_list_snapshot(output) {
                self.list = snap;
                return Some(self.snapshot());
            }
            return None;
        }
        None
    }

    /// 终态快照（含真实任务 id；播种遗留 + 本轮变化）。
    pub fn finish(self) -> Vec<TodoItem> {
        self.snapshot()
    }

    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }
}

/// TaskList 工具结果 → 全量待办快照（真机校准 2026-08-30 实测形态：每行
/// `#N [status] subject`）。桌面端（Claude Code 终端）创建的任务也在此权威
/// 视图中——模型 resume 后调 TaskList 即可让面板补全历史任务。无任何可解析
/// 行返回 None（不动既有清单）。
fn parse_task_list_snapshot(output: &str) -> Option<Vec<(String, TodoItem)>> {
    let mut out = Vec::new();
    for line in output.lines() {
        let line = line.trim();
        let Some(rest) = line.strip_prefix('#') else {
            continue;
        };
        let Some(sp) = rest.find(' ') else { continue };
        let (id, rest2) = rest.split_at(sp);
        if id.is_empty() || !id.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }
        let Some(open) = rest2.find('[') else {
            continue;
        };
        let Some(close) = rest2.find(']') else {
            continue;
        };
        if open >= close {
            continue;
        }
        let status = match &rest2[open + 1..close] {
            "completed" => TodoStatus::Completed,
            "in_progress" => TodoStatus::InProgress,
            _ => TodoStatus::Pending,
        };
        let text = rest2[close + 1..].trim();
        if text.is_empty() {
            continue;
        }
        out.push((
            id.to_string(),
            TodoItem {
                id: Some(id.to_string()),
                text: text.to_string(),
                status,
            },
        ));
    }
    (!out.is_empty()).then_some(out)
}

/// TaskCreate 工具结果回填：解析 `Task #N created successfully`（实测形态），
/// 回填占位条目的真实 id；无该形态（失败）则移除占位行（防幽灵清单项）。
/// 返回是否变化（变化即重发快照）。
fn resolve_task_create_result(
    list: &mut Vec<(String, TodoItem)>,
    index: usize,
    output: &str,
) -> bool {
    let real_id = output
        .find("Task #")
        .and_then(|i| {
            output[i + 6..]
                .chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .parse::<u32>()
                .ok()
        })
        .map(|n| n.to_string());
    match real_id {
        Some(id) => {
            if list.get(index).is_some_and(|(cur, _)| cur.is_empty()) {
                list[index].0 = id;
                true
            } else {
                false
            }
        }
        None => {
            // 创建失败：移除占位行（保持 display 顺序）。
            if index < list.len() {
                list.remove(index);
                true
            } else {
                false
            }
        }
    }
}

pub struct ControlIo {
    /// permission.sock 路径。
    pub sock: String,
    /// 会话 id（审批卡路由用）。
    pub conv_id: String,
    /// 审批预算（= config permission_ask_timeout_secs）。
    pub ask_timeout: std::time::Duration,
    /// 启动即写入子进程 stdin 的首条消息（SDK 式 user 消息 JSON 行——
    /// `--input-format stream-json` 模式下 prompt 经 stdin 投递）。
    pub initial_stdin_message: String,
}

/// steering（v1.17，实验校准 2026-09-01）：运行中转向消息 → stdin 的
/// stream-json user 行（与初始 prompt 同构）。CLI 在**下个工具边界**交付并
/// 改道（不打断轮次、审批挂起期间扣住、连发多条自动合并——三项均实测）。
fn steer_user_message(text: &str) -> String {
    format!(
        "{}\n",
        serde_json::json!({
            "type": "user",
            "message": { "role": "user", "content": [ { "type": "text", "text": text } ] }
        })
    )
}

/// 把一个值序列化成 JSON 文本（[`ordered_object_json`] 的值片段）。
/// `serde_json::Value` / `String` 序列化不可失败；万一失败给 `null`（Claude Code
/// 据此拒绝该响应，fail-closed）。
fn json_text<T: serde::Serialize + ?Sized>(value: &T) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".to_string())
}

/// 保序 JSON 对象：`(键, 值 JSON 文本)` 列表 → `{"k1":v1,"k2":v2}`，键序 = 列表
/// 顺序，键经 serde_json 转义。**不用 `serde_json::Map`**——它的迭代序随
/// `preserve_order` 特性有无而变（本仓库该特性只在整包二进制的构建图里被统一
/// 进来，单编 core 时没有），承载不了字节级键序契约。
fn ordered_object_json(pairs: &[(String, String)]) -> String {
    let mut out = String::from("{");
    for (i, (key, value)) in pairs.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&json_text(key));
        out.push(':');
        out.push_str(value);
    }
    out.push('}');
    out
}

/// v1.45 问题卡回填：`tool_name` 是 [`crate::question::QUESTION_TOOL`] 且回复带
/// 结构化答案并至少命中 input 里的一题（见
/// [`crate::question::updated_input_answers`]）才返回 `Some`。
///
/// 产出形态（实验实证 Claude Code 2.1.332：`allow` + `updatedInput.answers` 让
/// AskUserQuestion 成功，`answers` 以**题面原文**为键；只回 `allow` 得到「用户
/// 未回答」）：`updatedInput` = input 对象各键（原样、原序）+ **末尾** `answers`
/// （内部键序 = input.questions 的顺序；单答案是字符串、多答案是字符串数组）。
fn control_response_answered_line(
    request_id: &str,
    reply: &crate::permission::PermissionReply,
    tool_name: &str,
    input: &serde_json::Value,
) -> Option<String> {
    if tool_name != crate::question::QUESTION_TOOL {
        return None;
    }
    let answers = crate::question::updated_input_answers(input, reply.answers.as_deref())?;
    let mut pairs: Vec<(String, String)> = input
        .as_object()?
        .iter()
        .map(|(k, v)| (k.clone(), json_text(v)))
        .collect();
    let answers_json = ordered_object_json(
        &answers
            .iter()
            .map(|(k, v)| (k.clone(), json_text(v)))
            .collect::<Vec<_>>(),
    );
    pairs.push(("answers".to_string(), answers_json));
    Some(format!(
        concat!(
            "{{\"type\":\"control_response\",\"response\":{{\"subtype\":\"success\",",
            "\"request_id\":{},\"response\":{{\"behavior\":\"allow\",",
            "\"message\":\"\",\"updatedInput\":{}}}}}}}\n"
        ),
        json_text(request_id),
        ordered_object_json(&pairs),
    ))
}

/// 组装 control_response 响应行（写回子进程 stdin）。形态按 Agent SDK 双工协议
/// （**待真机校准**：字段名/大小写以实测为准，错则 claude 视为未答复挂起——
/// 兜底见 spawn 循环的 error 响应）。
///
/// v1.45：`tool_name` 是 AskUserQuestion 且回复带结构化答案时改写为 `allow` +
/// `updatedInput`（见 [`control_response_answered_line`]）；其余情况（普通审批 /
/// 答非所问 / 超时 / 取消 / legacy 路径）输出与 v1.44 **逐字节一致**的
/// `{behavior, message}`。
fn control_response_line(
    request_id: &str,
    reply: &crate::permission::PermissionReply,
    tool_name: &str,
    input: &serde_json::Value,
) -> String {
    if let Some(line) = control_response_answered_line(request_id, reply, tool_name, input) {
        return line;
    }
    // 真机校准（2026-08-30 实测 2.1.250）：request_id/subtype 嵌在 response 内、
    // 决定再嵌一层（顶层形态 claude 不认，表现为审批后无 tool_result）。
    // L16（code-review v8）：always 语义不回传 updatedPermissions——网关侧
    // session_allows 已短路后续同工具询问（route 路径），回传属死代码。
    let behavior = if reply.allow { "allow" } else { "deny" };
    let resp = serde_json::json!({
        "type": "control_response",
        "response": {
            "subtype": "success",
            "request_id": request_id,
            "response": {
                "behavior": behavior,
                "message": reply.message.clone().unwrap_or_default(),
            }
        }
    });
    format!("{resp}\n")
}

/// 收到明确后台启动信号但权威快照尚未确认时，主轮 Final 后的有界等待窗口。
const BG_UNCONFIRMED_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// 活跃后台任务快照清零（active == 0）后，等待最后一轮通知轮 result 或 EOF 的
/// 有界收尾窗口（期间收到通知轮实质进展事件会刷新该窗口）。
const BG_POST_ZERO_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

/// (code-review v14 批B) P1-5：主轮 Final 后 Active 态的 stdout 保活节拍——
/// 等待后台完成期间每此时长发空 Thought 喂狗（round 层 idle 时钟 `since_chunk`
/// 对任意 chunk 重置，与既有 keepalive 同款），后台任务静默超过 idle_timeout
/// 缺省 1200s 不再被看门狗误杀。取 5min = 看门狗缺省窗的 1/4：单拍丢失仍有
/// 3 拍余量，同时不会把静默期打成 chunk 洪流。
const BG_ACTIVE_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(5 * 60);

/// (code-review v14 批B) P1-5：主轮 Final 后 Active 态等待的总上限（Active
/// 持续总时长自权威快照确认活跃起算）——keepalive 节律消除看门狗误杀后，
/// 等待不能重新变回无界（keepalive 无限循环只是把无界藏进节拍里）。超限显式
/// 收尾，产出第六变体 [`BackgroundTaskIssue::ActiveTimeout`] 走既定判定面。
/// 默认 2h（远大于 idle_timeout 1200s：正常后台任务完成通知远早于此）。
/// config 可调接线待后续批补（config.rs 注入 `BgWaitPolicy.active_max`——
/// 字段即注入面，本常量为缺省档；生产路径现走 [`BgWaitPolicy::default`]）。
const BG_ACTIVE_MAX: std::time::Duration = std::time::Duration::from_secs(2 * 60 * 60);

#[derive(Debug, Clone, Copy)]
struct BgWaitPolicy {
    unconfirmed_wait: std::time::Duration,
    post_zero_wait: std::time::Duration,
    /// bg-Active 保活节拍（见 [`BG_ACTIVE_KEEPALIVE`]）。
    active_keepalive: std::time::Duration,
    /// bg-Active 等待总上限（见 [`BG_ACTIVE_MAX`]）。
    active_max: std::time::Duration,
}

impl Default for BgWaitPolicy {
    fn default() -> Self {
        Self {
            unconfirmed_wait: BG_UNCONFIRMED_WAIT,
            post_zero_wait: BG_POST_ZERO_WAIT,
            active_keepalive: BG_ACTIVE_KEEPALIVE,
            active_max: BG_ACTIVE_MAX,
        }
    }
}

/// 后台子任务的权威快照三态：区隔「从未确认」与「已确认无活跃任务」。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BgSnapshotState {
    /// 未收到后台启动信号，或权威快照已确认活跃数为 0。
    Idle,
    /// 已收到明确后台启动/转后台信号，但尚未收到此后的权威快照确认。
    Unconfirmed,
    /// 权威快照已确认存在 `n > 0` 个活跃后台任务。
    Active(usize),
}

/// 主轮 Final 后读循环的有界等待阶段。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BgWaitPhase {
    /// 无短超时窗（普通读循环或已确认 Active，由 dispatch 看门狗兜底）。
    None,
    /// 收到 BgTaskHint + 主轮 Final，有界等待权威快照到达。
    UnconfirmedSnapshot { deadline: tokio::time::Instant },
    /// 权威快照刚清零，有界等待最后一轮通知轮 result 或自然 EOF。
    PostZeroDrain { deadline: tokio::time::Instant },
}

/// stdout 读循环退出原因（用于评估后台收尾状态与诊断日志）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LoopExit {
    TerminalBreak,
    Eof,
    ReadError,
    BgWaitTimeout,
    /// (code-review v14 批B) P1-5：主轮 Final 后 Active 态等待超总上限
    ///（`BG_ACTIVE_MAX`）——keepalive 保活窗的显式收尾出口。
    ActiveTimeout,
}

impl LoopExit {
    fn as_str(&self) -> &'static str {
        match self {
            Self::TerminalBreak => "terminal_break",
            Self::Eof => "eof",
            Self::ReadError => "read_error",
            Self::BgWaitTimeout => "bg_wait_timeout",
            Self::ActiveTimeout => "active_timeout",
        }
    }
}

/// `BgTaskTracker::on_final` 的读循环决策。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinalAction {
    Break,
    KeepReading,
}

/// 后台子任务追踪纯状态机（无 IO，可独立单测）。
#[derive(Debug)]
struct BgTaskTracker {
    state: BgSnapshotState,
    wait_phase: BgWaitPhase,
    main_final_seen: bool,
    bg_notification_final_seen: bool,
    post_zero_activity: bool,
    /// (code-review v14 批B) P1-5：当前 Active episode 的起点（权威快照确认
    /// 活跃的时刻，Idle 清零即清锚）——Active 持续总时长上限的计时锚。不变
    /// 量：`state == Active(_) ⟹ active_since.is_some()`（进入 Active 只有
    /// `on_bg_tasks_changed` 一条路，进门即记锚；同 episode 内活跃数变化不重
    /// 计时，防止高频快照把上限无限续命）。
    active_since: Option<tokio::time::Instant>,
    last_result_kind: &'static str,
    policy: BgWaitPolicy,
}

impl BgTaskTracker {
    fn new(policy: BgWaitPolicy) -> Self {
        Self {
            state: BgSnapshotState::Idle,
            wait_phase: BgWaitPhase::None,
            main_final_seen: false,
            bg_notification_final_seen: false,
            post_zero_activity: false,
            active_since: None,
            last_result_kind: "none",
            policy,
        }
    }

    fn main_final_seen(&self) -> bool {
        self.main_final_seen
    }

    fn last_result_kind(&self) -> &'static str {
        self.last_result_kind
    }

    fn state_str(&self) -> &'static str {
        match self.state {
            BgSnapshotState::Idle => "idle",
            BgSnapshotState::Unconfirmed => "unconfirmed",
            BgSnapshotState::Active(_) => "active",
        }
    }

    fn active_count(&self) -> usize {
        match self.state {
            BgSnapshotState::Active(n) => n,
            BgSnapshotState::Idle | BgSnapshotState::Unconfirmed => 0,
        }
    }

    fn deadline(&self) -> Option<tokio::time::Instant> {
        match self.wait_phase {
            BgWaitPhase::None => None,
            BgWaitPhase::UnconfirmedSnapshot { deadline }
            | BgWaitPhase::PostZeroDrain { deadline } => Some(deadline),
        }
    }

    /// 收到明确后台启动/转后台信号。返回是否需发空 Thought 喂狗。
    fn on_bg_hint(&mut self, now: tokio::time::Instant) -> bool {
        match self.state {
            BgSnapshotState::Idle => {
                self.state = BgSnapshotState::Unconfirmed;
                self.bg_notification_final_seen = false;
                self.post_zero_activity = false;
                if self.main_final_seen {
                    self.wait_phase = BgWaitPhase::UnconfirmedSnapshot {
                        deadline: now + self.policy.unconfirmed_wait,
                    };
                    true
                } else {
                    false
                }
            }
            BgSnapshotState::Unconfirmed => {
                if self.main_final_seen {
                    if matches!(self.wait_phase, BgWaitPhase::UnconfirmedSnapshot { .. }) {
                        self.wait_phase = BgWaitPhase::UnconfirmedSnapshot {
                            deadline: now + self.policy.unconfirmed_wait,
                        };
                    }
                    true
                } else {
                    false
                }
            }
            // Active 不降级回 Unconfirmed；仅主轮结束后返回 true 喂狗。
            BgSnapshotState::Active(_) => self.main_final_seen,
        }
    }

    /// (code-review v14 批B) P1-5：主轮 Final 后 Active 态是否需要保活读取
    /// ——该窗口此前无界（`wait_phase = None` 由 dispatch 看门狗兜底），后台
    /// 任务静默超过 idle_timeout 被看门狗误杀（Final 权威文本永不发送、usage
    /// 不入账、bg 判定面全部缺席）。Unconfirmed / PostZeroDrain 走各自的有界
    /// 等待窗（远小于 idle_timeout），不需要保活。
    fn needs_bg_active_keepalive(&self) -> bool {
        self.main_final_seen && matches!(self.state, BgSnapshotState::Active(_))
    }

    /// Active 持续总时长上限时刻（自确认活跃起算，见
    /// [`BG_ACTIVE_MAX`]）；锚点缺失（非 Active）不设限。
    fn bg_active_deadline(&self) -> Option<tokio::time::Instant> {
        self.active_since.map(|s| s + self.policy.active_max)
    }

    /// 收到权威快照 `background_tasks_changed`。
    fn on_bg_tasks_changed(&mut self, active: usize, now: tokio::time::Instant) {
        let prev = self.state;
        if active > 0 {
            self.state = BgSnapshotState::Active(active);
            self.post_zero_activity = false;
            if prev != BgSnapshotState::Active(active) {
                self.bg_notification_final_seen = false;
            }
            if !matches!(prev, BgSnapshotState::Active(_)) {
                // P1-5：新 Active episode 起点（同 episode 活跃数变化不重计时）。
                self.active_since = Some(now);
            }
            if self.main_final_seen {
                // 取消短等待窗，回归保活等待（P1-5：定时喂狗 + 总上限）。
                self.wait_phase = BgWaitPhase::None;
            }
        } else {
            self.state = BgSnapshotState::Idle;
            self.active_since = None;
            // 仅从 Active / Unconfirmed 清零才开启收尾窗；重复 0 快照保持原 deadline，绝不续命。
            if self.main_final_seen && !matches!(prev, BgSnapshotState::Idle) {
                self.post_zero_activity = false;
                self.wait_phase = BgWaitPhase::PostZeroDrain {
                    deadline: now + self.policy.post_zero_wait,
                };
            }
        }
    }

    /// 收到 `Final`（主轮或后台通知轮）。
    fn on_final(&mut self, is_task_notification: bool, now: tokio::time::Instant) -> FinalAction {
        self.last_result_kind = if is_task_notification {
            "task-notification"
        } else {
            "main"
        };
        if !is_task_notification {
            self.main_final_seen = true;
            match self.state {
                BgSnapshotState::Idle => {
                    self.wait_phase = BgWaitPhase::None;
                    FinalAction::Break
                }
                BgSnapshotState::Unconfirmed => {
                    self.wait_phase = BgWaitPhase::UnconfirmedSnapshot {
                        deadline: now + self.policy.unconfirmed_wait,
                    };
                    FinalAction::KeepReading
                }
                BgSnapshotState::Active(_) => {
                    self.wait_phase = BgWaitPhase::None;
                    FinalAction::KeepReading
                }
            }
        } else if !self.main_final_seen {
            // 主轮尚未结束就先收到通知轮 result：绝不提前截断主轮。
            FinalAction::KeepReading
        } else {
            self.bg_notification_final_seen = true;
            self.post_zero_activity = false;
            match self.state {
                BgSnapshotState::Idle => {
                    self.wait_phase = BgWaitPhase::None;
                    FinalAction::Break
                }
                BgSnapshotState::Unconfirmed => {
                    self.wait_phase = BgWaitPhase::UnconfirmedSnapshot {
                        deadline: now + self.policy.unconfirmed_wait,
                    };
                    FinalAction::KeepReading
                }
                BgSnapshotState::Active(_) => {
                    self.wait_phase = BgWaitPhase::None;
                    FinalAction::KeepReading
                }
            }
        }
    }

    /// 通知轮实质进展事件处理完毕后刷新 `PostZeroDrain` 收尾窗。
    fn on_progress_event(&mut self, now: tokio::time::Instant) {
        if matches!(self.wait_phase, BgWaitPhase::PostZeroDrain { .. }) {
            self.post_zero_activity = true;
            self.wait_phase = BgWaitPhase::PostZeroDrain {
                deadline: now + self.policy.post_zero_wait,
            };
        }
    }

    /// 在主回复完成（`reached_terminal && error_text.is_none() && !final_text.is_empty()`）
    /// 的收尾路径上评估后台子任务是否存在未完成或状态未确认。
    fn evaluate_issue(
        &self,
        loop_exit: LoopExit,
        status: &std::io::Result<std::process::ExitStatus>,
        killed_on_shutdown: bool,
    ) -> Option<BackgroundTaskIssue> {
        let status_ok = status.as_ref().is_ok_and(|s| s.success());
        match loop_exit {
            LoopExit::TerminalBreak => None,
            // (code-review v14 批B) P1-5：Active 总上限超限——后台任务始终未
            // 收尾，主动收口（只在本态可能发生：读循环 Active 保活窗专属出口）。
            LoopExit::ActiveTimeout => Some(BackgroundTaskIssue::ActiveTimeout),
            LoopExit::BgWaitTimeout => match self.wait_phase {
                BgWaitPhase::UnconfirmedSnapshot { .. } => {
                    Some(BackgroundTaskIssue::UnconfirmedTimeout)
                }
                BgWaitPhase::PostZeroDrain { .. } => {
                    if self.bg_notification_final_seen
                        && !self.post_zero_activity
                        && !killed_on_shutdown
                        && status_ok
                    {
                        None
                    } else {
                        Some(BackgroundTaskIssue::PostZeroTimeout)
                    }
                }
                BgWaitPhase::None => None,
            },
            LoopExit::Eof | LoopExit::ReadError => match self.state {
                BgSnapshotState::Active(_) => Some(BackgroundTaskIssue::ExitedWhileActive),
                BgSnapshotState::Unconfirmed => Some(BackgroundTaskIssue::ExitedWhileUnconfirmed),
                BgSnapshotState::Idle => {
                    if matches!(self.wait_phase, BgWaitPhase::PostZeroDrain { .. }) {
                        if loop_exit == LoopExit::ReadError
                            || killed_on_shutdown
                            || !status_ok
                            || self.post_zero_activity
                        {
                            Some(BackgroundTaskIssue::PostZeroAbnormalExit)
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                }
            },
        }
    }
}

/// 诊断日志辅助：Unix 下提取子进程终止信号，非 Unix 恒 None。
fn exit_signal(status: &std::io::Result<std::process::ExitStatus>) -> Option<i32> {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        status.as_ref().ok().and_then(|s| s.signal())
    }
    #[cfg(not(unix))]
    {
        let _ = status;
        None
    }
}

/// windows 帧可选段 `backgroundTask` 与 /status 后台行共用的断面：最近一次
/// 后台任务判定（变体 + epoch 秒判定时刻）。serde 键名驼峰；`state` 字面量
/// 与 [`BackgroundTaskIssue::variant_name`]（metrics label 共用词表）逐字一致。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundTaskInfo {
    /// 判定结论（六变体之一；serde 输出即变体名）。
    pub state: BackgroundTaskIssue,
    /// 判定时刻（epoch 秒；SPA 相对时间与 /status 「N 前判定」共用口径）。
    pub at: i64,
}

/// 进程级最近一次后台任务判定 issue 的单槽记录（多机器场景下为最近值——
/// windows 帧语义与 peerChannelHealth 的进程级断面一致：这是**断面**而非
/// 逐 run 记账，时间戳供消费方判断新鲜度；进程重启即清零）。写入点唯一：
/// 判定出口 [`record_bg_issue`]（`spawn_cli_backend_with_bg_policy` 收尾汇聚
/// 点，peer::health 观测簿同款「观测布点 + 纯读评估」形态）。
static LAST_BG_ISSUE: LazyLock<parking_lot::Mutex<Option<BackgroundTaskInfo>>> =
    LazyLock::new(|| parking_lot::Mutex::new(None));

/// (code-review v14 批B) P1-5：bg-Active 保活窗的 stdout 进度等待——主轮
/// Final 后仍 Active（[`BgTaskTracker::needs_bg_active_keepalive`]）时，读
/// 循环先经本函数等待数据：数据未到期间每 `tick` 发一次空 Thought 喂狗
/// （round 层 idle 时钟 `since_chunk` 对任意 chunk 重置，与既有 keepalive
/// 同款——后台任务静默不再被判挂死误杀）；`active_deadline`（Active 总上限
/// 时刻）到点返回 `false`，调用方以 [`LoopExit::ActiveTimeout`] 收尾走既定
/// 判定面。返回 `true` = 已有数据可读（或 EOF / IO 错可判定），交给
/// `read_line_capped` 统一处理。
///
/// 实现纪律：**不用** `tokio::time::timeout(tick, read_line_capped(..))` 包
/// 一层再 continue——`read_line_capped` 非 cancel-safe（行内容已消费进其本地
/// buf，超时 drop 即丢字节，半行残段会喂坏后续解析）。本函数只竞速
/// `fill_buf`（取消安全：取消时数据留 BufReader 缓冲不消费），行组装仍完整
/// 复用 `read_line_capped`，不存在丢半行形态。
async fn wait_stdout_progress_or_tick<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    tick: std::time::Duration,
    active_deadline: Option<tokio::time::Instant>,
    chunks: &tokio::sync::mpsc::Sender<AgentChunk>,
) -> bool {
    use tokio::io::AsyncBufReadExt;
    // 进入即判超限（Final 落账可能晚于上限时刻——总上限不因 Final 推迟）。
    if active_deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
        return false;
    }
    loop {
        let sleep = tokio::time::sleep(tick);
        tokio::pin!(sleep);
        // biased + fill_buf 在前：数据已在缓冲时必走数据分支——keepalive 拍
        // 只在「整个 tick 内确实无数据」时发（随机轮询序下，runtime 线程长
        // 停顿后 elapsed 的 sleep 分支可能先于 Ready 的 fill_buf 被轮到，
        // 凭空多一拍）。数据持续在流时 sleep 永不接管——忙碌期不需要喂狗。
        tokio::select! {
            biased;
            r = reader.fill_buf() => {
                // Ok（有数据或 EOF）/Err 一律交回调用方走 read_line_capped：
                // fill_buf 不消费数据，重入结果一致（EOF → Ok(None)）。
                let _ = r;
                return true;
            }
            _ = &mut sleep => {
                if active_deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
                    return false;
                }
                // 空 Thought 与既有 keepalive 同款：不进正文/卡片，仅重置
                // dispatch 层 idle 计时（round.rs since_chunk 对任意 chunk 重置）。
                let _ = chunks.send(AgentChunk::Thought(String::new())).await;
            }
        }
    }
}

/// 判定出口单点记录（判定 issue 出现即覆盖写——单槽语义，保留最近一次）。
fn record_bg_issue(issue: BackgroundTaskIssue) {
    let at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    *LAST_BG_ISSUE.lock() = Some(BackgroundTaskInfo { state: issue, at });
}

/// 最近一次后台任务判定断面（None = 本进程启动以来尚无判定 issue——帧省键
/// / /status 显示正常）。纯读快照，不阻塞主链路；生产消费方为 windows 帧
/// `backgroundTask` 段投影（crates/web）与 /status 后台行（dispatch）。
pub fn background_task_info() -> Option<BackgroundTaskInfo> {
    LAST_BG_ISSUE.lock().clone()
}

#[allow(clippy::too_many_arguments)]
pub async fn spawn_cli_backend(
    cmd: tokio::process::Command,
    parse: impl FnMut(&str) -> CliEvent,
    chunks: tokio::sync::mpsc::Sender<AgentChunk>,
    backend_name: &'static str,
    passthrough_env: &[&str],
    control: Option<ControlIo>,
    initial_todos: Vec<TodoItem>,
    steer: Option<tokio::sync::mpsc::Receiver<String>>,
) -> Result<RunOutcome> {
    spawn_cli_backend_with_bg_policy(
        cmd,
        parse,
        chunks,
        backend_name,
        passthrough_env,
        control,
        initial_todos,
        steer,
        BgWaitPolicy::default(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn spawn_cli_backend_with_bg_policy(
    mut cmd: tokio::process::Command,
    mut parse: impl FnMut(&str) -> CliEvent,
    chunks: tokio::sync::mpsc::Sender<AgentChunk>,
    backend_name: &'static str,
    passthrough_env: &[&str],
    control: Option<ControlIo>,
    initial_todos: Vec<TodoItem>,
    steer: Option<tokio::sync::mpsc::Receiver<String>>,
    bg_policy: BgWaitPolicy,
) -> Result<RunOutcome> {
    if control.is_some() {
        // 控制通道：stdin 必须保持打开（control_response 回写 + SDK 式 prompt
        // 投递）。EOF 会让 claude 的 control_request 永远无人应答（已知挂死形态）。
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    cmd.stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    // B5：claude/codex/gemini 会 spawn 孙进程（MCP server、Bash 工具），kill 只打
    // 直接子进程会留孤儿。unix 上把子进程放进独立进程组（pgid = 自身 pid），
    // 读取结束后由 [`GroupKillGuard`] 对整组 killpg(SIGKILL) 兜底；kill_on_drop
    // 仍保留（非 unix / 进程组语义不可用时的直接子进程兜底）。非 unix 保持现状。
    #[cfg(unix)]
    cmd.process_group(0);

    // S-2：env_clear 防止 agent 子进程继承父进程全部 env（部署环境的 DATABASE_URL /
    // CI secret / 其他工具 token 等，可经 Bash env / /proc/self/environ 被读取并经
    // tool_result 回传 IM 或写入 workdir）。仅透传白名单：运行时必需变量 + 调用方
    // 声明的该后端 API key。未设置的 key 跳过（不向子进程注入空值）。
    cmd.env_clear();
    for &key in ALWAYS_PASSTHROUGH_ENV.iter().chain(passthrough_env.iter()) {
        if let Ok(val) = std::env::var(key) {
            cmd.env(key, val);
        }
    }

    // v1.21 review（argv 预检）：prompt 以单 argv 传入（`-p <prompt>` / `-- <prompt>`）
    // 的后端在 prompt 超过内核 MAX_ARG_STRLEN（Linux 128KB）时拿到裸 E2BIG
    // 「failed to spawn」——dispatch 注入的 compact_summary + 媒体提示可撑到该量级。
    // gemini 侧已有 64KB 守卫（MAX_PROMPT_BYTES），此处统一到 spawn 层：超限给
    // 可读错误（提示改用 control 通道后端或缩短上下文）。
    #[cfg(unix)]
    {
        const MAX_PROMPT_ARG_BYTES: usize = 100 * 1024;
        let oversize = cmd
            .as_std()
            .get_args()
            .any(|a| a.as_encoded_bytes().len() > MAX_PROMPT_ARG_BYTES);
        if oversize {
            return Err(CoreError::Backend(
                backend_name,
                format!(
                    "prompt 参数超过 {MAX_PROMPT_ARG_BYTES} 字节（接近内核单参数上限），拒绝 spawn；\
                     请缩短上下文（/compact）或改用 stdin 投递的后端通道"
                ),
            ));
        }
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| CoreError::Backend(backend_name, format!("failed to spawn: {e}")))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| CoreError::Backend(backend_name, "stdout not piped".into()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| CoreError::Backend(backend_name, "stderr not piped".into()))?;

    // 控制通道：取 stdin 写入首条 user 消息（SDK 式 prompt 投递），随后把
    // stdin 移交**专职写入 task**——两路输入汇合：读循环的控制响应回写
    // （ctrl_tx）+ dispatcher 的运行中转向消息（steer_rx，v1.17）。
    // 写入失败不致命（claude 侧报 EOF 可见错误）。
    let mut stdin_w = child.stdin.take();
    if let (Some(w), Some(io)) = (&mut stdin_w, &control) {
        // 诊断（control 通道真机校准）：初始写入失败必须显式可见——静默吞错
        // 会让 claude 等 stdin 空转（实测卡「输出中」排查用）。
        if let Err(e) = w.write_all(io.initial_stdin_message.as_bytes()).await {
            tracing::error!(target: "imagent::backend", error = %e, "control 通道初始 stdin 写入失败");
        }
        if let Err(e) = w.flush().await {
            tracing::error!(target: "imagent::backend", error = %e, "control 通道 stdin flush 失败");
        }
        tracing::debug!(target: "imagent::backend", bytes = io.initial_stdin_message.len(),
            "control 通道初始 stdin 消息已写入");
    }
    // stdin 专职写入 task（v1.17 steering）：ctrl_tx 关闭（读循环退出）即结束
    // 并 drop stdin——等价旧路径的 `drop(stdin_w.take())` EOF 语义。
    let (ctrl_tx, mut ctrl_rx) = tokio::sync::mpsc::channel::<String>(16);
    // Option 归一化为具体 Receiver：None 时用立即关闭的占位通道（首轮 recv
    // 返回 None → steer_open=false，之后只等控制响应）。
    let (placeholder_tx, placeholder_rx) = tokio::sync::mpsc::channel::<String>(1);
    drop(placeholder_tx);
    let mut steer_rx = steer.unwrap_or(placeholder_rx);
    let mut stdin_writer = tokio::spawn(async move {
        let Some(mut w) = stdin_w else {
            // 无 stdin（非 control 通道）：消费两个通道防发送方永久阻塞。
            return;
        };
        let mut steer_open = true;
        loop {
            let line: Option<String> = if steer_open {
                tokio::select! {
                    l = ctrl_rx.recv() => l,
                    s = steer_rx.recv() => match s {
                        Some(text) => Some(steer_user_message(&text)),
                        // steer 发送端随轮次注册移除而 drop——后续只等控制响应。
                        None => {
                            steer_open = false;
                            continue;
                        }
                    },
                }
            } else {
                ctrl_rx.recv().await
            };
            match line {
                Some(l) => {
                    if w.write_all(l.as_bytes()).await.is_err() {
                        break;
                    }
                    if w.flush().await.is_err() {
                        break;
                    }
                }
                // ctrl 关闭（读循环退出）→ drop stdin（EOF 语义）。
                None => break,
            }
        }
    });

    // B5：进程组 kill 守卫——run future 被 drop（dispatch 超时 / /stop）时对整个
    // 进程组 killpg(SIGKILL)，连孙进程（MCP server、Bash 工具）一并收割。正常
    // wait 成功后 disarm（防 pid 复用误杀无关进程组）。
    #[cfg(unix)]
    let mut group_guard = child.id().map(GroupKillGuard::new);

    // 并发读 stderr，避免子进程 stderr 写满管道缓冲（~64KB）导致死锁。
    // P2-9：读到共享缓冲（逐行增量，见 read_stderr_into）——正常路径 join 后
    // 取全文；join 超时放弃时仍能从 sink 取已读快照作告警的截断头部。
    // P2-6（code-review v14）：读取 task 自持 run 生命周期信号——取消路径
    //（/stop / 看门狗 / v1.58 EOF 级联）run future 被 drop，没人再对它 join
    // / abort（下方 wait 阶段的 5s 帽只盖 happy path）：逃逸进程组的孙进程
    // 持有写端时读取永不 EOF，每取消轮泄 1 fd + 1 task。oneshot 发送端留在
    // 本函数作用域，run future 无论 return 还是 drop（所有退出路径）发送端
    // 即 drop，task 的 select 立即自终止并随 task 结束 drop 读端 fd（逃逸
    // 孙进程后续写得到 EPIPE）。不用裸总时长 deadline（如 60s 硬帽）：读取
    // task 的职责是**运行期持续 drain**（上段注释的管道写满死锁防护对长跑
    // 会话全程有效），60s 硬帽会让 drain 提前退役、复死锁面——run 生命周期
    // 信号对取消路径等效「即时到点」，对活跃 run 零影响。
    // `_` 前缀绑定保活到函数作用域末（run future drop / return 都会触发；
    // 若提前手动 drop 会误杀活跃 run 的 drain——勿改名为下划线弃置形式之外
    // 的早释放形态）。
    let (_run_alive_tx, run_alive_rx) = tokio::sync::oneshot::channel::<()>();
    let stderr_sink: Arc<parking_lot::Mutex<String>> =
        Arc::new(parking_lot::Mutex::new(String::new()));
    let stderr_sink_reader = stderr_sink.clone();
    let mut stderr_handle = tokio::spawn(read_stderr_until_run_done(
        stderr,
        stderr_sink_reader,
        run_alive_rx,
    ));

    let mut reader = BufReader::new(stdout);
    let mut session_id = String::new();
    let mut final_text = String::new();
    // (code-review v14) P3-b：final_text 总量帽（16MB）的截断标志——置位后
    // Text/TextDelta 不再累积（chunk 流照推），见 [`push_text_capped`]。
    let mut final_truncated = false;
    let mut error_text: Option<String> = None;
    let mut reached_terminal = false;
    // B10：非致命 error 事件累积（codex 顶层 `error`，可能瞬时重连）。不中断流；
    // 若最终无 final 文本，作为失败原因呈现。
    let mut transient_errors: Vec<String> = Vec::new();
    // usage 事件累积（合并语义：input/output 求和、cost 取最后非 None）。
    let mut usage_acc: Option<UsageStats> = None;
    // B1：真实 stdout IO 错误（管道 EIO 等，持续性）记录，最终无文本时并入诊断。
    let mut read_err: Option<String> = None;
    // canUseTool 控制通道（真机校准 2026-08-29 定位）：终态事件的 break 只跳出
    // 内层 for——mcp 模式靠子进程退出（EOF）收尾外层读循环，而 control 模式下
    // claude 跑完一轮**不退出**（stream-input 等 stdin 下一条），外层会永远等
    // 下一行 stdout。终态置位后跳出外层。
    let mut terminal_seen = false;
    // 后台子任务追踪状态机（三态 + 有界等待窗，纯逻辑可单测）。
    let mut bg_tracker = BgTaskTracker::new(bg_policy);
    // stdout 读循环退出原因（评估后台收尾状态用）。
    let mut loop_exit = LoopExit::Eof;
    // 通知轮（origin.kind == task-notification）自 Final 之后是否发过独立 Text /
    // TextDelta——其 Final 到达时决定是否需要把 result 文本兜底追加（防丢）且不重复。
    let mut notif_turn_had_text = false;
    // Task* 工具族的待办累积状态机（claude 2.x 的 TodoWrite 后继）。TaskList
    // 预热（2026-09-01）：会话既有任务快照（sessions.task_todos）作初值——
    // 跨轮 TaskUpdate 按真实 id 匹配、卡片开局即显示遗留任务；空种子（新会话/
    // 无快照）行为与旧版一致。
    let mut task_state = TaskTodosState::new(initial_todos);
    if !task_state.is_empty() {
        let _ = chunks
            .send(AgentChunk::TodoList {
                items: task_state.snapshot(),
            })
            .await;
    }

    loop {
        // read_line_capped 非 cancel-safe：仅在 timeout_at 超时即立刻 break 退出
        // 读循环且不再继续读 reader 时安全使用。
        let read_res = match bg_tracker.deadline() {
            Some(deadline) => {
                // 前置截止检查：当子进程高频无停顿吐出 Skip 噪声行导致 BufReader
                // 持续立即可读时，tokio::time::timeout_at 会先 poll 内部 future 并
                // 拿到 Ready，可能绕过超时边界；此处先比对时钟确保等待窗严格有界。
                if tokio::time::Instant::now() >= deadline {
                    loop_exit = LoopExit::BgWaitTimeout;
                    break;
                }
                match tokio::time::timeout_at(
                    deadline,
                    read_line_capped(&mut reader, MAX_STDOUT_LINE_BYTES),
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => {
                        loop_exit = LoopExit::BgWaitTimeout;
                        break;
                    }
                }
            }
            None => {
                // (code-review v14 批B) P1-5：主轮 Final 后 Active 态——此前
                // wait_phase=None 无界（「由 dispatch 看门狗兜底」），后台任务
                // 静默 > idle_timeout 被看门狗 abort。两件套修复：①保活节律
                // （每 active_keepalive 发空 Thought 喂狗——round 层 since_chunk
                // 对任意 chunk 重置，round.rs 零改动）；②Active 持续总时长超
                // active_max 显式收尾，产出第六变体 ActiveTimeout 走既定判定面。
                if bg_tracker.needs_bg_active_keepalive()
                    && !wait_stdout_progress_or_tick(
                        &mut reader,
                        bg_policy.active_keepalive,
                        bg_tracker.bg_active_deadline(),
                        &chunks,
                    )
                    .await
                {
                    loop_exit = LoopExit::ActiveTimeout;
                    break;
                }
                read_line_capped(&mut reader, MAX_STDOUT_LINE_BYTES).await
            }
        };
        let line = match read_res {
            Ok(Some(l)) => l,
            Ok(None) => {
                loop_exit = LoopExit::Eof;
                break;
            }
            // B1：read_line_capped 的 Err 有两种语义——
            // - ErrorKind::InvalidInput：单行超 MAX_STDOUT_LINE_BYTES（无 \n 的超长
            //   输出，S-5 防僵尸行 OOM）→ 可跳过语义（T20 起该函数已把整行消费
            //   到 \n 再返回，continue 即从下一行干净恢复，无残段误解析）；
            // - 其它（管道 EIO / EBADF 等真实 IO 错误）→ 持续性，continue 会忙循环
            //   空转，记录后终止读取循环（已收集的 final/error 不受影响）。
            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
                tracing::warn!(
                    target: "imagent::backend",
                    backend = backend_name,
                    error = %e,
                    "stdout 单行超长，跳过该行"
                );
                continue;
            }
            Err(e) => {
                tracing::warn!(
                    target: "imagent::backend",
                    backend = backend_name,
                    error = %e,
                    "stdout 读取 IO 错误，终止读取循环"
                );
                read_err = Some(e.to_string());
                loop_exit = LoopExit::ReadError;
                break;
            }
        };
        // 诊断（control 通道真机校准）：前 3 行与之后每 50 行记录一次收流进度
        //（v9-R14：注释一直声称取样、实际每行都记——高频输出下 debug 日志
        // 刷屏，按注释实现取样；thread_local 跨 run 持续累计为既定行为）。
        {
            thread_local! { static N: std::cell::Cell<u64> = const { std::cell::Cell::new(0) }; }
            N.with(|n| {
                let i = n.get() + 1;
                n.set(i);
                if i <= 3 || i % 50 == 0 {
                    tracing::debug!(target: "imagent::backend", line_no = i,
                        head = %line.chars().take(160).collect::<String>(),
                        "stdout 行");
                }
            });
        }
        // B7：一行可产出多个事件（Multi 展平后逐个处理）。
        let mut events = Vec::new();
        flatten_event(parse(&line), &mut events);
        for ev in events {
            match ev {
                CliEvent::Session(id) => {
                    if session_id.is_empty() && !id.is_empty() {
                        session_id.clone_from(&id);
                        // P5-5：一经学到即通知 dispatch（中断/失败路径也能落库续接）。
                        let _ = chunks.send(AgentChunk::SessionStarted(id)).await;
                    }
                }
                // canUseTool 控制请求：经 permission.sock 复用既有审批闭环。
                // M3（code-review v8）：本臂在读循环内联 await（审批预算内）——
                // claude 同一轮的多个 canUseTool 因此**串行化**为串行 IM 审批，
                // 期间子进程其它输出滞留管道（~64KB 缓冲，极端时子进程写阻塞）。
                // 取舍：并发 responder 需拆 task + 真机校准多询问并发场景，
                // 当前接受串行语义（claude 单轮并行工具罕见）；stdin 生命周期
                // 已在终态路径闭环（drop → 5s wait → 组杀，见下方 wait 阶段）。
                //（IM 卡/👍/always/超时 fail-closed），决策回写子进程 stdin。
                CliEvent::ControlRequest {
                    request_id,
                    subtype,
                    tool_name,
                    input,
                } => match &control {
                    Some(io) => {
                        tracing::debug!(target: "imagent::backend",
                            request_id = %request_id, subtype = %subtype, tool = %tool_name,
                            "收到 control_request，经 permission.sock 询问");
                        let line = if subtype == "can_use_tool" {
                            let parsed_input: serde_json::Value =
                                serde_json::from_str(&input).unwrap_or(serde_json::json!({}));
                            let reply = match crate::mcp::ask_via_socket(
                                &io.sock,
                                &io.conv_id,
                                &request_id,
                                &tool_name,
                                &parsed_input,
                                io.ask_timeout,
                            )
                            .await
                            {
                                Ok(r) => r,
                                Err(e) => crate::permission::PermissionReply {
                                    allow: false,
                                    always: false,
                                    message: Some(format!("control 通道询问失败: {e}")),
                                    raw_text: None,
                                    cancelled: false,
                                    answers: None,
                                },
                            };
                            control_response_line(&request_id, &reply, &tool_name, &parsed_input)
                        } else {
                            // 未知 subtype：回 error 控制响应防挂起（清单外形态，
                            // 真机校准补充）。
                            tracing::warn!(target: "imagent::backend", subtype = %subtype,
                                "未知 control_request subtype，回 error 响应");
                            format!(
                                "{}\n",
                                serde_json::json!({
                                    "type": "control_response",
                                    "response": {
                                        "subtype": "error",
                                        "request_id": request_id,
                                        "error": format!("unsupported subtype: {subtype}"),
                                    }
                                })
                            )
                        };
                        // 控制响应经专职写入 task 落 stdin（v1.17 重构：stdin 由
                        // writer task 独占，读循环只投递）。
                        let _ = ctrl_tx.send(line).await;
                        // 审批处理完毕后再刷新收尾窗，使审批耗时不消耗 PostZeroDrain 窗口。
                        bg_tracker.on_progress_event(tokio::time::Instant::now());
                    }
                    None => {
                        tracing::warn!(target: "imagent::backend", backend = backend_name,
                            "收到 control_request 但未启用控制通道（claude_permission_channel=control 才应答）");
                        bg_tracker.on_progress_event(tokio::time::Instant::now());
                    }
                },
                CliEvent::Text(t) => {
                    if !t.is_empty() {
                        if bg_tracker.main_final_seen() {
                            notif_turn_had_text = true;
                        }
                        let _ = chunks.send(AgentChunk::Text(t.clone())).await;
                        // B9：多条完整 agent_message 按序拼接（\n\n 分隔）。原先
                        // 「最后一次赋值胜出」会丢多消息 turn 的前几条内容。终止事件
                        // （Final）仍整体覆盖 final_text（claude result 权威文本语义
                        // 不变）；完整消息语义见 Text——delta 片段走 TextDelta 直接
                        // 续接，不在此列。
                        // (code-review v14) P3-b：累积改经 [`push_text_capped`]
                        //（16MB 总量帽，OOM 兜底）。
                        push_text_capped(&mut final_text, "\n\n", &t, &mut final_truncated);
                        bg_tracker.on_progress_event(tokio::time::Instant::now());
                    }
                }
                // T20（gemini delta 碎化修复）：增量片段——流式 chunk 照推（卡片
                // append_text 语义），final_text 直接续接（不插 \n\n）。与 ACP 路径
                // 的 AgentMessageChunk 累积语义（agent_text.push_str 无分隔）对齐。
                CliEvent::TextDelta(t) => {
                    if !t.is_empty() {
                        if bg_tracker.main_final_seen() {
                            notif_turn_had_text = true;
                        }
                        let _ = chunks.send(AgentChunk::Text(t.clone())).await;
                        // (code-review v14) P3-b：同上，经 [`push_text_capped`] 累积。
                        push_text_capped(&mut final_text, "", &t, &mut final_truncated);
                        bg_tracker.on_progress_event(tokio::time::Instant::now());
                    }
                }
                // W2-1：思考过程——仅推 chunk（卡片折叠展示），不进 final_text
                //（正文语义保持纯净，cot 档位控制展示）。
                CliEvent::Thought(t) => {
                    if !t.is_empty() {
                        let _ = chunks.send(AgentChunk::Thought(t)).await;
                        bg_tracker.on_progress_event(tokio::time::Instant::now());
                    }
                }
                // W2-2：任务清单——全量替换语义，仅推 chunk。
                CliEvent::TodoList { items } => {
                    let _ = chunks.send(AgentChunk::TodoList { items }).await;
                    bg_tracker.on_progress_event(tokio::time::Instant::now());
                }
                CliEvent::ToolUse {
                    ref tool,
                    ref input,
                    ref id,
                    ..
                } if tool == "TaskCreate" || tool == "TaskUpdate" || tool == "TaskList" => {
                    // Task* 工具族 → 待办状态机（全量快照语义，与 TodoWrite 路径
                    // 同一 chunk 类型）。仍落入下方通用 ToolUse 处理（工具轨迹
                    // 面板同样展示）——此处只追加清单 chunk。
                    if let Some(items) = task_state.on_tool_use(tool, input, id.as_deref()) {
                        let _ = chunks.send(AgentChunk::TodoList { items }).await;
                    }
                    // 重新匹配进通用臂：构造值消费。
                    let CliEvent::ToolUse {
                        tool,
                        input,
                        session,
                        id,
                    } = ev
                    else {
                        unreachable!("已按 ToolUse 分派")
                    };
                    if let Some(s) = session {
                        if session_id.is_empty() && !s.is_empty() {
                            session_id.clone_from(&s);
                            let _ = chunks.send(AgentChunk::SessionStarted(s)).await;
                        }
                    }
                    if let Some(path) = image_write_path(&tool, &input) {
                        let _ = chunks.send(AgentChunk::Media { path }).await;
                    }
                    let _ = chunks.send(AgentChunk::ToolUse { tool, input, id }).await;
                    bg_tracker.on_progress_event(tokio::time::Instant::now());
                }
                CliEvent::ToolUse {
                    tool,
                    input,
                    session,
                    id,
                } => {
                    if let Some(s) = session {
                        if session_id.is_empty() && !s.is_empty() {
                            session_id.clone_from(&s);
                            let _ = chunks.send(AgentChunk::SessionStarted(s)).await;
                        }
                    }
                    if let Some(path) = image_write_path(&tool, &input) {
                        let _ = chunks.send(AgentChunk::Media { path }).await;
                    }
                    let _ = chunks.send(AgentChunk::ToolUse { tool, input, id }).await;
                    bg_tracker.on_progress_event(tokio::time::Instant::now());
                }
                CliEvent::ToolResult {
                    ref output, ref id, ..
                } if id.as_deref().is_some_and(|t| task_state.cares_about(t)) => {
                    // Task\* 结果（Create 回填真实 id / List 整表替换）。真机校准
                    //（2026-08-31 V3）：tool_result 事件不带工具名（解析层恒产
                    // 空串），配对只能靠 tool_use id——记账键只来自对应工具的
                    // ToolUse，按 id 命中无歧义。语义收敛在 TaskTodosState。
                    if let Some(items) = task_state.on_tool_result(id.as_deref(), output) {
                        let _ = chunks.send(AgentChunk::TodoList { items }).await;
                    }
                    let CliEvent::ToolResult { tool, output, id } = ev else {
                        unreachable!("已按 ToolResult 分派")
                    };
                    let _ = chunks
                        .send(AgentChunk::ToolResult { tool, output, id })
                        .await;
                    bg_tracker.on_progress_event(tokio::time::Instant::now());
                }
                CliEvent::ToolResult { tool, output, id } => {
                    let _ = chunks
                        .send(AgentChunk::ToolResult { tool, output, id })
                        .await;
                    bg_tracker.on_progress_event(tokio::time::Instant::now());
                }
                CliEvent::BgTaskHint => {
                    if bg_tracker.on_bg_hint(tokio::time::Instant::now()) {
                        let _ = chunks.send(AgentChunk::Thought(String::new())).await;
                    }
                }
                CliEvent::BgTasksChanged { active } => {
                    bg_tracker.on_bg_tasks_changed(active, tokio::time::Instant::now());
                    // 空闲看门狗 keepalive（真机校准 2026-08-31 自查）：background_
                    // tasks_changed 事件本身证明进程活着——空 Thought chunk 喂狗
                    //（不进正文/卡片，仅重置 dispatch 层的 idle 计时）。
                    let _ = chunks.send(AgentChunk::Thought(String::new())).await;
                }
                CliEvent::Final {
                    text,
                    session,
                    origin_kind,
                } => {
                    if let Some(s) = session {
                        if session_id.is_empty() && !s.is_empty() {
                            let _ = chunks.send(AgentChunk::SessionStarted(s.clone())).await;
                        }
                        session_id = s;
                    }
                    let is_task_notification = origin_kind.as_deref() == Some("task-notification");
                    if !is_task_notification {
                        // 主轮 Final 保持权威整体覆盖语义（claude result 是该轮完整文本）。
                        final_text = text;
                        // (code-review v14) P3-b：整体覆盖重置截断标志——覆盖后
                        // 累积容量恢复（后台任务活跃时 Final 后仍有通知 Text 追加，
                        // 此前置位会让后续追加被误吞）。
                        final_truncated = false;
                        notif_turn_had_text = false;
                        reached_terminal = true; // N8：标记主回复由终止事件产出
                    } else {
                        // P0-1（v1.17 审计）：后台任务完成通知轮（origin.kind=
                        // task-notification）的 result 不覆盖 final_text。若该通知轮
                        // 未发独立 assistant text、内容只在 result.result 里，按 B9 追加
                        // 保留并推流；若已由前面 Text 追加过，不再重复追加。
                        if !notif_turn_had_text && !text.is_empty() {
                            push_text_capped(&mut final_text, "\n\n", &text, &mut final_truncated);
                            let _ = chunks.send(AgentChunk::Text(text)).await;
                        }
                        notif_turn_had_text = false;
                    }
                    // 真机校准（2026-08-31）：有活跃或待确认后台任务时不终止——
                    // 保持 stdin 打开，继续在同一 stdout 接收权威快照与完成通知轮。
                    match bg_tracker.on_final(is_task_notification, tokio::time::Instant::now()) {
                        FinalAction::Break => {
                            terminal_seen = true;
                            loop_exit = LoopExit::TerminalBreak;
                            break;
                        }
                        FinalAction::KeepReading => {
                            tracing::info!(
                                target: "imagent::backend",
                                backend = backend_name,
                                result_kind = bg_tracker.last_result_kind(),
                                bg_state = bg_tracker.state_str(),
                                bg_active = bg_tracker.active_count(),
                                "Final 到达但后台任务仍活跃或待确认，继续等待完成通知"
                            );
                            // 空闲看门狗 keepalive：dispatch 层以「连续无 chunk」判挂死
                            //（默认 1200s），等后台完成期间可能超——用空 Thought chunk
                            // 喂狗（不进正文，卡片无感知）。
                            let _ = chunks.send(AgentChunk::Thought(String::new())).await;
                        }
                    }
                }
                CliEvent::Error { text, session } => {
                    if let Some(s) = session {
                        if session_id.is_empty() && !s.is_empty() {
                            let _ = chunks.send(AgentChunk::SessionStarted(s.clone())).await;
                        }
                        session_id = s;
                    }
                    error_text = Some(text);
                    terminal_seen = true;
                    loop_exit = LoopExit::TerminalBreak;
                    break;
                }
                CliEvent::Terminal { session } => {
                    if let Some(s) = session {
                        if session_id.is_empty() && !s.is_empty() {
                            let _ = chunks.send(AgentChunk::SessionStarted(s.clone())).await;
                        }
                        session_id = s;
                    }
                    reached_terminal = true;
                    terminal_seen = true;
                    loop_exit = LoopExit::TerminalBreak;
                    break;
                }
                // B10：非致命 error 事件——不中断流（保留「可能瞬时重连」考量），
                // 仅记录，待失败路径（final 为空）作为失败原因呈现。
                CliEvent::TransientError(text) => {
                    tracing::warn!(
                        target: "imagent::backend",
                        backend = backend_name,
                        error = %text,
                        "CLI error 事件（不中断流，已记录备查）"
                    );
                    transient_errors.push(text);
                }
                // token 用量累积——不中断流，不推 chunk（usage 只进 RunOutcome/
                // metrics，不是 IM 可读内容）。
                CliEvent::Usage(u) => {
                    usage_acc = Some(match usage_acc {
                        Some(acc) => acc.merge(u),
                        None => u,
                    });
                }
                // 展平阶段已处理，运行期不应到达。
                CliEvent::Multi(_) => {}
                CliEvent::Skip => {}
            }
        }
        if terminal_seen {
            break;
        }
    }

    // canUseTool 控制通道（真机校准 2026-08-29 实测）：`--input-format stream-json`
    // 下 stdin 保持打开时，claude 跑完一轮**不退出**（流式会话等下一条消息）——
    // 终态事件已收到即无需再等它：先关 stdin（EOF 后 claude 自行退出），再带
    // 超时 wait，超时则 kill（kill_on_drop/进程组守卫兜底收尾孙进程）。
    // 诊断日志严守隐私纪律：仅记录结构化状态字段，不记录正文。
    tracing::debug!(
        target: "imagent::backend",
        backend = backend_name,
        final_len = final_text.len(),
        terminal = reached_terminal,
        err = error_text.is_some(),
        read_err = read_err.is_some(),
        result_kind = bg_tracker.last_result_kind(),
        bg_state = bg_tracker.state_str(),
        bg_active = bg_tracker.active_count(),
        close_reason = loop_exit.as_str(),
        "stdout 读取循环退出（进入 wait 阶段）"
    );
    // 显式释放本侧 stdout 读端 fd，避免子进程在收尾期间继续向 stdout 写满 64KB
    // 管道缓冲而阻塞在 write 上、错过后续 stdin EOF。
    drop(reader);
    // 真机校准（2026-08-31 简化）：读循环在活跃后台任务清零且收尾后才 break——
    // 后台期间（含 UnconfirmedSnapshot / Active / PostZeroDrain）读循环活着
    // （stdin 未关、stdout 在读），CLI 原生推送权威快照与每个任务的完成通知轮。
    // 读循环退出后才关 stdin、进程应自然退出；5s 兜底后 kill。
    let mut killed_on_shutdown = false;
    let status: std::result::Result<std::process::ExitStatus, std::io::Error> = if control.is_some()
    {
        // 读循环退出：关 ctrl 通道 → stdin writer task 退出并 drop stdin（EOF）。
        drop(ctrl_tx);
        // (code-review v14) P3-a：stdin writer 收尾加超时（与下方 stderr 收尾同款）。
        // writer task 可能阻塞在对已满 stdin 管道的 write_all/flush 上——子进程
        // 打完终态行后不再读 stdin（如 agent 僵死、或只顾跑剩余逻辑），steer /
        // 控制响应把 ~64KB 管道缓冲灌满后 write_all 永不返回，裸 join 会把收尾
        // 挂到空闲看门狗 + fd 泄漏（cancel / killpg 路径有兜底，唯独这条 happy
        // path 收尾漏了）。超时 abort 释放 writer task（stdin 写端 fd 随之丢弃，
        // EOF 语义改由下方 wait 超时 → kill 兜底）后继续收尾。
        if tokio::time::timeout(STDIN_WRITER_DRAIN_TIMEOUT, &mut stdin_writer)
            .await
            .is_err()
        {
            stdin_writer.abort();
            tracing::warn!(
                target: "imagent::backend",
                backend = backend_name,
                timeout_secs = STDIN_WRITER_DRAIN_TIMEOUT.as_secs(),
                "stdin writer 收尾超时（疑似子进程 stdin 管道写满且不再读取），abort 后继续收尾"
            );
        }
        match tokio::time::timeout(std::time::Duration::from_secs(5), child.wait()).await {
            Ok(res) => res,
            Err(_) => {
                killed_on_shutdown = true;
                tracing::warn!(
                    target: "imagent::backend",
                    backend = backend_name,
                    result_kind = bg_tracker.last_result_kind(),
                    bg_state = bg_tracker.state_str(),
                    bg_active = bg_tracker.active_count(),
                    close_reason = loop_exit.as_str(),
                    "control 通道 claude 终态后 5s 未退出，kill 兜底"
                );
                #[cfg(unix)]
                {
                    // 组杀（孙进程持 stderr 管道会使 stderr await 挂起——只杀直接
                    // 子进程不够，bash 的 sleep 子进程会继承 stderr）。
                    if let Some(g) = group_guard.as_mut() {
                        g.killpg();
                    }
                }
                let _ = child.kill().await;
                child.wait().await
            }
        }
    } else {
        // v1.21 review：非 control 路径同样加 wait 超时——读到 EOF 后子进程
        // 不退出（`agent_timeout=0 且 idle_timeout=0` 均显式关闭的组合下无
        // dispatch 层兜底）会永久挂起本轮。
        match tokio::time::timeout(std::time::Duration::from_secs(10), child.wait()).await {
            Ok(res) => res,
            Err(_) => {
                killed_on_shutdown = true;
                tracing::warn!(
                    target: "imagent::backend",
                    backend = backend_name,
                    result_kind = bg_tracker.last_result_kind(),
                    bg_state = bg_tracker.state_str(),
                    bg_active = bg_tracker.active_count(),
                    close_reason = loop_exit.as_str(),
                    "非 control 通道 CLI 输出结束后 10s 未退出，kill 兜底"
                );
                #[cfg(unix)]
                if let Some(g) = group_guard.as_mut() {
                    g.killpg();
                }
                let _ = child.kill().await;
                child.wait().await
            }
        }
    };
    // B5：正常 wait 返回 → 进程组主进程已退出，disarm 防 pid 复用误杀无关进程组。
    #[cfg(unix)]
    if let Some(g) = group_guard.as_mut() {
        g.disarm();
    }
    // P2-9：正常完成路径的 stderr 收尾加超时——孙进程持管道写端时裸 join 会
    // 永久挂起（run future 挂到空闲看门狗 + fd 泄漏；cancel/超时路径都有
    // killpg 兜底，唯独 happy path 漏了）。超时放弃剩余 stderr（仅诊断信息），
    // warn 一条带已读快照的截断头部后继续走收尾；abort 读取任务释放本侧读端
    // fd（对端孙进程的后续 stderr 写将得到 EPIPE，不必陪等）。
    if tokio::time::timeout(STDERR_DRAIN_TIMEOUT, &mut stderr_handle)
        .await
        .is_err()
    {
        stderr_handle.abort();
        let head: String = stderr_sink.lock().chars().take(160).collect();
        tracing::warn!(
            target: "imagent::backend",
            backend = backend_name,
            head = %head,
            timeout_secs = STDERR_DRAIN_TIMEOUT.as_secs(),
            "stderr 收尾超时，放弃剩余 stderr 继续收尾（疑似孙进程持有 stderr 管道写端未重定向）"
        );
    }
    let stderr_msg = std::mem::take(&mut *stderr_sink.lock());

    if let Some(t) = error_text {
        // 真机校准：claude resume 幽灵会话等场景产出 is_error 且 result 文本缺失
        // 的终止事件（空字符串）——空文本对用户零信息量，回落到 diagnose（exit
        // code + stderr 至少可排障）。
        let t = if t.trim().is_empty() {
            diagnose(&status, &stderr_msg, backend_name, reached_terminal)
        } else {
            t
        };
        let _ = chunks.send(AgentChunk::Error(t.clone())).await;
        return Err(CoreError::Backend(backend_name, t));
    }

    if final_text.is_empty() {
        // B10：final 为空但沿途收到过 error 事件（如「API key invalid」）——作为
        // 失败原因呈现，不再让致命错误被吞成无信息量的 diagnose 文案。
        if !transient_errors.is_empty() {
            let t = transient_errors.join("; ");
            let _ = chunks.send(AgentChunk::Error(t.clone())).await;
            return Err(CoreError::Backend(backend_name, t));
        }
        // B1：真实 stdout IO 错误并入诊断。
        let mut msg = diagnose(&status, &stderr_msg, backend_name, reached_terminal);
        if let Some(e) = read_err {
            msg.push_str(&format!("; stdout read failed: {e}"));
        }
        return Err(CoreError::Backend(backend_name, msg));
    }

    // N8：final_text 非空但未由终止事件产出（仅中间 Text 后 stdout EOF）且 exit 非 0 →
    // agent 非正常终止（如 OOM / segfault）。不静默当成功：warn 标注。仍返回已收到的
    // 部分文本（IM 场景拿到结果比报错有用；session_id 可能空，由 dispatch 判空不入库）。
    if !reached_terminal {
        if let Ok(s) = &status {
            if !s.success() {
                tracing::warn!(
                    target: "imagent::backend",
                    backend = backend_name,
                    exit = %s,
                    "agent 非正常终止（未发 Final/Terminal 事件，exit 非 0），返回已收到的部分文本"
                );
            }
        }
    }

    let background_incomplete = if reached_terminal {
        bg_tracker.evaluate_issue(loop_exit, &status, killed_on_shutdown)
    } else {
        None
    };
    if let Some(issue) = background_incomplete {
        // v1.53 消费面收敛：判定 issue 的唯一汇聚点——metrics 分桶计数 + 进程级
        // 最近判定记录（/status 后台行与 windows 帧 backgroundTask 段的共同数据
        // 源）单点布点，勿在消费侧重复 inc / 覆写。
        crate::metrics::METRICS
            .bg_task_issue
            .with_label_values(&[issue.variant_name()])
            .inc();
        record_bg_issue(issue);
        tracing::warn!(
            target: "imagent::backend",
            backend = backend_name,
            result_kind = bg_tracker.last_result_kind(),
            bg_state = bg_tracker.state_str(),
            bg_active = bg_tracker.active_count(),
            close_reason = issue.as_str(),
            exit_code = status.as_ref().ok().and_then(|s| s.code()),
            signal = exit_signal(&status),
            killed = killed_on_shutdown,
            "主回复已完成，但后台任务未完成或状态未确认"
        );
    }

    let _ = chunks.send(AgentChunk::Final(final_text.clone())).await;
    Ok(RunOutcome {
        session_id: SessionId(session_id),
        final_text,
        terminal: reached_terminal,
        usage: usage_acc,
        // CLI 后端的终止原因在 result 事件里无对应字段（is_error 走 Err 路径），
        // 恒 None；ACP 后端由 PromptResponse.stopReason 填充。
        stop_reason: None,
        background_incomplete,
    })
}

/// 无最终文本时的诊断：区分「正常终止但无文本」与「未终止/异常」。
fn diagnose(
    status: &std::io::Result<std::process::ExitStatus>,
    stderr: &str,
    name: &str,
    reached_terminal: bool,
) -> String {
    let code = match status {
        Ok(s) => format!("exit {s}"),
        Err(e) => format!("wait failed: {e}"),
    };
    let stderr_trim = stderr.trim();
    let head = if reached_terminal {
        format!("{name} terminated without text ({code})")
    } else {
        format!("{name} produced no result event ({code})")
    };
    if stderr_trim.is_empty() {
        head
    } else {
        format!("{head}; stderr: {stderr_trim}")
    }
}

/// (code-review v14 批B) P2-6：stderr 读取 task 本体——读到 EOF / IO 错，或
/// `run_alive` 触发（run future 终结）即自终止。select 竞速下取消读取分支会
/// 连同其持有的读端一起 drop（逃逸孙进程后续写得到 EPIPE），取消路径不再泄
/// fd + task。发送端由调用方留在 run future 作用域内（见 spawn 点注释）。
pub(crate) async fn read_stderr_until_run_done<R: tokio::io::AsyncRead + Unpin>(
    stderr: R,
    sink: Arc<parking_lot::Mutex<String>>,
    run_alive: tokio::sync::oneshot::Receiver<()>,
) {
    tokio::select! {
        _ = read_stderr_into(stderr, &sink) => {}
        _ = run_alive => {}
    }
}

/// 把子进程 stderr 读到字符串（非阻断）。三 CLI backend 共享。
///
/// S-5：双层上限防 OOM——
/// - 单行上限 [`MAX_STDERR_LINE_BYTES`]（按字节读行，防无 `\n` 的超长流——可被 prompt
///   injection 构造——单行全量分配撑爆内存）；
/// - 总量上限 [`MAX_STDERR_BYTES`]（超限截断 + 截断标记）。
///
/// 任一超限后继续 drain（不 break），防子进程 stderr 管道写满 ~64KB 阻塞子进程。
/// B1：真实 IO 错误（非 InvalidInput 超长语义）warn 并终止读取（忙循环无意义）。
///
/// P2-9：读取循环本体在 [`read_stderr_into`]（共享 sink 增量写入）；本函数保留
/// 原签名，读完取全文。
pub async fn read_stderr_to_string(stderr: tokio::process::ChildStderr) -> String {
    let sink: Arc<parking_lot::Mutex<String>> = Arc::new(parking_lot::Mutex::new(String::new()));
    read_stderr_into(stderr, &sink).await;
    let out = std::mem::take(&mut *sink.lock());
    out
}

/// [`read_stderr_to_string`] 的共享 sink 变体：每接受一行即追加进 sink（P2-9：
/// 读取任务超时被放弃/中止时，调用方仍能从 sink 取到已读部分作诊断快照）。
/// 输出与逐行 `Vec::join("\n")` 逐字节一致（首元素前无分隔符）。泛型化
///（P2-6，2026-12-12）：读取源抽象为 `AsyncRead`，让
/// [`read_stderr_until_run_done`] 可复用同一读取本体（测试以内存管道驱动，
/// 不必真 spawn 子进程）。
pub async fn read_stderr_into<R: tokio::io::AsyncRead + Unpin>(
    stderr: R,
    sink: &Arc<parking_lot::Mutex<String>>,
) {
    let mut reader = BufReader::new(stderr);
    let mut total = 0usize;
    let mut truncated = false;
    // join("\n") 语义的增量等价：首个元素前无分隔符，其后每个元素前置 "\n"。
    let mut first = true;
    fn push(sink: &Arc<parking_lot::Mutex<String>>, first: &mut bool, s: String) {
        let mut g = sink.lock();
        if !*first {
            g.push('\n');
        }
        *first = false;
        g.push_str(&s);
    }
    loop {
        match read_line_capped(&mut reader, MAX_STDERR_LINE_BYTES).await {
            Ok(Some(line)) => {
                if truncated {
                    continue; // 已超上限：继续 drain 防管道阻塞，但不累积。
                }
                total += line.len() + 1;
                if total > MAX_STDERR_BYTES {
                    truncated = true;
                    push(
                        sink,
                        &mut first,
                        format!("…[stderr 截断：超过 {MAX_STDERR_BYTES} 字节上限，丢弃后续]"),
                    );
                    continue;
                }
                push(sink, &mut first, line);
            }
            Ok(None) => break, // EOF
            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
                // B1（可跳过语义）：单行超 MAX_STDERR_LINE_BYTES（无 `\n` 超长输出）：
                // read_line_capped（T20 起）已把整行消费到 \n 再返回——push 截断标记
                // 后继续读下一行（不累积），防 OOM 且无残段误解析。
                if !truncated {
                    truncated = true;
                    push(
                        sink,
                        &mut first,
                        format!("…[stderr 单行超过 {MAX_STDERR_LINE_BYTES} 字节，截断并丢弃后续]"),
                    );
                }
            }
            Err(e) => {
                // B1（持续性语义）：真实 IO 错误（管道 EIO 等）——继续 loop 只会忙循环
                // 空转到 EOF 永不可达。warn 并终止读取，返回已累积内容。
                tracing::warn!(
                    target: "imagent::backend",
                    error = %e,
                    "stderr 读取 IO 错误，终止读取"
                );
                break;
            }
        }
    }
}

/// stdout 单行字节上限（S-5）：防 agent 输出无 `\n` 的超长行（如 base64 流）
/// 被全量分配撑爆内存。
const MAX_STDOUT_LINE_BYTES: usize = 8 * 1024 * 1024;

/// stderr 累积字节上限（S-5）：长会话 stderr 膨胀，超限截断。
const MAX_STDERR_BYTES: usize = 64 * 1024;

/// (code-review v14) P3-b：正文（final_text / ACP agent_text）的总量累积帽。
/// stderr 有 64KB 总帽、stdout 有单行 8MB 帽，但正文累积此前**无总量上限**——
/// 「cat 大文件」类多行输出可把 final_text 无限撑大（OOM 面）。16MB 对正常长
/// 回复远够用（IM 侧本就有展示截断），仅作内存兜底；超限截断 + 一次性标记，
/// chunk 流照推（流式卡片不受影响）。
pub const MAX_FINAL_TEXT_BYTES: usize = 16 * 1024 * 1024;

/// (code-review v14) P3-b：正文总量超帽的一次性截断标记（见 [`push_text_capped`]）。
const FINAL_TEXT_TRUNCATION_MARKER: &str = "\n…[输出超长已截断]";

/// (code-review v14) P3-b：把 `s` 原地截到 `max_bytes` 内的最大字符边界（不撕裂
/// UTF-8；`String::truncate` 要求边界，先回退到边界再截）。
fn truncate_at_char_boundary(s: &mut String, max_bytes: usize) {
    if s.len() <= max_bytes {
        return;
    }
    let mut cut = max_bytes;
    while cut > 0 && !s.is_char_boundary(cut) {
        cut -= 1;
    }
    s.truncate(cut);
}

/// (code-review v14) P3-b：带总量帽的正文累积——把 `piece`（经 `sep` 分隔：
/// [`CliEvent::Text`] 用 `"\n\n"`、[`CliEvent::TextDelta`] 与 ACP 的
/// AgentMessageChunk 用 `""`）追加进 `acc`；超过 [`MAX_FINAL_TEXT_BYTES`] 时截到
/// 帽内最大字符边界（不撕裂 UTF-8）并追加一次性标记，`truncated` 置位后本函数
/// no-op。CLI 路径（final_text）与 ACP 路径（agent_text）共用同一实现，防单边
/// 漂移。
pub fn push_text_capped(acc: &mut String, sep: &str, piece: &str, truncated: &mut bool) {
    if *truncated || piece.is_empty() {
        return;
    }
    let sep_len = if acc.is_empty() { 0 } else { sep.len() };
    if acc.len() + sep_len + piece.len() <= MAX_FINAL_TEXT_BYTES {
        if sep_len > 0 {
            acc.push_str(sep);
        }
        acc.push_str(piece);
        return;
    }
    // 超帽：先把 acc 自身截到「帽 - 标记预留」（under-cap 路径可把它填到帽，
    // 直接叠标记会越帽），再续 piece 到剩余空间，最后一次性标记收尾（此后
    // no-op）。
    let budget = MAX_FINAL_TEXT_BYTES - FINAL_TEXT_TRUNCATION_MARKER.len();
    truncate_at_char_boundary(acc, budget);
    let sep_len = if acc.is_empty() { 0 } else { sep.len() };
    let room = budget.saturating_sub(acc.len() + sep_len);
    let mut cut = piece.len().min(room);
    while cut > 0 && !piece.is_char_boundary(cut) {
        cut -= 1;
    }
    if cut > 0 && sep_len > 0 {
        acc.push_str(sep);
    }
    acc.push_str(&piece[..cut]);
    acc.push_str(FINAL_TEXT_TRUNCATION_MARKER);
    *truncated = true;
}

/// P2-9：正常完成路径（wait 返回 Ok）的 stderr 收尾超时——agent 主进程退出但
/// 其孙进程（如 Bash 里 `sleep 10000 &` 未重定向 stderr）持有 stderr 管道写端
/// 时，裸 join 会挂到空闲看门狗（默认 20min）+ fd 泄漏（cancel/超时路径都有
/// killpg 兜底，唯独 happy path 漏了）。超时即放弃剩余 stderr（仅诊断信息）。
const STDERR_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// (code-review v14) P3-a：control 通道收尾的 stdin writer join 超时——writer
/// task 阻塞在对已满 stdin 管道的 write_all/flush（子进程不再读 stdin）时裸
/// join 会挂到空闲看门狗 + fd 泄漏。与 [`STDERR_DRAIN_TIMEOUT`] 同款语义、
/// 同取 5s（超时 abort 后继续 wait/kill 收尾，stdin 的 EOF 语义由 kill 兜底）。
const STDIN_WRITER_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// stderr 单行字节上限（S-5）：防 agent 向 stderr 写无 `\n` 的超长流（可被 prompt
/// injection 构造）导致单行全量分配 OOM。与 stdout 的 [`MAX_STDOUT_LINE_BYTES`] 对称。
const MAX_STDERR_LINE_BYTES: usize = 1024 * 1024;

/// 视为需要写/执行权限的工具名（codex sandbox / gemini approval 收敛用，大小写敏感）。
/// codex/gemini 原各自定义且逐字相同。
pub const WRITE_OR_EXEC: &[&str] = &[
    "Edit",
    "Write",
    "Bash",
    "MultiEdit",
    "NotebookEdit",
    "WriteQuery",
    "execute_bash",
];

/// `allowed_tools` 是否为「不限制」（全量工具）语义：空列表（未收敛/不指定）
/// 或显式 `["*"]`。各 backend 对此统一取自己的最宽档：claude 不附加
/// `--allowedTools`（CLI 自身默认 = 全量）；codex `workspace-write`（按设计
/// 绝不自动 danger-full-access）；gemini `auto_edit`。
pub fn tools_unrestricted(tools: &[String]) -> bool {
    tools.is_empty() || tools.iter().any(|t| t == "*")
}

/// `env_clear()` 后始终透传给 agent 子进程的运行时必需变量（S-2）。
///
/// - `PATH`/`HOME`/`USER`/`LOGNAME`：子进程找可执行、读自身配置的最小必需；
/// - `LANG`/`LC_ALL`/`LC_CTYPE`/`TZ`：locale 与时区，缺 `LANG` 有的 CLI 报 UTF-8 警告；
/// - `TMPDIR`：临时目录。
///
/// 其余 env（含各类 `*_API_KEY`、`DATABASE_URL`、CI secret 等）一律不透传——
/// 由各 backend 经 `spawn_cli_backend` 的 `passthrough_env` 显式声明自己所需 key。
/// v1.18 迭代：清单本体移至 [`crate::agent_process::AGENT_RUNTIME_ENV`]（与 ACP
/// 路径共享同一事实来源，防 v8-H2 式的单边修复漂移）；旧名保留为别名。
const ALWAYS_PASSTHROUGH_ENV: &[&str] = crate::agent_process::AGENT_RUNTIME_ENV;

#[cfg(test)]
mod tests {
    use super::{
        apply_task_tool, image_write_path, parse_task_list_snapshot, push_text_capped,
        resolve_task_create_result, spawn_cli_backend, CliEvent, ControlIo,
    };
    use crate::types::{TodoItem, TodoStatus};

    /// B9：多条 agent_message（Text 事件）应按序拼接（\n\n 分隔）进 final_text，
    /// 而非最后一条覆盖（会丢多消息 turn 的前几条内容）。
    #[cfg(unix)]
    #[tokio::test]
    async fn multiple_text_messages_concatenate_into_final_text() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'one\\ntwo\\n'");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| CliEvent::Text(line.trim_end().to_string());
        let outcome =
            spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, Vec::new(), None)
                .await
                .expect("echo run 应成功");
        assert_eq!(outcome.final_text, "one\n\ntwo");
        // 两个 Text chunk 均已推送。
        let mut texts = Vec::new();
        while let Ok(c) = rx.try_recv() {
            if let crate::types::AgentChunk::Text(t) = c {
                texts.push(t);
            }
        }
        assert_eq!(texts, vec!["one".to_string(), "two".to_string()]);
    }

    /// T20（gemini delta 碎化修复）：TextDelta 片段直接续接进 final_text——
    /// 不插 `\n\n`（B9 的空行分隔只属于完整消息 Text）；流式 Text chunk 照推。
    /// 修复前 gemini 的 delta:true 行被当完整 Text，一句「你好世界」会被拼成
    /// 「你\n\n好\n\n世界」。
    #[cfg(unix)]
    #[tokio::test]
    async fn text_delta_fragments_concatenate_without_separator() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'frag1\\nfrag2\\nfrag3\\n'");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        // 有状态解析（FnMut——T20 起 spawn_cli_backend 的 parse 契约）：首见
        // frag3 时追加 Terminal 触发收尾（final 取累积文本）。
        let mut seen_final_line = false;
        let parse = |line: &str| {
            if line.trim_end() == "frag3" && !seen_final_line {
                seen_final_line = true;
                CliEvent::Multi(vec![
                    CliEvent::TextDelta("frag3".into()),
                    CliEvent::Terminal { session: None },
                ])
            } else {
                CliEvent::TextDelta(line.trim_end().to_string())
            }
        };
        let outcome =
            spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, Vec::new(), None)
                .await
                .expect("echo run 应成功");
        assert_eq!(
            outcome.final_text, "frag1frag2frag3",
            "delta 片段无空行分隔"
        );
        // 三个片段均作为流式 Text chunk 推送（卡片 append 语义）。
        let mut texts = Vec::new();
        while let Ok(c) = rx.try_recv() {
            if let crate::types::AgentChunk::Text(t) = c {
                texts.push(t);
            }
        }
        assert_eq!(
            texts,
            vec![
                "frag1".to_string(),
                "frag2".to_string(),
                "frag3".to_string()
            ]
        );
    }

    /// B10：final 为空但沿途有 TransientError（如「API key invalid」）时，
    /// 错误内容应作为失败原因返回（Err），而非无信息量的 diagnose 文案。
    #[cfg(unix)]
    #[tokio::test]
    async fn transient_errors_surface_when_final_empty() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'ERRLINE\\n'");
        let (tx, _rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| {
            if line.trim() == "ERRLINE" {
                CliEvent::TransientError("API key invalid".to_string())
            } else {
                CliEvent::Skip
            }
        };
        let err = spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, Vec::new(), None)
            .await
            .expect_err("无 final 文本应失败");
        assert!(
            err.to_string().contains("API key invalid"),
            "错误信息应含 error 事件内容: {err}"
        );
    }

    /// P2-9：正常完成路径的 stderr 收尾超时——agent 主进程退出但其孙进程
    /// （未重定向 stderr 的 `sleep 10 &` 继承管道写端）存活时，收尾的 stderr
    /// join 须在 [`super::STDERR_DRAIN_TIMEOUT`]（5s）后放弃并继续走收尾。
    /// 旧实现裸 `stderr_handle.await`：本场景挂到空闲看门狗（默认 20min）+
    /// fd 泄漏（cancel/超时路径都有 killpg 兜底，唯独 happy path 漏了）——
    /// 修复前本测试的外层 15s timeout 直接失败。
    #[cfg(unix)]
    #[tokio::test]
    async fn stderr_drain_times_out_when_grandchild_holds_pipe() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        // sh 写一行 stderr（进已读快照）+ 一行 Final（stdout）后立即退出；
        // 后台 sleep 继承 stderr 写端并存活 10s > 5s 收尾超时。
        cmd.arg("-c")
            .arg("echo 'partial diagnostics' >&2; printf 'ok\\n'; sleep 10 &");
        let (tx, _rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| CliEvent::Final {
            text: line.trim_end().to_string(),
            session: None,
            origin_kind: None,
        };
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, Vec::new(), None),
        )
        .await
        .expect("收尾须在 15s 内完成（stderr 超时放弃后继续走收尾）")
        .expect("run 应成功");
        assert_eq!(outcome.final_text, "ok");
        // 确实走了超时放弃路径（等满 5s），而非孙进程意外退出带来的快速 join。
        assert!(
            started.elapsed() >= super::STDERR_DRAIN_TIMEOUT,
            "应等待到 stderr 收尾超时才返回: {:?}",
            started.elapsed()
        );
    }

    /// (code-review v14) P3-a 回归：control 通道收尾的 stdin writer join 加超时。
    /// writer task 阻塞在对已满 stdin 管道的 write_all（子进程打完终态行后不再
    /// 读 stdin）时，旧实现裸 `stdin_writer.await` 会永久挂起收尾（挂到空闲
    /// 看门狗 + fd 泄漏）。经 steer 通道灌一条超管道缓冲（~64KB）的消息使 writer
    /// 阻塞在 write_all，断言收尾在超时 + abort 后照常完成（修复前本测试的
    /// 外层 20s timeout 直接失败）。子进程 sleep 6s 后自退：wait 阶段拿 Ok 返回，
    /// 免去 kill 分支的额外 5s。
    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_writer_drain_times_out_when_pipe_full() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        // 打一行 Final（读循环随即 break 进入收尾），然后 sleep——不读 stdin、
        // 不退出，使 writer 的 steer 写入灌满 ~64KB 管道缓冲后阻塞在 write_all。
        cmd.arg("-c").arg("printf 'ok\\n'; sleep 6");
        let (tx, _rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| CliEvent::Final {
            text: line.trim_end().to_string(),
            session: None,
            origin_kind: None,
        };
        // steer 通道预灌 1MB（> 任何 unix 管道缓冲上限），writer 必然阻塞。
        let (steer_tx, steer_rx) = tokio::sync::mpsc::channel::<String>(1);
        steer_tx.send("x".repeat(1024 * 1024)).await.unwrap();
        let io = ControlIo {
            sock: "/nonexistent/permission.sock".into(),
            conv_id: "test-conv".into(),
            ask_timeout: std::time::Duration::from_secs(2),
            initial_stdin_message: "{}\n".into(),
        };
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            spawn_cli_backend(
                cmd,
                parse,
                tx,
                "test-backend",
                &[],
                Some(io),
                Vec::new(),
                Some(steer_rx),
            ),
        )
        .await
        .expect("收尾须在 20s 内完成（stdin writer 超时 abort 后继续收尾）")
        .expect("run 应成功");
        assert_eq!(outcome.final_text, "ok");
        // 确实走了超时 abort 路径（等满 5s），而非 writer 意外快速退出。
        assert!(
            started.elapsed() >= super::STDIN_WRITER_DRAIN_TIMEOUT,
            "应等待到 stdin writer 收尾超时才返回: {:?}",
            started.elapsed()
        );
    }

    /// (code-review v14) P3-b 回归：final_text 总量帽（[`push_text_capped`]）——
    /// 帽内正常累积（含分隔符）；超帽截断 + 一次性标记；标记后继续累积 no-op；
    /// 截断点不撕裂 UTF-8 多字节字符。
    #[test]
    fn push_text_capped_truncates_once_with_marker() {
        let mut acc = String::new();
        let mut truncated = false;
        // 帽内：分隔符 + 拼接（B9 语义不变）。
        push_text_capped(&mut acc, "\n\n", "hello", &mut truncated);
        push_text_capped(&mut acc, "\n\n", "world", &mut truncated);
        assert_eq!(acc, "hello\n\nworld");
        assert!(!truncated);
        // delta 形态（无分隔符）帽内直接续接。
        push_text_capped(&mut acc, "", "!", &mut truncated);
        assert_eq!(acc, "hello\n\nworld!");
        // 灌过 16MB 总帽：截断发生，总量有界且以一次性标记收尾。
        let mb = "x".repeat(1024 * 1024);
        while !truncated {
            push_text_capped(&mut acc, "\n\n", &mb, &mut truncated);
        }
        assert!(
            acc.len() <= super::MAX_FINAL_TEXT_BYTES,
            "总量有界: {}",
            acc.len()
        );
        assert!(
            acc.ends_with(super::FINAL_TEXT_TRUNCATION_MARKER),
            "应以截断标记收尾: {}…",
            &acc[acc.len() - 64..]
        );
        // 标记置位后：后续累积 no-op（不再追加、标记只出现一次）。
        let len_at_trunc = acc.len();
        push_text_capped(&mut acc, "\n\n", &mb, &mut truncated);
        assert_eq!(acc.len(), len_at_trunc, "截断后累积应 no-op");
        // 空片段恒 no-op。
        push_text_capped(&mut acc, "\n\n", "", &mut truncated);
        assert_eq!(acc.len(), len_at_trunc);
    }

    /// (code-review v14) P3-b：截断点不撕裂 UTF-8——剩余空间不足以容纳整段
    /// 多字节文本时，截到最大字符边界（结果仍是合法 str，中文字符不拦腰截断）。
    #[test]
    fn push_text_capped_respects_char_boundary() {
        // 布局：budget = MAX - 标记(24B)；filler 填到 budget - 8 → 截断分支的
        // room = 8；piece「你好世界」×5（60B > 32B 余量触发截断）→ 8 不是汉字
        // 边界（3B/字），回退到 6 → 恰好放下「你好」两个完整汉字。
        let marker_len = super::FINAL_TEXT_TRUNCATION_MARKER.len();
        let filler = "x".repeat(super::MAX_FINAL_TEXT_BYTES - marker_len - 8);
        let mut acc = String::new();
        let mut truncated = false;
        push_text_capped(&mut acc, "", &filler, &mut truncated);
        assert!(!truncated, "预留后填充不应截断");
        push_text_capped(&mut acc, "", &"你好世界".repeat(5), &mut truncated);
        assert!(truncated, "超预留应截断");
        assert!(
            acc.ends_with(&format!("你好{}", super::FINAL_TEXT_TRUNCATION_MARKER)),
            "应截在汉字边界: …{}",
            &acc[acc.len() - marker_len - 12..]
        );
        assert!(
            acc.len() <= super::MAX_FINAL_TEXT_BYTES,
            "总量有界: {}",
            acc.len()
        );
    }

    /// 真机校准（2026-08-31 V3）：Task* 全链路回归——结果事件**不带工具名**
    /// （claude stream 解析层恒产出空串，协议事实），配对只能靠 tool_use id。
    /// 旧代码按 `tool == "TaskCreate"/"TaskList"` 匹配结果臂 → 回填/整表替换
    /// 全部不可达（真机症状：面板 0/N 永不翻转）。本测试走真实读循环复现。
    #[cfg(unix)]
    #[tokio::test]
    async fn task_tools_correlate_by_id_with_nameless_results() {
        // 载荷序列：Create×2 → 结果回填（会话级 id #7/#8）→ Update 翻转 →
        // List USE → List 结果整表替换（乙 in_progress 仅存在于权威快照中）。
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(
            "printf 'CREATE_1\\nCREATE_2\\nRES_1\\nRES_2\\nUPDATE\\nLIST_USE\\nLIST_RES\\nDONE\\n'",
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| {
            match line.trim_end() {
                "CREATE_1" => CliEvent::ToolUse {
                    tool: "TaskCreate".into(),
                    input: r#"{"subject":"任务甲"}"#.into(),
                    session: None,
                    id: Some("t1".into()),
                },
                "CREATE_2" => CliEvent::ToolUse {
                    tool: "TaskCreate".into(),
                    input: r#"{"subject":"任务乙"}"#.into(),
                    session: None,
                    id: Some("t2".into()),
                },
                // 结果事件 tool 恒为空串——与 claude stream 解析层产出一致。
                "RES_1" => CliEvent::ToolResult {
                    tool: String::new(),
                    output: "Task #7 created successfully: 任务甲".into(),
                    id: Some("t1".into()),
                },
                "RES_2" => CliEvent::ToolResult {
                    tool: String::new(),
                    output: "Task #8 created successfully: 任务乙".into(),
                    id: Some("t2".into()),
                },
                "UPDATE" => CliEvent::ToolUse {
                    tool: "TaskUpdate".into(),
                    input: r#"{"taskId":"7","status":"completed"}"#.into(),
                    session: None,
                    id: Some("t3".into()),
                },
                "LIST_USE" => CliEvent::ToolUse {
                    tool: "TaskList".into(),
                    input: "{}".into(),
                    session: None,
                    id: Some("t4".into()),
                },
                "LIST_RES" => CliEvent::ToolResult {
                    tool: String::new(),
                    output: "#7 [completed] 任务甲\n#8 [in_progress] 任务乙".into(),
                    id: Some("t4".into()),
                },
                "DONE" => CliEvent::Final {
                    text: "ok".into(),
                    session: None,
                    origin_kind: None,
                },
                _ => CliEvent::Skip,
            }
        };
        let outcome =
            spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, Vec::new(), None)
                .await
                .expect("应成功收尾");
        assert_eq!(outcome.final_text, "ok");
        let mut snapshots = Vec::new();
        while let Ok(c) = rx.try_recv() {
            if let crate::types::AgentChunk::TodoList { items } = c {
                snapshots.push(items);
            }
        }
        // 回填发生（id #7 被解析）→ Update 能匹配翻转：甲 completed 的快照必现。
        assert!(
            snapshots.iter().any(|items| items
                .iter()
                .any(|i| i.text == "任务甲" && i.status == TodoStatus::Completed)),
            "Update 应翻转到 completed：{snapshots:?}"
        );
        // TaskList 权威快照整表替换：乙 in_progress 只可能来自 LIST_RES。
        assert!(
            snapshots.last().is_some_and(|items| items
                .iter()
                .any(|i| i.text == "任务乙" && i.status == TodoStatus::InProgress)),
            "最终快照应为 TaskList 权威视图：{:?}",
            snapshots.last()
        );
    }

    /// P0-1（v1.17 审计）：后台通知轮（origin.kind=task-notification）的 Final
    /// 不得覆盖 final_text——主答案保留；通知轮内容经 Text chunk（B9 追加）
    /// 已在正文里。旧代码无条件覆盖，裸通知文本成为最终回复。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_notification_final_does_not_overwrite_main_answer() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("printf 'BG_ON\\nMAIN\\nNOTIF_TEXT\\nNOTIF_FINAL\\nBG_OFF\\nLAST_FINAL\\n'");
        let (tx, _rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| match line.trim_end() {
            "BG_ON" => CliEvent::BgTasksChanged { active: 1 },
            "MAIN" => CliEvent::Final {
                text: "主答案：两个任务已派出".into(),
                session: None,
                origin_kind: None,
            },
            "NOTIF_TEXT" => CliEvent::Text("任务1完成：共 42 个文件".into()),
            "NOTIF_FINAL" => CliEvent::Final {
                text: "任务1完成".into(),
                session: None,
                origin_kind: Some("task-notification".into()),
            },
            "BG_OFF" => CliEvent::BgTasksChanged { active: 0 },
            "LAST_FINAL" => CliEvent::Final {
                text: "任务2完成".into(),
                session: None,
                origin_kind: Some("task-notification".into()),
            },
            _ => CliEvent::Skip,
        };
        let outcome =
            spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, Vec::new(), None)
                .await
                .expect("应等完通知后收尾");
        // 主答案未被通知轮覆盖，通知轮的续写经 Text 追加保留。
        assert!(
            outcome.final_text.contains("主答案"),
            "主答案必须保留: {:?}",
            outcome.final_text
        );
        assert!(
            outcome.final_text.contains("共 42 个文件"),
            "通知续写应追加进正文: {:?}",
            outcome.final_text
        );
        assert!(
            !outcome.final_text.trim().eq("任务1完成"),
            "不得只剩裸通知文本: {:?}",
            outcome.final_text
        );
    }

    /// TaskList 预热（2026-09-01）：播种快照成为累积器初值——①轮首立即发出
    /// 遗留任务面板 chunk；②跨轮 TaskUpdate 按种子里的真实 id 匹配翻转
    ///（未播种时匹配不到、面板丢失历史——本次特性的核心断言）。
    #[cfg(unix)]
    #[tokio::test]
    async fn task_tools_seed_enables_cross_round_update() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'UPDATE\\nDONE\\n'");
        let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| match line.trim_end() {
            "UPDATE" => CliEvent::ToolUse {
                tool: "TaskUpdate".into(),
                input: r#"{"taskId":"7","status":"completed"}"#.into(),
                session: None,
                id: Some("t9".into()),
            },
            "DONE" => CliEvent::Final {
                text: "ok".into(),
                session: None,
                origin_kind: None,
            },
            _ => CliEvent::Skip,
        };
        // 种子：上一轮遗留任务 #7（真实 id 已回填）。
        let seed = vec![TodoItem {
            id: Some("7".into()),
            text: "旧任务".into(),
            status: TodoStatus::Pending,
        }];
        let outcome = spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, seed, None)
            .await
            .expect("应成功收尾");
        assert_eq!(outcome.final_text, "ok");
        let mut snapshots = Vec::new();
        while let Ok(c) = rx.try_recv() {
            if let crate::types::AgentChunk::TodoList { items } = c {
                snapshots.push(items);
            }
        }
        // ① 轮首种子 chunk（无任何工具活动也应显示遗留任务）。
        assert_eq!(
            snapshots.first().map(|v| v.len()),
            Some(1),
            "轮首应播种遗留任务：{snapshots:?}"
        );
        // ② TaskUpdate 命中种子 id 翻转（未播种则无此 chunk）。
        assert!(
            snapshots.iter().any(|items| items
                .iter()
                .any(|i| i.text == "旧任务" && i.status == TodoStatus::Completed)),
            "跨轮 Update 应按种子 id 翻转：{snapshots:?}"
        );
    }

    #[test]
    fn image_write_path_detects_write_png() {
        assert_eq!(
            image_write_path("Write", r#"{"file_path":"/tmp/a.png","content":"x"}"#),
            Some("/tmp/a.png".to_string())
        );
        assert_eq!(
            image_write_path("Write", r#"{"file_path":"out.JPG"}"#),
            Some("out.JPG".to_string())
        );
    }

    #[test]
    fn image_write_path_ignores_non_image_or_other_tool() {
        assert_eq!(image_write_path("Write", r#"{"file_path":"a.txt"}"#), None);
        assert_eq!(
            image_write_path("Bash", r#"{"command":"cp x.png y.png"}"#),
            None
        );
        assert_eq!(image_write_path("Write", "not-json"), None);
        assert_eq!(image_write_path("Write", r#"{"content":"x"}"#), None);
        assert_eq!(image_write_path("Write", r#"{"file_path":"noext"}"#), None);
    }

    /// W2-2：TodoWrite 入参解析为任务清单；非 TodoWrite / 坏 JSON / 空 todos 回 None。
    #[test]
    fn todo_write_items_parses_and_rejects() {
        let items = super::todo_write_items(
            "TodoWrite",
            r#"{"todos":[
                {"content":"分析需求","status":"completed"},
                {"content":"写代码","status":"in_progress"},
                {"content":"测试","status":"pending"}
            ]}"#,
        )
        .expect("合法 TodoWrite 应解析");
        assert_eq!(items.len(), 3);
        assert_eq!(items[0].status, crate::types::TodoStatus::Completed);
        assert_eq!(items[1].status, crate::types::TodoStatus::InProgress);
        assert_eq!(items[2].status, crate::types::TodoStatus::Pending);
        assert_eq!(items[0].text, "分析需求");

        assert!(super::todo_write_items("Bash", r#"{"todos":[]}"#).is_none());
        assert!(super::todo_write_items("TodoWrite", "not-json").is_none());
        assert!(super::todo_write_items("TodoWrite", r#"{"todos":[]}"#).is_none());
        assert!(super::todo_write_items("TodoWrite", r#"{}"#).is_none());
    }

    /// Usage 事件累积进 RunOutcome.usage（合并：input/output 求和、cost 取最后）；
    /// 与 Final 同批（Multi）时 Usage 须在前（Final break 循环）。
    #[cfg(unix)]
    #[tokio::test]
    async fn usage_events_accumulate_into_outcome() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'U1\\nU2\\nEND\\n'");
        let (tx, _rx) = tokio::sync::mpsc::channel::<crate::types::AgentChunk>(64);
        let parse = |line: &str| match line.trim() {
            "U1" => CliEvent::Usage(crate::types::UsageStats {
                input_tokens: 10,
                output_tokens: 5,
                cached_tokens: Some(2),
                total_cost_usd: None,
                context_window: None,
            }),
            "U2" => CliEvent::Usage(crate::types::UsageStats {
                input_tokens: 1,
                output_tokens: 2,
                cached_tokens: None,
                total_cost_usd: Some(0.012),
                context_window: None,
            }),
            "END" => CliEvent::Multi(vec![
                CliEvent::Usage(crate::types::UsageStats {
                    input_tokens: 0,
                    output_tokens: 0,
                    cached_tokens: None,
                    total_cost_usd: Some(0.05),
                    context_window: None,
                }),
                CliEvent::Final {
                    text: "done".into(),
                    session: None,
                    origin_kind: None,
                },
            ]),
            _ => CliEvent::Skip,
        };
        let outcome =
            spawn_cli_backend(cmd, parse, tx, "test-backend", &[], None, Vec::new(), None)
                .await
                .expect("run 应成功");
        let u = outcome.usage.expect("应累积出 usage");
        assert_eq!(u.input_tokens, 11);
        assert_eq!(u.output_tokens, 7);
        assert_eq!(u.cached_tokens, Some(2));
        assert_eq!(u.total_cost_usd, Some(0.05)); // 最后非 None 胜出
        assert_eq!(outcome.final_text, "done");
    }
    /// control 通道真机校准回归：终态事件（result）后子进程不退出（stream-input
    /// 语义：stdin 开着等下一条消息）——spawn_cli_backend 必须收尾返回（关 stdin
    /// → 5s 超时 kill），不得永久挂起。假 claude 脚本复现真机事件序列。
    #[tokio::test]
    async fn control_channel_terminal_with_alive_child_returns() {
        let script = "/tmp/fake_claude.sh";
        if !std::path::Path::new(script).exists() {
            return; // 环境无脚本（CI）：跳过——形态由真机校准背书。
        }
        let cmd = tokio::process::Command::new(script);
        let parse = |line: &str| -> CliEvent {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(line) {
                if v.get("type").and_then(|t| t.as_str()) == Some("result") {
                    return CliEvent::Final {
                        text: v
                            .get("result")
                            .and_then(|r| r.as_str())
                            .unwrap_or("")
                            .into(),
                        session: v
                            .get("session_id")
                            .and_then(|s| s.as_str())
                            .map(String::from),
                        origin_kind: None,
                    };
                }
            }
            CliEvent::Skip
        };
        let (tx, _rx) = tokio::sync::mpsc::channel(32);
        let io = ControlIo {
            sock: "/nonexistent/permission.sock".into(),
            conv_id: "test-conv".into(),
            ask_timeout: std::time::Duration::from_secs(2),
            initial_stdin_message: "{\"type\":\"user\"}\n".into(),
        };
        let res = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            spawn_cli_backend(cmd, parse, tx, "test-ctrl", &[], Some(io), Vec::new(), None),
        )
        .await;
        assert!(
            res.is_ok(),
            "spawn_cli_backend 应在终态后收尾返回（不挂起）"
        );
        let outcome = res.unwrap().expect("run ok");
        assert!(outcome.terminal, "终态事件应被识别");
        assert!(
            outcome.final_text.contains("2026-08-29"),
            "final 文本: {}",
            outcome.final_text
        );
    }
    /// 真机校准（2026-08-30）：Task* 工具族（claude 2.x 的 TodoWrite 后继）
    /// → 待办快照。Create 无 id（占位）→ 结果 "Task #N created" 回填真实 id
    ///（会话级连续编号：--resume 后新任务 #3 而非 #1）；Update 按 true id 翻状态。
    #[test]
    fn task_tools_build_todo_snapshot() {
        let mut list: Vec<(String, TodoItem)> = Vec::new();
        // 创建两行（占位空 id）。
        assert!(apply_task_tool(
            &mut list,
            "TaskCreate",
            r#"{"subject":"foo"}"#
        ));
        assert!(apply_task_tool(
            &mut list,
            "TaskCreate",
            r#"{"subject":"bar"}"#
        ));
        assert_eq!(list.len(), 2);
        assert!(list.iter().all(|(id, _)| id.is_empty()), "创建时占位空 id");
        // 结果回填：真实 id #7/#8（跨轮续编形态）。
        assert!(resolve_task_create_result(
            &mut list,
            0,
            "Task #7 created successfully: foo"
        ));
        assert!(resolve_task_create_result(
            &mut list,
            1,
            "Task #8 created successfully: bar"
        ));
        assert_eq!(list[0].0, "7");
        assert_eq!(list[1].0, "8");
        // Update 按 true id 翻状态（旧按创建序 1..N 的错位不复存在）。
        assert!(apply_task_tool(
            &mut list,
            "TaskUpdate",
            r#"{"taskId":"7","status":"in_progress"}"#
        ));
        assert_eq!(list[0].1.status, TodoStatus::InProgress);
        assert!(apply_task_tool(
            &mut list,
            "TaskUpdate",
            r#"{"status":"completed","taskId":"7"}"#
        ));
        assert_eq!(list[0].1.status, TodoStatus::Completed);
        // 无 status 的结构更新 / 未知 id / 非法输入：no-op。
        assert!(!apply_task_tool(
            &mut list,
            "TaskUpdate",
            r#"{"taskId":"8","addBlockedBy":["7"]}"#
        ));
        assert!(!apply_task_tool(
            &mut list,
            "TaskUpdate",
            r#"{"taskId":"9","status":"completed"}"#
        ));
        assert!(!apply_task_tool(&mut list, "TaskCreate", "not json"));
        // 删除（真机校准 2026-09-01 实测：status=deleted 从权威视图移除该行，
        // 面板同步删行而非回落 Pending）。
        assert!(apply_task_tool(
            &mut list,
            "TaskUpdate",
            r#"{"taskId":"8","status":"deleted"}"#
        ));
        assert_eq!(list.len(), 1, "删除 #8 后只剩 #7");
        assert_eq!(list[0].0, "7");
        // 删除不存在的 id：no-op（不误报变更）。
        assert!(!apply_task_tool(
            &mut list,
            "TaskUpdate",
            r#"{"taskId":"9","status":"deleted"}"#
        ));
        // 创建失败（结果无 Task #N）：占位行移除。
        let mut fail = vec![(
            String::new(),
            TodoItem {
                id: None,
                text: "x".into(),
                status: TodoStatus::Pending,
            },
        )];
        assert!(resolve_task_create_result(
            &mut fail,
            0,
            "Error: task tool disabled"
        ));
        assert!(fail.is_empty(), "失败创建移除占位行");
    }
    /// 真机校准（2026-08-30）：TaskList 结果快照（`#N [status] subject`）——
    /// 含桌面端历史任务；杂行跳过；无可解析行返回 None（不动既有清单）。
    #[test]
    fn task_list_snapshot_parses_authoritative_view() {
        let snap = parse_task_list_snapshot(
            "#1 [completed] 盘点 Makefile\n#2 [in_progress] 编写 justfile\n#7 [pending] 桌面端遗留任务\n杂行\n#x [bad]",
        )
        .expect("应解析出 3 行");
        assert_eq!(snap.len(), 3);
        assert_eq!(snap[0].0, "1");
        assert_eq!(snap[0].1.status, TodoStatus::Completed);
        assert_eq!(snap[1].1.text, "编写 justfile");
        assert_eq!(snap[1].1.status, TodoStatus::InProgress);
        assert_eq!(snap[2].0, "7", "桌面端遗留任务按真实 id 进入面板");
        assert_eq!(snap[2].1.status, TodoStatus::Pending);
        // 空/全杂行 → None。
        assert!(parse_task_list_snapshot("no tasks here").is_none());
        assert!(parse_task_list_snapshot("").is_none());
    }
}

/// v1.45 驾驶舱问题卡：control_response_line 的回填形态与「其余情况逐字节不变」。
#[cfg(test)]
mod control_response_question_tests {
    use super::*;
    use crate::permission::parse_reply;
    use crate::question::{encode_answer_text, AnswerEntry, QUESTION_TOOL};

    /// v1.44 的 control_response 行（`json!` 宏独立重算）——「逐字节不变」的对照
    /// 基准，不依赖被测函数。
    fn legacy_line(request_id: &str, reply: &crate::permission::PermissionReply) -> String {
        let behavior = if reply.allow { "allow" } else { "deny" };
        format!(
            "{}\n",
            serde_json::json!({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": request_id,
                    "response": {
                        "behavior": behavior,
                        "message": reply.message.clone().unwrap_or_default(),
                    }
                }
            })
        )
    }

    fn auq_input() -> serde_json::Value {
        // 各层键名都让「字母序 == 声明序」：未启用 preserve_order 的构建里
        // `serde_json::Map`（含嵌套对象）按字母序输出，字面量断言在两种构建下
        // 一致；「原始键序被保留」由 preserve_order 条件用例单独钉。
        serde_json::json!({
            "questions": [
                {"header": "环境", "multiSelect": false,
                 "options": [{"description": "国服生产环境", "label": "国服生产（cn）"},
                             {"description": "国际环境", "label": "国际（global）"}],
                 "question": "要查哪个环境的日志？"},
                {"header": "检查项", "multiSelect": true,
                 "options": [{"label": "单测"}, {"label": "性能回归"}],
                 "question": "跑哪些检查？"},
            ],
            "zzz": {"hook": true, "toolUseID": "toolu_1"},
        })
    }

    fn entry(question: &str, header: &str, answers: &[&str]) -> AnswerEntry {
        AnswerEntry {
            question: question.into(),
            header: header.into(),
            answers: answers.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn control_response_answered_line_byte_level() {
        let reply = parse_reply(&encode_answer_text(&[
            entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"]),
            entry("跑哪些检查？", "", &["单测", "性能回归"]),
        ]));
        let line = control_response_line("req_1", &reply, QUESTION_TOOL, &auq_input());
        assert_eq!(
            line,
            concat!(
                r#"{"type":"control_response","response":{"subtype":"success","request_id":"req_1","#,
                r#""response":{"behavior":"allow","message":"","updatedInput":{"questions":["#,
                r#"{"header":"环境","multiSelect":false,"options":[{"description":"国服生产环境","label":"国服生产（cn）"},"#,
                r#"{"description":"国际环境","label":"国际（global）"}],"question":"要查哪个环境的日志？"},"#,
                r#"{"header":"检查项","multiSelect":true,"options":[{"label":"单测"},{"label":"性能回归"}],"question":"跑哪些检查？"}],"#,
                r#""zzz":{"hook":true,"toolUseID":"toolu_1"},"answers":{"要查哪个环境的日志？":"国服生产（cn）","跑哪些检查？":["单测","性能回归"]}}}}}"#,
                "\n",
            ),
            "behavior=allow、message 空、updatedInput = input 各键在前 + answers 恒在末尾；answers 键序 = input.questions 顺序、单答案字符串 / 多答案数组"
        );
    }

    /// answers 内部键序 = input.questions 的顺序（与题面字母序相反），且不依赖
    /// `serde_json::Map` 的迭代序。
    #[test]
    fn control_response_answers_follow_input_question_order() {
        let input = serde_json::json!({"questions": [{"question": "B 题"}, {"question": "A 题"}]});
        let reply = parse_reply(&encode_answer_text(&[
            entry("A 题", "", &["a"]),
            entry("B 题", "", &["b"]),
        ]));
        // 条目给出的顺序（A 在前）也不影响输出序。
        let line = control_response_line("r", &reply, QUESTION_TOOL, &input);
        // 行尾：answers 对象之后还有 updatedInput / response.response / response /
        // 顶层 共 4 个右花括号 + 换行。
        assert!(
            line.ends_with(concat!(
                r#""updatedInput":{"questions":[{"question":"B 题"},{"question":"A 题"}],"answers":{"B 题":"b","A 题":"a"}"#,
                "}}}}\n",
            )),
            "{line}"
        );
        assert_eq!(
            line.matches(r#""answers":"#).count(),
            1,
            "answers 键恰一个: {line}"
        );
    }

    /// 启用了 preserve_order 的构建（整包二进制 / workspace 级构建）：input 的
    /// 原始键序被保留、answers 仍恒在末尾。未启用的构建里 `serde_json::Map` 本身
    /// 不保序，无从断言「原序」，跳过。
    #[test]
    fn control_response_keeps_input_key_order_when_preserve_order() {
        let probe = serde_json::to_string(&serde_json::json!({"z": 1, "a": 2})).unwrap();
        if !probe.starts_with(r#"{"z":"#) {
            eprintln!("serde_json 未启用 preserve_order，跳过原序断言");
            return;
        }
        let input = serde_json::json!({"zeta": 1, "questions": [{"question": "Q"}], "alpha": 2});
        let reply = parse_reply(&encode_answer_text(&[entry("Q", "", &["a"])]));
        assert_eq!(
            control_response_line("r", &reply, QUESTION_TOOL, &input),
            concat!(
                r#"{"type":"control_response","response":{"subtype":"success","request_id":"r","#,
                r#""response":{"behavior":"allow","message":"","updatedInput":{"zeta":1,"questions":[{"question":"Q"}],"alpha":2,"answers":{"Q":"a"}}}}}"#,
                "\n",
            )
        );
    }

    /// request_id 含需转义字符时仍产出合法 JSON（逐字节）。
    #[test]
    fn control_response_answered_escapes_request_id() {
        let input = serde_json::json!({"questions": [{"question": "Q"}]});
        let reply = parse_reply(&encode_answer_text(&[entry("Q", "", &["说\"hi\""])]));
        assert_eq!(
            control_response_line("a\"b\\c", &reply, QUESTION_TOOL, &input),
            concat!(
                r#"{"type":"control_response","response":{"subtype":"success","request_id":"a\"b\\c","#,
                r#""response":{"behavior":"allow","message":"","updatedInput":{"questions":[{"question":"Q"}],"answers":{"Q":"说\"hi\""}}}}}"#,
                "\n",
            )
        );
    }

    /// 其余情况输出与 v1.44 **逐字节一致**（对照 `json!` 独立重算的基准）：
    /// 普通 allow / deny+message、AskUserQuestion 的 allow / deny / 取消、
    /// 非 AskUserQuestion 工具即使带 answers（input 是 / 不是 AskUserQuestion 形状
    /// 各有；工具名大小写与首尾空白敏感）、answers 答非所问、input 形状不对。
    #[test]
    fn control_response_other_cases_byte_identical() {
        let allow = crate::permission::PermissionReply {
            allow: true,
            always: false,
            message: None,
            raw_text: Some("y".into()),
            cancelled: false,
            answers: None,
        };
        let deny = parse_reply("n");
        let answered = parse_reply(&encode_answer_text(&[entry("Q", "", &["a"])]));
        let cancelled = crate::permission::PermissionReply {
            allow: false,
            always: false,
            message: Some("cancelled（任务被 /stop 中断或审批超时）".into()),
            raw_text: None,
            cancelled: true,
            answers: None,
        };
        let bash_input = serde_json::json!({"command": "ls"});
        let auq = auq_input();
        // 命中 auq 题面的结构化答案（只有工具名也对得上时才允许回填）。
        let hit = parse_reply(&encode_answer_text(&[entry(
            "要查哪个环境的日志？",
            "环境",
            &["国服生产（cn）"],
        )]));
        let off = parse_reply(&encode_answer_text(&[entry("别的题", "", &["a"])]));
        let scalar = serde_json::json!("not an object");
        let empty = serde_json::json!({});
        let cases: Vec<(
            &str,
            &crate::permission::PermissionReply,
            &str,
            &serde_json::Value,
        )> = vec![
            ("r1", &allow, "Bash", &bash_input),
            ("r2", &deny, "Bash", &bash_input),
            ("r3", &allow, QUESTION_TOOL, &auq),
            ("r4", &deny, QUESTION_TOOL, &auq),
            ("r5", &cancelled, QUESTION_TOOL, &auq),
            ("r6", &answered, "Bash", &bash_input),
            ("r7", &answered, "Write", &auq),
            // 工具名门（安全门，变异 M9 的区分点）：非 AskUserQuestion 的工具即使
            // input 恰好是 AskUserQuestion 形状、答案也**命中**题面，也**不得**被改写
            // 成 allow + updatedInput——否则一次 Bash 审批会被当成问题卡放行。
            // （答案不命中时 updated_input_answers 自己就返回 None，区分不出这道门。）
            ("r7b", &hit, "Bash", &auq),
            ("r7c", &hit, "askuserquestion", &auq),
            ("r7d", &hit, "AskUserQuestion ", &auq),
            ("r7e", &hit, "", &auq),
            ("r8", &answered, QUESTION_TOOL, &scalar),
            ("r9", &answered, QUESTION_TOOL, &empty),
            ("r10", &off, QUESTION_TOOL, &auq),
        ];
        for (id, reply, tool, input) in cases {
            let got = control_response_line(id, reply, tool, input);
            assert_eq!(
                got,
                legacy_line(id, reply),
                "须与 v1.44 逐字节一致：{id} / {tool}"
            );
            assert!(
                !got.contains("updatedInput"),
                "{id} / {tool} 不得出现 updatedInput"
            );
        }
        // 文档化形态（手写字面量，防对照基准与实现一起漂移）。v1.44 的行由
        // `json!` 宏产出，字节形态随 serde_json 是否启用 preserve_order 而变
        // （整包二进制 = 声明序；单编 core = 字母序）——两种都钉住。
        let preserve_order = serde_json::to_string(&serde_json::json!({"z": 1, "a": 2}))
            .unwrap()
            .starts_with(r#"{"z":"#);
        let (deny_line, allow_line, choice_line) = if preserve_order {
            (
                concat!(
                    r#"{"type":"control_response","response":{"subtype":"success","request_id":"req_1","response":{"behavior":"deny","message":"denied by user reply: n"}}}"#,
                    "\n",
                ),
                concat!(
                    r#"{"type":"control_response","response":{"subtype":"success","request_id":"req_1","response":{"behavior":"allow","message":""}}}"#,
                    "\n",
                ),
                concat!(
                    r#"{"type":"control_response","response":{"subtype":"success","request_id":"r","response":{"behavior":"deny","message":"用户选择：先做数据库迁移"}}}"#,
                    "\n",
                ),
            )
        } else {
            (
                concat!(
                    r#"{"response":{"request_id":"req_1","response":{"behavior":"deny","message":"denied by user reply: n"},"subtype":"success"},"type":"control_response"}"#,
                    "\n",
                ),
                concat!(
                    r#"{"response":{"request_id":"req_1","response":{"behavior":"allow","message":""},"subtype":"success"},"type":"control_response"}"#,
                    "\n",
                ),
                concat!(
                    r#"{"response":{"request_id":"r","response":{"behavior":"deny","message":"用户选择：先做数据库迁移"},"subtype":"success"},"type":"control_response"}"#,
                    "\n",
                ),
            )
        };
        assert_eq!(
            control_response_line("req_1", &deny, "Bash", &bash_input),
            deny_line
        );
        assert_eq!(
            control_response_line("req_1", &allow, "Bash", &bash_input),
            allow_line
        );
        // legacy 语义的 `ask:<选项>`（非结构化）仍是 deny + message。
        let choice = parse_reply("ask:先做数据库迁移");
        assert_eq!(
            control_response_line("r", &choice, QUESTION_TOOL, &auq),
            choice_line
        );
    }
}

/// 后台子任务快照三态追踪、有界收尾与异常提示回归测试。
#[cfg(test)]
mod bg_task_tests {
    use super::*;
    use std::time::Duration;

    fn test_control_io() -> ControlIo {
        ControlIo {
            sock: "/nonexistent/permission.sock".into(),
            conv_id: "test-bg-conv".into(),
            ask_timeout: Duration::from_secs(2),
            initial_stdin_message: "{\"type\":\"user\"}\n".into(),
        }
    }

    fn test_parse(line: &str) -> CliEvent {
        let s = line.trim_end();
        if let Some(rest) = s.strip_prefix("MAIN:") {
            CliEvent::Final {
                text: rest.to_string(),
                session: None,
                origin_kind: None,
            }
        } else if let Some(rest) = s.strip_prefix("NOTIF_FINAL:") {
            CliEvent::Final {
                text: rest.to_string(),
                session: None,
                origin_kind: Some("task-notification".into()),
            }
        } else if let Some(rest) = s.strip_prefix("TEXT:") {
            CliEvent::Text(rest.to_string())
        } else if let Some(rest) = s.strip_prefix("SESSION:") {
            CliEvent::Session(rest.to_string())
        } else if let Some(rest) = s.strip_prefix("BG:") {
            let active = rest.parse::<usize>().unwrap_or(0);
            CliEvent::BgTasksChanged { active }
        } else if s == "HINT" {
            CliEvent::BgTaskHint
        } else if s == "EARLY_EOF" {
            CliEvent::Error {
                text: "stdin closed prematurely before late snapshot arrived".into(),
                session: None,
            }
        } else {
            CliEvent::Skip
        }
    }

    /// [1] 活跃快照晚于主轮 result：收到 BgTaskHint 后主轮 Final 不得提前关闭 stdin，
    /// 晚到的 BgTasksChanged(1) 与后续完成通知均完整收到且无告警。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_late_snapshot_after_main_final_keeps_stdin_open_and_receives_result() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        // 先消费初始 stdin 行并复制 stdin 到 fd 3（POSIX 非交互式 sh 会把后台任务
        // 的 fd 0 自动指向 /dev/null，必须经显式 <&3 监控真实 stdin 管道）；发 HINT +
        // MAIN 后监控 250ms 内 stdin 是否被提前关闭（若提前 EOF 则打 EARLY_EOF 使
        // run 失败）；250ms 后发晚到快照 BG:1、通知文本、BG:0 与通知轮 Final，最后等
        // 宿主关 stdin 退出。
        cmd.arg("-c").arg(
            "IFS= read -r _init; \
             exec 3<&0; \
             printf 'HINT\\nMAIN:主回复\\n'; \
             (IFS= read -r _eof <&3; printf 'EARLY_EOF\\n'; kill -TERM $$ 2>/dev/null) & \
             watcher=$!; \
             sleep 0.25; \
             kill -KILL $watcher 2>/dev/null; \
             wait $watcher 2>/dev/null; \
             exec 3<&-; \
             printf 'BG:1\\n'; \
             sleep 0.05; \
             printf 'TEXT:后台结果\\nBG:0\\nNOTIF_FINAL:后台摘要\\n'; \
             cat >/dev/null",
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(1200),
            post_zero_wait: Duration::from_millis(500),
            ..Default::default()
        };
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                policy,
            ),
        )
        .await
        .expect("应在 5s 内完成")
        .expect("晚到快照期间不得提前关闭 stdin 或报错");
        assert!(outcome.terminal);
        assert_eq!(outcome.background_incomplete, None);
        assert_eq!(outcome.final_text, "主回复\n\n后台结果");
    }

    /// [2] 仅发通知轮 result（无前置独立 assistant text）时，通知结果追加进 final_text
    /// 且推流，不丢失也不覆盖主回复；若有前置 Text 则不重复追加。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_notification_final_only_text_is_preserved_without_overwriting_main() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(
            "printf 'BG:1\\nMAIN:主回复内容\\nTEXT:任务1流文本\\nNOTIF_FINAL:任务1简短摘要\\nBG:0\\nNOTIF_FINAL:仅在result里的任务2结论\\n'",
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let outcome = spawn_cli_backend_with_bg_policy(
            cmd,
            test_parse,
            tx,
            "test-bg",
            &[],
            None,
            Vec::new(),
            None,
            BgWaitPolicy {
                unconfirmed_wait: Duration::from_millis(300),
                post_zero_wait: Duration::from_millis(300),
                ..Default::default()
            },
        )
        .await
        .expect("run 应成功");
        assert!(outcome.terminal);
        assert_eq!(outcome.background_incomplete, None);
        assert_eq!(
            outcome.final_text,
            "主回复内容\n\n任务1流文本\n\n仅在result里的任务2结论"
        );
        let mut streamed_texts = Vec::new();
        while let Ok(c) = rx.try_recv() {
            if let AgentChunk::Text(t) = c {
                streamed_texts.push(t);
            }
        }
        assert_eq!(
            streamed_texts,
            vec![
                "任务1流文本".to_string(),
                "仅在result里的任务2结论".to_string(),
            ]
        );
    }

    /// [3] 没有后台任务，或只有前台子任务（无 BgTaskHint）：主轮 Final 后立刻关闭
    /// stdin 并收尾，零额外等待（远小于 5s unconfirmed_wait）。
    #[cfg(unix)]
    #[tokio::test]
    async fn no_bg_or_foreground_subtask_has_zero_extra_wait() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        // 模拟前台 task_started 被解析为 Session，随后主轮 Final，再阻塞等 stdin EOF。
        cmd.arg("-c")
            .arg("IFS= read -r _init; printf 'SESSION:s-fg\\nMAIN:快速主回复\\n'; cat >/dev/null");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_secs(5),
            post_zero_wait: Duration::from_secs(5),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let outcome = spawn_cli_backend_with_bg_policy(
            cmd,
            test_parse,
            tx,
            "test-bg",
            &[],
            Some(test_control_io()),
            Vec::new(),
            None,
            policy,
        )
        .await
        .expect("run 应成功");
        assert!(
            started.elapsed() < Duration::from_millis(2500),
            "无后台任务/仅前台子任务不得额外等待: {:?}",
            started.elapsed()
        );
        assert!(outcome.terminal);
        assert_eq!(outcome.background_incomplete, None);
        assert_eq!(outcome.session_id.0, "s-fg");
        assert_eq!(outcome.final_text, "快速主回复");
    }

    /// [4] 活跃数清零后，最后一个通知轮 result 晚到：在 PostZeroDrain 窗内完整接收。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_post_zero_late_notification_result_is_received() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(
            "IFS= read -r _init; \
             printf 'BG:1\\nMAIN:主回复\\nBG:0\\n'; \
             sleep 0.2; \
             printf 'TEXT:晚到后台通知\\nNOTIF_FINAL:晚到摘要\\n'; \
             cat >/dev/null",
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(500),
            post_zero_wait: Duration::from_millis(1200),
            ..Default::default()
        };
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                policy,
            ),
        )
        .await
        .expect("应在 5s 内完成")
        .expect("run 应成功");
        assert!(outcome.terminal);
        assert_eq!(outcome.background_incomplete, None);
        assert_eq!(outcome.final_text, "主回复\n\n晚到后台通知");
    }

    /// [5] 活跃数清零后始终无后续事件且子进程不主动退出：有界超时收尾，保留主回复并
    /// 报告 PostZeroTimeout。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_post_zero_timeout_without_followup_reports_issue() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("IFS= read -r _init; printf 'BG:1\\nMAIN:主回复保留\\nBG:0\\n'; cat >/dev/null");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(500),
            post_zero_wait: Duration::from_millis(200),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                policy,
            ),
        )
        .await
        .expect("有界收尾不得挂死")
        .expect("应保留主回复返回 Ok");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "应有界收尾: {:?}",
            started.elapsed()
        );
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复保留");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::PostZeroTimeout)
        );
    }

    /// [6] 活跃数清零前已收到通知轮 Final，清零后无后续事件且关 stdin 后正常 exit 0：
    /// 有界收尾且不误报警告。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_notification_before_zero_then_clean_shutdown_has_no_false_alarm() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(
            "IFS= read -r _init; \
             printf 'BG:1\\nMAIN:主回复\\nTEXT:提前通知\\nNOTIF_FINAL:提前摘要\\nBG:0\\n'; \
             cat >/dev/null",
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(500),
            post_zero_wait: Duration::from_millis(200),
            ..Default::default()
        };
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                policy,
            ),
        )
        .await
        .expect("有界收尾")
        .expect("run 应成功");
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复\n\n提前通知");
        assert_eq!(outcome.background_incomplete, None);
    }

    /// [7] 活跃数清零后立即自然 EOF 且 exit 0：立刻收尾不白等 post_zero_wait，且无告警。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_post_zero_immediate_clean_eof_exits_without_waiting() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'BG:1\\nMAIN:主回复\\nBG:0\\n'");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_secs(5),
            post_zero_wait: Duration::from_secs(5),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let outcome = spawn_cli_backend_with_bg_policy(
            cmd,
            test_parse,
            tx,
            "test-bg",
            &[],
            None,
            Vec::new(),
            None,
            policy,
        )
        .await
        .expect("run 应成功");
        assert!(
            started.elapsed() < Duration::from_millis(2500),
            "自然 EOF 不应白等 post_zero_wait: {:?}",
            started.elapsed()
        );
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复");
        assert_eq!(outcome.background_incomplete, None);
    }

    /// [8] 收到 BgTaskHint + 主轮 Final 但始终无权威快照：unconfirmed_wait 超时有界收尾，
    /// 保留主回复并报告 UnconfirmedTimeout。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_unconfirmed_hint_times_out_with_issue() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("IFS= read -r _init; printf 'HINT\\nMAIN:主回复\\n'; cat >/dev/null");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(200),
            post_zero_wait: Duration::from_millis(500),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                policy,
            ),
        )
        .await
        .expect("有界收尾")
        .expect("应保留主回复返回 Ok");
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::UnconfirmedTimeout)
        );
    }

    /// [9] 主轮 result 已收到，但后台尚未完成（active == 1）时子进程以 23 退出：
    /// 返回 Ok 保留主回复，并报告 ExitedWhileActive。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_child_exits_23_while_active_reports_exited_while_active() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'BG:1\\nMAIN:主回复\\n'; exit 23");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(500),
            post_zero_wait: Duration::from_millis(500),
            ..Default::default()
        };
        let outcome = spawn_cli_backend_with_bg_policy(
            cmd,
            test_parse,
            tx,
            "test-bg",
            &[],
            None,
            Vec::new(),
            None,
            policy,
        )
        .await
        .expect("主回复已收到应返回 Ok");
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::ExitedWhileActive)
        );
    }

    /// [10] 主轮 result 已收到，但处于 Unconfirmed 时子进程提前退出：
    /// 返回 Ok 保留主回复，并报告 ExitedWhileUnconfirmed。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_child_exits_early_while_unconfirmed_reports_exited_while_unconfirmed() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg("printf 'HINT\\nMAIN:主回复\\n'; exit 0");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(500),
            post_zero_wait: Duration::from_millis(500),
            ..Default::default()
        };
        let outcome = spawn_cli_backend_with_bg_policy(
            cmd,
            test_parse,
            tx,
            "test-bg",
            &[],
            None,
            Vec::new(),
            None,
            policy,
        )
        .await
        .expect("主回复已收到应返回 Ok");
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::ExitedWhileUnconfirmed)
        );
    }

    /// [11] 历史已清零后再次发起新后台任务（BG:0 → HINT → 主轮 Final → 晚到 BG:1）：
    /// 旧 0 快照不遮蔽新 BgTaskHint，晚到 BG:1 仍能等待并收到后台结果。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_new_hint_after_historical_zero_still_waits_for_late_active() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(
            "IFS= read -r _init; \
             printf 'BG:0\\nHINT\\nMAIN:主回复\\n'; \
             sleep 0.2; \
             printf 'BG:1\\nTEXT:新后台结果\\nBG:0\\nNOTIF_FINAL:新后台摘要\\n'; \
             cat >/dev/null",
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_millis(1200),
            post_zero_wait: Duration::from_millis(500),
            ..Default::default()
        };
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                policy,
            ),
        )
        .await
        .expect("应在 5s 内完成")
        .expect("run 应成功");
        assert!(outcome.terminal);
        assert_eq!(outcome.background_incomplete, None);
        assert_eq!(outcome.final_text, "主回复\n\n新后台结果");
    }

    /// [12] BgTaskTracker 状态机纯单测：早到通知轮不截断主轮、重复 active==0 不续命、
    /// PostZeroDrain 期间实质进展刷新 deadline（且未闭合时判异常），Skip 等不刷新、
    /// Active 收到 hint 不降级。
    #[test]
    fn bg_task_tracker_state_machine_transitions() {
        let policy = BgWaitPolicy {
            unconfirmed_wait: Duration::from_secs(5),
            post_zero_wait: Duration::from_secs(15),
            ..Default::default()
        };
        let t0 = tokio::time::Instant::now();

        // (a) 早到通知轮（main_final_seen == false）不得截断主轮。
        let mut tr = BgTaskTracker::new(policy);
        assert_eq!(tr.on_final(true, t0), FinalAction::KeepReading);
        assert!(!tr.main_final_seen());
        assert_eq!(tr.deadline(), None);
        assert_eq!(tr.on_final(false, t0), FinalAction::Break);
        assert!(tr.main_final_seen());

        // (b) Active(1) → 主轮 Final → BgTasksChanged(0) 进入 PostZeroDrain；
        //     重复 BgTasksChanged(0) 不得刷新 deadline（防无限续命）。
        let mut tr = BgTaskTracker::new(policy);
        tr.on_bg_tasks_changed(1, t0);
        // Active 收到 hint 不降级回 Unconfirmed；主轮前不发喂狗信号。
        assert!(!tr.on_bg_hint(t0));
        assert_eq!(tr.state, BgSnapshotState::Active(1));
        assert_eq!(tr.on_final(false, t0), FinalAction::KeepReading);
        // 主轮后 Active 收到 hint 仍不降级，且返回 true 喂狗。
        assert!(tr.on_bg_hint(t0));
        assert_eq!(tr.state, BgSnapshotState::Active(1));

        let t1 = t0 + Duration::from_secs(2);
        tr.on_bg_tasks_changed(0, t1);
        let d1 = tr.deadline().expect("应进入 PostZeroDrain");
        assert_eq!(d1, t1 + policy.post_zero_wait);

        let t2 = t1 + Duration::from_secs(5);
        tr.on_bg_tasks_changed(0, t2);
        assert_eq!(
            tr.deadline(),
            Some(d1),
            "重复 active==0 快照不得刷新 deadline"
        );

        // (c) PostZeroDrain 期间收到实质进展事件刷新 deadline 并置 post_zero_activity；
        //     此时即使 clean EOF + exit 0 也须判 PostZeroAbnormalExit（通知输出未闭合）。
        let t3 = t2 + Duration::from_secs(1);
        tr.on_progress_event(t3);
        assert_eq!(tr.deadline(), Some(t3 + policy.post_zero_wait));
        assert!(tr.post_zero_activity);
        let ok_status = std::process::Command::new("true").status();
        assert_eq!(
            tr.evaluate_issue(LoopExit::Eof, &ok_status, false),
            Some(BackgroundTaskIssue::PostZeroAbnormalExit)
        );
        // 收到通知轮 Final 后闭合：回到 Idle + Break。
        assert_eq!(tr.on_final(true, t3), FinalAction::Break);
        assert!(!tr.post_zero_activity);
        assert_eq!(tr.deadline(), None);
        assert_eq!(
            tr.evaluate_issue(LoopExit::TerminalBreak, &ok_status, false),
            None
        );

        // (d) PostZeroDrain 期间再收 BgTaskHint 重新切回 UnconfirmedSnapshot。
        let mut tr = BgTaskTracker::new(policy);
        tr.on_bg_tasks_changed(1, t0);
        assert_eq!(tr.on_final(false, t0), FinalAction::KeepReading);
        tr.on_bg_tasks_changed(0, t1);
        assert!(tr.on_bg_hint(t2));
        assert_eq!(tr.state, BgSnapshotState::Unconfirmed);
        assert_eq!(tr.deadline(), Some(t2 + policy.unconfirmed_wait));
    }

    /// [13] 读循环级验证：PostZeroDrain 期间持续发 Skip 噪声（含周期性与零间隔高频洪流）
    /// 均不刷新也不绕过 deadline（仍按原 post_zero_wait 严格有界超时）；而持续发实质进展
    /// 事件（Text）会刷新 deadline 并收完晚到通知轮 result。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_post_zero_skip_does_not_refresh_deadline_but_progress_does() {
        // (a) 周期性每 80ms 发 Skip（30 轮共 > 2.4s），post_zero_wait = 250ms：
        //     不得被 Skip 无限续命，应在 ~250ms 超时返回 PostZeroTimeout；
        //     后台 watcher 收到宿主关 stdin 的 EOF 后立刻终止子进程，避免在慢 CI
        //     runner 上等完整循环跑完。
        let mut cmd_skip = tokio::process::Command::new("/bin/sh");
        cmd_skip.arg("-c").arg(
            "IFS= read -r _init; \
             exec 3<&0; \
             printf 'BG:1\\nMAIN:主回复\\nBG:0\\n'; \
             (IFS= read -r _eof <&3; kill -TERM $$ 2>/dev/null) & \
             i=0; while [ $i -lt 30 ]; do sleep 0.08; printf 'NOISE\\n'; i=$((i + 1)); done; \
             cat >/dev/null",
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd_skip,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                BgWaitPolicy {
                    unconfirmed_wait: Duration::from_millis(500),
                    post_zero_wait: Duration::from_millis(250),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("Skip 噪声不得拖死收尾")
        .expect("主回复应保留");
        assert!(
            started.elapsed() < Duration::from_millis(1500),
            "Skip 不应刷新 post_zero deadline: {:?}",
            started.elapsed()
        );
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::PostZeroTimeout)
        );

        // (b) 零间隔高频连续 Skip 洪流（BufReader 持续立即可读）：
        //     靠读循环前置 Instant::now() >= deadline 检查确保 180ms 到期即中断，
        //     不会因 timeout_at 持续 poll 到 Ready 而绕过超时边界。
        //     后台 watcher 收到宿主关 stdin 的 EOF 后立刻终止噪声循环。
        let mut cmd_flood = tokio::process::Command::new("/bin/sh");
        cmd_flood.arg("-c").arg(
            "IFS= read -r _init; \
             exec 3<&0; \
             printf 'BG:1\\nMAIN:主回复\\nBG:0\\n'; \
             (IFS= read -r _eof <&3; kill -TERM $$ 2>/dev/null) & \
             while printf 'NOISE\\n'; do :; done",
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd_flood,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                BgWaitPolicy {
                    unconfirmed_wait: Duration::from_millis(500),
                    post_zero_wait: Duration::from_millis(180),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("高频 Skip 洪流不得绕过 deadline")
        .expect("主回复应保留");
        assert!(
            started.elapsed() < Duration::from_millis(1800),
            "高频 Skip 洪流应在 post_zero_wait 到期后立即中断: {:?}",
            started.elapsed()
        );
        assert_eq!(outcome.final_text, "主回复");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::PostZeroTimeout)
        );

        // (c) PostZeroDrain 窗为 500ms，总耗时 ~600ms（每 200ms 发一条 Text 刷新窗，
        //     单段 300ms 余量抗 CI 调度抖动），最后收到 NOTIF_FINAL：因为 Text 刷新了
        //     窗口，全部收到且无告警。
        let mut cmd_prog = tokio::process::Command::new("/bin/sh");
        cmd_prog.arg("-c").arg(
            "IFS= read -r _init; \
             printf 'BG:1\\nMAIN:主回复\\nBG:0\\n'; \
             sleep 0.20; printf 'TEXT:进度1\\n'; \
             sleep 0.20; printf 'TEXT:进度2\\n'; \
             sleep 0.20; printf 'NOTIF_FINAL:总结\\n'; \
             cat >/dev/null",
        );
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd_prog,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                BgWaitPolicy {
                    unconfirmed_wait: Duration::from_millis(500),
                    post_zero_wait: Duration::from_millis(500),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("进展刷新后应顺利收尾")
        .expect("run 应成功");
        assert_eq!(outcome.background_incomplete, None);
        assert_eq!(outcome.final_text, "主回复\n\n进度1\n\n进度2");
    }

    /// [14] PostZeroDrain 期间异常退出（exit 23 或发了半截通知文本后未发通知 Final 即
    /// EOF）：保留主回复并报告 PostZeroAbnormalExit。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_post_zero_abnormal_exit_reports_issue() {
        // (a) 清零后非零退出（exit 23）。
        let mut cmd_exit = tokio::process::Command::new("/bin/sh");
        cmd_exit
            .arg("-c")
            .arg("printf 'BG:1\\nMAIN:主回复\\nBG:0\\n'; exit 23");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let outcome = spawn_cli_backend_with_bg_policy(
            cmd_exit,
            test_parse,
            tx,
            "test-bg",
            &[],
            None,
            Vec::new(),
            None,
            BgWaitPolicy {
                unconfirmed_wait: Duration::from_millis(500),
                post_zero_wait: Duration::from_millis(500),
                ..Default::default()
            },
        )
        .await
        .expect("主回复已收到应返回 Ok");
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::PostZeroAbnormalExit)
        );

        // (b) 清零后收到未闭合的通知输出，随后即使 exit 0 也须判 PostZeroAbnormalExit。
        let mut cmd_unclosed = tokio::process::Command::new("/bin/sh");
        cmd_unclosed
            .arg("-c")
            .arg("printf 'BG:1\\nMAIN:主回复\\nBG:0\\nTEXT:半截通知\\n'; exit 0");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let outcome = spawn_cli_backend_with_bg_policy(
            cmd_unclosed,
            test_parse,
            tx,
            "test-bg",
            &[],
            None,
            Vec::new(),
            None,
            BgWaitPolicy {
                unconfirmed_wait: Duration::from_millis(500),
                post_zero_wait: Duration::from_millis(500),
                ..Default::default()
            },
        )
        .await
        .expect("主回复已收到应返回 Ok");
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复\n\n半截通知");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::PostZeroAbnormalExit)
        );
    }

    /// v1.53 消费面契约：BackgroundTaskInfo 序列化键序与字面量（windows 帧
    /// `backgroundTask` 段内嵌 / /status 变体名共用同一份字段契约）。键序按
    /// **线上字节**断言（to_string 的声明序）；state 字面量 = variant_name
    /// （types.rs 契约测试已钉 serde 一致性，此处钉段级键序）。
    #[test]
    fn background_task_info_serializes_camel_case_in_declaration_order() {
        let json = serde_json::to_string(&BackgroundTaskInfo {
            state: BackgroundTaskIssue::PostZeroTimeout,
            at: 1_795_352_000,
        })
        .unwrap();
        assert_eq!(json, r#"{"state":"post_zero_timeout","at":1795352000}"#);
    }

    /// v1.53：判定出口单槽记录的读写连通性——record 后读侧恒 Some（单槽
    /// 覆盖写语义；并行 bg 用例的并发覆盖只换变体不会置回 None，故只断言
    /// 在场性，不做「读到刚写值」的竞态敏感断言）。
    #[test]
    fn record_bg_issue_makes_slot_readable() {
        record_bg_issue(BackgroundTaskIssue::ExitedWhileUnconfirmed);
        let info = background_task_info().expect("record 后读侧应有断面");
        assert!(info.at > 0, "判定时刻须为正（epoch 秒）：{}", info.at);
    }

    /// v1.53：判定路径计数布点——真实 spawn 链路触发一次判定（复用 [5] 的
    /// PostZeroTimeout 场景），分桶计数 +1。并行 bg 用例（[5]/[13] 等）会并发
    /// inc 同一 label，计数器单调故断言差量 ≥1（无布点的回归差量恒 0，并发
    /// 恰逢其它用例同刻 inc 才会掩盖——概率极低，且 /status 测试等下游有独立
    /// 在场性断言兜底）。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_issue_metric_increments_on_judgment_path() {
        let before = crate::metrics::METRICS
            .bg_task_issue
            .with_label_values(&[BackgroundTaskIssue::PostZeroTimeout.variant_name()])
            .get();
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("IFS= read -r _init; printf 'BG:1\\nMAIN:主回复保留\\nBG:0\\n'; cat >/dev/null");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let outcome = tokio::time::timeout(
            Duration::from_secs(3),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                BgWaitPolicy {
                    unconfirmed_wait: Duration::from_millis(500),
                    post_zero_wait: Duration::from_millis(200),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("有界收尾不得挂死")
        .expect("应保留主回复返回 Ok");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::PostZeroTimeout)
        );
        let after = crate::metrics::METRICS
            .bg_task_issue
            .with_label_values(&[BackgroundTaskIssue::PostZeroTimeout.variant_name()])
            .get();
        assert!(
            after > before,
            "判定路径应 inc 分桶计数：before={before} after={after}"
        );
        // 判定出口同时写进程级单槽（/status 与 windows 帧投影的数据源）。
        assert!(
            background_task_info().is_some(),
            "判定 issue 出现后单槽记录应在场"
        );
    }

    /// [P1-5] bg-Active 保活节律：主轮 Final 后 Active 态静默期间（后台任务
    /// 跑 25min 无任何事件的形态，此处以 400ms 缩短档等比复现），读循环每
    /// `active_keepalive` 拍发一次空 Thought 喂狗——round 层 since_chunk 对
    /// 任意 chunk 重置（round.rs 零改动接线），静默不再被 idle 看门狗误杀；
    /// 且静默后的权威快照 / 通知轮仍完整接收（keepalive 不丢半行）。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_active_silent_period_gets_keepalive_thought_chunks() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(
            "IFS= read -r _init; \
             printf 'BG:1\\nMAIN:主回复\\n'; \
             sleep 0.4; \
             printf 'BG:0\\nNOTIF_FINAL:后台摘要\\n'; \
             cat >/dev/null",
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                BgWaitPolicy {
                    unconfirmed_wait: Duration::from_millis(500),
                    post_zero_wait: Duration::from_millis(500),
                    // 缩短档：80ms 拍（≈400ms 静默期 5 拍），上限远超测试窗。
                    active_keepalive: Duration::from_millis(80),
                    active_max: Duration::from_secs(30),
                },
            ),
        )
        .await
        .expect("应在 5s 内完成")
        .expect("保活期间读循环不得误退出");
        assert!(outcome.terminal);
        assert_eq!(outcome.background_incomplete, None);
        assert_eq!(outcome.final_text, "主回复\n\n后台摘要");
        // 静默期 keepalive：Final 落账喂狗 1 次 + 静默期 ≥2 拍（400ms / 80ms
        // 减时钟抖动余量）。
        let mut keepalives = 0usize;
        while let Ok(c) = rx.try_recv() {
            if let AgentChunk::Thought(t) = c {
                if t.is_empty() {
                    keepalives += 1;
                }
            }
        }
        assert!(
            keepalives >= 3,
            "Final 喂狗 + 静默期拍应 ≥3 次空 Thought：{keepalives}"
        );
    }

    /// [P1-5] bg-Active 总上限：Active 持续总时长超 `active_max` → 显式收尾，
    /// 产出第六变体 ActiveTimeout 走既定判定面（主回复保留、terminal 不变、
    /// 卡片 mark / metrics / 单槽由收尾汇聚点自动继承）。
    #[cfg(unix)]
    #[tokio::test]
    async fn bg_active_over_max_reports_active_timeout() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("IFS= read -r _init; printf 'BG:1\\nMAIN:主回复保留\\n'; cat >/dev/null");
        let (tx, _rx) = tokio::sync::mpsc::channel(64);
        let started = std::time::Instant::now();
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                BgWaitPolicy {
                    unconfirmed_wait: Duration::from_millis(500),
                    post_zero_wait: Duration::from_millis(500),
                    // 缩短档：60ms 拍 + 200ms 上限——保活窗内第一个拍即超限。
                    active_keepalive: Duration::from_millis(60),
                    active_max: Duration::from_millis(200),
                },
            ),
        )
        .await
        .expect("超限收尾不得挂死")
        .expect("超限收尾应保留主回复返回 Ok");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "Active 上限应有界收尾: {:?}",
            started.elapsed()
        );
        assert!(outcome.terminal);
        assert_eq!(outcome.final_text, "主回复保留");
        assert_eq!(
            outcome.background_incomplete,
            Some(BackgroundTaskIssue::ActiveTimeout),
            "超上限应产出第六变体"
        );
    }

    /// [P1-5] 保活门只开在主轮 Final 后的 Active 无界窗：主轮进行中（Final
    /// 未到）的 Active 静默**不**发 keepalive 拍——那会把看门狗对主轮长工具
    /// 静默的防挂死语义一并关掉（P4-3 既有语义）。空 Thought 的既有三个固定
    /// 来源仍在：BgTasksChanged 快照 ×2（BG:1 / BG:0 各喂一次）+ 主轮 Final
    /// 落账喂狗 ×1；若保活门漏开（Final 前也拍），800ms 静默窗（100ms 拍）
    /// 会额外多出 ≥7 拍。
    #[cfg(unix)]
    #[tokio::test]
    async fn no_keepalive_ticks_before_main_final() {
        let mut cmd = tokio::process::Command::new("/bin/sh");
        cmd.arg("-c").arg(
            "IFS= read -r _init; \
             printf 'BG:1\\n'; \
             sleep 0.8; \
             printf 'MAIN:主回复\\nBG:0\\nNOTIF_FINAL:后台摘要\\n'; \
             cat >/dev/null",
        );
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            spawn_cli_backend_with_bg_policy(
                cmd,
                test_parse,
                tx,
                "test-bg",
                &[],
                Some(test_control_io()),
                Vec::new(),
                None,
                BgWaitPolicy {
                    unconfirmed_wait: Duration::from_millis(500),
                    post_zero_wait: Duration::from_millis(500),
                    active_keepalive: Duration::from_millis(100),
                    active_max: Duration::from_secs(30),
                },
            ),
        )
        .await
        .expect("应在 5s 内完成")
        .expect("run 应成功");
        assert!(outcome.terminal);
        assert_eq!(outcome.background_incomplete, None);
        // 主轮静默窗（800ms，100ms 拍下 ≥7 拍窗口）不得产生任何拍。
        let mut keepalives = 0usize;
        while let Ok(c) = rx.try_recv() {
            if let AgentChunk::Thought(t) = c {
                if t.is_empty() {
                    keepalives += 1;
                }
            }
        }
        assert_eq!(
            keepalives, 3,
            "恰 3 次既有喂狗（BG:1 / 主轮 Final / BG:0）；主轮 Final 前不发拍"
        );
    }

    /// [P2-6] stderr 读取 task 自终止：run 存活信号（oneshot 发送端）drop 后，
    /// 即使写端仍被持有（无 EOF、无数据——逃逸孙进程持写端静默的取消路径
    /// 形态），读取 task 必须立即结束并 drop 读端（取消路径不再泄 fd + task）。
    #[tokio::test]
    async fn stderr_task_terminates_when_run_future_dies() {
        let (writer, reader) = tokio::io::duplex(64);
        let sink: Arc<parking_lot::Mutex<String>> =
            Arc::new(parking_lot::Mutex::new(String::new()));
        let (run_alive_tx, run_alive_rx) = tokio::sync::oneshot::channel::<()>();
        let mut handle = tokio::spawn(read_stderr_until_run_done(
            reader,
            sink.clone(),
            run_alive_rx,
        ));
        // 写端保活不写（写端 drop 会 EOF，测不出信号路径）。
        let writer = parking_lot::Mutex::new(Some(writer));
        // run 存活期间（发送端在场）读取 task 不得自行结束。
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut handle)
                .await
                .is_err(),
            "run 存活期间 stderr 读取 task 应保持 drain"
        );
        // run future 终结（发送端随作用域 drop）→ 读取 task 立即自终止。
        drop(run_alive_tx);
        let _writer_alive = writer; // 保活到断言后
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("发送端 drop 后 stderr 读取 task 应立即自终止")
            .expect("读取 task 无 panic");
        assert!(sink.lock().is_empty(), "无数据写入，sink 应为空");
    }
}
