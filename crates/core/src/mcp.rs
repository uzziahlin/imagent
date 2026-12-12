//! MCP server over stdio（claude `--permission-prompt-tool` 回调目标 + Bitable
//! 数据面工具挂载点）。
//!
//! claude 遇需权限的工具时，通过 MCP JSON-RPC 2.0 调用名为 `permission_request`
//! 的工具。本模块实现一个最小 stdio server：
//! - `initialize` → 返回协议版本 + capabilities + serverInfo；
//! - `tools/list` → 返回 `permission_request`；`--bitable 1` 时追加
//!   [`BITABLE_LIST_FIELDS_TOOL`] / [`BITABLE_APPEND_ROW_TOOL`]（T12 数据面）；
//! - `tools/call(name=permission_request)` → 依 `PermissionMode` 返回 allow/deny：
//!   - `Allow`/`Deny`：固定策略，立即返回；
//!   - `Ask`：通过 unix socket 请求主进程路由到 IM，阻塞等待用户回复；
//!   - `Off`：不应到达（Off 时不挂 MCP），按 deny 兜底。
//! - `tools/call(name=bitable_*)` → 经同一 unix socket 的 `kind=bitable` 消息
//!   转发主进程（与审批消息互不干扰；与 permission_mode 正交）。
//!
//! 纯函数 `build_tools_list` / `build_call_response` 便于单测；真实 socket 连接
//! 在 `run_mcp_server` 中包。

use std::io;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tracing::{debug, warn};

use crate::config::{PermissionMode, DELEGATE_REPLY_MARGIN_SECS, DELEGATE_TIMEOUT_MAX_SECS};
use crate::permission::PermissionReply;

pub const TOOL_NAME: &str = "permission_request";

/// T12：bitable 工具名——列出多维表格字段（无参）。
pub const BITABLE_LIST_FIELDS_TOOL: &str = "bitable_list_fields";

/// T12：bitable 工具名——向多维表格追加一行（参数 `fields`：object）。
pub const BITABLE_APPEND_ROW_TOOL: &str = "bitable_append_row";

/// v1.31：委托编排工具名——把子任务 fan-out 给命名副后端 one-shot 执行。
pub const DELEGATE_RUN_TOOL: &str = "delegate_run";

/// `tools/list` 里 bitable_append_row 的参数描述（键=列名，先查列再写行）。
const BITABLE_FIELDS_DESC: &str =
    "要写入的列值：键=列名（先调 bitable_list_fields 查可用列），值=标量（文本/数字/布尔）";

/// `--mcp-config` 里注册的 server 名（backend 写配置时用）。与 [`TOOL_NAME`] 一起
/// 决定 claude 眼中的工具全名。
pub const SERVER_NAME: &str = "imagent";

/// claude `--permission-prompt-tool` 需要的 **server 限定全名**
/// （`mcp__<server>__<tool>`；真机校准 2026-08：claude CLI 2.1.x 只认全名，裸
/// 工具名报 "MCP tool not found. Available MCP tools: mcp__imagent__permission_request"）。
pub fn qualified_tool_name() -> String {
    format!("mcp__{SERVER_NAME}__{TOOL_NAME}")
}

const PROTOCOL_VERSION: &str = "2024-11-05";

/// MCP server stdin 单行字节上限（v13 P3 还债批：run_mcp_server /
/// run_ask_mcp_server 此前裸用无上限的 `lines()`）。取 8MB 与
/// backend_common 的 agent stdout 单行上限（`MAX_STDOUT_LINE_BYTES`）同口径：
/// tools/call 单行携带**完整工具入参**（Write/Edit 的大文件内容、ask_via_im
/// 的多行长问题），permission socket 侧的 64KB 口径（单行审批卡帧）会误杀
/// 合法的大参数调用——8MB 既覆盖真实载荷又保留 OOM 兜底（无 `\n` 超长流可
/// 被 prompt injection 构造）。超限 fail-stop（break 退出 server）：超长行
/// 解析不出 request id、无法回 JSON-RPC 错误响应，静默跳行则对端（claude）
/// 的 tools/call 会永久挂起——退出 server 让 MCP 调用失败可见。
const MAX_MCP_STDIN_LINE_BYTES: usize = 8 * 1024 * 1024;

/// `tools/list` 的工具描述（纯函数，便于单测）。`bitable = true`（feishu_bitable_*
/// 配置齐备，backend 写 mcp 配置时经 `--bitable 1` 传入）时追加两个数据面工具；
/// `delegates` 非空（`[[delegate]]` 条目名，经 `--delegate-names` 传入）时追加
/// [`DELEGATE_RUN_TOOL`]（描述里点名可用委托——agent 据此选值，名单过期时
/// socket 侧错误会带新名单自愈）。
pub fn build_tools_list(bitable: bool, delegates: &[String]) -> Value {
    let mut tools = vec![json!({
        "name": TOOL_NAME,
        "description": "IM 权限审批：claude 遇需权限的工具时回调，由 imagent 转交 IM 用户 approve/deny。",
        "inputSchema": {
            "type": "object",
            "properties": {
                "tool_name": { "type": "string", "description": "请求授权的工具名（如 Bash）" },
                "input": { "type": "object", "description": "工具入参" }
            },
            "required": ["tool_name"]
        }
    })];
    if bitable {
        tools.push(json!({
            "name": BITABLE_LIST_FIELDS_TOOL,
            "description": "列出飞书多维表格（Bitable）当前表的所有字段（列名+类型）。写行前先调它确认可用列名与类型。",
            "inputSchema": { "type": "object", "properties": {} }
        }));
        tools.push(json!({
            "name": BITABLE_APPEND_ROW_TOOL,
            "description": "向飞书多维表格追加一行记录，返回新记录 record_id。列名不匹配会被飞书拒绝（错误信息含原因），先调 bitable_list_fields 对齐列名。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "fields": { "type": "object", "description": BITABLE_FIELDS_DESC }
                },
                "required": ["fields"]
            }
        }));
    }
    if !delegates.is_empty() {
        let names = delegates.join(" | ");
        tools.push(json!({
            "name": DELEGATE_RUN_TOOL,
            "description": format!(
                "把子任务委托给已配置的副 agent（可用：{names}）one-shot 执行并返回其最终回复。\
                 适合多模型分工（如写完代码叫 codex 审查）。副 agent 在同一工作目录运行、\
                 不共享本轮对话（prompt 需自包含上下文）、工具面由配置收敛（通常只读）、\
                 无审批交互——需要用户决策的事项应转告用户而非在副轮内等待。"
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "delegate": { "type": "string", "description": format!("委托名（可用：{names}）") },
                    "prompt": { "type": "string", "description": "子任务正文（自包含上下文——副 agent 看不到本轮对话）" },
                    "timeout_secs": { "type": "integer", "description": "预算（秒，可选；生效值不超过该委托的配置上限）" }
                },
                "required": ["delegate", "prompt"]
            }
        }));
    }
    json!({ "tools": tools })
}

/// 由回复构造 `tools/call` 的结果（纯函数，便于单测）。
///
/// claude 期望（约定）：`{behavior: "allow"|"deny", updatedInput?: {...}, message?: "..."}`
/// 序列化为 MCP `content[0].text`。
pub fn build_call_response(reply: &PermissionReply, updated_input: &Value) -> Value {
    let mut payload = json!({
        "behavior": if reply.allow { "allow" } else { "deny" },
        "updatedInput": updated_input,
    });
    if let Some(msg) = &reply.message {
        payload["message"] = json!(msg);
    }
    json!({
        "content": [ { "type": "text", "text": payload.to_string() } ]
    })
}

/// 构造固定策略回复（Allow/Deny 模式）。
pub fn fixed_reply(mode: PermissionMode) -> PermissionReply {
    match mode {
        PermissionMode::Allow => PermissionReply {
            allow: true,
            always: false,
            message: None,
            raw_text: None,
            cancelled: false,
            answers: None,
        },
        PermissionMode::Deny => PermissionReply {
            allow: false,
            always: false,
            message: Some("denied by imagent permission_mode=deny".into()),
            raw_text: None,
            cancelled: false,
            answers: None,
        },
        // Off / Ask 不应走固定策略；兜底 deny。
        _ => PermissionReply {
            allow: false,
            always: false,
            message: Some("imagent permission mode does not allow".into()),
            raw_text: None,
            cancelled: false,
            answers: None,
        },
    }
}

/// 处理单个 JSON-RPC 请求（不涉及 socket；Ask 模式的真实 roundtrip 在 server 循环里）。
///
/// 返回要写回 stdout 的 JSON-RPC 响应（已含 `id`）。通知（无 `id`）返回 None。
/// `params_for_call` 是 Ask 模式下需要 socket roundtrip 时调用的回调；纯函数版本
/// 传入 `None` 时，Ask 按 deny 兜底（便于单测）。`bitable` / `delegates` 只影响
/// `tools/list` 的工具面（bitable / delegate 工具的 `tools/call` 需 socket，由
/// server 循环拦截，纯函数版本按 unknown tool 回错）。
pub fn handle_request(
    req: &Value,
    mode: PermissionMode,
    bitable: bool,
    delegates: &[String],
) -> Option<Value> {
    let id = req.get("id")?;
    let method = req.get("method")?.as_str()?;
    let result: Value = match method {
        "initialize" => json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "imagent-permission", "version": env!("CARGO_PKG_VERSION") }
        }),
        "tools/list" => build_tools_list(bitable, delegates),
        "tools/call" => {
            let name = req
                .pointer("/params/name")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if name != TOOL_NAME {
                return Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": { "code": -32602, "message": format!("unknown tool: {name}") }
                }));
            }
            // 纯函数版本：Allow/Deny 固定；Ask/Off 兜底 deny（真实 Ask roundtrip 在 server 循环）。
            let reply = if matches!(mode, PermissionMode::Allow | PermissionMode::Deny) {
                fixed_reply(mode)
            } else {
                PermissionReply {
                    allow: false,
                    always: false,
                    message: Some("ask/off not handled in pure handler".into()),
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            };
            let input = req
                .pointer("/params/arguments/input")
                .cloned()
                .unwrap_or(json!({}));
            build_call_response(&reply, &input)
        }
        _ => {
            return Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32601, "message": format!("method not found: {method}") }
            }));
        }
    };
    Some(json!({ "jsonrpc": "2.0", "id": id, "result": result }))
}

/// 从 tools/call 请求里提取 (tool_name, input)。
pub fn extract_call_args(req: &Value) -> (String, Value) {
    let tool_name = req
        .pointer("/params/arguments/tool_name")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let input = req
        .pointer("/params/arguments/input")
        .cloned()
        .unwrap_or_else(|| {
            // claude 可能直接把工具参数平铺在 arguments 里（无 input 包裹）。
            req.pointer("/params/arguments")
                .cloned()
                .unwrap_or(json!({}))
        });
    (tool_name, input)
}

/// Ask 模式：经 unix socket 请求主进程路由，阻塞等待回复。
///
/// 协议（一行 JSON 请求 / 一行 JSON 回复）：
/// - 请求：`{ "conv_id": "...", "request_id": "...", "tool_name": "...", "input": {...} }`
/// - 回复：`{ "allow": bool, "message": null|string, "answers"?: [...] }`——`answers`
///   （v1.45）是 AskUserQuestion 的结构化答案（形状见 [`crate::question`]），
///   缺席于普通审批的回复；解析见 [`parse_socket_reply`]。
pub async fn ask_via_socket(
    sock: &str,
    conv_id: &str,
    request_id: &str,
    tool_name: &str,
    input: &Value,
    ask_timeout: std::time::Duration,
) -> io::Result<PermissionReply> {
    let mut stream = UnixStream::connect(sock).await?;
    // P5-9b：握手 token——主进程 bind socket 时生成并写 <sock_dir>/permission.token
    //（0600）。连接首行必须是 token，不符即被丢弃（把同 uid 进程裸 connect 伪造
    // conv_id 推送审批钓鱼的门槛从零提高到需读到 token）。文件缺失（主进程写
    // 失败/旧版）按空串发送，主进程侧 fail-closed 拒绝。
    let token_path = std::path::Path::new(sock)
        .parent()
        .map(|d| d.join("permission.token"))
        .unwrap_or_else(|| std::path::PathBuf::from("permission.token"));
    let token = std::fs::read_to_string(&token_path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    if token.is_empty() {
        tracing::warn!(
            target: "imagent::mcp",
            ?token_path,
            "permission.token 缺失，握手将被主进程拒绝（fail-closed）"
        );
    }
    stream.write_all(format!("{token}\n").as_bytes()).await?;
    stream.flush().await?;
    let req = json!({
        "conv_id": conv_id,
        "request_id": request_id,
        "tool_name": tool_name,
        "input": input,
    });
    let line = format!("{req}\n");
    stream.write_all(line.as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(&mut stream);
    let mut buf = String::new();
    // P1-6/S-3：read_line 加超时——主进程异常（dispatcher task 被 cancel/panic 但未写回
    // socket）时，mcp 子进程不会在 socket 上永久挂死变僵尸。ask_timeout 由主进程经
    // --ask-timeout 传入（= config.permission_ask_timeout_secs），与 dispatcher 的审批
    // 等待预算对齐——防 MCP 先于 dispatcher 超时返 deny 使 Ask 闭环静默失效。
    match tokio::time::timeout(ask_timeout, reader.read_line(&mut buf)).await {
        Ok(res) => {
            res?;
        }
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("permission reply timed out (>{ask_timeout:?})"),
            ));
        }
    }
    let v: Value = serde_json::from_str(buf.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("parse reply: {e}")))?;
    Ok(parse_socket_reply(&v))
}

/// 权限 socket 回复行 → [`PermissionReply`]（纯函数，便于单测）：`allow` 缺失 /
/// 非 bool 按 false；`message` 缺失 / 非字符串按 None。v1.45 起 `answers` 键：
/// 存在且通过 [`crate::question::parse_answer_entries`] 校验 → `answers: Some(..)`；
/// 存在但不合规 → warn 并按 None 处理（调用方退回 deny + message 的既有兜底，
/// fail-closed）；缺席 → None。
pub(crate) fn parse_socket_reply(v: &Value) -> PermissionReply {
    let answers = match v.get("answers") {
        None => None,
        Some(raw) => match crate::question::parse_answer_entries(raw) {
            Some(entries) => Some(entries),
            None => {
                warn!(
                    target: "imagent::mcp",
                    "权限 socket 回复的 answers 不合规，按无结构化答案处理"
                );
                None
            }
        },
    };
    PermissionReply {
        allow: v.get("allow").and_then(|a| a.as_bool()).unwrap_or(false),
        always: false,
        message: v
            .get("message")
            .and_then(|m| m.as_str())
            .map(|s| s.to_string()),
        raw_text: None,
        cancelled: false,
        answers,
    }
}

/// `kind = "bitable"` 的 socket roundtrip（T12 数据面）：op + 可选 fields →
/// 主进程注入的 BitableApi（feishu 实现）→ 一行 JSON 回写。
///
/// 请求：`{ "kind": "bitable", "conv_id": "...", "op": "list_fields" |
/// "append_row", "fields": {...} }`（list_fields 不带 fields）；回复：
/// `{ "kind": "bitable", "ok": true, "data": ... }` /
/// `{ "kind": "bitable", "ok": false, "error": "..." }`。
/// 返回 `Ok(Ok(data))` = 成功数据（list_fields=字段数组 / append_row=record_id）；
/// `Ok(Err(err))` = 主进程侧错误（未配置 / 飞书 API 失败，文案可直读）；
/// `Err(io)` = socket 层失败（主进程未运行等）。
///
/// 读超时覆盖 feishu HTTP 最坏路径（30s 请求超时 × 429 退避重试），与审批的
/// ask_timeout 语义不同——数据面调用没有「用户慢回复」维度。
pub async fn bitable_call_via_socket(
    sock: &str,
    conv_id: &str,
    op: &str,
    fields: Option<&serde_json::Map<String, Value>>,
) -> io::Result<std::result::Result<Value, String>> {
    let mut stream = UnixStream::connect(sock).await?;
    // 握手 token 与审批/ask 通道同一份（主进程 bind 时生成 <sock_dir>/
    // permission.token；见 ask_via_socket 注释）。
    let token_path = std::path::Path::new(sock)
        .parent()
        .map(|d| d.join("permission.token"))
        .unwrap_or_else(|| std::path::PathBuf::from("permission.token"));
    let token = std::fs::read_to_string(&token_path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    stream.write_all(format!("{token}\n").as_bytes()).await?;
    stream.flush().await?;
    let mut req = json!({
        "kind": "bitable",
        "conv_id": conv_id,
        "op": op,
    });
    if let Some(f) = fields {
        req["fields"] = Value::Object(f.clone());
    }
    stream.write_all(format!("{req}\n").as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(&mut stream);
    let mut buf = String::new();
    const BITABLE_SOCK_BUDGET: std::time::Duration = std::time::Duration::from_secs(180);
    match tokio::time::timeout(BITABLE_SOCK_BUDGET, reader.read_line(&mut buf)).await {
        Ok(res) => {
            res?;
        }
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("bitable reply timed out (>{BITABLE_SOCK_BUDGET:?})"),
            ))
        }
    }
    let v: Value = serde_json::from_str(buf.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("parse reply: {e}")))?;
    if v.get("ok").and_then(|o| o.as_bool()) == Some(true) {
        return Ok(Ok(v.get("data").cloned().unwrap_or(Value::Null)));
    }
    let err = v
        .get("error")
        .and_then(|e| e.as_str())
        .unwrap_or("unknown error")
        .to_string();
    Ok(Err(err))
}

/// 生成 request_id（多 pending 路由 key）：`<prefix>-<hex>`。
fn new_request_id(prefix: &str) -> String {
    format!(
        "{prefix}-{:08x}{:08x}",
        rand::random::<u32>(),
        rand::random::<u32>()
    )
}

/// `kind = "delegate"` 的 socket roundtrip（v1.31 委托编排）：name/prompt →
/// 主进程注入的 DelegateApi（副后端 one-shot 运行）→ 一行 JSON 回写。
///
/// 请求：`{ "kind": "delegate", "conv_id": "...", "name": "...", "prompt": "...",
/// "timeout_secs": n? }`；回复：`{ "kind": "delegate", "ok": true, "data": "<文本>"
/// }` / `{ "kind": "delegate", "ok": false, "error": "..." }`。
/// 返回口径与 [`bitable_call_via_socket`] 同构：`Ok(Ok(text))` = 副轮最终文本；
/// `Ok(Err(err))` = 主进程侧错误（未配置 / 未知名 / 超时 / 运行失败）；
/// `Err(io)` = socket 层失败。
///
/// 读等待 = min(请求 timeout_secs 或预算上限缺省, 预算上限) + 120s 回执余量
///（常量与三处消费契约见 [`crate::config::DELEGATE_TIMEOUT_MAX_SECS`] 定义区）：
/// 正常链路 runner 条目预算（≤3600s）先到期回错误回执，客户端等待仅作 bug
/// 兜底；封顶 = 上限+余量 = [`crate::config::DELEGATE_SOCK_HARD_BUDGET_SECS`]，
/// 与 socket 侧硬预算同源（3600+120=3720s，v14 P1-7——旧缺省 600+120=720s
/// 会在长预算条目下先于回执烧断，stream drop 触发 socket EOF 级联 abort 副轮）。
pub async fn delegate_call_via_socket(
    sock: &str,
    conv_id: &str,
    name: &str,
    prompt: &str,
    timeout_secs: Option<u64>,
) -> io::Result<std::result::Result<String, String>> {
    let mut stream = UnixStream::connect(sock).await?;
    // 握手 token 与审批/ask/bitable 通道同一份（<sock_dir>/permission.token）。
    let token_path = std::path::Path::new(sock)
        .parent()
        .map(|d| d.join("permission.token"))
        .unwrap_or_else(|| std::path::PathBuf::from("permission.token"));
    let token = std::fs::read_to_string(&token_path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    stream.write_all(format!("{token}\n").as_bytes()).await?;
    stream.flush().await?;
    let mut req = json!({
        "kind": "delegate",
        "conv_id": conv_id,
        "name": name,
        "prompt": prompt,
    });
    if let Some(t) = timeout_secs {
        req["timeout_secs"] = json!(t);
    }
    stream.write_all(format!("{req}\n").as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(&mut stream);
    let mut buf = String::new();
    // 客户端读等待 = min(请求 timeout_secs 或上限缺省, 上限) + 回执余量——
    // 与 runner 生效预算 `min(请求或条目缺省, 条目上限)`（delegate.rs）同构：
    // 客户端不知道条目配置值，缺省与超上限值都按 DELEGATE_TIMEOUT_MAX_SECS
    // 计，保证任何条目预算下 runner 先到期回错误回执、客户端超时仅 bug 兜底
    //（封顶 = 上限+余量 = DELEGATE_SOCK_HARD_BUDGET_SECS，与 socket 硬预算
    // 同源，契约见 config.rs 常量区）。v14 P1-7：旧实现 unwrap_or(600)+120
    // = 720s——条目配长预算（如 1800s）且 agent 不带 timeout_secs 时客户端
    // 先烧断 → stream drop → socket EOF 级联 abort 副轮（长任务 token 白烧）。
    let budget = std::time::Duration::from_secs(
        timeout_secs
            .unwrap_or(DELEGATE_TIMEOUT_MAX_SECS)
            .min(DELEGATE_TIMEOUT_MAX_SECS)
            .saturating_add(DELEGATE_REPLY_MARGIN_SECS),
    );
    // 读回的是副 agent 最终文本（可到几十 KB）——read_line 无上限，配合上方
    // 墙钟预算防挂死（上限读行只约束 stdin 侧的请求行，见 MAX_MCP_STDIN_LINE_BYTES）。
    match tokio::time::timeout(budget, reader.read_line(&mut buf)).await {
        Ok(res) => {
            res?;
        }
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("delegate reply timed out (>{budget:?})"),
            ))
        }
    }
    let v: Value = serde_json::from_str(buf.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("parse reply: {e}")))?;
    if v.get("ok").and_then(|o| o.as_bool()) == Some(true) {
        return Ok(Ok(v
            .get("data")
            .and_then(|d| d.as_str())
            .unwrap_or_default()
            .to_string()));
    }
    let err = v
        .get("error")
        .and_then(|e| e.as_str())
        .unwrap_or("unknown error")
        .to_string();
    Ok(Err(err))
}

/// MCP server 主循环（stdio）。读 stdin 一行 JSON、写 stdout 一行 JSON。
/// `bitable`（= mcp 配置的 `--bitable 1`）时 tools/list 追加 bitable 工具、
/// tools/call 转发 socket `kind=bitable`（见 [`bitable_call_via_socket`]）；
/// `delegates` 非空（= `--delegate-names` 逗号名单）时同构追加
/// [`DELEGATE_RUN_TOOL`] 并转发 socket `kind=delegate`。
pub async fn run_mcp_server(
    conv_id: String,
    sock: String,
    mode: PermissionMode,
    ask_timeout: std::time::Duration,
    bitable: bool,
    delegates: Vec<String>,
) -> io::Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);

    loop {
        // 上限读行（见 MAX_MCP_STDIN_LINE_BYTES）：EOF/IO 错误/超长行统一
        // 终止 server（超长 fail-stop 的取舍见常量注释）。
        let line = match crate::lineio::read_line_capped(&mut reader, MAX_MCP_STDIN_LINE_BYTES)
            .await
        {
            Ok(Some(l)) => l,
            Ok(None) => break, // EOF（claude 关闭 stdin）
            Err(e) => {
                warn!(target: "imagent::mcp", error = %e, "stdin 读行失败/单行超长，终止 MCP server");
                break;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                debug!(target: "imagent::mcp", raw = trimmed, error = %e, "ignore non-json line");
                continue;
            }
        };

        // tools/call 分流：bitable 工具（数据面，与 permission_mode 正交）→
        // kind=bitable socket；delegate 工具（委托编排，同正交）→ kind=delegate
        // socket；其余在 Ask 闭环类模式（Ask / AutoClaude）走审批 roundtrip；
        // 再其余走纯 handler。bitable/delegate 判定必须先于 needs_socket——
        // 否则 Ask 档下数据面调用会被误当权限请求推 IM 审批。
        let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let tool_name = req
            .pointer("/params/name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let resp = if method == "tools/call"
            && bitable
            && (tool_name == BITABLE_LIST_FIELDS_TOOL || tool_name == BITABLE_APPEND_ROW_TOOL)
        {
            let id = req.get("id").cloned().unwrap_or(Value::Null);
            json!({
                "jsonrpc": "2.0", "id": id,
                "result": run_bitable_tool_call(&sock, &conv_id, &tool_name, &req).await
            })
        } else if method == "tools/call" && !delegates.is_empty() && tool_name == DELEGATE_RUN_TOOL
        {
            let id = req.get("id").cloned().unwrap_or(Value::Null);
            json!({
                "jsonrpc": "2.0", "id": id,
                "result": run_delegate_tool_call(&sock, &conv_id, &req).await
            })
        } else if method == "tools/call" && mode.needs_socket() {
            let (tool_name, input) = extract_call_args(&req);
            // 多 pending：每次调用独立 request_id（同 conv 与其它询问并存互不顶替）。
            let request_id = new_request_id("p");
            let reply = match ask_via_socket(
                &sock,
                &conv_id,
                &request_id,
                &tool_name,
                &input,
                ask_timeout,
            )
            .await
            {
                Ok(r) => r,
                Err(e) => PermissionReply {
                    allow: false,
                    always: false,
                    message: Some(format!("imagent socket error: {e}")),
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                },
            };
            let result = build_call_response(&reply, &input);
            let id = req.get("id").cloned().unwrap_or(Value::Null);
            json!({ "jsonrpc": "2.0", "id": id, "result": result })
        } else {
            match handle_request(&req, mode, bitable, &delegates) {
                Some(v) => v,
                None => continue, // 通知（无 id），不回
            }
        };

        let mut out = resp.to_string();
        out.push('\n');
        if let Err(e) = stdout.write_all(out.as_bytes()).await {
            warn!(target: "imagent::mcp", error = %e, "stdout write error");
            break;
        }
        let _ = stdout.flush().await;
    }
    Ok(())
}

/// bitable 工具单次调用的 MCP `result` 载荷（`{content, isError}`，形态对齐
/// ask server 的 tools/call 回包）：参数校验 → socket kind=bitable → 文本化。
async fn run_bitable_tool_call(sock: &str, conv_id: &str, tool_name: &str, req: &Value) -> Value {
    let op = if tool_name == BITABLE_LIST_FIELDS_TOOL {
        "list_fields"
    } else {
        "append_row"
    };
    // append_row 参数前置校验（fail-fast，不占 socket 往返）：fields 须为非空对象。
    let fields = req
        .pointer("/params/arguments/fields")
        .and_then(|v| v.as_object())
        .cloned();
    if op == "append_row" && fields.as_ref().is_none_or(|f| f.is_empty()) {
        return json!({
            "content": [ { "type": "text",
                "text": "fields 必须是非空对象（键=列名，值=标量；先调 bitable_list_fields 查可用列）" } ],
            "isError": true
        });
    }
    let outcome = bitable_call_via_socket(sock, conv_id, op, fields.as_ref()).await;
    let (text, is_error) = match outcome {
        Ok(Ok(data)) => (bitable_result_text(&data), false),
        Ok(Err(err)) => (format!("bitable 调用失败：{err}"), true),
        Err(e) => (
            format!(
                "imagent 主进程不可达（{e}）——请确认 imagent 已在运行且 feishu_bitable_* 配置齐备"
            ),
            true,
        ),
    };
    json!({
        "content": [ { "type": "text", "text": text } ],
        "isError": is_error
    })
}

/// bitable 成功数据的文本化：标量直出（record_id），复合值序列化为 JSON
///（list_fields 的字段数组）。
fn bitable_result_text(data: &Value) -> String {
    match data {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// delegate_run 工具单次调用的 MCP `result` 载荷（`{content, isError}`，形态
/// 对齐 bitable 工具）：参数校验 → socket kind=delegate → 文本化。错误文案
/// 直读（主进程侧带可用委托名 / 配置引导，agent 可自行修正重试）。
async fn run_delegate_tool_call(sock: &str, conv_id: &str, req: &Value) -> Value {
    let args = req
        .pointer("/params/arguments")
        .cloned()
        .unwrap_or(json!({}));
    let name = args
        .get("delegate")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let prompt = args
        .get("prompt")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    // 预算只接受 1..=3600（对齐 config 校验上限；主进程侧还会再与条目上限取 min）。
    let timeout_secs = args
        .get("timeout_secs")
        .and_then(|v| v.as_u64())
        .filter(|s| (1..=3600).contains(s));
    if name.is_empty() || prompt.is_empty() {
        return json!({
            "content": [ { "type": "text",
                "text": "delegate 与 prompt 必填且非空（timeout_secs 可选，秒）" } ],
            "isError": true
        });
    }
    let outcome = delegate_call_via_socket(sock, conv_id, &name, &prompt, timeout_secs).await;
    let (text, is_error) = match outcome {
        Ok(Ok(text)) => (text, false),
        Ok(Err(err)) => (format!("delegate_run 失败（{name}）：{err}"), true),
        Err(e) => (
            format!("imagent 主进程不可达（{e}）——请确认 imagent 已在运行且 [[delegate]] 已配置"),
            true,
        ),
    };
    json!({
        "content": [ { "type": "text", "text": text } ],
        "isError": is_error
    })
}

// ---------------------------------------------------------------------------
// ask_via_im：面向终端 agent 的通用「问人」MCP server（`imagent mcp-ask`）。
// ---------------------------------------------------------------------------

/// 工具名（终端 agent 调用）。
pub const ASK_TOOL_NAME: &str = "ask_via_im";

/// notify 工具名（终端 agent 调用）：单向通知，不等回复。
pub const NOTIFY_TOOL_NAME: &str = "notify_via_im";

/// `source` 参数的字符上限（卡片标题空间有限）。
const ASK_SOURCE_MAX_CHARS: usize = 48;

/// 清洗 source 标签：去首尾/内部多余空白（折成单空格，卡片单行展示）+ 截断。
fn sanitize_source(raw: &str) -> String {
    let collapsed: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(ASK_SOURCE_MAX_CHARS).collect()
}

/// 问题正文的来源前缀：有 source 标出「哪个 agent」，无则通用标记。
/// 多 agent 共用同一 conv 时用户靠它区分提问方。
pub fn ask_source_prefix(source: Option<&str>) -> String {
    match source.map(sanitize_source).filter(|s| !s.is_empty()) {
        Some(s) => format!("💻（终端 agent · {s}）"),
        None => "💻（终端 agent 提问）".to_string(),
    }
}

/// notify_via_im 的来源前缀：与 ask 同款清洗/截断，措辞区隔（通知 vs 提问）。
pub fn notify_source_prefix(source: Option<&str>) -> String {
    match source.map(sanitize_source).filter(|s| !s.is_empty()) {
        Some(s) => format!("🔔（终端 agent · {s}）\n"),
        None => "🔔（终端 agent 通知）\n".to_string(),
    }
}

/// `--print-config` 输出的 mcpServers 配置 JSON（一键挂到任意 MCP client）。
pub fn mcp_servers_config(exe: &str) -> String {
    json!({
        "mcpServers": {
            "imagent": { "command": exe, "args": ["mcp-ask"] }
        }
    })
    .to_string()
}

/// `tools/list`（纯函数，便于单测）。
pub fn build_ask_tools_list() -> Value {
    json!({
        "tools": [{
            "name": ASK_TOOL_NAME,
            "description": "向用户的 IM（飞书）发送问题并阻塞等待回复。适合需要用户决策/确认而用户可能不在终端前的场景；用户在 IM 点选项按钮或回复文字，答案作为工具结果返回。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "question": { "type": "string", "description": "问题正文（可含决策所需的上下文摘要，支持多行 markdown）" },
                    "options": {
                        "type": "array", "items": { "type": "string" }, "maxItems": 8,
                        "description": "可选的选项按钮（用户也可直接回复自由文本）"
                    },
                    "source": {
                        "type": "string", "maxLength": 48,
                        "description": "提问方标记（如项目名/机器名），显示在问题卡标题——多 agent 并发时用于区分"
                    },
                    "timeout_secs": { "type": "integer", "description": "等待超时（秒），缺省用服务端默认" }
                },
                "required": ["question"]
            }
        }, {
            "name": NOTIFY_TOOL_NAME,
            "description": "向用户的 IM（飞书）发送一条单向通知后立即返回（不等回复、不占审批槽）。适合长任务跑完「叫一声」、阶段性进度汇报等场景；需要用户回答/决策时改用 ask_via_im。",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "message": { "type": "string", "description": "通知正文（支持多行 markdown）" },
                    "source": {
                        "type": "string", "maxLength": 48,
                        "description": "通知方标记（如项目名/机器名），显示在通知前缀——多 agent 并发时用于区分"
                    }
                },
                "required": ["message"]
            }
        }]
    })
}

/// `kind = "ask"` 的 socket roundtrip：发问题 → 阻塞等回复。
///
/// 返回 `Ok(Ok(text))` = 用户回复原文；`Ok(Err(err))` = 主进程侧错误
/// （超时/发送失败等，文案可直读）；`Err(io)` = socket 层失败（主进程未运行等）。
pub async fn ask_user_via_socket(
    sock: &str,
    conv_id: &str,
    request_id: &str,
    question: &str,
    options: &[String],
    source: Option<&str>,
    timeout_secs: u64,
) -> io::Result<std::result::Result<String, String>> {
    let mut stream = UnixStream::connect(sock).await?;
    let token_path = std::path::Path::new(sock)
        .parent()
        .map(|d| d.join("permission.token"))
        .unwrap_or_else(|| std::path::PathBuf::from("permission.token"));
    let token = std::fs::read_to_string(&token_path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    stream.write_all(format!("{token}\n").as_bytes()).await?;
    stream.flush().await?;
    let req = json!({
        "kind": "ask",
        "conv_id": conv_id,
        "request_id": request_id,
        "question": question,
        "options": options,
        "source": source,
        "timeout_secs": timeout_secs,
    });
    stream.write_all(format!("{req}\n").as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(&mut stream);
    let mut buf = String::new();
    // 读超时 = 等待超时 + 60s 余量（主进程回写前还有卡片发送等开销）。
    let budget = std::time::Duration::from_secs(timeout_secs.saturating_add(60));
    match tokio::time::timeout(budget, reader.read_line(&mut buf)).await {
        Ok(res) => {
            res?;
        }
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("ask reply timed out (>{budget:?})"),
            ))
        }
    }
    let v: Value = serde_json::from_str(buf.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("parse reply: {e}")))?;
    if let Some(err) = v.get("error").and_then(|e| e.as_str()) {
        return Ok(Err(err.to_string()));
    }
    let text = v
        .get("text")
        .and_then(|t| t.as_str())
        .unwrap_or_default()
        .to_string();
    Ok(Ok(text))
}

/// `kind = "notify"` 的 socket roundtrip：发一条通知 → 读一行结果即返回。
///
/// 返回 `Ok(Ok(()))` = 主进程已投递到 IM；`Ok(Err(err))` = 主进程侧失败
/// （message 为空/IM 不可达）；`Err(io)` = socket 层失败（主进程未运行等）。
pub async fn notify_user_via_socket(
    sock: &str,
    conv_id: &str,
    message: &str,
    source: Option<&str>,
) -> io::Result<std::result::Result<(), String>> {
    let mut stream = UnixStream::connect(sock).await?;
    let token_path = std::path::Path::new(sock)
        .parent()
        .map(|d| d.join("permission.token"))
        .unwrap_or_else(|| std::path::PathBuf::from("permission.token"));
    let token = std::fs::read_to_string(&token_path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default();
    stream.write_all(format!("{token}\n").as_bytes()).await?;
    stream.flush().await?;
    let req = json!({
        "kind": "notify",
        "conv_id": conv_id,
        "message": message,
        "source": source,
    });
    stream.write_all(format!("{req}\n").as_bytes()).await?;
    stream.flush().await?;

    let mut reader = BufReader::new(&mut stream);
    let mut buf = String::new();
    // notify 不等待用户：读超时只覆盖主进程投递 + 回写的短窗口。
    let budget = std::time::Duration::from_secs(30);
    match tokio::time::timeout(budget, reader.read_line(&mut buf)).await {
        Ok(res) => {
            res?;
        }
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("notify reply timed out (>{budget:?})"),
            ))
        }
    }
    let v: Value = serde_json::from_str(buf.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("parse reply: {e}")))?;
    if v.get("ok").and_then(|o| o.as_bool()) == Some(true) {
        return Ok(Ok(()));
    }
    let err = v
        .get("error")
        .and_then(|e| e.as_str())
        .unwrap_or("unknown error")
        .to_string();
    Ok(Err(err))
}

/// ask server 主循环（stdio）。`imagent mcp-ask` 子命令入口——供任意终端 agent
/// 作为 MCP server 挂载；tools/call 走 `kind:"ask"` socket 协议到主进程。
pub async fn run_ask_mcp_server(
    conv_id: String,
    sock: String,
    default_timeout: std::time::Duration,
) -> io::Result<()> {
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut reader = BufReader::new(stdin);

    loop {
        // 与 run_mcp_server 同款上限读行（见 MAX_MCP_STDIN_LINE_BYTES 注释）。
        let line = match crate::lineio::read_line_capped(&mut reader, MAX_MCP_STDIN_LINE_BYTES)
            .await
        {
            Ok(Some(l)) => l,
            Ok(None) => break,
            Err(e) => {
                warn!(target: "imagent::mcp", error = %e, "stdin 读行失败/单行超长，终止 MCP server");
                break;
            }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                debug!(target: "imagent::mcp", raw = trimmed, error = %e, "ignore non-json line");
                continue;
            }
        };
        let method = req.get("method").and_then(|v| v.as_str()).unwrap_or("");
        let resp: Value = match method {
            "initialize" => json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "imagent-ask", "version": env!("CARGO_PKG_VERSION") }
            }),
            "tools/list" => build_ask_tools_list(),
            "tools/call" => {
                let name = req
                    .pointer("/params/name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                if name != ASK_TOOL_NAME && name != NOTIFY_TOOL_NAME {
                    json!({
                        "jsonrpc": "2.0", "id": req.get("id").cloned().unwrap_or(Value::Null),
                        "error": { "code": -32602, "message": format!("unknown tool: {name}") }
                    })
                } else if name == NOTIFY_TOOL_NAME {
                    // notify_via_im：单向通知——发送即返回，不等用户回复。
                    let args = req
                        .pointer("/params/arguments")
                        .cloned()
                        .unwrap_or(json!({}));
                    let message = args
                        .get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    let source = args
                        .get("source")
                        .and_then(|v| v.as_str())
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty());
                    let id = req.get("id").cloned().unwrap_or(Value::Null);
                    if message.is_empty() {
                        json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {
                                "content": [ { "type": "text", "text": "message 不能为空" } ],
                                "isError": true
                            }
                        })
                    } else {
                        let text: String = match notify_user_via_socket(
                            &sock,
                            &conv_id,
                            &message,
                            source.as_deref(),
                        )
                        .await
                        {
                            Ok(Ok(())) => "已送达 IM".to_string(),
                            Ok(Err(err)) => format!("notify_via_im 失败：{err}"),
                            Err(e) => format!(
                                "imagent 主进程不可达（{e}）——请确认 `imagent start feishu` 已在运行"
                            ),
                        };
                        let is_error = text.starts_with("notify_via_im 失败")
                            || text.starts_with("imagent 主进程不可达");
                        json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {
                                "content": [ { "type": "text", "text": text } ],
                                "isError": is_error
                            }
                        })
                    }
                } else {
                    let args = req
                        .pointer("/params/arguments")
                        .cloned()
                        .unwrap_or(json!({}));
                    let question = args
                        .get("question")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .trim()
                        .to_string();
                    let options: Vec<String> = args
                        .get("options")
                        .and_then(|v| v.as_array())
                        .map(|a| {
                            a.iter()
                                .filter_map(|o| o.as_str())
                                .map(String::from)
                                .collect()
                        })
                        .unwrap_or_default();
                    let source = args
                        .get("source")
                        .and_then(|v| v.as_str())
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty());
                    let timeout_secs = args
                        .get("timeout_secs")
                        .and_then(|v| v.as_u64())
                        .filter(|s| (1..=86_400).contains(s))
                        .unwrap_or(default_timeout.as_secs());
                    let request_id = new_request_id("t");
                    let id = req.get("id").cloned().unwrap_or(Value::Null);
                    if question.is_empty() {
                        json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {
                                "content": [ { "type": "text", "text": "question 不能为空" } ],
                                "isError": true
                            }
                        })
                    } else {
                        let text: String = match ask_user_via_socket(
                            &sock,
                            &conv_id,
                            &request_id,
                            &question,
                            &options,
                            source.as_deref(),
                            timeout_secs,
                        )
                        .await
                        {
                            Ok(Ok(text)) => text,
                            Ok(Err(err)) => format!("ask_via_im 失败：{err}"),
                            // 主进程未运行（connect refused / token 缺失）给出可操作提示。
                            Err(e) => format!(
                                "imagent 主进程不可达（{e}）——请确认 `imagent start feishu` 已在运行"
                            ),
                        };
                        let is_error = text.starts_with("ask_via_im 失败")
                            || text.starts_with("imagent 主进程不可达");
                        json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {
                                "content": [ { "type": "text", "text": text } ],
                                "isError": is_error
                            }
                        })
                    }
                }
            }
            _ => {
                if req.get("id").is_none() {
                    continue; // 通知，不回
                }
                json!({
                    "jsonrpc": "2.0", "id": req.get("id").cloned().unwrap_or(Value::Null),
                    "error": { "code": -32601, "message": format!("method not found: {method}") }
                })
            }
        };
        let mut out = resp.to_string();
        out.push('\n');
        if let Err(e) = stdout.write_all(out.as_bytes()).await {
            warn!(target: "imagent::mcp", error = %e, "stdout write error");
            break;
        }
        let _ = stdout.flush().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    #[test]
    fn tools_list_has_permission_request() {
        let list = build_tools_list(false, &[]);
        let tools = list.get("tools").and_then(|t| t.as_array()).unwrap();
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["name"], TOOL_NAME);
    }

    /// T12：`--bitable 1` 时 tools/list 追加两个数据面工具（形态与
    /// permission_request 同构：name/description/inputSchema；append_row 的
    /// fields 必填）。
    #[test]
    fn tools_list_bitable_flag_appends_data_tools() {
        let list = build_tools_list(true, &[]);
        let tools = list.get("tools").and_then(|t| t.as_array()).unwrap();
        assert_eq!(tools.len(), 3, "permission_request + 2 个 bitable 工具");
        assert_eq!(tools[1]["name"], BITABLE_LIST_FIELDS_TOOL);
        assert_eq!(tools[2]["name"], BITABLE_APPEND_ROW_TOOL);
        assert_eq!(
            tools[2]["inputSchema"]["required"][0], "fields",
            "append_row 的 fields 必填"
        );
        let desc = tools[2]["inputSchema"]["properties"]["fields"]["description"]
            .as_str()
            .unwrap();
        assert!(
            desc.contains("bitable_list_fields"),
            "描述应引导先查列: {desc}"
        );
        // 0（缺省）时纯审批面——不泄漏数据面工具（未配置的部署 agent 看不到）。
        assert_eq!(
            build_tools_list(false, &[])["tools"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }

    /// v1.31：`--delegate-names` 非空时 tools/list 追加 delegate_run 工具——
    /// 名单进描述（agent 据此选值）、delegate/prompt 必填；空名单不泄漏。
    #[test]
    fn tools_list_delegates_appends_delegate_run() {
        let names = vec!["review".to_string(), "ops".to_string()];
        let list = build_tools_list(false, &names);
        let tools = list.get("tools").and_then(|t| t.as_array()).unwrap();
        assert_eq!(tools.len(), 2, "permission_request + delegate_run");
        assert_eq!(tools[1]["name"], DELEGATE_RUN_TOOL);
        let desc = tools[1]["description"].as_str().unwrap();
        assert!(desc.contains("review | ops"), "描述应点名可用委托: {desc}");
        assert_eq!(
            tools[1]["inputSchema"]["required"][0], "delegate",
            "delegate 必填"
        );
        assert_eq!(tools[1]["inputSchema"]["required"][1], "prompt");
        // 未配置（空名单）不泄漏工具。
        assert!(!serde_json::to_string(&build_tools_list(false, &[]))
            .unwrap()
            .contains(DELEGATE_RUN_TOOL));
        // 与 bitable 可同时挂载（4 工具）。
        assert_eq!(
            build_tools_list(true, &names)["tools"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
    }

    /// v1.31：delegate_run 在纯 handler 按 unknown tool 回错（真实调用需
    /// socket，由 server 循环拦截）——防纯路径误吞（对齐 bitable 同款测试）。
    #[test]
    fn handle_request_rejects_delegate_run_without_socket() {
        let req = json!({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": { "name": DELEGATE_RUN_TOOL, "arguments": { "delegate": "review", "prompt": "x" } }
        });
        let resp = handle_request(&req, PermissionMode::Allow, false, &[]).unwrap();
        assert_eq!(resp["error"]["code"], -32602);
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains(DELEGATE_RUN_TOOL));
    }

    /// v1.31：delegate_run 参数前置校验——delegate/prompt 缺失或空白在 server
    /// 侧直接回 isError（不占 socket 往返；sock 给不可达路径证明未触网）。
    #[tokio::test]
    async fn delegate_tool_call_validates_args_before_socket() {
        for args in [
            json!({}),
            json!({ "delegate": " " }),
            json!({ "delegate": "review", "prompt": "" }),
        ] {
            let req = json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": DELEGATE_RUN_TOOL, "arguments": args }
            });
            let result = run_delegate_tool_call("/nonexistent/imagent.sock", "c1", &req).await;
            assert_eq!(result["isError"], true, "{args}");
            assert!(
                result["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("必填"),
                "文案应指向必填参数: {result}"
            );
        }
    }

    /// v1.31：`kind=delegate` socket 报文形态——首行握手 token、次行请求 JSON
    ///（kind/conv_id/name/prompt[/timeout_secs]），回包 ok/data 解析（对齐
    /// bitable 同款 mock-listener 测试）。
    #[cfg(unix)]
    #[tokio::test]
    async fn delegate_socket_request_shape_and_reply_parse() {
        let dir = std::env::temp_dir().join(format!("imagent-mcp-delegate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("permission.token"), "tok-delegate\n").unwrap();
        let sock_path = dir.join("permission.sock");
        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let captured = tokio::spawn(async move {
            async fn serve_once(s: &mut tokio::net::UnixStream, reply: &str) -> (String, String) {
                use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
                let mut lr = BufReader::new(s);
                let mut token_line = String::new();
                lr.read_line(&mut token_line).await.unwrap();
                let mut req_line = String::new();
                lr.read_line(&mut req_line).await.unwrap();
                lr.get_mut().write_all(reply.as_bytes()).await.unwrap();
                lr.get_mut().flush().await.unwrap();
                (token_line, req_line)
            }
            let (mut s1, _) = listener.accept().await.unwrap();
            let first = serve_once(
                &mut s1,
                "{\"kind\":\"delegate\",\"ok\":true,\"data\":\"审查通过，无阻塞问题\"}\n",
            )
            .await;
            let (mut s2, _) = listener.accept().await.unwrap();
            let second = serve_once(
                &mut s2,
                "{\"kind\":\"delegate\",\"ok\":false,\"error\":\"未配置的委托名 x\"}\n",
            )
            .await;
            (first, second)
        });

        let sock = sock_path.to_string_lossy().into_owned();
        let text =
            delegate_call_via_socket(&sock, "feishu:ou_x", "review", "检查最近提交", Some(300))
                .await
                .expect("socket 层应成功")
                .expect("主进程侧应成功");
        assert_eq!(text, "审查通过，无阻塞问题");

        let err = delegate_call_via_socket(&sock, "feishu:ou_x", "x", "y", None)
            .await
            .expect("socket 层应成功")
            .expect_err("ok=false 应映射 Err");
        assert_eq!(err, "未配置的委托名 x", "失败文案透传");

        let ((token_line, req_line), (token2, _)) = captured.await.unwrap();
        assert_eq!(token_line.trim(), "tok-delegate", "首行必须是握手 token");
        assert_eq!(token2.trim(), "tok-delegate");
        let req: Value = serde_json::from_str(req_line.trim()).unwrap();
        assert_eq!(req["kind"], "delegate");
        assert_eq!(req["conv_id"], "feishu:ou_x");
        assert_eq!(req["name"], "review");
        assert_eq!(req["prompt"], "检查最近提交");
        assert_eq!(req["timeout_secs"], 300);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // —— v14 P1-7 客户端读等待兜底预算测试组（paused 钟下含真实 IO 往返，
    // 让出形态与 crates/web/src/client.rs pong 测试终态同款：freeze_clock
    // 抑制 auto-advance + spawn_blocking park 强制 driver 收割 socket 就绪
    // 边沿，禁用 yield_now 轮询——2026-12-12 两轮 CI 实证教训）——

    /// 冻结虚拟钟（抑制 tokio auto-advance，形态同 crates/web/src/client.rs
    /// `freeze_clock`）：挂一个常驻 blocking 任务等待释放——tokio 口径
    /// 「blocking task 运行期间 auto-advance 被抑制」。返回释放端，drop 即
    /// 解除；手动 `advance` 不受影响。park 收割与显式拨钟前必须先冻结，
    /// 否则 park 期间运行队列空、auto-advance 直接把虚拟钟跳到下一定时器
    /// 期限（客户端预算 / mock sleep 提前触发）。
    async fn freeze_clock() -> tokio::sync::mpsc::Sender<()> {
        let (release_tx, mut release_rx) = tokio::sync::mpsc::channel::<()>(1);
        let (started_tx, mut started_rx) = tokio::sync::mpsc::channel::<()>(1);
        tokio::task::spawn_blocking(move || {
            let _ = started_tx.blocking_send(());
            let _ = release_rx.blocking_recv();
        });
        started_rx
            .recv()
            .await
            .expect("blocking 任务应启动（自动拨钟已抑制）");
        release_tx
    }

    /// 定经过 n 轮真实钟 park（无完成信号形态）：握手闭环后让 client/mock
    /// 任务把已入队的收尾轮跑完（如客户端预算定时器登记落定在当前钟位）。
    /// driver 只在运行队列清空后才 park，每轮必然推进所有已就绪任务一步。
    async fn park_rounds(n: usize) {
        for _ in 0..n {
            tokio::task::spawn_blocking(|| {
                std::thread::sleep(std::time::Duration::from_millis(1));
            })
            .await
            .expect("blocking sleep 不应失败");
        }
    }

    /// 真实钟 park 收割等待：反复 spawn_blocking 1ms park 直到 `done` 置位，
    /// 真实钟 200ms 预算耗尽即 fail-fast 报阶段。
    ///
    /// # 为何必须 spawn_blocking park（2026-12-12 两轮 CI 实证，机制详见
    /// crates/web/src/client.rs pong 测试注释）
    ///
    /// current_thread 调度器只在运行队列**为空**时才 park 进 driver 轮询
    ///（epoll/kqueue 收割 socket 就绪边沿）。`yield_now` 是「唤醒自己重新
    /// 入队」——队列永不为空，driver 从不 park，对端 socket 的可读边沿
    /// 永不被收割，往返一次都不闭环。唯一可靠让出 = `spawn_blocking`
    /// sleep 期间队列真正为空、driver 真实钟 park 收割就绪事件。测试全程
    /// [`freeze_clock`] 抑制 auto-advance，park 期间虚拟钟不偷跑。
    async fn park_until(done: impl Fn() -> bool, what: &str) {
        for _ in 0..200 {
            if done() {
                return;
            }
            park_rounds(1).await;
        }
        panic!("{what}：真实钟 200ms 内未闭环（park 收割失效？）");
    }

    /// v14 P1-7（方案 B）用例①：请求**不带** timeout_secs 时客户端读等待以
    /// 「上限 3600s + 120s 回执余量」兜底（= socket 硬预算 3720s），不再按旧
    /// 缺省 600+120=720s 先于长预算条目的回执烧断。mock 在虚拟钟 1800s
    ///（模拟条目配长预算如 `[[delegate]] timeout_secs = 1800` 的副轮）才
    /// 回包：旧实现下客户端 720s 先 TimedOut → stream drop → socket EOF
    /// 级联 abort 副轮（长任务白烧）；新实现下回执先到、客户端拿到最终
    /// 文本。
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn delegate_wait_without_request_timeout_covers_long_entry_budget() {
        let _freeze = freeze_clock().await;
        let dir =
            std::env::temp_dir().join(format!("imagent-mcp-delegate-wait-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("permission.token"), "tok-wait\n").unwrap();
        let sock_path = dir.join("permission.sock");
        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        // 捕获请求报文（填充即握手闭环信号——填充与 mock 侧 sleep/pending
        // 的定时器登记在同一任务轮内完成，观察到位时该定时器必然已登记）。
        let captured: Arc<std::sync::Mutex<Option<Value>>> = Arc::new(std::sync::Mutex::new(None));
        let mock = tokio::spawn({
            let captured = captured.clone();
            async move {
                let (mut s, _) = listener.accept().await.unwrap();
                let req_line = {
                    let mut lr = BufReader::new(&mut s);
                    let mut token_line = String::new();
                    lr.read_line(&mut token_line).await.unwrap();
                    let mut req_line = String::new();
                    lr.read_line(&mut req_line).await.unwrap();
                    req_line
                };
                let req: Value = serde_json::from_str(req_line.trim()).unwrap();
                *captured.lock().unwrap() = Some(req);
                // 模拟条目长预算副轮：虚拟钟 1800s 后才回包（期间 stream
                // 挂住不写不关——提前关 = EOF 提前断读）。
                tokio::time::sleep(std::time::Duration::from_secs(1800)).await;
                s.write_all(
                    json!({ "kind": "delegate", "ok": true, "data": "长任务完成" })
                        .to_string()
                        .as_bytes(),
                )
                .await
                .unwrap();
                s.write_all(b"\n").await.unwrap();
                s.flush().await.unwrap();
            }
        });

        let sock = sock_path.to_string_lossy().into_owned();
        let client = tokio::spawn({
            let sock = sock.clone();
            async move {
                delegate_call_via_socket(&sock, "feishu:ou_x", "review", "长任务", None).await
            }
        });
        // 握手在真实 IO 上闭环（park 收割，见 park_until 机制注释）。
        park_until(
            || captured.lock().unwrap().is_some(),
            "握手（token+请求两行）",
        )
        .await;
        // 收尾轮：让客户端任务把预算定时器登记落定在当前钟位（0）——
        // deadline = 0 + 3720，下方整拍拨钟才能精确命中判定点。
        park_rounds(3).await;
        // 旧实现 720s 缺省预算在此拍先烧断（720 < 1800）——新实现不得提前断。
        tokio::time::advance(std::time::Duration::from_secs(720)).await;
        assert!(
            !client.is_finished(),
            "720s（旧缺省预算位）客户端不得提前烧断——v14 P1-7 回归"
        );
        // 拨到 1800s：mock 回包到期，往返闭环后客户端拿到最终文本。
        tokio::time::advance(std::time::Duration::from_secs(1080)).await;
        park_until(|| client.is_finished(), "回包往返闭环").await;
        let text = client
            .await
            .unwrap()
            .expect("socket 层应成功（未提前烧断）")
            .expect("回包应映射 Ok");
        assert_eq!(text, "长任务完成");
        let req = captured.lock().unwrap().clone().expect("请求报文应已捕获");
        assert!(
            req.get("timeout_secs").is_none(),
            "None 不应写 timeout_secs 键（runner 侧按条目缺省取预算）: {req}"
        );
        assert_eq!(req["name"], "review");

        mock.await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// v14 P1-7（方案 B）用例②：请求 timeout_secs 超过封顶（5000 > 3720）时
    /// 被硬预算兜底——读等待 = min(5000, 3600)+120 = 3720s，与 socket 硬预算
    /// 同源；不再按旧实现 5000+120=5120s 干等。mock 永不回包，拨钟到 3719s
    /// 断言未断，第 3720s 整触发兜底超时，错误文案点名 3720s 预算值。
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn delegate_wait_floored_at_socket_hard_budget_for_oversized_request() {
        let _freeze = freeze_clock().await;
        let dir =
            std::env::temp_dir().join(format!("imagent-mcp-delegate-floor-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("permission.token"), "tok-floor\n").unwrap();
        let sock_path = dir.join("permission.sock");
        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let captured: Arc<std::sync::Mutex<Option<Value>>> = Arc::new(std::sync::Mutex::new(None));
        let mock = tokio::spawn({
            let captured = captured.clone();
            async move {
                let (mut s, _) = listener.accept().await.unwrap();
                let req_line = {
                    let mut lr = BufReader::new(&mut s);
                    let mut token_line = String::new();
                    lr.read_line(&mut token_line).await.unwrap();
                    let mut req_line = String::new();
                    lr.read_line(&mut req_line).await.unwrap();
                    req_line
                };
                let req: Value = serde_json::from_str(req_line.trim()).unwrap();
                *captured.lock().unwrap() = Some(req);
                // 永不回包：stream 挂住不写不关——兜底超时只能由客户端
                // 预算定时器触发。
                std::future::pending::<()>().await;
            }
        });

        let sock = sock_path.to_string_lossy().into_owned();
        let client = tokio::spawn({
            let sock = sock.clone();
            async move {
                delegate_call_via_socket(&sock, "feishu:ou_x", "review", "长任务", Some(5000)).await
            }
        });
        park_until(
            || captured.lock().unwrap().is_some(),
            "握手（token+请求两行）",
        )
        .await;
        // 收尾轮：让客户端任务把预算定时器登记落定在当前钟位（0）——
        // deadline = 0 + 3720，整拍拨钟才能精确命中期限。
        park_rounds(3).await;
        tokio::time::advance(std::time::Duration::from_secs(3719)).await;
        assert!(
            !client.is_finished(),
            "3719s（兜底前 1s）客户端不得提前断——读等待须为 3720s 整"
        );
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        park_until(|| client.is_finished(), "硬预算兜底触发").await;
        let err = client
            .await
            .unwrap()
            .expect_err("mock 永不回包应在 3720s 兜底超时");
        assert!(
            err.to_string().contains("3720s"),
            "错误文案应点名 3720s 兜底预算（=3600 上限+120 余量，与 socket 硬预算同源）: {err}"
        );
        // 请求报文原样透传 timeout_secs=5000（runner 侧自行 min 条目上限）。
        let req = captured.lock().unwrap().clone().expect("请求报文应已捕获");
        assert_eq!(req["timeout_secs"], 5000);

        mock.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// ask server 的 tools/list 暴露 ask_via_im + notify_via_im 两个工具。
    #[test]
    fn ask_tools_list_has_ask_via_im() {
        let list = build_ask_tools_list();
        let tools = list.get("tools").and_then(|t| t.as_array()).unwrap();
        assert_eq!(tools.len(), 2);
        assert_eq!(tools[0]["name"], ASK_TOOL_NAME);
        assert_eq!(tools[1]["name"], NOTIFY_TOOL_NAME);
        assert_eq!(
            tools[1]["inputSchema"]["required"][0], "message",
            "notify 的 message 必填"
        );
        assert_eq!(
            tools[0]["inputSchema"]["required"][0], "question",
            "question 必填"
        );
        assert!(
            tools[0]["inputSchema"]["properties"]["source"].is_object(),
            "source 可选参数应在 schema 中"
        );
    }

    /// source 前缀：清洗空白、截断；无 source 用通用标记。
    #[test]
    fn ask_source_prefix_sanitizes_and_falls_back() {
        assert_eq!(
            ask_source_prefix(Some(" imagent  项目 ")),
            "💻（终端 agent · imagent 项目）",
            "内部多余空白折成单空格"
        );
        let long = "很".repeat(200);
        let p = ask_source_prefix(Some(&long));
        assert!(p.chars().count() < long.chars().count(), "超长应截断");
        assert_eq!(ask_source_prefix(Some("   ")), "💻（终端 agent 提问）");
        assert_eq!(ask_source_prefix(None), "💻（终端 agent 提问）");
    }

    /// --print-config 的 mcpServers JSON：command 是实际二进制、args 带子命令。
    #[test]
    fn mcp_servers_config_shape() {
        let raw = mcp_servers_config("/usr/local/bin/imagent");
        let v: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(
            v["mcpServers"]["imagent"]["command"],
            "/usr/local/bin/imagent"
        );
        assert_eq!(v["mcpServers"]["imagent"]["args"][0], "mcp-ask");
    }

    /// 真机校准（claude CLI 2.1.156）：--permission-prompt-tool 只认 server 限定
    /// 全名。回归防线：全名格式与 backend 写入 mcp-config 的 server 名联动。
    #[test]
    fn qualified_tool_name_matches_claude_mcp_naming() {
        assert_eq!(qualified_tool_name(), "mcp__imagent__permission_request");
    }

    #[test]
    fn call_response_allow() {
        let reply = PermissionReply {
            allow: true,
            always: false,
            message: None,
            raw_text: None,
            cancelled: false,
            answers: None,
        };
        let resp = build_call_response(&reply, &json!({"command": "ls"}));
        let text = resp["content"][0]["text"].as_str().unwrap();
        let payload: Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["behavior"], "allow");
        assert_eq!(payload["updatedInput"]["command"], "ls");
        assert!(payload.get("message").is_none());
    }

    #[test]
    fn call_response_deny_with_message() {
        let reply = PermissionReply {
            allow: false,
            always: false,
            message: Some("nope".into()),
            raw_text: None,
            cancelled: false,
            answers: None,
        };
        let resp = build_call_response(&reply, &json!({}));
        let text = resp["content"][0]["text"].as_str().unwrap();
        let payload: Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["behavior"], "deny");
        assert_eq!(payload["message"], "nope");
    }

    #[test]
    fn handle_initialize_returns_capabilities() {
        let req = json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize" });
        let resp = handle_request(&req, PermissionMode::Allow, false, &[]).unwrap();
        assert_eq!(resp["id"], 1);
        assert_eq!(resp["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert!(resp["result"]["capabilities"]["tools"].is_object());
    }

    #[test]
    fn handle_tools_list() {
        let req = json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" });
        let resp = handle_request(&req, PermissionMode::Allow, false, &[]).unwrap();
        assert_eq!(resp["result"]["tools"][0]["name"], TOOL_NAME);
    }

    #[test]
    fn handle_call_allow_mode() {
        let req = json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": { "name": TOOL_NAME, "arguments": { "tool_name": "Bash", "input": {"command":"ls"} } }
        });
        let resp = handle_request(&req, PermissionMode::Allow, false, &[]).unwrap();
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let payload: Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["behavior"], "allow");
    }

    #[test]
    fn handle_call_deny_mode() {
        let req = json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": { "name": TOOL_NAME, "arguments": { "tool_name": "Bash" } }
        });
        let resp = handle_request(&req, PermissionMode::Deny, false, &[]).unwrap();
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        let payload: Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["behavior"], "deny");
    }

    #[test]
    fn handle_unknown_method_returns_error() {
        let req = json!({ "jsonrpc": "2.0", "id": 5, "method": "foo/bar" });
        let resp = handle_request(&req, PermissionMode::Allow, false, &[]).unwrap();
        assert_eq!(resp["error"]["code"], -32601);
    }

    #[test]
    fn handle_notification_no_response() {
        let req = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
        assert!(handle_request(&req, PermissionMode::Allow, false, &[]).is_none());
    }

    /// T12：bitable 工具在纯 handler 按 unknown tool 回错（真实调用需 socket，
    /// 由 server 循环拦截）——防纯路径误吞。
    #[test]
    fn handle_request_rejects_bitable_tools_without_socket() {
        let req = json!({
            "jsonrpc": "2.0", "id": 9, "method": "tools/call",
            "params": { "name": BITABLE_APPEND_ROW_TOOL, "arguments": { "fields": {"a": 1} } }
        });
        let resp = handle_request(&req, PermissionMode::Allow, true, &[]).unwrap();
        assert_eq!(resp["error"]["code"], -32602);
        assert!(resp["error"]["message"]
            .as_str()
            .unwrap()
            .contains(BITABLE_APPEND_ROW_TOOL));
    }

    /// T12：append_row 参数前置校验——fields 缺失/空对象在 server 侧直接回
    /// isError（不占 socket 往返；sock 给不可达路径证明未触网）。
    #[tokio::test]
    async fn bitable_tool_call_validates_fields_before_socket() {
        for args in [
            json!({}),
            json!({ "fields": {} }),
            json!({ "fields": "not-an-object" }),
        ] {
            let req = json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": { "name": BITABLE_APPEND_ROW_TOOL, "arguments": args }
            });
            let result = run_bitable_tool_call(
                "/nonexistent/imagent.sock",
                "c1",
                BITABLE_APPEND_ROW_TOOL,
                &req,
            )
            .await;
            assert_eq!(result["isError"], true, "{args}");
            assert!(
                result["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("fields"),
                "文案应指向 fields 参数: {result}"
            );
        }
    }

    /// T12：`kind=bitable` socket 报文形态——首行握手 token、次行请求 JSON
    ///（kind/conv_id/op/fields 四件套），回包 ok/data 解析。
    #[cfg(unix)]
    #[tokio::test]
    async fn bitable_socket_request_shape_and_reply_parse() {
        let dir = std::env::temp_dir().join(format!("imagent-mcp-bitable-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // 主进程侧等价物：预写 token + 起一个两连次的 mock listener（第一次回
        // ok=true，第二次回 ok=false——同一 listener 顺序 accept，免二次 bind）。
        std::fs::write(dir.join("permission.token"), "tok-test\n").unwrap();
        let sock_path = dir.join("permission.sock");
        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let captured = tokio::spawn(async move {
            async fn serve_once(s: &mut tokio::net::UnixStream, reply: &str) -> (String, String) {
                use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
                let mut lr = BufReader::new(s);
                let mut token_line = String::new();
                lr.read_line(&mut token_line).await.unwrap();
                let mut req_line = String::new();
                lr.read_line(&mut req_line).await.unwrap();
                lr.get_mut().write_all(reply.as_bytes()).await.unwrap();
                lr.get_mut().flush().await.unwrap();
                (token_line, req_line)
            }
            let (mut s1, _) = listener.accept().await.unwrap();
            let first = serve_once(
                &mut s1,
                "{\"kind\":\"bitable\",\"ok\":true,\"data\":\"recABC\"}\n",
            )
            .await;
            let (mut s2, _) = listener.accept().await.unwrap();
            let second = serve_once(
                &mut s2,
                "{\"kind\":\"bitable\",\"ok\":false,\"error\":\"boom\"}\n",
            )
            .await;
            (first, second)
        });

        let mut fields = serde_json::Map::new();
        fields.insert("任务".into(), json!("巡检"));
        fields.insert("状态".into(), json!("通过"));
        let sock = sock_path.to_string_lossy().into_owned();
        let data = bitable_call_via_socket(&sock, "feishu:ou_x", "append_row", Some(&fields))
            .await
            .expect("socket 层应成功")
            .expect("主进程侧应成功");
        assert_eq!(data, json!("recABC"), "append_row 成功数据 = record_id");

        let err = bitable_call_via_socket(&sock, "feishu:ou_x", "list_fields", None)
            .await
            .expect("socket 层应成功")
            .expect_err("ok=false 应映射 Err");
        assert_eq!(err, "boom", "失败文案透传");

        let ((token_line, req_line), (token2, _)) = captured.await.unwrap();
        assert_eq!(token_line.trim(), "tok-test", "首行必须是握手 token");
        assert_eq!(token2.trim(), "tok-test", "每次连接都带 token");
        let req: Value = serde_json::from_str(req_line.trim()).unwrap();
        assert_eq!(req["kind"], "bitable");
        assert_eq!(req["conv_id"], "feishu:ou_x");
        assert_eq!(req["op"], "append_row");
        assert_eq!(req["fields"]["任务"], "巡检");
        assert_eq!(req["fields"]["状态"], "通过");

        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// v1.45：权限 socket 回复行解析（`answers` 键）与 ask_via_socket 端到端透传。
#[cfg(test)]
mod permission_reply_parse_tests {
    use super::*;
    use crate::question::AnswerEntry;

    fn entry(question: &str, header: &str, answers: &[&str]) -> AnswerEntry {
        AnswerEntry {
            question: question.into(),
            header: header.into(),
            answers: answers.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// 纯函数：answers 缺席 → None；合规 → Some（trim / 去重）；存在但不合规
    /// （题面重复 / 非数组 / null / 字段缺失）→ None。allow / message 的既有
    /// 宽松口径不变。
    #[test]
    fn parse_socket_reply_answers_shapes() {
        // 既有口径。
        let r = parse_socket_reply(&json!({}));
        assert!(!r.allow && r.message.is_none() && r.answers.is_none());
        let r = parse_socket_reply(&json!({"allow": "yes", "message": 42}));
        assert!(!r.allow && r.message.is_none());
        let r = parse_socket_reply(&json!({"allow": true, "message": "x"}));
        assert!(r.allow && r.message.as_deref() == Some("x") && r.answers.is_none());

        // 合规。
        let r = parse_socket_reply(&json!({
            "allow": false, "message": "用户选择：a",
            "answers": [{"question": " Q ", "header": "环境", "answers": [" a ", "a"]}],
        }));
        assert_eq!(
            r.answers,
            Some(vec![entry("Q", "环境", &["a"])]),
            "trim 并去重保序"
        );
        assert!(!r.allow && !r.always && !r.cancelled);

        // 存在但不合规 → None（fail-closed：调用方退回 deny + message）。
        for bad in [
            json!({"allow": false, "answers": null}),
            json!({"allow": false, "answers": "x"}),
            json!({"allow": false, "answers": []}),
            json!({"allow": false, "answers": [{"question": "Q"}]}),
            json!({"allow": false, "answers": [{"question": "Q", "answers": ["a"]}, {"question": "Q", "answers": ["b"]}]}),
        ] {
            assert!(parse_socket_reply(&bad).answers.is_none(), "应判负: {bad}");
        }
    }

    /// 端到端（mock 主进程）：回复行带合规 `answers` → 调用方拿到 `answers`；
    /// 不合规 / 缺席 → None；请求行形状不变（token / conv_id / request_id /
    /// tool_name / input）。
    #[cfg(unix)]
    #[tokio::test]
    async fn ask_via_socket_passes_answers_through() {
        let dir = std::env::temp_dir().join(format!("imagent-mcp-ask-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("permission.token"), "tok-ask\n").unwrap();
        let sock_path = dir.join("permission.sock");
        let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();
        let captured = tokio::spawn(async move {
            async fn serve_once(s: &mut UnixStream, reply: &str) -> (String, String) {
                let mut lr = BufReader::new(s);
                let mut token_line = String::new();
                lr.read_line(&mut token_line).await.unwrap();
                let mut req_line = String::new();
                lr.read_line(&mut req_line).await.unwrap();
                lr.get_mut().write_all(reply.as_bytes()).await.unwrap();
                lr.get_mut().flush().await.unwrap();
                (token_line, req_line)
            }
            let (mut s1, _) = listener.accept().await.unwrap();
            let first = serve_once(
                &mut s1,
                concat!(
                    r#"{"allow":false,"message":"用户选择：国服生产（cn）","#,
                    r#""answers":[{"question":"Q","answers":["国服生产（cn）","国服生产（cn）"]}]}"#,
                    "\n",
                ),
            )
            .await;
            let (mut s2, _) = listener.accept().await.unwrap();
            let second = serve_once(
                &mut s2,
                concat!(
                    r#"{"allow":false,"message":"用户选择：x","#,
                    r#""answers":[{"question":"Q","answers":["a"]},{"question":"Q","answers":["b"]}]}"#,
                    "\n",
                ),
            )
            .await;
            let (mut s3, _) = listener.accept().await.unwrap();
            let third =
                serve_once(&mut s3, "{\"allow\":false,\"message\":\"用户选择：y\"}\n").await;
            (first, second, third)
        });

        let sock = sock_path.to_string_lossy().into_owned();
        async fn ask(sock: &str, id: &str) -> io::Result<PermissionReply> {
            ask_via_socket(
                sock,
                "feishu:ou_x",
                id,
                "AskUserQuestion",
                &json!({"questions": [{"question": "Q"}]}),
                std::time::Duration::from_secs(5),
            )
            .await
        }

        let reply = ask(&sock, "p-1").await.expect("socket 层应成功");
        assert!(!reply.allow);
        assert_eq!(reply.message.as_deref(), Some("用户选择：国服生产（cn）"));
        assert_eq!(
            reply.answers,
            Some(vec![entry("Q", "", &["国服生产（cn）"])]),
            "answers 透传（重复值去重）"
        );

        // 不合规（题面重复）→ answers None，message 照旧。
        let reply = ask(&sock, "p-2").await.expect("socket 层应成功");
        assert!(reply.answers.is_none(), "不合规 answers 按 None 处理");
        assert_eq!(reply.message.as_deref(), Some("用户选择：x"));

        // 缺席 → None（普通审批的回复行）。
        let reply = ask(&sock, "p-3").await.expect("socket 层应成功");
        assert!(reply.answers.is_none());
        assert_eq!(reply.message.as_deref(), Some("用户选择：y"));

        let ((token_line, req_line), (token2, _), (token3, _)) = captured.await.unwrap();
        assert_eq!(token_line.trim(), "tok-ask", "首行必须是握手 token");
        assert_eq!((token2.trim(), token3.trim()), ("tok-ask", "tok-ask"));
        let req: Value = serde_json::from_str(req_line.trim()).unwrap();
        assert_eq!(req["conv_id"], "feishu:ou_x");
        assert_eq!(req["request_id"], "p-1");
        assert_eq!(req["tool_name"], "AskUserQuestion");
        assert_eq!(req["input"]["questions"][0]["question"], "Q");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
