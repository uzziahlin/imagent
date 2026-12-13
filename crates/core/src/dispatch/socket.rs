//! 权限审批 Unix socket：MCP 子命令 ↔ 主进程的请求/回复管道。

use super::*;

/// P0-AUQ（v1.17）：询问输入截断上限——AskUserQuestion 的多题+描述 JSON 轻松
/// 超 2000 字符，且 truncate 的 `…` 后缀会让 JSON 非法 → 问题卡解析降级成
/// 审批卡裸显 JSON（真机症状）。问题路径放大到 8000（卡片 30KB 上限内）。
fn ask_input_cap(tool_name: &str) -> usize {
    if tool_name == "AskUserQuestion" {
        8000
    } else {
        2000
    }
}

impl Dispatcher {
    /// spawn socket accept task：每个连接独立 spawn，读权限请求 → send_text 询问
    /// 用户 → register 等 receiver → 写回复回 socket。
    ///
    /// D12：幂等——`socket_spawned` 防重复 spawn（run() 启动与 /perm ask 热切
    /// 共用同一路径；bind/token 失败不置位，下次热切可重试）。返回 accept
    /// task 是否已就绪。
    #[cfg(unix)]
    pub(super) fn spawn_socket_accept(&self, sock: String) -> bool {
        // L15（code-review v8）：compare_exchange 防并发双 bind——原 check-then-act
        // 在 run() 启动路径与 SIGHUP reload 并发时可双双通过检查（后到者
        // EADDRINUSE 误报 / 交错留孤儿 listener）。
        if self
            .socket_spawned
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_err()
        {
            return true; // 已在运行（R-2：accept task 监听 shutdown，进程内只 spawn 一次）
        }
        // 清理可能残留的旧 socket 文件。目录形态（真机校准 2026-08 实测残留过：
        // remove_file 对目录报 EISDIR 被忽略，bind 随后 EADDRINUSE 报错无从指
        // 引）用 remove_dir 收敛，失败给可行动指引。
        let _ = std::fs::remove_file(&sock);
        if std::fs::metadata(&sock)
            .map(|m| m.is_dir())
            .unwrap_or(false)
        {
            if let Err(e) = std::fs::remove_dir(&sock) {
                error!(
                    target: "imagent::core",
                    sock = %sock,
                    error = %e,
                    "permission socket 路径是目录且无法删除：请手动移除后重启（Ask 权限闭环依赖该 socket）"
                );
                // R3（code-review v9）：CAS 已在入口置位，失败必须回滚——否则
                // 下次热切拿到伪「已就绪」，Ask 档静默退化全 deny。
                self.socket_spawned
                    .store(false, std::sync::atomic::Ordering::Release);
                return false;
            }
        }
        let listener = match std::os::unix::net::UnixListener::bind(&sock) {
            Ok(l) => l,
            Err(e) => {
                // P2-B：bind 失败用 error 级别——Ask 权限闭环将完全不可用（降级为
                // 无审批），是安全 posture 退化，需显著告警而非静默 warn。
                error!(
                    target: "imagent::core",
                    sock = %sock,
                    error = %e,
                    "bind permission socket 失败：Ask 权限闭环不可用（降级为无审批，安全 posture 退化）"
                );
                // R3：同上，失败回滚标志。
                self.socket_spawned
                    .store(false, std::sync::atomic::Ordering::Release);
                return false;
            }
        };
        // 转为非阻塞，包进 tokio。
        listener.set_nonblocking(true).ok();
        let listener = match tokio::net::UnixListener::from_std(listener) {
            Ok(l) => l,
            Err(e) => {
                warn!(target: "imagent::core", error = %e, "from_std permission socket failed");
                // R3：同上，失败回滚标志。
                self.socket_spawned
                    .store(false, std::sync::atomic::Ordering::Release);
                return false;
            }
        };
        // chmod 0600：只允许 owner（本进程同 uid）连接。父目录 ~/.imagent 应为 0700（由 store 保证）。
        use std::os::unix::fs::PermissionsExt;
        if let Err(e) = std::fs::set_permissions(&sock, std::fs::Permissions::from_mode(0o600)) {
            warn!(
                target: "imagent::core",
                sock = %sock,
                error = %e,
                "chmod permission socket 0600 失败，Ask 权限闭环鉴权减弱"
            );
        }
        // P5-9b：握手 token——同 uid 进程裸 connect 即可伪造 conv_id 推送审批请求
        //（P2-7 残余）。token 随机生成并写 <sock_dir>/permission.token（0600），MCP
        // 子进程（claude 经 --mcp-config spawn）读取后在连接首行回传，不符即丢弃。
        // 说明：同 uid 进程仍能从文件/env/cmdline 拿到 token，属提高伪造门槛而非
        // 绝对防护（绝对防护需继承 fd 或抽象命名空间 socket，另行迭代）。
        let token = format!("imagent-perm:{:032x}", rand::random::<u128>());
        let token_path = std::path::Path::new(&sock)
            .parent()
            .map(|d| d.join("permission.token"))
            .unwrap_or_else(|| std::path::PathBuf::from("permission.token"));
        if let Err(e) = std::fs::write(&token_path, &token) {
            error!(
                target: "imagent::core",
                error = %e,
                ?token_path,
                "写 permission.token 失败：所有权限请求将因握手失败被拒（fail-closed）"
            );
        } else if let Err(e) =
            std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600))
        {
            warn!(target: "imagent::core", error = %e, "chmod permission.token 0600 失败");
        }
        // R-2：accept task 监听 shutdown（SIGTERM 时停止 accept，原实现永驻）；
        // 每个连接的 handle_permission_socket 纳入 tasks（drain 时一并等待）。
        // D12：本方法改为 &self（热切路径无 Arc），共享句柄以 clone 捕获。
        let shutdown = self.shutdown.clone();
        let tasks = self.tasks.clone();
        let platform = self.platform.clone();
        let router = self.router.clone();
        let approval_tools = self.approval_tools.clone();
        // Wave B-11：超时审计的落库句柄（permission_decision timeout 行）。
        let store = self.store.clone();
        let permission_ask_timeout = self.permission_ask_timeout;
        let ask_via_im_timeout = self.ask_via_im_timeout;
        let expected_token = token;
        // H1（code-review v8）：permission_mode 共享句柄——连接处理侧实时读档。
        let permission_mode = self.permission_mode.clone();
        // P2（v13）：per-conv 状态表句柄——permission 分支注册 pending 时读该
        // conv 的轮次发起者做锚定（T18 起发起者活在 ConvState 单表）。
        let conv_states = self.conv_states.clone();
        // T12：Bitable 数据面句柄——kind=bitable 分支实时读当前注入值（SIGHUP
        // 热改对后续请求即时生效）。
        let bitable = self.bitable.clone();
        // v1.31：委托编排句柄——kind=delegate 分支实时读当前注入值（SIGHUP
        // 重建委托表对后续请求即时生效）。
        let delegate = self.delegate.clone();
        tokio::spawn(async move {
            // 鉴权基准：只接受与本进程同 uid 的连接（MCP 子进程由本进程 spawn，必然同 uid）。
            // P2-7/P5-9b 威胁模型：peer_uid 防「跨 uid 伪造」；握手 token 把「同 uid
            // 裸 connect 伪造 conv_id」的门槛从零提高到需读到 token（见上方注释）。
            let expected_uid = current_uid();
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        info!(target: "imagent::core", "permission socket accept task 收到 shutdown，停止");
                        break;
                    }
                    res = listener.accept() => match res {
                        Ok((stream, _)) => {
                            match peer_uid(&stream) {
                                Some(uid) if uid == expected_uid => {
                                    let platform = platform.clone();
                                    let router = router.clone();
                                    let approval_tools = approval_tools.clone();
                                    let store = store.clone();
                                    let permission_ask_timeout = permission_ask_timeout;
                                    let ask_via_im_timeout = ask_via_im_timeout;
                                    let expected_token = expected_token.clone();
                                    let permission_mode = permission_mode.clone();
                                    let conv_states = conv_states.clone();
                                    let bitable = bitable.clone();
                                    let delegate = delegate.clone();
                                    tasks.lock().await.spawn(async move {
                                        Self::handle_permission_socket(
                                            stream,
                                            platform,
                                            router,
                                            approval_tools,
                                            store,
                                            permission_ask_timeout,
                                            ask_via_im_timeout,
                                            expected_token,
                                            permission_mode,
                                            conv_states,
                                            bitable,
                                            delegate,
                                        )
                                        .await;
                                    });
                                }
                                Some(uid) => {
                                    warn!(
                                        target: "imagent::core",
                                        peer_uid = uid,
                                        expected_uid = expected_uid,
                                        "拒绝非本进程 uid 的权限 socket 连接（疑似伪造）"
                                    );
                                }
                                None => {
                                    warn!(
                                        target: "imagent::core",
                                        "无法获取权限 socket 对端 uid（平台不支持 peer cred），拒绝连接"
                                    );
                                }
                            }
                        }
                        Err(e) => {
                            warn!(target: "imagent::core", error = %e, "permission socket accept 失败");
                            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                        }
                    }
                }
            }
        });
        true
    }

    /// 读一行权限 socket 报文（15s 超时 + 64KiB 上限）。None = EOF/超时/超长
    ///（后两者记日志）。读行实现走 [`crate::lineio::read_line_capped`]（v13
    /// P3 还债批：与 backend_common 的 CLI 读行共用一份，超长行「读到 `\n`
    /// 再丢」语义由 util 保证；此处 Err 一律返回 None 丢弃连接——协议是
    /// 单行 JSON 帧，超长即对端异常，fail-closed 断开）。
    #[cfg(unix)]
    async fn read_socket_line(
        reader: &mut tokio::io::BufReader<&mut tokio::net::UnixStream>,
    ) -> Option<String> {
        match tokio::time::timeout(
            std::time::Duration::from_secs(15),
            crate::lineio::read_line_capped(reader, 64 * 1024),
        )
        .await
        {
            Ok(Ok(line)) => line,
            Ok(Err(e)) => {
                warn!(target: "imagent::core", error = %e, "permission socket 读行失败/超长");
                None
            }
            Err(_) => {
                warn!(target: "imagent::core", "permission socket 读行超时（15s）");
                None
            }
        }
    }

    /// 写一行 JSON 回复到 socket，带写超时（P1-9：防对端不读导致 write_all 长时阻塞）。
    /// best-effort：超时/出错仅返回，连接由调用方 drop。
    #[cfg(unix)]
    async fn write_permission_reply(stream: &mut tokio::net::UnixStream, reply: PermissionReply) {
        use tokio::io::AsyncWriteExt;
        let mut out = permission_reply_line(&reply);
        out.push('\n');
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let _ = stream.write_all(out.as_bytes()).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// 处理单个 socket 连接：读请求行 → send_text 询问 → 等回复 → 写回复。
    ///
    /// - **P1-3**：send_text 失败时回写 deny 并 return（不挂 pending——否则用户看不到
    ///   询问，agent 会卡满 agent_timeout，期间该 conv 消息全被当回复吞）。
    /// - **P1-8**：超时/router-drop 时 `router.cancel` 清理 pending map 残留。
    /// - **P1-9**：读行加上限（64KiB）+ 读超时（15s）+ 写超时（10s），防 OOM / 挂死。
    #[cfg(unix)]
    #[allow(clippy::too_many_arguments)]
    async fn handle_permission_socket(
        mut stream: tokio::net::UnixStream,
        platform: Arc<dyn Platform>,
        router: Arc<PermissionRouter>,
        approval_tools: Arc<parking_lot::RwLock<Vec<String>>>,
        store: Store,
        permission_ask_timeout: std::time::Duration,
        ask_via_im_timeout: std::time::Duration,
        expected_token: String,
        permission_mode: std::sync::Arc<parking_lot::RwLock<PermissionMode>>,
        conv_states: super::ConvStates,
        bitable: super::BitableHandle,
        delegate: super::DelegateHandle,
    ) {
        // P5-9b：读两行——首行握手 token、次行 JSON 请求。必须共用一个 BufReader：
        // 分开建会把第二行的数据吞进被丢弃的缓冲区。reader 在块内 drop 以释放
        // stream 借用（后续写回需 &mut stream）。
        let req_line = {
            use tokio::io::BufReader;
            let mut reader = BufReader::new(&mut stream);
            let token_line = Self::read_socket_line(&mut reader).await;
            let Some(token_line) = token_line else {
                return; // EOF，对端未发即关
            };
            if token_line.trim() != expected_token {
                warn!(
                    target: "imagent::core",
                    "权限 socket 握手 token 不符，丢弃连接（疑似同 uid 伪造）"
                );
                return;
            }
            Self::read_socket_line(&mut reader).await
        };
        let Some(line) = req_line else {
            return; // token 对了但没发请求（EOF/超时/超长已记日志）
        };
        let req: serde_json::Value = match serde_json::from_str(line.trim()) {
            Ok(v) => v,
            Err(e) => {
                warn!(target: "imagent::core", raw = %line, error = %e, "permission socket 非 JSON");
                return;
            }
        };
        let conv_id = req
            .get("conv_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        // 多 pending 协议：request_id 缺省 "legacy"（旧版 MCP 子进程兼容，单条顶替）。
        let request_id = req
            .get("request_id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("legacy")
            .trim()
            .chars()
            .take(64)
            .collect::<String>();
        let kind = req
            .get("kind")
            .and_then(|v| v.as_str())
            .unwrap_or("permission");
        if conv_id.is_empty() {
            return;
        }
        let conv = ConvId(conv_id.clone());
        match classify_socket_kind(kind) {
            SocketKind::Ask => {
                Self::handle_ask_socket(
                    stream,
                    platform,
                    router,
                    conv,
                    request_id,
                    ask_via_im_timeout,
                    &req,
                )
                .await;
            }
            SocketKind::Notify => {
                // notify_via_im：单向通知——直接 send_text 到目标 conv，不进
                // router（不占 pending 槽、不等回复），结果一行 JSON 回写 socket。
                Self::handle_notify_socket(stream, platform, conv, &req).await;
            }
            SocketKind::Bitable => {
                // T12：Bitable 数据面——list_fields/append_row 转注入的 BitableApi
                //（feishu 实现），不进 router（无 IM 交互），结果一行 JSON 回写。
                Self::handle_bitable_socket(stream, bitable, conv, &req).await;
            }
            SocketKind::Delegate => {
                // v1.31：委托编排——name/prompt 转注入的 DelegateApi（main 装配的
                // 副后端 one-shot 运行器），不进 router（无 IM 交互），结果一行
                // JSON 回写。长任务：连接挂到副轮跑完（MCP 侧读超时已对齐预算）。
                // v1.58：conv_states 传入——副轮 AbortHandle 注册进 ConvState
                //（/stop 中断入口 + /status 可见性），EOF/超时级联 abort。
                Self::handle_delegate_socket(stream, delegate, conv_states, conv, &req).await;
            }
            SocketKind::Permission => {
                Self::handle_permission_kind_socket(
                    stream,
                    platform,
                    router,
                    approval_tools,
                    store,
                    conv,
                    request_id,
                    permission_ask_timeout,
                    &req,
                    permission_mode,
                    conv_states,
                )
                .await;
            }
        }
    }

    /// `kind = "notify"`：终端 agent 的 `notify_via_im` 单向通知。
    ///
    /// 请求字段：`message`（必填）、`source`（可选标记）；解析与文案的纯函数是
    /// [`parse_notify_request`] / [`notify_text`]（便于单测）。投递 = 一条
    /// `send_text`（不 register、不等回复），结果一行 JSON 回写：
    /// `{"kind":"notify","ok":bool[, "error":"…"]}`。
    #[cfg(unix)]
    async fn handle_notify_socket(
        mut stream: tokio::net::UnixStream,
        platform: Arc<dyn Platform>,
        conv: ConvId,
        req: &serde_json::Value,
    ) {
        let (message, source) = match parse_notify_request(req) {
            Some(v) => v,
            None => {
                Self::write_notify_reply(&mut stream, false, Some("empty message")).await;
                return;
            }
        };
        let text = notify_text(&message, source.as_deref());
        let ok = platform
            .send_text(&conv, &text, &ReplyHint::None)
            .await
            .is_ok();
        if !ok {
            warn!(
                target: "imagent::core",
                conv_id = %conv.0,
                "notify_via_im 投递失败（IM 不可达）"
            );
        } else {
            info!(
                target: "imagent::core",
                conv_id = %conv.0,
                source = source.as_deref().unwrap_or("<none>"),
                "notify_via_im 通知已送达"
            );
        }
        let err = if ok {
            None
        } else {
            Some("send failed: IM 不可达")
        };
        Self::write_notify_reply(&mut stream, ok, err).await;
    }

    /// 写 notify 分支的一行 JSON 回复。
    #[cfg(unix)]
    async fn write_notify_reply(
        stream: &mut tokio::net::UnixStream,
        ok: bool,
        error: Option<&str>,
    ) {
        use tokio::io::AsyncWriteExt;
        let mut resp = serde_json::json!({ "kind": "notify", "ok": ok });
        if let Some(e) = error {
            resp["error"] = serde_json::json!(e);
        }
        let mut out = resp.to_string();
        out.push('\n');
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let _ = stream.write_all(out.as_bytes()).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// `kind = "ask"`：终端 agent 的 `ask_via_im` 提问。合成 AskUserQuestion 输入
    /// 复用问题卡渲染，回复以**原文**（raw_text）回传（非 allow/deny 语义）。
    /// 超时回 error（调用方自行决定重试），不 fail-closed deny。
    #[cfg(unix)]
    async fn handle_ask_socket(
        mut stream: tokio::net::UnixStream,
        platform: Arc<dyn Platform>,
        router: Arc<PermissionRouter>,
        conv: ConvId,
        request_id: String,
        default_timeout: std::time::Duration,
        req: &serde_json::Value,
    ) {
        let question = req
            .get("question")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if question.is_empty() {
            Self::write_ask_reply(&mut stream, &request_id, Err("empty question")).await;
            return;
        }
        let options: Vec<String> = req
            .get("options")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|o| o.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .map(|s| s.trim().to_string())
                    .take(8)
                    .collect()
            })
            .unwrap_or_default();
        // 超时：请求覆盖（上限 86400），否则 config 默认。
        const ASK_TIMEOUT_MAX_SECS: u64 = 86_400;
        let timeout_secs = req
            .get("timeout_secs")
            .and_then(|v| v.as_u64())
            .filter(|s| (1..=ASK_TIMEOUT_MAX_SECS).contains(s))
            .unwrap_or(default_timeout.as_secs().max(1));
        let timeout = std::time::Duration::from_secs(timeout_secs);
        // 合成 AskUserQuestion 工具输入——复用 feishu 的问题卡渲染与 ask:<选项> 回调链路。
        // 前缀标记来源（可带 source 标签），让用户一眼分清终端提问与 IM 会话内提问。
        let source = req
            .get("source")
            .and_then(|v| v.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let input = serde_json::json!({
            "questions": [{
                "question": format!("{}{question}", crate::mcp::ask_source_prefix(source.as_deref())),
                "options": options.iter().map(|o| serde_json::json!({"label": o})).collect::<Vec<_>>(),
            }]
        });
        let input_summary = truncate_str(&input.to_string(), ask_input_cap("AskUserQuestion"));
        // D5：先 register 占位（card_msg_id 后补）再发卡——否则用户极快点按钮时
        // 回调在 register 前到达，route 未命中回落 handle 被当普通 prompt 吞掉。
        let rx = router
            .register(&conv.0, &request_id, None, PendingKind::Ask, None, None)
            .await;
        let card_msg_id = match platform
            .send_permission_ask(
                &conv,
                &request_id,
                "AskUserQuestion",
                &input_summary,
                &ReplyHint::None,
            )
            .await
        {
            Ok(mid) => mid,
            Err(e) => {
                warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "send ask 失败，回 error 并撤占位 pending");
                router.cancel(&conv.0, &request_id).await;
                METRICS
                    .ask_via_im_replies
                    .with_label_values(&["dropped"])
                    .inc();
                Self::write_ask_reply(
                    &mut stream,
                    &request_id,
                    Err("send failed: IM 不可达（主进程与 IM 连接异常？）"),
                )
                .await;
                return;
            }
        };
        // D5：发卡成功后回填卡片锚点（引用回复路由用）。
        router
            .set_card_msg_id(&conv.0, &request_id, card_msg_id.clone())
            .await;
        info!(
            target: "imagent::core",
            conv_id = %conv.0,
            request_id = %request_id,
            timeout_secs,
            card_msg_id = card_msg_id.as_deref().unwrap_or("<text>"),
            "ask_via_im 询问已送达，等待回复"
        );
        let reply = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(r)) => {
                // v9-R6（L2 残余，ask_via_im 路径）：淘汰哨兵不是用户答案——
                // (a) 收敛问题卡（防残留可点：点后 route miss，回写文本被当
                //     prompt 跑一轮 agent）；
                // (b) 不得把字面 "imagent:evicted" 回写给终端 agent；
                // (c) 计数按 dropped（系统收敛，非用户答复，不污染 ok 口径）。
                if r.raw_text.as_deref() == Some(crate::permission::EVICTED_SENTINEL) {
                    // B1：能力门——非 ASK 平台无卡可收敛（default 亦 no-op）。
                    if super::platform_supports(platform.as_ref(), super::PlatformCaps::ASK, "ask")
                    {
                        if let Err(e) = platform.cancel_permission_ask(&conv, &request_id).await {
                            warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "淘汰问答卡收敛失败");
                        }
                    }
                    METRICS
                        .ask_via_im_replies
                        .with_label_values(&["dropped"])
                        .inc();
                    Self::write_ask_reply(
                        &mut stream,
                        &request_id,
                        Err("evicted: pending 超上限被系统收敛（请重试提问）"),
                    )
                    .await;
                    return;
                }
                // P2（code-review v13）：系统取消（/stop 的 cancel_all、超限淘汰
                // 顶替等）不是用户回答——向终端 MCP 客户端回**错误**（语义
                // 「提问被取消」，agent 自行决定重试/放弃），而非把「cancelled
                // （任务被 /stop 中断…）」当用户原话回写让它继续推理。
                if r.cancelled {
                    METRICS
                        .ask_via_im_replies
                        .with_label_values(&["dropped"])
                        .inc();
                    Self::write_ask_reply(
                        &mut stream,
                        &request_id,
                        Err(r.message.as_deref().unwrap_or("cancelled: 提问被取消")),
                    )
                    .await;
                    return;
                }
                r
            }
            Ok(Err(_)) => {
                router.cancel(&conv.0, &request_id).await;
                Self::write_ask_reply(&mut stream, &request_id, Err("router dropped")).await;
                return;
            }
            Err(_) => {
                router.cancel(&conv.0, &request_id).await;
                // B1：能力门——非 ASK 平台无卡可收敛（default 亦 no-op）。
                if super::platform_supports(platform.as_ref(), super::PlatformCaps::ASK, "ask") {
                    if let Err(e) = platform.cancel_permission_ask(&conv, &request_id).await {
                        warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "超时询问卡收敛失败（不影响回传）");
                    }
                }
                METRICS
                    .ask_via_im_replies
                    .with_label_values(&["timeout"])
                    .inc();
                let msg = format!("timeout: 用户未在 {timeout_secs}s 内回复");
                Self::write_ask_reply(&mut stream, &request_id, Err(msg.as_str())).await;
                return;
            }
        };
        // D10：ask 的成功回复不计入审批指标（allow 口径会被污染），用独立计数。
        METRICS.ask_via_im_replies.with_label_values(&["ok"]).inc();
        let text = reply
            .raw_text
            .or(reply.message)
            .unwrap_or_else(|| "（用户已回复，但内容为空）".into());
        Self::write_ask_reply(&mut stream, &request_id, Ok(&text)).await;
    }

    /// 写 ask 分支的一行 JSON 回复。
    #[cfg(unix)]
    async fn write_ask_reply(
        stream: &mut tokio::net::UnixStream,
        request_id: &str,
        result: std::result::Result<&str, &str>,
    ) {
        use tokio::io::AsyncWriteExt;
        let resp = match result {
            Ok(text) => serde_json::json!({
                "kind": "ask", "request_id": request_id, "text": text
            }),
            Err(err) => serde_json::json!({
                "kind": "ask", "request_id": request_id, "text": null, "error": err
            }),
        };
        let mut out = resp.to_string();
        out.push('\n');
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let _ = stream.write_all(out.as_bytes()).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// `kind = "bitable"`（T12 数据面）：`op=list_fields|append_row` → 注入的
    /// [`BitableApi`](crate::bitable::BitableApi)（feishu 实现）。
    ///
    /// 请求字段：`op`（必填）、`fields`（append_row 必填：键=列名、值=标量）；
    /// 回复一行 JSON：`{"kind":"bitable","ok":true,"data":...}`（list_fields=
    /// 字段数组 / append_row=record_id）/ `{"kind":"bitable","ok":false,
    /// "error":"..."}`。未注入（None，配置不齐备/非 feishu）→ 回
    /// [`crate::bitable::NOT_CONFIGURED_MSG`]（配置引导，fail-fast 不静默）。
    #[cfg(unix)]
    async fn handle_bitable_socket(
        mut stream: tokio::net::UnixStream,
        bitable: super::BitableHandle,
        conv: ConvId,
        req: &serde_json::Value,
    ) {
        let op = req
            .get("op")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let Some(api) = bitable.read().clone() else {
            warn!(
                target: "imagent::core",
                conv_id = %conv.0,
                op = %op,
                "bitable 请求被拒：数据面未注入（feishu_bitable_* 未配置齐备）"
            );
            Self::write_bitable_reply(
                &mut stream,
                false,
                None,
                Some(crate::bitable::NOT_CONFIGURED_MSG),
            )
            .await;
            return;
        };
        match op.as_str() {
            "list_fields" => match api.list_fields().await {
                Ok(fields) => {
                    info!(
                        target: "imagent::core",
                        conv_id = %conv.0,
                        count = fields.len(),
                        "bitable list_fields 已回包"
                    );
                    let data = serde_json::to_value(&fields).unwrap_or_default();
                    Self::write_bitable_reply(&mut stream, true, Some(&data), None).await;
                }
                Err(e) => {
                    warn!(
                        target: "imagent::core",
                        conv_id = %conv.0,
                        error = %e,
                        "bitable list_fields 失败（飞书 API 错误透传）"
                    );
                    Self::write_bitable_reply(&mut stream, false, None, Some(&e.to_string())).await;
                }
            },
            "append_row" => {
                let fields = req.get("fields").and_then(|v| v.as_object());
                let Some(fields) = fields.filter(|f| !f.is_empty()) else {
                    Self::write_bitable_reply(
                        &mut stream,
                        false,
                        None,
                        Some("fields 必须是非空对象（键=列名，值=标量）"),
                    )
                    .await;
                    return;
                };
                match api.append_row(fields.clone()).await {
                    Ok(record_id) => {
                        info!(
                            target: "imagent::core",
                            conv_id = %conv.0,
                            record_id = %record_id,
                            cols = fields.len(),
                            "bitable append_row 已写入"
                        );
                        Self::write_bitable_reply(
                            &mut stream,
                            true,
                            Some(&serde_json::json!(record_id)),
                            None,
                        )
                        .await;
                    }
                    Err(e) => {
                        warn!(
                            target: "imagent::core",
                            conv_id = %conv.0,
                            error = %e,
                            "bitable append_row 失败（飞书 API 错误透传——字段名不匹配是高频原因）"
                        );
                        Self::write_bitable_reply(&mut stream, false, None, Some(&e.to_string()))
                            .await;
                    }
                }
            }
            _ => {
                Self::write_bitable_reply(
                    &mut stream,
                    false,
                    None,
                    Some(&format!(
                        "unknown op: {op:?}（可用 list_fields | append_row）"
                    )),
                )
                .await;
            }
        }
    }

    /// 写 bitable 分支的一行 JSON 回复（形态见 [`Self::handle_bitable_socket`]）。
    #[cfg(unix)]
    async fn write_bitable_reply(
        stream: &mut tokio::net::UnixStream,
        ok: bool,
        data: Option<&serde_json::Value>,
        error: Option<&str>,
    ) {
        use tokio::io::AsyncWriteExt;
        let mut resp = serde_json::json!({ "kind": "bitable", "ok": ok });
        if ok {
            resp["data"] = data.cloned().unwrap_or(serde_json::Value::Null);
        } else if let Some(e) = error {
            resp["error"] = serde_json::json!(e);
        }
        let mut out = resp.to_string();
        out.push('\n');
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let _ = stream.write_all(out.as_bytes()).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// `kind = "delegate"`（v1.31）：委托编排——解析 name/prompt/timeout_secs →
    /// 注入的 [`crate::delegate::DelegateApi`] one-shot 执行副后端 → 结果一行
    /// JSON 回写：`{"kind":"delegate","ok":true,"data":"<最终文本>"}` /
    /// `{"kind":"delegate","ok":false,"error":"..."}`。不进 router（无 IM 交互）；
    /// 连接挂到副轮跑完（MCP 侧读超时已对齐委托预算，见 mcp.rs）。
    ///
    /// v1.58 取消传播：副轮 spawn 成独立 task 并把 AbortHandle 注册进
    /// ConvState（`/stop` 中断入口 + `/status` 可见性）；select 监听
    /// 「连接 EOF / 副轮完成 / 硬预算兜底」三路——EOF（调用方死亡：/stop
    /// abort 主轮 → claude 子进程死 → mcp stdin EOF → server 退出 → 连接
    /// 关闭）或超时分支完成时显式 abort 副轮 task（JoinHandle drop 是
    /// detach 不是取消），`api.run` future drop → backend spawn 的
    /// kill_on_drop 杀副子进程（[`crate::delegate::DelegateApi`] 契约），
    /// 副轮不再跑满预算。
    ///
    /// socket 侧硬预算 = 条目预算上限（3600s）+ 120s 余量——实现侧自带的
    /// 超时（min(工具请求, 条目上限)）先于此到达，触达即实现违约（bug 兜底，
    /// 防连接 task 永挂）。
    #[cfg(unix)]
    async fn handle_delegate_socket(
        mut stream: tokio::net::UnixStream,
        delegate: super::DelegateHandle,
        conv_states: super::ConvStates,
        conv: ConvId,
        req: &serde_json::Value,
    ) {
        let Some(dr) = crate::delegate::parse_delegate_request(req) else {
            Self::write_delegate_reply(
                &mut stream,
                false,
                Some("name 与 prompt 必填且非空（timeout_secs 可选，秒）"),
            )
            .await;
            return;
        };
        let Some(api) = delegate.read().clone() else {
            warn!(
                target: "imagent::core",
                conv_id = %conv.0,
                delegate = %dr.name,
                "delegate 请求被拒：委托编排未注入（[[delegate]] 未配置）"
            );
            Self::write_delegate_reply(
                &mut stream,
                false,
                Some(crate::delegate::NOT_CONFIGURED_MSG),
            )
            .await;
            return;
        };
        // v1.58：副轮独立 task + ConvState 注册（同 conv 并发多副轮按 id
        // 并存）。reg_conv 取报文 conv_id（= 连接 conv，报文即来源），缺省
        // 兜底连接 conv（旧版报文不带 conv_id 时的关联锚）。
        let reg_conv = dr.conv_id.clone().unwrap_or_else(|| conv.0.clone());
        let rid = super::next_delegate_run_id();
        // 时序对调（镜像命令路径 cmd_delegate 的 v14 P2-10 形态——CHANGELOG
        // 明文「socket 路径同类竞态留下一批，复用同辅助函数」）：此前 spawn
        // 先于注册，/stop 在窗口期抢先 take 空表 → 真实句柄未注册 → 副轮逃逸
        // abort 跑满预算。先注册占位句柄（pending() 空转 task 的 AbortHandle）
        // 再 spawn，spawn 后 [`rebind_delegate_run`] 原子回填真实句柄；条目已
        // 被 /stop 抢先 take（rid 不在表）→ 返回 true，对刚 spawn 的 task 立即
        // 补 abort——「注册后 spawn 前 /stop 到来」的语义闭环（spawn 前 abort
        // 无 target，spawn 结果由本处兜底中止，res 落 Cancelled 分支回包）。
        // 占位与补中止只用 AbortHandle，与下方 select 的 run 分支 move
        // JoinHandle 不冲突。副轮秒回时注册后立即摘除，无害（原语义）。
        let placeholder = tokio::spawn(std::future::pending::<()>());
        super::register_delegate_run(
            &conv_states,
            &reg_conv,
            super::DelegateRunHandle {
                id: rid,
                abort: placeholder.abort_handle(),
                name: dr.name.clone(),
                started: std::time::Instant::now(),
            },
        )
        .await;
        let run_task = tokio::spawn({
            let api = api.clone();
            let dr = dr.clone();
            async move { api.run(&dr).await }
        });
        let stop_won =
            rebind_delegate_run(&conv_states, &reg_conv, rid, run_task.abort_handle()).await;
        placeholder.abort(); // 占位空转 task 收尸（两条路径都不再需要它）
        if stop_won {
            run_task.abort();
        }
        // EOF/超时分支的 abort 用独立 AbortHandle 副本——select 的 run 分支
        // move JoinHandle，handler 内不能再用它本身（abort_handle 共享同一
        // registration，多副本 abort 无碍）。
        let run_abort = run_task.abort_handle();
        // v14 P1-7 同源化：硬预算收口到 config（3600 上限 + 120 回执余量 =
        // 3720s，契约见 config::DELEGATE_TIMEOUT_MAX_SECS 定义区）——与 mcp
        // 客户端读等待的封顶值共用一份，改动任何一侧必须同步核对另一侧。
        const DELEGATE_SOCK_HARD_BUDGET: std::time::Duration =
            std::time::Duration::from_secs(crate::config::DELEGATE_SOCK_HARD_BUDGET_SECS);
        // EOF 监听：MCP 侧写完请求即等回复，正常期间不再发数据——读到 0 字节
        //（或读错误）= 对端死亡。协议外的零星数据丢弃继续读（分支只在真 EOF
        // 完成，防中途数据被误判成断连）。
        let wait_stream_eof = async {
            use tokio::io::AsyncReadExt;
            let mut eof_buf = [0u8; 64];
            loop {
                match stream.read(&mut eof_buf).await {
                    Ok(0) | Err(_) => return,
                    Ok(_) => continue,
                }
            }
        };
        enum DelegateOutcome {
            /// 副轮跑完（含运行失败——Err 文案透传调用方）。
            Done(std::result::Result<String, String>),
            /// /stop 中止副轮（注册表 abort 命中，连接尚在——回错误告知）。
            Cancelled,
            /// 连接 EOF（调用方死亡级联）——副轮已中止，对端已断不回包。
            Eof,
            /// 硬预算兜底触达（实现侧超时未生效的 bug 兜底）。
            TimedOut,
        }
        let outcome = tokio::select! {
            _ = wait_stream_eof => {
                run_abort.abort();
                DelegateOutcome::Eof
            }
            res = run_task => match res {
                Ok(r) => DelegateOutcome::Done(r),
                Err(e) if e.is_cancelled() => DelegateOutcome::Cancelled,
                // 副轮 task panic（DelegateApi 实现 bug）——按失败回包，不吞。
                Err(_) => DelegateOutcome::Done(Err("委托副轮异常终止（内部错误）".into())),
            },
            _ = tokio::time::sleep(DELEGATE_SOCK_HARD_BUDGET) => {
                run_abort.abort();
                DelegateOutcome::TimedOut
            }
        };
        // 收尾摘除注册（/stop 已全量 take 时 retain 不命中为 no-op；EOF/
        // 超时/完成三路统一走此点，防注册残留把已结束副轮误当在飞）。
        super::unregister_delegate_run(&conv_states, &reg_conv, rid).await;
        match outcome {
            DelegateOutcome::Done(Ok(text)) => {
                info!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    delegate = %dr.name,
                    chars = text.chars().count(),
                    "delegate 副轮完成，已回包"
                );
                Self::write_delegate_reply(&mut stream, true, Some(&text)).await;
            }
            DelegateOutcome::Done(Err(err)) => {
                warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    delegate = %dr.name,
                    error = %err,
                    "delegate 副轮失败（错误文案透传调用方）"
                );
                Self::write_delegate_reply(&mut stream, false, Some(&err)).await;
            }
            DelegateOutcome::Cancelled => {
                info!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    delegate = %dr.name,
                    "delegate 副轮被 /stop 中止（注册表 abort 命中），回错误"
                );
                Self::write_delegate_reply(
                    &mut stream,
                    false,
                    Some("委托运行已被用户停止（/stop 中断）"),
                )
                .await;
            }
            DelegateOutcome::Eof => {
                warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    delegate = %dr.name,
                    "delegate 连接 EOF（调用方死亡）——副轮已中止（kill_on_drop 收口），不回包"
                );
            }
            DelegateOutcome::TimedOut => {
                error!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    delegate = %dr.name,
                    "delegate 副轮超出 socket 侧硬预算（实现侧超时未生效？）——按超时回包"
                );
                Self::write_delegate_reply(
                    &mut stream,
                    false,
                    Some("委托运行超时（超出 socket 侧硬预算，副进程已被中止）"),
                )
                .await;
            }
        }
    }

    /// 写 delegate 分支的一行 JSON 回复（形态见 [`Self::handle_delegate_socket`]；
    /// data 是字符串——副 agent 最终文本，MCP 侧按 string 取用）。
    #[cfg(unix)]
    async fn write_delegate_reply(
        stream: &mut tokio::net::UnixStream,
        ok: bool,
        payload: Option<&str>,
    ) {
        use tokio::io::AsyncWriteExt;
        let mut resp = serde_json::json!({ "kind": "delegate", "ok": ok });
        if ok {
            resp["data"] = serde_json::json!(payload.unwrap_or_default());
        } else if let Some(e) = payload {
            resp["error"] = serde_json::json!(e);
        }
        let mut out = resp.to_string();
        out.push('\n');
        // 副轮文本可到几十 KB——写超时放宽到 30s（bitable 的 10s 是短回包口径）。
        let _ = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            let _ = stream.write_all(out.as_bytes()).await;
            let _ = stream.flush().await;
        })
        .await;
    }

    /// `kind = "permission"`（缺省）：原有审批语义，带 request_id。
    ///
    /// - **P1-3**：send_text 失败时回写 deny 并 return（不挂 pending——否则用户看不到
    ///   询问，agent 会卡满 agent_timeout，期间该 conv 消息全被当回复吞）。
    /// - **P1-8**：超时/router-drop 时 `router.cancel` 清理 pending map 残留。
    /// - **P1-9**：读行加上限（64KiB）+ 读超时（15s）+ 写超时（10s），防 OOM / 挂死。
    #[cfg(unix)]
    #[allow(clippy::too_many_arguments)]
    async fn handle_permission_kind_socket(
        mut stream: tokio::net::UnixStream,
        platform: Arc<dyn Platform>,
        router: Arc<PermissionRouter>,
        approval_tools: Arc<parking_lot::RwLock<Vec<String>>>,
        store: Store,
        conv: ConvId,
        request_id: String,
        permission_ask_timeout: std::time::Duration,
        req: &serde_json::Value,
        permission_mode: std::sync::Arc<parking_lot::RwLock<PermissionMode>>,
        conv_states: super::ConvStates,
    ) {
        let tool_name = req
            .get("tool_name")
            .and_then(|v| v.as_str())
            .unwrap_or("?")
            .to_string();
        // H1（code-review v8）：mode 闸门——Allow/Deny/Off 在 socket 侧固定
        // 答复（对齐 MCP 通道 fixed_reply 分流），实时读档使 /perm 与 SIGHUP
        // 热切即时生效；Ask/auto-claude 才进入 approval_tools/IM 询问链路。
        {
            let mode = *permission_mode.read();
            if !mode.needs_socket() {
                let reply = crate::mcp::fixed_reply(mode);
                info!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    tool = %tool_name,
                    mode = mode.as_str(),
                    "权限请求按当前 permission_mode 固定答复（无 IM 询问）"
                );
                Self::write_permission_reply(&mut stream, reply).await;
                return;
            }
        }
        // 审批集外直接放行（空集 = 语义回退为全部过审，见 needs_approval）：
        // 不发 IM 询问、不挂 pending，记日志 + 指标（decision=allow, auto=1 口径
        // 复用 allow 标签，message 说明放行原因）。
        if !crate::permission::needs_approval(&approval_tools.read(), &tool_name) {
            info!(
                target: "imagent::core",
                conv_id = %conv.0,
                tool = %tool_name,
                "审批集外工具，直接放行（approval_tools 未命中）"
            );
            crate::metrics::METRICS
                .permission_decisions
                .with_label_values(&["allow"])
                .inc();
            Self::write_permission_reply(
                &mut stream,
                PermissionReply {
                    allow: true,
                    always: false,
                    message: Some("auto-allowed: tool not in approval_tools".into()),
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                },
            )
            .await;
            return;
        }
        // D-记忆：该 conv 已「始终允许」此工具 → 跳过 IM 审批直接放行（与
        // mod.rs 的 ACP hook 同一口径）。
        if router.is_session_allowed(&conv.0, &tool_name).await {
            info!(
                target: "imagent::core",
                conv_id = %conv.0,
                tool = %tool_name,
                "会话级始终允许命中，跳过审批（session allow-set）"
            );
            crate::metrics::METRICS
                .permission_decisions
                .with_label_values(&["allow"])
                .inc();
            Self::write_permission_reply(
                &mut stream,
                PermissionReply {
                    allow: true,
                    always: false,
                    message: Some(
                        "auto-allowed: tool in session allow-set（本会话已始终允许）".into(),
                    ),
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                },
            )
            .await;
            return;
        }
        let input_str = req.get("input").map(|v| v.to_string()).unwrap_or_default();
        let conv_id = conv.0.clone();
        // P2（v13）：发起者锚定——permission socket 请求来自该 conv 在飞轮次的
        // MCP 子进程，取 core 侧轮次发起者（ConvState 单表）；无记录（非轮次
        // 路径/收尾间隙）为 None，维持既有不比对语义。
        let initiator = conv_states
            .lock()
            .await
            .get(&conv_id)
            .and_then(|cs| cs.round_initiator.clone());
        // P4-4：询问用户——平台支持交互卡片时发「按钮卡片」（send_permission_ask
        // 覆写），否则默认纯文本。按钮点击由平台侧转成携带 ask_req 的入站消息，
        // 复用 recv 循环的审批回复路由，core 不感知按钮。
        // P6：80 截断装不下 AskUserQuestion 的问题+选项 JSON；放到 2000（卡片
        // 30KB 上限内安全，仍防超长轰炸）。
        let input_summary = truncate_str(&input_str, ask_input_cap(&tool_name));
        // D5：先 register 占位再发卡——防用户极速点按钮时回调先于 register 到达，
        // route 未命中回落 handle 被当普通 prompt。P1-3：发送失败 → 撤占位、
        // 回写 deny 并 return，不留 pending。
        let rx = router
            .register(
                &conv_id,
                &request_id,
                None,
                PendingKind::Permission,
                Some(&tool_name),
                initiator.as_deref(),
            )
            .await;
        let card_msg_id = match platform
            .send_permission_ask(
                &conv,
                &request_id,
                &tool_name,
                &input_summary,
                &ReplyHint::None,
            )
            .await
        {
            Ok(mid) => mid,
            Err(e) => {
                warn!(target: "imagent::core", conv_id = %conv_id, error = %e, "send permission ask 失败，回 deny 并撤占位 pending");
                router.cancel(&conv_id, &request_id).await;
                Self::write_permission_reply(
                    &mut stream,
                    PermissionReply {
                        allow: false,
                        always: false,
                        message: Some("send_text failed: IM 不可达".into()),
                        raw_text: None,
                        cancelled: false,
                        answers: None,
                    },
                )
                .await;
                return;
            }
        };
        // D5：发卡成功后回填卡片锚点（引用回复路由用）。
        router
            .set_card_msg_id(&conv_id, &request_id, card_msg_id)
            .await;
        // P1-G/S-3：权限回复等待独立预算 permission_ask_timeout（默认 900s，不挤占
        // agent_timeout 的执行预算）。agent 死或用户长时间不回复时，超时回 deny 并 drop
        // receiver，避免 pending 永驻把后续消息误当回复吞。
        // P1-8：超时/router-drop 分支显式 cancel，移除 pending map 残留。
        // Wave B-1：等待过半仍未决时先发一条 buzz 加急催办（只一次），再继续等
        // 剩余时间（见 super::wait_reply_with_buzz）。
        let reply: PermissionReply = match super::wait_reply_with_buzz(
            rx,
            &conv,
            &tool_name,
            permission_ask_timeout,
            platform.as_ref(),
        )
        .await
        {
            super::AskWaitOutcome::Replied(r) => {
                // L2（code-review v8）：淘汰哨兵 → 与 TimedOut 同款平台收敛
                //（撤卡防过期点击），再原样回 deny。
                // B1：能力门——非 ASK 平台无卡可收敛（default 亦 no-op）。
                if r.raw_text.as_deref() == Some(crate::permission::EVICTED_SENTINEL)
                    && super::platform_supports(platform.as_ref(), super::PlatformCaps::ASK, "ask")
                {
                    if let Err(e) = platform.cancel_permission_ask(&conv, &request_id).await {
                        warn!(target: "imagent::core", error = %e, "淘汰询问收敛失败");
                    }
                }
                METRICS
                    .permission_decisions
                    .with_label_values(&[if r.allow { "allow" } else { "deny" }])
                    .inc();
                r
            }
            super::AskWaitOutcome::Dropped => {
                router.cancel(&conv_id, &request_id).await;
                METRICS
                    .permission_decisions
                    .with_label_values(&["dropped"])
                    .inc();
                PermissionReply {
                    allow: false,
                    always: false,
                    message: Some("permission router dropped".into()),
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            }
            super::AskWaitOutcome::TimedOut => {
                router.cancel(&conv_id, &request_id).await;
                // 真机校准 UX：超时自动拒绝后把滞留的询问卡收敛成终态（否则
                // 卡片保持可点，用户点了只会得到「已超时」的空转）。best-effort。
                // B1：能力门——非 ASK 平台无卡可收敛（default 亦 no-op）。
                if super::platform_supports(platform.as_ref(), super::PlatformCaps::ASK, "ask") {
                    if let Err(e) = platform.cancel_permission_ask(&conv, &request_id).await {
                        warn!(target: "imagent::core", conv_id = %conv_id, error = %e, "超时询问卡收敛失败（不影响 deny）");
                    }
                }
                METRICS
                    .permission_decisions
                    .with_label_values(&["timeout"])
                    .inc();
                // Wave B-11：timeout 也是一次审批结果——落审计（/stats 审批
                // 分组数据源；ACP hook 路径同款）。
                if let Err(e) = store
                    .append_audit(
                        "permission_decision",
                        None,
                        Some(&conv_id),
                        Some(&format!(
                            "tool={} decision=timeout waited_secs={}",
                            tool_name,
                            permission_ask_timeout.as_secs()
                        )),
                    )
                    .await
                {
                    warn!(
                        target: "imagent::core",
                        error = %e,
                        "append_audit(permission_decision timeout) 失败"
                    );
                }
                PermissionReply {
                    allow: false,
                    always: false,
                    message: Some(format!(
                        "permission ask timed out after {permission_ask_timeout:?}"
                    )),
                    raw_text: None,
                    cancelled: false,
                    answers: None,
                }
            }
        };
        // 写回 socket（一行 JSON）。
        Self::write_permission_reply(&mut stream, reply).await;
    }
}

/// 权限 socket 回复行的序列化形状（不带 cfg(unix)：纯函数，任何平台都可单测）。
/// struct 序列化保证键序 `allow, message, answers`——`serde_json::json!` 的对象
/// 字面量按 `serde_json::Map` 的迭代序输出，未启用 preserve_order 的构建里是
/// 字母序，会把 `answers` 排到 `message` 之前。
#[derive(serde::Serialize)]
struct PermissionReplyLine<'a> {
    allow: bool,
    message: &'a Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    answers: Option<&'a [crate::question::AnswerEntry]>,
}

/// 权限 socket 回复行（一行 JSON，不含换行）：
/// `{"allow":bool,"message":null|string}`；v1.45 起回复带结构化答案时追加
/// `"answers":[…]`（[`PermissionReply::answers`] 为 None 时不带键——普通审批的
/// 回复行与 v1.44 逐字节一致）。
pub(crate) fn permission_reply_line(reply: &PermissionReply) -> String {
    // bool / Option<String> / Option<&[AnswerEntry]>，序列化不可失败；万一失败
    // 产出空行，对端解析失败按 Err → deny（fail-closed）。
    serde_json::to_string(&PermissionReplyLine {
        allow: reply.allow,
        message: &reply.message,
        answers: reply.answers.as_deref(),
    })
    .unwrap_or_default()
}

/// socket 请求的 kind 分类（纯函数，便于单测）：ask=终端问答、notify=单向通知、
/// bitable=多维表格数据面（T12）、delegate=委托编排（v1.31）、其余（含缺省
/// "permission"）=IM 权限审批。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SocketKind {
    Permission,
    Ask,
    Notify,
    Bitable,
    Delegate,
}

pub(crate) fn classify_socket_kind(kind: &str) -> SocketKind {
    match kind {
        "ask" => SocketKind::Ask,
        "notify" => SocketKind::Notify,
        "bitable" => SocketKind::Bitable,
        "delegate" => SocketKind::Delegate,
        _ => SocketKind::Permission,
    }
}

/// notify 请求解析（纯函数，便于单测）：`message` 必填非空，`source` 可选。
/// 返回 `None` = message 缺失/为空（调用方按协议回 error）。
pub(crate) fn parse_notify_request(req: &serde_json::Value) -> Option<(String, Option<String>)> {
    let message = req
        .get("message")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let source = req
        .get("source")
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    Some((message, source))
}

/// notify 投递文案：来源前缀（与 ask_via_im 同款清洗/截断）+ 消息正文。
pub(crate) fn notify_text(message: &str, source: Option<&str>) -> String {
    format!("{}{message}", crate::mcp::notify_source_prefix(source))
}

/// spawn 后把真实 abort 句柄回填进占位注册条目——[`crate::dispatch::commands`
/// 的 `rebind_delegate_run`]（commands/misc.rs，`pub(in crate::dispatch)`）
/// 的 socket 侧镜像副本：语义逐行一致（按 id 精确查找、原位替换、单次锁内
/// 原子完成——/stop 的全量 take 无法穿插在「检查在表」与「回填」之间）。
/// 条目已被 /stop 抢先 take（rid 不在表）→ 返回 true，调用方须对刚 spawn 的
/// 副轮 task 立即补 abort（spawn 前 abort 无 target 的窗口就此关闭）。
///
/// 为何不复用同一符号：misc.rs 所在 `mod misc` 私有于 `commands` 子树，
/// socket.rs（`dispatch` 直属子模块）经路径命名会撞 E0603——解法是
/// commands/mod.rs re-export，但那超出本批只动 socket.rs 的文件范围，故
/// 先镜像并以此注释锚定；后续把 rebind 上提到 dispatch/mod.rs（单一实现）
/// 时，两处调用点同步收敛。
async fn rebind_delegate_run(
    states: &super::ConvStates,
    conv: &str,
    id: u64,
    abort: tokio::task::AbortHandle,
) -> bool {
    super::conv_state_write(states, conv, |cs| {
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

/// 本进程的 uid（peer-uid 鉴权用）。
#[cfg(unix)]
#[allow(unsafe_code)] // crate 顶层 `#![deny(unsafe_code)]`，此处显式豁免
pub(crate) fn current_uid() -> u32 {
    // SAFETY: getuid/geteuid 无参数、无副作用，永远安全。
    // P2-8：Linux SO_PEERCRED 返回对端 real uid → 比对 getuid；
    // macOS LOCAL_PEERCRED 返回 effective uid → 比对 geteuid（避免 setuid 部署下
    // real != effective 导致 Ask 闭环全部误拒、可用性归零）。
    #[cfg(target_os = "macos")]
    {
        unsafe { libc::geteuid() }
    }
    #[cfg(not(target_os = "macos"))]
    {
        unsafe { libc::getuid() }
    }
}

/// 取 UnixStream 对端的 uid（用于权限 socket 鉴权）。
///
/// - Linux: `SO_PEERCRED`
/// - macOS: `LOCAL_PEERCRED`
/// - 其它 unix: 返回 None（调用方应拒绝）。
#[cfg(unix)]
#[allow(unsafe_code)] // crate 顶层 `#![deny(unsafe_code)]`，此处显式豁免
pub(crate) fn peer_uid(stream: &tokio::net::UnixStream) -> Option<u32> {
    use std::os::unix::io::AsRawFd;
    let fd = stream.as_raw_fd();
    // SAFETY: getsockopt 对已连接的 unix socket 按 optname 填充固定大小的输出缓冲，
    // 传入正确的 len。MaybeUninit/zeroed 避免读取未初始化字段。
    unsafe {
        #[cfg(target_os = "linux")]
        {
            let mut cred: std::mem::MaybeUninit<libc::ucred> = std::mem::MaybeUninit::uninit();
            let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
            let rc = libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                cred.as_mut_ptr() as *mut libc::c_void,
                &mut len,
            );
            if rc == 0 {
                Some((*cred.as_ptr()).uid)
            } else {
                None
            }
        }
        #[cfg(target_os = "macos")]
        {
            let mut xucred: libc::xucred = std::mem::zeroed();
            let mut len = std::mem::size_of::<libc::xucred>() as libc::socklen_t;
            let rc = libc::getsockopt(
                fd,
                libc::SOL_LOCAL,
                libc::LOCAL_PEERCRED,
                &mut xucred as *mut libc::xucred as *mut libc::c_void,
                &mut len,
            );
            // cr_uid == u32::MAX 表示未填充/无效。
            if rc == 0 && xucred.cr_uid != u32::MAX {
                Some(xucred.cr_uid)
            } else {
                None
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = fd;
            None
        }
    }
}

#[cfg(test)]
mod notify_tests {
    use super::*;

    /// notify 请求解析：message 必填非空；source 可选（空白视为缺省）。
    #[test]
    fn parse_notify_request_valid_and_invalid() {
        let ok = serde_json::json!({
            "kind": "notify", "conv_id": "feishu:ou_x",
            "message": "  构建完成  ", "source": "  imagent 项目 "
        });
        let (msg, src) = parse_notify_request(&ok).expect("合法请求应解析");
        assert_eq!(msg, "构建完成");
        assert_eq!(src.as_deref(), Some("imagent 项目"));

        // message 缺失 / 空 → None（协议侧按 empty message 回 error）。
        for bad in [
            serde_json::json!({"kind": "notify", "conv_id": "c"}),
            serde_json::json!({"kind": "notify", "conv_id": "c", "message": "   "}),
            serde_json::json!({"kind": "notify", "conv_id": "c", "message": 42}),
        ] {
            assert!(parse_notify_request(&bad).is_none(), "应拒绝: {bad}");
        }
        // source 空白 → None（不进前缀）。
        let no_src = serde_json::json!({"message": "hi", "source": "  "});
        assert_eq!(parse_notify_request(&no_src).unwrap().1, None);
    }

    /// notify 文案：来源前缀 + 正文（与 ask 前缀措辞区隔）。
    #[test]
    fn notify_text_carries_source_prefix() {
        let t = notify_text("构建完成", Some("imagent"));
        assert!(t.contains("🔔"), "通知前缀: {t}");
        assert!(t.contains("imagent"));
        assert!(t.ends_with("构建完成"));
        let t2 = notify_text("done", None);
        assert!(t2.contains("通知") && t2.ends_with("done"), "{t2}");
    }

    /// dispatch 分支：kind 值映射——"notify" 走单向通知，"ask" 走问答，
    /// "bitable" 走数据面，其余（含缺省 "permission"）走审批。
    #[test]
    fn socket_kind_routing_words() {
        assert_eq!(classify_socket_kind("notify"), SocketKind::Notify);
        assert_eq!(classify_socket_kind("ask"), SocketKind::Ask);
        assert_eq!(classify_socket_kind("bitable"), SocketKind::Bitable);
        assert_eq!(classify_socket_kind("delegate"), SocketKind::Delegate);
        assert_eq!(classify_socket_kind("permission"), SocketKind::Permission);

        assert_eq!(classify_socket_kind("unknown"), SocketKind::Permission);
        assert_eq!(classify_socket_kind(""), SocketKind::Permission);
    }
}

/// socket 侧 delegate 注册竞态闭环的窗口测试（镜像 commands/misc.rs 的
/// `rebind_delegate_run_closes_stop_spawn_window` 形态——注册表级直测，
/// 无需 Dispatcher + UnixStream 整套搭台）。
#[cfg(test)]
mod delegate_run_rebind_tests {
    use super::*;

    /// ① 正常路径：注册占位 → spawn → rebind 原子回填真实句柄（/stop 未到
    /// 时注册条目 abort 命中真实副轮 task——/stop 中断入口语义不变）；
    /// ② 竞态路径：/stop 在注册与 spawn 之间全量 take → rebind 判定
    /// stop_won → 调用方对刚 spawn 的 task 立即补 abort（spawn 前 abort 无
    /// target 的缺口由补中止关闭，副轮不得逃逸跑满预算）。
    #[tokio::test]
    async fn socket_rebind_delegate_run_closes_stop_spawn_window() {
        // —— ① 正常路径（handle_delegate_socket 的注册先行形态）。
        let states = ConvStates::default();
        let rid = next_delegate_run_id();
        // 占位 = pending() 空转 task 的 AbortHandle（handle_delegate_socket
        // 注册先行形态）。
        let placeholder = tokio::spawn(std::future::pending::<()>());
        register_delegate_run(
            &states,
            "c1",
            DelegateRunHandle {
                id: rid,
                abort: placeholder.abort_handle(),
                name: "review".into(),
                started: std::time::Instant::now(),
            },
        )
        .await;
        let real = tokio::spawn(std::future::pending::<()>());
        let stop_won = rebind_delegate_run(&states, "c1", rid, real.abort_handle()).await;
        assert!(!stop_won, "条目在表（/stop 未到）→ 应回填而非补中止");
        placeholder.abort(); // handle_delegate_socket 同款收尸
                             // 注册条目持有的句柄已指向真实 task：模拟 /stop take 后经注册表 abort。
        let handle = {
            let mut map = states.lock().await;
            let cs = map.get_mut("c1").expect("注册后应有状态");
            assert_eq!(cs.delegate_run.len(), 1, "回填为原位替换，不重复注册");
            let h = std::mem::take(&mut cs.delegate_run);
            h.into_iter().next().expect("条目存在")
        };
        assert_eq!(handle.id, rid, "回填命中同一条目（按 id 精确）");
        handle.abort.abort();
        let err = real
            .await
            .expect_err("pending 副轮 task 应被注册表 abort 取消");
        assert!(err.is_cancelled(), "注册条目 abort 应命中回填后的真实 task");
        // 若 rebind 未回填（仍持占位句柄），上述 abort 杀不到 real——real.await
        // 将永挂至测试超时，故本断言即回填生效的证明。

        // —— ② 竞态路径：/stop 在注册与 spawn 之间全量 take → 补中止 spawn 结果。
        let rid2 = next_delegate_run_id();
        let placeholder2 = tokio::spawn(std::future::pending::<()>());
        register_delegate_run(
            &states,
            "c2",
            DelegateRunHandle {
                id: rid2,
                abort: placeholder2.abort_handle(),
                name: "review".into(),
                started: std::time::Instant::now(),
            },
        )
        .await;
        // /stop（session.rs cmd_stop 同款）：全量 take + abort 占位——占位未
        // finished → 命中 → 回执照常收录委托名。
        let taken = {
            let mut map = states.lock().await;
            map.get_mut("c2")
                .map(|cs| std::mem::take(&mut cs.delegate_run))
        }
        .expect("注册后应有状态");
        assert_eq!(taken.len(), 1, "占位条目应被 /stop take");
        assert!(
            !taken[0].abort.is_finished(),
            "占位未真 → /stop abort 命中（回执照常收录委托名）"
        );
        taken[0].abort.abort();
        let spawned_after = tokio::spawn(std::future::pending::<()>());
        let stop_won = rebind_delegate_run(&states, "c2", rid2, spawned_after.abort_handle()).await;
        assert!(stop_won, "条目已被 take → rebind 判定 stop_won");
        spawned_after.abort(); // handle_delegate_socket 的 stop_won 分支补中止
        let err = spawned_after
            .await
            .expect_err("补中止应取消窗口期 spawn 的副轮 task");
        assert!(err.is_cancelled(), "spawn 结果应被立即 abort（语义闭环）");
    }
}

#[cfg(test)]
mod v8_tests {
    /// H1（code-review v8）：mode 闸门纯逻辑——needs_socket() 为假的档位
    /// （Allow/Deny/Off）必须映射到 fixed_reply 的固定答复，Ask/auto-claude
    /// 进入询问链路。连接侧闸门行为由真机校准背书。
    #[test]
    fn mode_gate_matches_fixed_reply() {
        for mode in [
            crate::PermissionMode::Allow,
            crate::PermissionMode::Deny,
            crate::PermissionMode::Off,
        ] {
            assert!(!mode.needs_socket(), "{mode:?} 不应走询问链路");
            let r = crate::mcp::fixed_reply(mode);
            assert_eq!(
                r.allow,
                mode == crate::PermissionMode::Allow,
                "{mode:?} 固定答复方向"
            );
        }
        for mode in [
            crate::PermissionMode::Ask,
            crate::PermissionMode::AutoClaude,
        ] {
            assert!(mode.needs_socket(), "{mode:?} 应走询问链路");
        }
    }
}

/// v1.45：权限 socket 回复行的逐字节形态。
#[cfg(test)]
mod permission_reply_line_tests {
    use super::*;
    use crate::question::{encode_answer_text, AnswerEntry};

    fn reply(allow: bool, message: Option<&str>) -> PermissionReply {
        PermissionReply {
            allow,
            always: false,
            message: message.map(String::from),
            raw_text: None,
            cancelled: false,
            answers: None,
        }
    }

    fn entry(question: &str, header: &str, answers: &[&str]) -> AnswerEntry {
        AnswerEntry {
            question: question.into(),
            header: header.into(),
            answers: answers.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// 不带结构化答案（普通审批 / 自动放行 / 超时 / 取消）：与 v1.44 逐字节一致、
    /// 不出现 answers 键。对照基准 = v1.44 的 `json!` 行原样重算。
    #[test]
    fn permission_reply_line_without_answers_is_byte_identical() {
        fn legacy(allow: bool, message: Option<&str>) -> String {
            serde_json::json!({ "allow": allow, "message": message }).to_string()
        }
        for (allow, message) in [
            (true, None),
            (false, None),
            (false, Some("denied by user reply: n")),
            (true, Some("auto-allowed: tool not in approval_tools")),
            (false, Some("permission ask timed out after 900s")),
            (false, Some("引号\" 反斜杠\\ 换行\n")),
        ] {
            let got = permission_reply_line(&reply(allow, message));
            assert_eq!(
                got,
                legacy(allow, message),
                "allow={allow} message={message:?}"
            );
            assert!(!got.contains("answers"), "{got}");
        }
        assert_eq!(
            permission_reply_line(&reply(true, None)),
            r#"{"allow":true,"message":null}"#
        );
        assert_eq!(
            permission_reply_line(&reply(false, Some("用户选择：先做数据库迁移"))),
            r#"{"allow":false,"message":"用户选择：先做数据库迁移"}"#
        );
    }

    /// 带结构化答案：键序 `allow, message, answers`（answers 恒在末尾），answers
    /// 条目键序 `question, header, answers`、header 为空省略键。
    #[test]
    fn permission_reply_line_with_answers_key_order() {
        let text = encode_answer_text(&[entry("要查哪个环境的日志？", "", &["国服生产（cn）"])]);
        let r = parse_reply(&text);
        assert_eq!(
            permission_reply_line(&r),
            concat!(
                r#"{"allow":false,"message":"用户选择：国服生产（cn）","#,
                r#""answers":[{"question":"要查哪个环境的日志？","answers":["国服生产（cn）"]}]}"#,
            )
        );
        let r = parse_reply(&encode_answer_text(&[
            entry("要查哪个环境的日志？", "环境", &["国服生产（cn）"]),
            entry("跑哪些检查？", "检查项", &["单测", "性能回归"]),
        ]));
        assert_eq!(
            permission_reply_line(&r),
            concat!(
                r#"{"allow":false,"message":"用户选择：环境=国服生产（cn）；检查项=单测、性能回归","#,
                r#""answers":[{"question":"要查哪个环境的日志？","header":"环境","answers":["国服生产（cn）"]},"#,
                r#"{"question":"跑哪些检查？","header":"检查项","answers":["单测","性能回归"]}]}"#,
            )
        );
        // 经 mcp 侧解析后还原为同一份 answers（socket 两侧形状一致）。
        let line = permission_reply_line(&r);
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(
            crate::mcp::parse_socket_reply(&v).answers,
            r.answers,
            "解析失败说明两侧形状不一致: {line}"
        );
    }
}
