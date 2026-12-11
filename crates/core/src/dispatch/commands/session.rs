//! 会话生命周期命令（重置/切换/恢复/压缩/中断）。

use super::*;
use crate::types::UserId;

/// /stop 有界等待的完成轮询间隔（只影响 abort 时点精度，无需事件级精确；
/// 预算本体在 [`TaskBudgets::stop_graceful_wait`]——测试可收窄）。
const STOP_GRACEFUL_POLL: Duration = Duration::from_millis(100);

/// /stop 有界等待（v1.37）：轮询在飞任务的完成标志——等待期内自然结束返回
/// `true`（调用方走既有 Completed 路径）；超时 abort 并返回 `false`（既有
/// Aborted 路径）。**调用方保证仅在 backend 声明 graceful 中断能力
///（[`Backend::supports_graceful_interrupt`]）时调用**——无能力位时等待
/// 纯属白等（interrupt_run 为 no-op）。轮询而非 await join：RoundHandle 只
/// 持有 AbortHandle（JoinHandle 归 run_agent_round 所有），`is_finished` 对
/// 任务正常结束与被中止均为 true，与 cmd_stop 既有完成竞态判定同源。等待
/// 只轮询不取 conv 串行锁（run 在飞持锁，取锁会死等；join 等待本身无锁需求）。
pub(in crate::dispatch) async fn wait_round_finish(
    abort: &tokio::task::AbortHandle,
    wait: Duration,
    poll: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        if abort.is_finished() {
            return true;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            abort.abort();
            return false;
        }
        tokio::time::sleep(poll.min(deadline - now)).await;
    }
}

impl Dispatcher {
    /// /new —— 重置会话（删活动 session + active_name）。
    pub(super) async fn cmd_new(&self, conv: &ConvId, hint: &ReplyHint) {
        // P1-F：取 conv 串行锁，与在飞 agent task 串行（避免并发改 session 损坏状态）。
        let _conv_lock = self.acquire_conv_lock_with_ack(&conv.0, hint, "/new").await;
        let _conv_guard = _conv_lock.lock().await;
        // 删除该 conv 的 session 行（下次新建），失败仅 log。
        if let Err(e) = self.store.delete_session(&conv.0).await {
            warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "delete_session 失败");
        }
        // D-记忆：新会话不继承旧的「始终允许」授权。
        self.router.clear_session_allows(&conv.0).await;
        // 清当前活动命名 → 回到默认未命名 session。
        if let Err(e) = self.store.delete_config(&active_name_key(&conv.0)).await {
            warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "delete_config(active_name) 失败");
        }
        self.reply(
            conv,
            "已重置会话，下一条消息将开启新会话（默认未命名）。",
            hint,
        )
        .await;
    }

    /// /rm <conv> —— 删除会话（v1.41.3，真机需求：peer 误触发的幽灵会话无法
    /// 清理）。删除三处：sessions 行（[`Store::delete_session`]）、outbound_log
    /// 全部行（[`Store::delete_outbound_conv`]，防 history_query 把旧消息带回）、
    /// 平台侧缓存（[`Platform::on_conv_deleted`] 钩子——web 清卡片缓存并推
    /// workspaces 快照，SPA 侧栏以快照收敛）。例外语义：`peer:` 前缀会话同样
    /// 可删，**只删驾驶舱视图与网关记录，不影响窗口侧 claude 实例**（单向删除
    /// ——窗口再次 SendMessage 会以同名会话重新出现，属新会话语义）。
    /// 参数省略 `web:` 前缀自动补全（`/rm s-aa94` = `/rm web:s-aa94`）；
    /// `peer:` / `local:` 前缀透传（与 web 网关 normalize_conv 同规则）。
    /// 该 conv 有进行中的轮次时拒绝（判定同 [`Dispatcher::round_active`]，
    /// 与 /stop 的在飞句柄同源），先 /stop 再删。**不取 conv 串行锁**（与 /stop
    /// 同款纪律：取锁会等轮次自然结束，busy 拒绝就失去意义）。
    pub(super) async fn cmd_rm(&self, conv: &ConvId, hint: &ReplyHint, parts: &[&str]) {
        let Some(raw) = parts.get(1).map(|s| s.trim()).filter(|s| !s.is_empty()) else {
            self.reply(
                conv,
                "用法：/rm <会话名>（删除指定会话；省略 web: 前缀自动补全，\
                 如 /rm s-aa94；peer:/local: 前缀会话直接写全名）",
                hint,
            )
            .await;
            return;
        };
        let target =
            if raw.starts_with("web:") || raw.starts_with("peer:") || raw.starts_with("local:") {
                raw.to_string()
            } else {
                format!("web:{raw}")
            };
        // 活跃轮拒绝：有在飞轮次时删除会与轮末落库竞争（upsert_session 把行
        // 写回来，删除语义失效）——回错误文案 + conv_busy error 帧（web 网关
        // 转 toast，IM 平台 default no-op 由上方文本覆盖）。
        if self.round_active(&target).await {
            self.platform
                .send_error_note(
                    conv,
                    super::CONV_BUSY_CODE,
                    "该会话有进行中的任务，请先 /stop",
                )
                .await;
            self.reply(
                conv,
                &format!("⚠️ 会话 {target} 有进行中的任务，请先 /stop 再删除。"),
                hint,
            )
            .await;
            return;
        }
        // 三处删除的网关侧两处（平台侧缓存在钩子内）。失败不半途而废：
        // sessions 行删除失败直接回错（视图收敛依赖它）；outbound 清理失败
        // 仅 warn（历史重放残留，下次删除可再清，不影响本次视图收敛）。
        if let Err(e) = self.store.delete_session(&target).await {
            warn!(target: "imagent::core", conv = %target, error = %e, "cmd_rm: delete_session 失败");
            self.reply(conv, &format!("⚠️ 删除会话 {target} 失败：{e}"), hint)
                .await;
            return;
        }
        if let Err(e) = self.store.delete_outbound_conv(&target).await {
            warn!(target: "imagent::core", conv = %target, error = %e, "cmd_rm: delete_outbound_conv 失败");
        }
        // 平台侧收尾（web：卡片缓存移除 + 快照推送——SPA 侧栏权威收敛）。
        self.platform.on_conv_deleted(&ConvId(target.clone()));
        // 回执落发起会话；删除目标=发起会话本身时改落 web:default（SPA 常驻
        // 会话，协议头注 DEFAULT_CONV 同源）——落回被删会话会被 SPA text 帧
        // 处理复活成幽灵条目，删除即失效。非 SPA 可见 conv（feishu: 等 IM
        // 会话）自删时回执仍落原会话（IM 无复活问题，静默才是 UX 缺陷）。
        let reply_conv =
            if target == conv.0 && (target.starts_with("web:") || target.starts_with("peer:")) {
                ConvId(super::WEB_DEFAULT_CONV.to_string())
            } else {
                conv.clone()
            };
        self.reply(&reply_conv, &format!("已删除会话 {target}"), hint)
            .await;
    }

    /// /resume [n|id] —— 统一恢复列表（IM 历史 ∪ 本机同项目）+ 接管。
    /// D7：序号缓存按 (conv, sender) 隔离——群聊多用户共用 conv，仅按 conv
    /// 缓存会互相覆盖导致错选；并带 10 分钟过期（RESUME_CACHE_TTL）。
    pub(super) async fn cmd_resume(
        &self,
        conv: &ConvId,
        sender: &UserId,
        hint: &ReplyHint,
        parts: &[&str],
    ) {
        // P4-8/P4-11：统一恢复列表 = IM 历史（📱）∪ 本机同项目会话
        // （💻，仅当前 backend 支持时合并）。用户按序号选择，无需知道
        // session id；选中 💻 即自动接管（写 sessions 表绑定）。
        // P1-F：取 conv 串行锁，与在飞 agent task 串行。
        let _conv_lock = self
            .acquire_conv_lock_with_ack(&conv.0, hint, "/resume")
            .await;
        let _conv_guard = _conv_lock.lock().await;
        let arg = parts.get(1).map(|s| s.trim()).unwrap_or("");

        if arg.is_empty() {
            let list = self.merged_resume_list(&conv.0).await;
            if list.is_empty() {
                self.reply(conv, "暂无可恢复的会话。", hint).await;
                return;
            }
            let current = self.store.get_session(&conv.0).await.ok().flatten();
            let wd = self.resolve_workdir(&conv.0).await;
            // CardKit 视觉改版：/resume 列表改 markdown 表格（| # | 来源 | 时间 | 内容 |）；
            // 飞书卡渲染层按行配对双列 + 来源 tag 胶囊，纯文本降级保留表格文本
            // （列语义仍可读）。单元格内的 `|` 转义防破表。
            let mut table = String::from("| # | 来源 | 时间 | 内容 |\n|---|---|---|---|\n");
            for (i, e) in list.iter().enumerate() {
                let mark = if current
                    .as_ref()
                    .is_some_and(|c| c.session_id == e.session_id)
                {
                    " *（当前）*"
                } else {
                    ""
                };
                // 摘要缺省回退 id 前缀（历史行无首条消息）。
                let desc = if e.first_prompt.is_empty() {
                    format!("{}…", e.session_id.chars().take(16).collect::<String>())
                } else {
                    e.first_prompt.clone()
                };
                let desc = desc.replace('|', "\\|");
                let src = if e.from_local { "💻" } else { "📱" };
                table.push_str(&format!(
                    "| {} | {src} | {} | {desc}{mark} |\n",
                    i + 1,
                    format_rel_ts(e.updated_at)
                ));
            }
            let n_rows = list.len();
            // 缓存本列表：序号选择取缓存（防两次调用间本机会话
            // mtime 变化导致序号错位）。D7：按 (conv, sender) 隔离 + 带时间戳
            //（T18：conv 由 ConvState 表键承载，字段内 key 只剩 sender）。
            self.with_conv(&conv.0, |cs| {
                cs.resume_cache
                    .insert(sender.0.clone(), (Instant::now(), list));
            })
            .await;
            // P6-3：前 9 条各带「接管」按钮（点击 = /resume <n>；卡片按钮数克制，
            // 长列表仍以文本序号为准）。
            let buttons: Vec<CardButton> = (1..=n_rows.min(9))
                .map(|i| CardButton {
                    label: format!("接管 {i}"),
                    command: format!("/resume {i}"),
                    style: if i == 1 {
                        CardButtonStyle::Primary
                    } else {
                        CardButtonStyle::Default
                    },
                })
                .collect();
            self.reply_card(
                conv,
                &format!("⏪ 可恢复会话（当前目录 {}；💻=本机 📱=IM）", wd.display()),
                &table,
                buttons,
                hint,
            )
            .await;
            return;
        }

        // 选择目标：序号 → 取缓存列表（选中即消费，防陈旧序号）；
        // 非 数字 → 按 session_id 在新鲜合并列表里找。
        let target: Option<ResumeEntry> = if let Ok(n) = arg.parse::<usize>() {
            let key = sender.0.clone();
            self.with_conv(&conv.0, move |cs| {
                let expired = cs
                    .resume_cache
                    .get(&key)
                    .is_some_and(|(ts, _)| ts.elapsed() >= RESUME_CACHE_TTL);
                if expired {
                    cs.resume_cache.remove(&key);
                }
                // D7：过期视同未列过表（列表可能已变化，引导重看）。
                // S-16：选中**不再移除**缓存条目——移除会让后续序号整体前移错位
                //（选中 1 后原 2 号变 1 号，连选即错会话）。缓存本就有 TTL（10 分钟）
                // 惰性过期防陈旧；失败路径也无需恢复缓存（条目未动）。
                cs.resume_cache.get(&key).and_then(|(_, l)| {
                    if n >= 1 && n <= l.len() {
                        Some(l[n - 1].clone())
                    } else {
                        None
                    }
                })
            })
            .await
        } else {
            self.merged_resume_list(&conv.0)
                .await
                .into_iter()
                .find(|e| e.session_id == arg)
        };
        let Some(target) = target else {
            let msg = if !arg.is_empty() && arg.chars().all(|c| c.is_ascii_digit()) {
                "序号无效或列表已变化，请先发 /resume 查看最新列表再选。"
            } else {
                "未找到该会话（/resume 查看列表）。"
            };
            self.reply(conv, msg, hint).await;
            return;
        };
        // 跨后端校验（同 /switch P2-A）。
        let current_kind = self.backend.name();
        if target.agent_kind != current_kind {
            self.reply(
                conv,
                &format!(
                    "该会话是 {} 会话，当前后端为 {current_kind}（不互通，无法恢复）",
                    target.agent_kind
                ),
                hint,
            )
            .await;
            return;
        }
        // P5-15：本机会话接管前校验 cwd——目录编码冲突（如
        // `/a/b-c` 与 `/a/b/c` 同码）或候选误扫时，防止把别的
        // 项目的会话接到当前 workdir。cwd 缺失（旧数据/解析不到）
        // 不阻塞，仅记录。
        if target.from_local {
            if let Some(cwd) = target.cwd.as_deref().filter(|s| !s.is_empty()) {
                let wd_now = self.resolve_workdir(&conv.0).await;
                if std::path::Path::new(cwd) != wd_now {
                    warn!(
                        target: "imagent::core",
                        conv_id = %conv.0,
                        session_cwd = %cwd,
                        current_workdir = %wd_now.display(),
                        "本机会话 cwd 与当前 workdir 不符，拒绝接管"
                    );
                    self.reply(
                                        conv,
                                        &format!(
                                            "该会话属于其它目录（{cwd}），当前工作目录是 {}；如确要接管请先 /cd {cwd}",
                                            wd_now.display()
                                        ),
                                        hint,
                                    )
                                    .await;
                    return;
                }
            }
        }
        let now = now_secs();
        let row = SessionRow {
            conv_id: conv.0.clone(),
            // v1.23：接管时把 /resume 列表里的首条摘要带进历史行（💻 本机
            // 会话此前无 IM 历史记录）。
            first_prompt: (!target.first_prompt.is_empty()).then(|| target.first_prompt.clone()),
            session_id: target.session_id.clone(),
            agent_kind: current_kind.to_string(),
            workdir: self
                .resolve_workdir(&conv.0)
                .await
                .to_string_lossy()
                .to_string(),
            name: None,
            created_at: now,
            updated_at: now,
            // 重绑到历史会话：新会话的任务库快照未知，置空走冷启动（转录兜底）。
            task_todos: None,
        };
        if let Err(e) = self.store.upsert_session(&row).await {
            self.reply(conv, &format!("恢复失败：{e}"), hint).await;
            return;
        }
        // 回到未命名（与命名 session 的绑定解耦，同 /switch 语义）。
        let _ = self.store.delete_config(&active_name_key(&conv.0)).await;
        // P0-7：chars 截断——字节切片遇多字节 id 边界 panic。
        let sid_short = target.session_id.chars().take(16).collect::<String>();
        let fork_note = if target.from_local {
            "\n⚠️ 该会话来自电脑端：续接将从此处分叉（不是同步）；若终端仍开着请先退出。"
        } else {
            ""
        };
        // v1.23 review：接管即换会话——session allow-set（「本次会话始终允许」）
        // 不清空会跨会话延续，与 permission.rs「换会话不应继承旧授权」语义
        // 矛盾（与 /new、/stop 硬停同款清理）。
        self.router.clear_session_allows(&conv.0).await;
        self.reply(
            conv,
            &format!("✅ 已接管会话 {sid_short}…（下条消息续接）{fork_note}"),
            hint,
        )
        .await;
    }

    /// /switch <name> —— 切换/新建命名会话（跨后端校验）。
    pub(super) async fn cmd_switch(&self, conv: &ConvId, hint: &ReplyHint, parts: &[&str]) {
        // P1-F：取 conv 串行锁（同 /new）。
        let _conv_lock = self
            .acquire_conv_lock_with_ack(&conv.0, hint, "/switch")
            .await;
        let _conv_guard = _conv_lock.lock().await;
        let name = parts.get(1).map(|s| s.trim()).unwrap_or("");
        if name.is_empty() {
            // S-15：空参给可行动信息——用法 + 现有命名会话列表（可直接照名字切）。
            self.reply(conv, "用法: /switch <name>（列出 / 新建命名会话）", hint)
                .await;
            self.cmd_sessions(conv, hint).await;
            return;
        }
        match self.store.get_named_session(&conv.0, name).await {
            Ok(Some(row)) => {
                // P2-A：校验 agent_kind——不同 backend 的 session_id 不互通，
                // 切到异类 backend 的历史 session 会续接失败。
                let current_kind = self.backend.name();
                if let Some(k) = row.agent_kind.as_deref() {
                    if k != current_kind {
                        self.reply(
                                            conv,
                                            &format!(
                                                "「{name}」是 {k} 会话，当前后端为 {current_kind}（不互通，无法续接）"
                                            ),
                                            hint,
                                        )
                                        .await;
                        return;
                    }
                }
                // 切回历史命名 session：把它写成活动 session（续接用）。
                // A1 接线：store 的 switch_named_session 单事务完成「活动 session
                // 写入 + active_name + 清 compact_summary」，替代此前多次独立
                // autocommit（中间崩溃会留下 active_name 指向旧 session 的不一致）。
                let now = now_secs();
                let sr = SessionRow {
                    conv_id: conv.0.clone(),
                    first_prompt: None,
                    session_id: row.session_id.clone(),
                    agent_kind: row
                        .agent_kind
                        .unwrap_or_else(|| self.backend.name().to_string()),
                    workdir: row
                        .workdir
                        .unwrap_or_else(|| self.default_workdir.to_string_lossy().to_string()),
                    name: Some(name.into()),
                    created_at: row.created_at,
                    updated_at: now,
                    // /switch 重绑：任务库快照随会话换绑置空（冷启动兜底）。
                    task_todos: None,
                };
                if let Err(e) = self
                    .store
                    .switch_named_session(&conv.0, name, Some(&sr))
                    .await
                {
                    warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "switch_named_session 失败");
                }
                let sid_short: String = row.session_id.chars().take(8).collect();
                self.reply(
                    conv,
                    &format!("已切换到「{name}」（session {sid_short}…）"),
                    hint,
                )
                .await;
            }
            Ok(None) => {
                // 新命名 session：清活动 session（下次新建）+ 设 active_name。
                // A1 接线：同一原子 API（activate=None 分支）。
                if let Err(e) = self.store.switch_named_session(&conv.0, name, None).await {
                    warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "switch_named_session 失败");
                }
                self.reply(
                    conv,
                    &format!("已切到新会话「{name}」，下一条消息将开启。"),
                    hint,
                )
                .await;
            }
            Err(e) => {
                warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "get_named_session 失败");
                self.reply(conv, "查询失败，请重试。", hint).await;
            }
        }
    }

    /// /sessions —— 列命名会话。
    pub(super) async fn cmd_sessions(&self, conv: &ConvId, hint: &ReplyHint) {
        match self.store.list_named_sessions(&conv.0).await {
            Ok(rows) if rows.is_empty() => {
                self.reply(conv, "无命名会话（用 /switch <name> 创建）。", hint)
                    .await;
            }
            Ok(rows) => {
                let active = self
                    .store
                    .get_config(&active_name_key(&conv.0))
                    .await
                    .unwrap_or(None)
                    .unwrap_or_default();
                // v1.23 表格化：与 /resume 同形态（时间 + 内容摘要）——此前只有
                // 「名称 + sid 8 位」，信息密度断崖。摘要经 session_history 的
                // first_prompt join（无记录回退 sid 前缀）。
                let hist = self
                    .store
                    .list_session_history(&conv.0, 50)
                    .await
                    .unwrap_or_default();
                let mut table = String::from("| 名称 | 时间 | 内容 |\n|---|---|---|\n");
                for r in &rows {
                    let mark = if r.name == active {
                        " *（当前）*"
                    } else {
                        ""
                    };
                    let desc = hist
                        .iter()
                        .find(|h| h.session_id == r.session_id)
                        .and_then(|h| h.first_prompt.clone())
                        .filter(|p| !p.trim().is_empty())
                        .unwrap_or_else(|| {
                            format!("{}…", r.session_id.chars().take(10).collect::<String>())
                        })
                        .replace('|', "\\|");
                    let sid_short: String = r.session_id.chars().take(6).collect();
                    table.push_str(&format!(
                        "| {}{mark} · `{sid_short}…` | {} | {desc} |\n",
                        r.name,
                        format_rel_ts(r.updated_at)
                    ));
                }
                // v1.24 卡片 UX：前 9 条各带「切换」按钮（与 /resume 的接管
                // 按钮同款配对行布局——手机端双列行替代四列表格）。
                let buttons: Vec<crate::types::CardButton> = rows
                    .iter()
                    .take(9)
                    .map(|r| crate::types::CardButton {
                        label: format!("切换 {}", r.name),
                        command: format!("/switch {}", r.name),
                        style: crate::types::CardButtonStyle::Default,
                    })
                    .collect();
                self.reply_card(conv, "🗂 命名会话", &table, buttons, hint)
                    .await;
            }
            Err(e) => {
                warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "list_named_sessions 失败");
                // S-14：错误分支也要有回执——静默会让用户以为命令没送达。
                self.reply(
                    conv,
                    &format!("⚠️ 查询命名会话失败：{e}（请重试，持续失败可 /doctor 自检）"),
                    hint,
                )
                .await;
            }
        }
    }

    /// /compact —— resume 当前 session 生成摘要并重置（/stop 可中断）。
    pub(super) async fn cmd_compact(&self, conv: &ConvId, hint: &ReplyHint) {
        // P1-F：取 conv 串行锁——/compact 内 resume 当前 session 生成摘要，
        // 须与在飞 agent task 串行（否则并发 resume 同 session 损坏状态）。
        let _conv_lock = self
            .acquire_conv_lock_with_ack(&conv.0, hint, "/compact")
            .await;
        let _conv_guard = _conv_lock.lock().await;
        let existing_sid: Option<SessionId> = match self.store.get_session(&conv.0).await {
            Ok(Some(row)) => Some(SessionId(row.session_id)),
            Ok(None) => None,
            Err(e) => {
                warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    error = %e,
                    "compact: get_session 失败"
                );
                None
            }
        };
        match existing_sid {
            None => {
                self.reply(conv, "当前无活动会话可压缩。", hint).await;
            }
            Some(sid) => match self.compact_session_locked(conv, &sid).await {
                Ok(summary_text) => {
                    // v1.20 卡片化：与自动压缩同款（标题卡 + /stats 快捷键）。
                    let _ = self
                        .platform
                        .send_command_card(
                            conv,
                            "✅ 会话已压缩",
                            &format!("{summary_text}\n\n（新会话将保留此摘要延续上下文）"),
                            &[crate::types::CardButton {
                                label: "📊 查看水位".into(),
                                command: "/status".into(),
                                style: crate::types::CardButtonStyle::Default,
                            }],
                            hint,
                        )
                        .await;
                }
                Err(e) => {
                    self.reply(conv, &e, hint).await;
                }
            },
        }
    }

    /// W2-5：自动 compact——成功轮次的上下文水位（`usage.input_tokens`）达到
    /// `auto_compact_threshold_tokens`（0 = 关闭）且仍有活动会话时，自动走
    /// [`Self::compact_session_locked`]。调用点在 runner 循环（conv 锁已持有，
    /// 与 /compact 同串行域）。压缩轮注册进 running，/stop 可中断。
    pub(super) async fn maybe_auto_compact(&self, conv: &ConvId, hint: &ReplyHint, in_tokens: u64) {
        let threshold = self
            .auto_compact_threshold
            .load(std::sync::atomic::Ordering::Relaxed);
        if threshold == 0 || in_tokens < threshold {
            return;
        }
        // v1.21 review（失败退避）：压缩持续失败时，每个水位超阈的成功轮都会
        // 重试压缩（两张卡 + 一次完整 agent 跑）——失败后 1 小时内不再自动
        // 尝试（水位提示照常，手动 /compact 不受限）。
        const COMPACT_FAIL_BACKOFF_SECS: i64 = 3600;
        {
            let last = self
                .peek_conv(&conv.0, |cs| cs.and_then(|c| c.compact_fail_last))
                .await;
            if let Some(ts) = last {
                if crate::dispatch::now_secs() - ts < COMPACT_FAIL_BACKOFF_SECS {
                    debug!(
                        target: "imagent::core",
                        conv_id = %conv.0,
                        in_tokens,
                        "自动压缩处于失败退避窗口，本轮跳过（可手动 /compact）"
                    );
                    return;
                }
            }
        }
        // 无活动会话（本轮未落库/失败）不压缩。
        let Ok(Some(row)) = self.store.get_session(&conv.0).await else {
            return;
        };
        let sid = SessionId(row.session_id);
        info!(
            target: "imagent::core",
            conv_id = %conv.0,
            in_tokens,
            threshold,
            "上下文水位超阈值，自动压缩（auto_compact）"
        );
        // v1.20 卡片化：压缩通知走命令卡（纯文本平台 trait 降级）。
        // v1.27.0 措辞修正：水位是**会话累计上下文**（最后请求的完整上下文
        // 规模，含历史轮次与缓存命中部分），非本轮新增 token——「本轮上下文
        // 水位」的旧措辞让用户误读为单轮消耗量。
        let _ = self
            .platform
            .send_command_card(
                conv,
                "🧠 正在自动压缩上下文",
                &format!(
                    "会话累计上下文 {in_tokens} tokens（含历史轮次与缓存命中，非本轮新增）已超过阈值 {threshold}，正在生成摘要并重置会话……"
                ),
                &[],
                hint,
            )
            .await;
        match self.compact_session_locked(conv, &sid).await {
            Ok(summary) => {
                // 成功即清退避标记（下次水位超阈恢复自动尝试）。
                self.with_conv(&conv.0, |cs| cs.compact_fail_last = None)
                    .await;
                let _ = self
                    .platform
                    .send_command_card(
                        conv,
                        "✅ 上下文已压缩",
                        &format!("{summary}\n\n（新会话将保留此摘要延续上下文）"),
                        &[crate::types::CardButton {
                            label: "📊 查看水位".into(),
                            command: "/status".into(),
                            style: crate::types::CardButtonStyle::Default,
                        }],
                        hint,
                    )
                    .await;
            }
            Err(e) => {
                warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    error = %e,
                    "自动压缩失败（1 小时内不再自动重试，可手动 /compact）"
                );
                self.with_conv(&conv.0, |cs| {
                    cs.compact_fail_last = Some(crate::dispatch::now_secs())
                })
                .await;
                self.reply(
                    conv,
                    "⚠️ 自动压缩失败（不影响既有会话；1 小时内不再自动重试，可手动 /compact）。",
                    hint,
                )
                .await;
            }
        }
    }

    /// 压缩管道（/compact 与自动压缩共用）：resume `sid` 生成 ≤400 字摘要 →
    /// 存 `compact_summary:<conv>` → 删活动 session + active_name。
    /// **调用方须已持有 conv 串行锁**；摘要生成注册进 running（/stop 可中断，
    /// 中断时 session 保留、摘要不落——下轮可再来）。Err 为用户可读文案。
    async fn compact_session_locked(
        &self,
        conv: &ConvId,
        sid: &SessionId,
    ) -> std::result::Result<String, String> {
        const COMPACT_PROMPT: &str =
            "请用中文简洁总结当前对话的要点、已做决定与未完成事项（不超过 400 字）。";
        // 用 claude resume 当前 session 生成摘要；只取 Final/RunOutcome。
        let (tx, mut rx) = mpsc::channel::<AgentChunk>(32);
        let backend = self.backend.clone();
        let workdir = self.resolve_workdir(&conv.0).await;
        let tools = self.allowed_tools.read().clone();
        let conv_id_compact = conv.0.clone();
        let agent_timeout = self.agent_timeout;
        let sid = sid.clone();
        // v1.38 P1-b：维护轮权限档位——压缩轮恒走 default 引擎（上方 backend
        // 快照），按 default 引擎名现算（与主轮 run 入口同源语义）。
        let perm_mode_compact = self.effective_permission_mode(backend.name());
        let join = tokio::spawn(async move {
            let backend_name = backend.name();
            // v1.38 P1-a：压缩是系统发起的维护轮——ctx 不带会话模型覆盖
            //（model=None = 引擎实例默认），不播种任务面板、无转向。
            // v1.38 P1-b：思考深度同语义不带（effort=None）；permission_mode
            // 按 default 引擎现算组装（codex-app 作 default 时映射 approvalPolicy
            // 与主轮一致，claude 系忽略）。
            let ctx = RoundContext {
                conv_id: &conv_id_compact,
                workdir: &workdir,
                allowed_tools: &tools,
                initial_todos: &[],
                model: None,
                effort: None,
                permission_mode: perm_mode_compact,
                steer: {
                    let (s, r) = mpsc::channel(1);
                    drop(s);
                    r
                },
            };
            // agent_timeout = 0（默认）= 关闭总超时；/stop 仍可中断本任务。
            if agent_timeout.is_zero() {
                return backend.run(ctx, COMPACT_PROMPT, Some(&sid), tx).await;
            }
            match tokio::time::timeout(
                agent_timeout,
                backend.run(ctx, COMPACT_PROMPT, Some(&sid), tx),
            )
            .await
            {
                Ok(res) => res,
                Err(_elapsed) => {
                    METRICS.agent_timeouts.with_label_values(&["total"]).inc();
                    Err(crate::error::CoreError::Backend(
                        backend_name,
                        format!("agent run timed out after {agent_timeout:?}"),
                    ))
                }
            }
        });
        // P5-16：注册进在飞表——/stop 此前中断不了 /compact
        //（长摘要生成只能干等 agent_timeout）。conv 锁由调用方
        // 持有，注册/移除无 ABA（新轮次须先等锁）。/compact 无转向。
        // T11：快照保持空默认——本消费循环只提取 Final，摘要生成的中间
        // chunk 不上面板；/tasks 对压缩轮显示 digest + 时长 + 工具 0 次。
        // T18：在飞句柄活在 ConvState 单表。
        self.with_conv(&conv.0, |cs| {
            cs.running = Some(RoundHandle {
                abort: join.abort_handle(),
                steer: None,
                started: std::time::Instant::now(),
                digest: Some("压缩上下文（/compact）".to_string()),
                snapshot: Arc::new(std::sync::Mutex::new(RoundSnapshot::default())),
            });
        })
        .await;
        let mut summary: Option<String> = None;
        while let Some(chunk) = rx.recv().await {
            if let AgentChunk::Final(t) = chunk {
                summary = Some(t);
            }
        }
        let join_res = join.await;
        // 无论成败，先摘除在飞注册（/stop 已抢先摘除时为 no-op）。
        self.with_conv(&conv.0, |cs| cs.running = None).await;
        let summary_text = match join_res {
            Ok(Ok(o)) => summary.unwrap_or(o.final_text),
            Ok(Err(e)) => {
                warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    error = %e,
                    "compact 摘要生成失败"
                );
                return Err(format!("生成摘要失败：{e}"));
            }
            Err(e) if e.is_cancelled() => {
                // P3（code-review v13）：/stop / 看门狗中断（JoinError::is_cancelled）
                // 不是异常——裸泄 JoinError 会给用户显示 "task 123 was cancelled"。
                // 中断语义：session 保留、摘要未落，可直接重新 /compact。
                warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    "compact 摘要任务被中断（/stop 或超时 abort）"
                );
                return Err("⏹️ 已中断，会话未压缩（可重新 /compact）".to_string());
            }
            Err(e) => {
                warn!(
                    target: "imagent::core",
                    conv_id = %conv.0,
                    error = %e,
                    "compact 摘要任务 panic"
                );
                return Err(format!("摘要任务异常：{e}"));
            }
        };
        // 存摘要 + 重置活动 session + 清 active_name（释放 context）。
        if let Err(e) = self
            .store
            .set_config(&compact_summary_key(&conv.0), &summary_text)
            .await
        {
            warn!(
                target: "imagent::core",
                conv_id = %conv.0,
                error = %e,
                "set_config(compact_summary) 失败"
            );
        }
        if let Err(e) = self.store.delete_session(&conv.0).await {
            warn!(
                target: "imagent::core",
                conv_id = %conv.0,
                error = %e,
                "compact: delete_session 失败"
            );
        }
        if let Err(e) = self.store.delete_config(&active_name_key(&conv.0)).await {
            warn!(
                target: "imagent::core",
                conv_id = %conv.0,
                error = %e,
                "compact: delete_config(active_name) 失败"
            );
        }
        Ok(summary_text)
    }

    /// /stop [all] —— 中断在飞任务（撤 pending 审批）。
    ///
    /// W1-1（steering，对齐 Claude Code 原生 Esc 语义）：缺省**保留排队消息**——
    /// runner 循环在本轮返回后自动取批续跑，即「中断 + 插话转新输入」；运行中
    /// 发的补充/纠正消息不再被丢弃。`/stop all` 为硬停：清空排队与提示（旧语义，
    /// 全停场景）。
    pub(super) async fn cmd_stop(&self, conv: &ConvId, hint: &ReplyHint, parts: &[&str]) {
        // P4-1：中断该 conv 的在飞 agent 任务。**不取 conv 串行锁**——
        // 取了会等到任务自然结束才生效（等价于没停）。
        // 若正等 IM 权限审批：pending 回复通道被 cancel 以 deny 唤醒 →
        // MCP 立即收到 deny（fail-closed），agent 侧不悬挂。
        // P5-第五批：仅当确有 pending 审批才撤询问卡——否则会把该
        // conv 上一次已被正常回答的旧卡误 patch 成「已中断」。
        // D6：去掉前置 has_pending（与 cancel_all 两步锁间隙可能被 route 击穿），
        // 直接 cancel_all 并按其返回的被清列表判断是否需要收敛询问卡。
        let cleared = self.router.cancel_all(&conv.0).await;
        // D-记忆 / P0-6（v1.17）：缺省 /stop 是「中断 + 排队自动续跑」（W1-1
        // steering 语义）——续跑轮常是同一任务的继续，收回「始终允许」会让它
        // 重复弹审批。仅 `/stop all`（硬停、丢队列）时收回授权。
        let hard_early = matches!(
            parts
                .get(1)
                .map(|s| s.trim().to_ascii_lowercase())
                .as_deref(),
            Some("all") | Some("全部")
        );
        if hard_early {
            self.router.clear_session_allows(&conv.0).await;
        }
        if !cleared.is_empty() {
            // P5-16：收敛审批询问本身——把 IM 里滞留的询问卡片 patch 成
            // 「已中断」（纯文本询问平台 no-op）。best-effort。多 pending 并存
            // 后按 conv 全量收敛（终端 ask 与 IM 审批都可能挂着）。
            // B1：能力门——非 ASK 平台跳过（default 亦 no-op）。
            if platform_supports(self.platform.as_ref(), PlatformCaps::ASK, "ask") {
                if let Err(e) = self.platform.cancel_all_permission_asks(conv).await {
                    warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "撤回权限询问失败（不影响中断）");
                }
            }
        }
        let running = self.with_conv(&conv.0, |cs| cs.running.take()).await;
        // v1.58：在飞委托副轮——/stop 同步中止（`/delegate` 命令与 agent 侧
        // `kind=delegate` socket 路径的注册都在此收口）。DelegateApi 无协议
        // 中断通道，对齐无能力位 backend 的**立即 abort** 先例（session 侧
        // v1.37 分流的无能力位分支）：abort → api.run future drop → backend
        // spawn 的 kill_on_drop 杀副子进程。已结束（is_finished）的收尾竞态
        // 条目不 abort——结果由副轮自身路径回传/回包。
        let delegate_runs = self
            .with_conv(&conv.0, |cs| std::mem::take(&mut cs.delegate_run))
            .await;
        let mut d_stopped: Vec<String> = Vec::new();
        for h in &delegate_runs {
            if h.abort.is_finished() {
                continue;
            }
            h.abort.abort();
            d_stopped.push(h.name.clone());
        }
        // 三态：Aborted（真中断）/ Completed（收尾期竞态——join 已结束，abort 无效
        // 却曾谎报「已中断」）/ None（无在飞任务，走标记/排队分支）。
        // Completed 场景：backend.run 已返回、run_agent_round 还在收尾（卡片
        // finalize/落库持 conv 锁），句柄仍在表——此前无条件 abort（no-op）+
        // 回「🛑 已中断」，实际轮次已完整跑完；如实回「已完成」，排队语义
        //（缺省保留自动续跑）不变，用户要丢弃可 /stop all。
        let (aborted, completed) = if let Some(h) = &running {
            if h.abort.is_finished() {
                (false, true)
            } else {
                // v1.37 优雅中断按能力位分流（每轮只 resolve 一次复用结果）：
                // 有实效协议中断的 backend（supports_graceful_interrupt=true，
                // codex-app）先 interrupt_run（对在飞 turn 发 turn/interrupt，
                // turn 回 interrupted 终态后 run 自然返回、已产出文本照常落
                // 库），再对在飞任务有界等待——等待期内自然结束走下方
                // Completed 路径，超时才 abort 兜底。resolve_backend 与 run
                // 入口同源，尊重 per-conv /backend KV 覆盖语义。
                let backend = self.resolve_backend(&conv.0).await;
                if backend.supports_graceful_interrupt() {
                    backend.interrupt_run(conv).await;
                    if wait_round_finish(&h.abort, self.stop_graceful_wait, STOP_GRACEFUL_POLL)
                        .await
                    {
                        (false, true)
                    } else {
                        (true, false)
                    }
                } else {
                    // 无协议中断通道（能力位默认 false，claude-cli 等）：保持
                    // 既有**立即 abort**（等待纯属白等）——v1.36 语义不变。
                    // abort → backend.run future drop → 杀子进程：CLI 后端
                    // kill_on_drop；ACP 后端 cancel 分支 → 杀连接。
                    h.abort.abort();
                    (true, false)
                }
            }
        } else {
            // P0-4（v1.17）：批窗口等待 / take_batch→running.insert 注册间隙
            //（typing、store 查询、转录推导等多段 await）内查无在飞句柄。
            // runner 持 conv 锁贯穿整个循环——try_lock 失败 ⇒ runner 活着但
            // 轮未注册：设停止标记，runner 循环在起跑前拦截本批。
            // v1.58：副轮在飞时同样复查 runner 存活性（副轮与 runner 独立，
            // 用户 /stop 的意图是停一切在飞任务——主轮可能恰在批窗口）。
            let lock = self.acquire_conv_lock(&conv.0).await;
            if lock.try_lock().is_err() {
                self.with_conv(&conv.0, |cs| cs.stop_requested = Some(super::now_secs()))
                    .await;
            }
            (false, false)
        };
        // W1-1：缺省保留排队（runner 自动续跑 = steering）；`/stop all` 清空排队
        // + 排队状态（P10 hint）——硬停语义。S-4（原子）：清空与 hint 清理在
        // 同一临界区（T18：队列与 hint 同在 ConvState 单表）。
        let hard = hard_early;
        let queued = if hard {
            // v1.18 review（排队持久化重做）：按被丢元素的 rowid 精确删行——
            // 整 conv DELETE 会连带删掉并发入队新消息的行。
            let (n, rowids) = {
                let mut states = self.conv_states.lock().await;
                let (n, rowids, emptied) = match states.get_mut(&conv.0) {
                    Some(cs) => {
                        let q = cs.queue.take().unwrap_or_default();
                        cs.queued_hint = None;
                        (
                            q.len(),
                            q.iter()
                                .map(|qm| qm.rowid)
                                .filter(|r| *r > 0)
                                .collect::<Vec<_>>(),
                            cs.is_empty(),
                        )
                    }
                    None => (0, Vec::new(), false),
                };
                if emptied {
                    states.remove(&conv.0);
                }
                (n, rowids)
            };
            if !rowids.is_empty() {
                if let Err(e) = self.store.delete_queued_rows(&rowids).await {
                    warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "硬停清持久化排队失败");
                }
            }
            n
        } else {
            self.peek_conv(&conv.0, |cs| {
                cs.and_then(|c| c.queue.as_ref()).map_or(0, Vec::len)
            })
            .await
        };
        // 真机校准（2026-08）：回执走命令卡（卡片平台渲染卡片，纯文本平台由
        // trait 默认降级文本）——中断时刻本就伴随 ⏹ 终态卡 + 快捷操作卡，夹
        // 一条纯文本 ack 视觉割裂。标题承载结论，正文承载排队语义。
        let (mut title, mut body): (&str, String) = if completed {
            match queued {
                0 => (
                    "✅ 任务刚已完成（未中断）",
                    "本轮在你按停止前已自然结束，结果见上方卡片。".into(),
                ),
                n => (
                    "✅ 任务刚已完成（未中断）",
                    format!("{n} 条消息排队中，将在下一轮处理；要全部丢弃可发 /stop all。"),
                ),
            }
        } else {
            match (aborted, hard, queued) {
                (true, _, 0) => (
                    "🛑 已中断当前任务",
                    "本轮已停止，进行到的进度已保留，下条消息可续接（全新开始可 /new）。".into(),
                ),
                (true, false, n) => (
                    "🛑 已中断当前任务",
                    format!("{n} 条排队消息已保留，将自动转入新一轮；要全部丢弃可发 /stop all。"),
                ),
                (true, true, n) => ("🛑 已中断当前任务", format!("已丢弃 {n} 条排队消息。")),
                (false, _, 0) => ("ℹ️ 当前没有运行中的任务", String::new()),
                (false, false, n) => (
                    "ℹ️ 当前没有运行中的任务",
                    format!("{n} 条消息排队中，将在下一轮处理。"),
                ),
                (false, true, n) => (
                    "ℹ️ 当前没有运行中的任务",
                    format!("已丢弃 {n} 条排队消息。"),
                ),
            }
        };
        // v1.58：副轮停止信息并入回执——主轮在飞/刚完成时正文附加一行；
        // 仅副轮在飞（无主轮可中断）时标题改为「已停止委托副轮」（对齐
        // 「已中断当前任务」口径），排队语义正文保留。
        if !d_stopped.is_empty() {
            let d_note = format!(
                "已停止 {} 个委托副轮（{}）。",
                d_stopped.len(),
                d_stopped.join("、")
            );
            if aborted || completed {
                if !body.is_empty() {
                    body.push(' ');
                }
                body.push_str(&d_note);
            } else {
                title = "🛑 已停止委托副轮";
                body = if body.is_empty() {
                    d_note
                } else {
                    format!("{d_note} {body}")
                };
            }
        }
        if let Err(e) = self
            .platform
            .send_command_card(conv, title, &body, &[], hint)
            .await
        {
            // 卡片失败退回文本（best-effort 回执，不让中断本身报错）。
            warn!(target: "imagent::core", conv_id = %conv.0, error = %e, "中断回执卡片失败，退回文本");
            let text = if body.is_empty() {
                title.to_string()
            } else {
                format!("{title}\n{body}")
            };
            self.reply(conv, &text, hint).await;
        }
    }
}
