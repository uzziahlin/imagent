//! workspace 泵（v1.6 工作空间：store KV 读写 + 校验 + 回帧；v1.8 models 段 / sessions 段 + v1.9 语义标题懒触发 + v1.36 backends 段 + v1.40 asr 能力位）。conv_delete 分支经 [`super::history::handle_conv_delete`] 编排。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use imagent_core::workspace::{
    workdir_key, workspace_key, WorkspaceRecord, WORKDIR_PREFIX, WORKSPACE_PREFIX,
};
use imagent_core::{validate_workdir, Result};
use imagent_store::Store;

use crate::models::{resolve_models, CliSource, ModelsContext};
use crate::titles::{TitleCandidate, TitleGen};
use crate::{
    encode_conv_workdir_frame, encode_workspaces_frame, session_title, InboundAction,
    SessionEntryFrame, WorkspaceEntryFrame, TARGET,
};

use super::history::handle_conv_delete;
use super::shared::{
    enqueue_best_effort, reply_error_frame, CardCache, RoundProbe, WEB_SESSIONS_MAX,
    WORKSPACE_ERROR_CODE, WORKSPACE_NAME_MAX_CHARS,
};

// ---------------------------------------------------------------------------
// workspace 泵（v1.6 工作空间：store KV 读写 + 校验 + 回帧）
// ---------------------------------------------------------------------------

/// workspace 泵主循环：消费 client 转来的工作空间动作（store API 是 async，
/// 在本泵内 await——不阻塞 client 收发循环与 dispatch）。`machine_id` 为
/// 本机身份（出站帧必带，v1.1 语义；与 serve_sync_requests 同款注入）。
/// `models` 为 v1.8 模型目录上下文（backend 句柄 + 官方回退列表）——每次
/// 组快照现读 CLI settings（低频操作可接受，不做缓存）。`backends` 为
/// v1.36 引擎名单（default + extras 保序去重，main 装配处注入的纯字符串
/// 表——快照 backends 段直传，无解析链）。`titles` 为 v1.9
/// 语义标题生成器（快照组装懒触发的共享防重复集，见 [`crate::titles`]）。
/// `asr_enabled` 为 v1.40 语音转写能力位（[`AsrContext::enabled`]——快照
/// `asr` 段数据源，main 装配处注入的纯 bool，无解析链）。`cards` / `probe`
/// 为 v1.41.3 会话删除所需（卡片缓存按 conv 移除 + 活跃轮探测槽位，与
/// WebPlatform 主体共享同一 Arc）。平台 Drop 时经 shutdown token 连动退出。
#[allow(clippy::too_many_arguments)] // 参数已达 12——v1.41.3 注入 cards/probe（先例 new_with_e2e）
pub(crate) async fn serve_workspace_actions(
    mut workspace_rx: mpsc::Receiver<InboundAction>,
    machine_id: String,
    store: Store,
    default_workdir: PathBuf,
    models: ModelsContext,
    backends: Vec<String>,
    titles: TitleGen,
    asr_enabled: bool,
    cards: Arc<Mutex<CardCache>>,
    probe: Arc<Mutex<Option<RoundProbe>>>,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            act = workspace_rx.recv() => {
                let Some(act) = act else {
                    break; // client 退出（platform drop 连动），无后续动作
                };
                // v1.8：每次组装现读 CLI/codex 配置（ccswitch 切供应商 / 改
                // ~/.codex/config.toml 后下一条快照即生效，无需重启/缓存失效）。
                // codex-app 批：按 backend 名分链（claude 系读 settings、
                // codex-app 读 codex config.toml）。
                let cli = crate::models::read_cli_for_backend(models.backend.name());
                handle_workspace_action(
                    &machine_id,
                    &store,
                    &default_workdir,
                    &models,
                    &backends,
                    &cli,
                    &titles,
                    asr_enabled,
                    &cards,
                    &probe,
                    act,
                    &outbound_tx,
                )
                .await;
            }
        }
    }
    debug!(target: TARGET, "workspace 泵退出");
}

/// 处理一条工作空间动作并回帧。规则（协议 v1.6 语义）：
/// - **每帧处理完（无论成败）都回一条 workspaces 全量快照**（SPA 单一数据
///   来源；失败时快照不变 + 前置 error 帧）。
/// - conv_workdir_set 成功时**额外**推一条 conv_workdir 增量帧。
/// - workspace_remove 未命中幂等（store delete 对不存在键即 Ok）。
/// - v1.41.3 conv_delete：活跃轮探测拒绝（conv_busy）或三处删除 + 回执文本
///   （见 [`handle_conv_delete`]），快照收尾两情形共用。
#[allow(clippy::too_many_arguments)] // 参数已达 12——v1.41.3 注入 cards/probe（先例 new_with_e2e）
pub(crate) async fn handle_workspace_action(
    machine: &str,
    store: &Store,
    default_workdir: &Path,
    models: &ModelsContext,
    backends: &[String],
    cli: &CliSource,
    titles: &TitleGen,
    asr_enabled: bool,
    cards: &Arc<Mutex<CardCache>>,
    probe: &Arc<Mutex<Option<RoundProbe>>>,
    act: InboundAction,
    outbound_tx: &mpsc::Sender<String>,
) {
    match act {
        InboundAction::WorkspaceList => {} // 直接回快照（收尾统一发）
        InboundAction::WorkspaceSave { name, path } => {
            if let Err(msg) = validate_workspace_save(&name, &path) {
                reply_workspace_error(machine, outbound_tx, &msg);
            } else {
                // 同名覆盖：写全新记录（lastUsedAt 缺席——刚保存未被用过）。
                let key = workspace_key(name.trim());
                let value = WorkspaceRecord::new(&path).encode();
                if let Err(e) = store.set_config(&key, &value).await {
                    reply_workspace_error(machine, outbound_tx, &format!("保存失败：{e}"));
                } else {
                    info!(target: TARGET, name = %name.trim(), "workspace_save：已保存工作空间");
                }
            }
        }
        InboundAction::WorkspaceRemove { name } => {
            // 未命中幂等：delete_config 对不存在键返回 Ok，不报错。
            if let Err(e) = store.delete_config(&workspace_key(&name)).await {
                reply_workspace_error(machine, outbound_tx, &format!("删除失败：{e}"));
            }
        }
        InboundAction::ConvWorkdirSet { conv, path } => {
            if let Err(msg) = validate_workdir_str(&path) {
                reply_workspace_error(machine, outbound_tx, &msg);
            } else {
                // 与 /cd 同键（workdir:<conv>）——终端与网页互通的关键。
                match store.set_config(&workdir_key(&conv), &path).await {
                    Err(e) => {
                        reply_workspace_error(machine, outbound_tx, &format!("保存失败：{e}"))
                    }
                    Ok(()) => {
                        bump_workspace_last_used(store, &path).await;
                        // 额外增量帧（先增量后快照——快照是 SPA 单一来源，放最后）。
                        match encode_conv_workdir_frame(machine, &conv, &path) {
                            Ok(json) => enqueue_best_effort(outbound_tx, json),
                            Err(e) => warn!(
                                target: TARGET,
                                conv = %conv,
                                error = %e,
                                "conv_workdir 增量帧序列化失败（快照兜底）"
                            ),
                        }
                    }
                }
            }
        }
        InboundAction::ConvDelete { conv } => {
            handle_conv_delete(machine, store, cards, probe, &conv, outbound_tx).await
        }
        // client 只转发上述五个变体进 workspace channel，其余分支不可达
        //（防御性忽略，不 panic——通道元素类型复用 InboundAction）。
        other => {
            debug!(target: TARGET, act = ?other, "workspace 泵收到非工作空间动作，忽略")
        }
    }
    // 每帧收尾：全量快照（无论成败）。
    match build_workspaces_frame(
        machine,
        store,
        default_workdir,
        models,
        backends,
        cli,
        titles,
        asr_enabled,
    )
    .await
    {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, error = %e, "workspaces 快照帧序列化失败"),
    }
}

/// workspaces 全量快照组帧：default = 配置 default_workdir；workspaces =
/// 全部命名空间（name 稳定序）；convs = 全部已知 conv 的当前 workdir
///（含 local: 会话）；sessions = `web:` 会话历史段（v1.7，见
/// [`collect_session_entries`]）；models = 模型目录段（**按 backend 分链**：
/// claude 链 = CLI 映射优先 + [`ModelsContext::official`].claude 回退；codex-app
/// 链 = 实时 list_models（[`ModelsContext::list_models`]，经 `spawn_blocking`
/// 调——实现侧自 spawn 临时 app-server，秒级阻塞不占 reactor worker，panic/
/// 失败回空静默落下层）→ codex config catalog → official.codex。current =
/// backend.model()——引擎实例默认（v1.38 会话级 /model 覆盖不进此快照，以
/// IM /model 回显为准）；空 options 组帧出口整段缺席）；asr = v1.40 语音
/// 转写能力位（true 序列化字面 `"asr":true`，false 整段缺席）。
/// best-effort：单段 list 失败 → warn + 该段空，快照照发（SPA 单一数据来源，
/// 宁可缺段不可断流）。
#[allow(clippy::too_many_arguments)] // 参数已达 8——v1.40 注入 asr_enabled（先例 new_with_e2e）
pub(crate) async fn build_workspaces_frame(
    machine: &str,
    store: &Store,
    default_workdir: &Path,
    models: &ModelsContext,
    backends: &[String],
    cli: &CliSource,
    titles: &TitleGen,
    asr_enabled: bool,
) -> Result<String> {
    let mut entries: Vec<WorkspaceEntryFrame> = Vec::new();
    match store.list_config(WORKSPACE_PREFIX).await {
        Ok(rows) => {
            for (k, v) in rows {
                let Some(name) = k.strip_prefix(WORKSPACE_PREFIX) else {
                    continue;
                };
                // 旧值（裸路径）与 v1.6 JSON 值统一 decode；损坏值跳过。
                if let Some(rec) = WorkspaceRecord::decode(&v) {
                    entries.push(WorkspaceEntryFrame {
                        name: name.to_string(),
                        path: rec.path,
                        last_used_at: rec.last_used_at,
                    });
                }
            }
        }
        Err(e) => warn!(target: TARGET, error = %e, "workspaces 快照：列出工作空间失败（段空）"),
    }
    let mut convs: BTreeMap<String, String> = BTreeMap::new();
    match store.list_config(WORKDIR_PREFIX).await {
        Ok(rows) => {
            for (k, v) in rows {
                if let Some(conv) = k.strip_prefix(WORKDIR_PREFIX) {
                    // workdir KV 值恒为裸路径（/cd 与本泵同形态写入）。
                    convs.insert(conv.to_string(), v);
                }
            }
        }
        Err(e) => {
            warn!(target: TARGET, error = %e, "workspaces 快照：列出 conv workdir 失败（段空）")
        }
    }
    entries.sort_by(|a, b| a.name.cmp(&b.name)); // 契约：按 name 稳定序
    let sessions = collect_session_entries(store, titles).await;
    // models 段：按 backend 分链汇聚（调用方现读注入，见
    // serve_workspace_actions）+ backend.model()（/model 热设值）；空 options
    // 整段缺席。
    let models_frame = match cli {
        // claude 链（含 exec codex 行为冻结：旧单列表消费者，不动）。
        CliSource::Claude(c) => resolve_models(c, &models.official.claude, models.backend.model()),
        // codex-app 链：实时 list_models（spawn_blocking 隔离秒级 app-server
        // 往返）→ codex config catalog → official.codex；实时空/panic 回空
        // 静默落下层。
        CliSource::Codex(c) => {
            let live = match &models.list_models {
                Some(f) => {
                    let f = f.clone();
                    tokio::task::spawn_blocking(move || f())
                        .await
                        .unwrap_or_default()
                }
                None => Vec::new(),
            };
            crate::models::resolve_codex_models(
                &live,
                c,
                &models.official.codex,
                models.backend.model(),
            )
        }
    };
    encode_workspaces_frame(
        machine,
        &default_workdir.to_string_lossy(),
        entries,
        convs,
        sessions,
        Some(models_frame),
        // v1.36 backends 段：引擎名单直传（无 IO、无解析链——注册表在进程
        // 生命周期内静态）；current = 首位 default。空名单 → None（整段
        // 缺席；encode 出口再兜底一次空 options，同 models 段模式）。
        (!backends.is_empty()).then(|| crate::BackendsFrame {
            current: backends[0].clone(),
            options: backends.to_vec(),
        }),
        // v1.40 asr 段：能力位直传（构造期 AsrContext::enabled() 的纯 bool，
        // 无 IO）——true 序列化字面 "asr":true，false 整段缺席。
        asr_enabled,
    )
}

/// v1.7 sessions 段数据源（契约 B）+ v1.9 语义标题懒触发点：store sessions
/// 表 `web:` 前缀行，按 updated_at 降序，上限 [`WEB_SESSIONS_MAX`]（50）。
/// title 三档：SessionRow.name（手动名）> sessions.title 语义标题（v1.9，
/// 独列单查——core 共享的 SessionRow 形状不扩散本列）> 该 conv 最近一条
/// session_history 的 first_prompt 摘要（主表无此列，无语义标题时补查
/// `list_session_history(conv, 1)`）。store 无「跨 conv 列 sessions」现成
/// API：`list_session_convs` 全枚举 + 逐 conv `get_session` 后排序截 50。
/// best-effort：读失败 → warn + 跳过（或整段空），快照其余部分照发。
///
/// v1.9 懒触发：组装中对「无手动名、无语义 title 且 first_prompt 非空」的
/// conv 记为候选（快照序新→旧），收尾交 [`TitleGen::spawn_lazy`]——每快照
/// 至多 3 个**最旧**候选 spawn headless CLI 生成，成功写库后**下一条**快照
/// 自然带出新 title（SPA 打开面板/切会话都会拉快照，多次快照逐批收敛）。
pub(crate) async fn collect_session_entries(
    store: &Store,
    titles: &TitleGen,
) -> Vec<SessionEntryFrame> {
    let convs = match store.list_session_convs().await {
        Ok(convs) => convs,
        Err(e) => {
            warn!(target: TARGET, error = %e, "workspaces 快照：列出会话失败（sessions 段空）");
            return Vec::new();
        }
    };
    let mut rows = Vec::new();
    for conv in convs {
        if !conv.starts_with("web:") {
            continue; // 仅本平台会话（ilink:/local: 等不进 SPA 驾驶舱列表）
        }
        match store.get_session(&conv).await {
            Ok(Some(row)) => rows.push(row),
            // list 与 get 之间被 /new 删除（或副表轮转），跳过。
            Ok(None) => {}
            Err(e) => warn!(target: TARGET, conv = %conv, error = %e, "读取会话行失败（跳过）"),
        }
    }
    // updated_at 降序；同秒并列按 conv_id 升序钉稳定序（帧字节可复现）。
    rows.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| a.conv_id.cmp(&b.conv_id))
    });
    rows.truncate(WEB_SESSIONS_MAX);
    let mut entries = Vec::with_capacity(rows.len());
    let mut candidates: Vec<TitleCandidate> = Vec::new();
    for row in rows {
        let has_manual_name = row.name.as_deref().is_some_and(|n| !n.trim().is_empty());
        // 语义标题独立单查（手动名会话显示不走此档，免查）。
        let semantic_title = if has_manual_name {
            None
        } else {
            match store.get_session_title(&row.conv_id).await {
                Ok(t) => t,
                Err(e) => {
                    warn!(target: TARGET, conv = %row.conv_id, error = %e, "读取语义标题失败（视为无）");
                    None
                }
            }
        };
        // first_prompt 摘要：仅当手动名与语义标题皆无才查（显示兜底 + 生成种子）。
        let first_prompt = if has_manual_name || semantic_title.is_some() {
            None
        } else {
            match store.list_session_history(&row.conv_id, 1).await {
                Ok(h) => h.into_iter().next().and_then(|r| r.first_prompt),
                Err(e) => {
                    warn!(
                        target: TARGET,
                        conv = %row.conv_id,
                        error = %e,
                        "读取会话 first_prompt 失败（title 回退空串）"
                    );
                    None
                }
            }
        };
        // v1.9 懒触发候选：无语义 title 且 first_prompt 非空（手动名会话
        // first_prompt 恒 None，天然排除——语义标题对显示无增益）。
        if semantic_title.is_none() {
            if let Some(prompt) = first_prompt.as_deref().filter(|p| !p.trim().is_empty()) {
                candidates.push(TitleCandidate {
                    conv: row.conv_id.clone(),
                    first_prompt: prompt.to_string(),
                    workdir: PathBuf::from(&row.workdir),
                });
            }
        }
        entries.push(SessionEntryFrame {
            id: row.conv_id.clone(),
            title: session_title(
                row.name.as_deref(),
                semantic_title.as_deref(),
                first_prompt.as_deref(),
            ),
            updated_at: u64::try_from(row.updated_at).unwrap_or(0),
        });
    }
    titles.spawn_lazy(&candidates);
    entries
}

/// conv_workdir_set 的 path 校验链（与 /cd 同链）：绝对路径 + is_dir +
/// [`validate_workdir`] 过宽目录拒绝——三者由 validate_workdir 一体覆盖
///（其内部先验绝对/存在再黑名单），错误文案即人话中文。
pub(crate) fn validate_workdir_str(path: &str) -> std::result::Result<(), String> {
    validate_workdir(Path::new(path))
}

/// workspace_save 校验：name trim 后 1..=32 char 非空；path 走
/// [`validate_workdir_str`] 同链。Err(中文原因) → error 帧 message。
pub(crate) fn validate_workspace_save(name: &str, path: &str) -> std::result::Result<(), String> {
    let chars = name.trim().chars().count();
    if chars == 0 {
        return Err("名称不能为空（trim 后 1~32 字符）".into());
    }
    if chars > WORKSPACE_NAME_MAX_CHARS {
        return Err(format!(
            "名称最长 {WORKSPACE_NAME_MAX_CHARS} 字符（当前 {chars}）"
        ));
    }
    validate_workdir_str(path)
}

/// conv_workdir_set 命中某空间 path 时 bump 其 lastUsedAt（best-effort：
/// 读写失败仅 warn——时间戳只影响 SPA「最近用过」排序，不影响功能）。
pub(crate) async fn bump_workspace_last_used(store: &Store, path: &str) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let rows = match store.list_config(WORKSPACE_PREFIX).await {
        Ok(rows) => rows,
        Err(e) => {
            warn!(target: TARGET, error = %e, "bump lastUsedAt：列出工作空间失败（跳过）");
            return;
        }
    };
    for (k, v) in rows {
        let Some(name) = k.strip_prefix(WORKSPACE_PREFIX) else {
            continue;
        };
        let Some(rec) = WorkspaceRecord::decode(&v) else {
            continue;
        };
        if rec.path == path {
            let bumped = WorkspaceRecord {
                last_used_at: Some(now),
                ..rec
            };
            if let Err(e) = store
                .set_config(&workspace_key(name), &bumped.encode())
                .await
            {
                warn!(target: TARGET, name, error = %e, "bump lastUsedAt 写回失败（忽略）");
            }
        }
    }
}

/// 工作空间 error 帧（code=workspace_invalid，复用既有 error 帧形态；
/// machine 为本机身份，v1.1 出站帧必带）。
pub(crate) fn reply_workspace_error(
    machine: &str,
    outbound_tx: &mpsc::Sender<String>,
    message: &str,
) {
    reply_error_frame(machine, outbound_tx, WORKSPACE_ERROR_CODE, message);
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::models::CliModels;
    use crate::platform::tests::{
        disabled_titles, empty_models, run_action, run_action_with, seed_session, test_store,
        valid_dir, TestBackend, TEST_MACHINE,
    };
    use std::time::Duration;

    // ---- v1.6 工作空间动作处理（handle_workspace_action 直测：store + 出站
    // channel 注入，不经网络；端到端路径见 tests/web_loopback.rs——含
    // on_workdir_changed 的 /cd 通知路径，帧在真实 relay 的浏览器端观测）----

    /// v1.8 models 段组装（任务验收项）：官方回退（无 CLI 映射 → options =
    /// official.claude 列表、target null、current = backend.model()）；CLI 映射
    /// 优先（只出有映射的别名、target = 映射值、cliDefault 原样）；空 official
    /// 且无映射 → 整段缺席（旧形态字节不变）。
    #[tokio::test]
    async fn workspace_snapshot_models_section() {
        let store = test_store().await;
        let default = valid_dir();

        // 官方回退 + current。
        let ctx = ModelsContext {
            backend: Arc::new(TestBackend(Some("glm-4.6".into()))),
            official: imagent_core::OfficialModels {
                claude: vec!["sonnet".into(), "opus".into(), "haiku".into()],
                codex: vec![],
            },
            list_models: None,
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &[],
            &CliSource::Claude(CliModels::default()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert_eq!(snap["machine"], TEST_MACHINE, "快照帧带本机 machine");
        let models = &snap["models"];
        assert_eq!(models["current"], "glm-4.6", "current = backend.model()");
        assert_eq!(models["cliDefault"], serde_json::Value::Null);
        let opts = models["options"].as_array().unwrap();
        assert_eq!(opts.len(), 3, "官方回退三件套：{opts:?}");
        assert_eq!(opts[0]["label"], "sonnet");
        assert!(
            opts.iter().all(|o| o["target"].is_null()),
            "官方回退 target 恒 null：{opts:?}"
        );

        // CLI 映射优先（2/3 子集；opus 无映射不出）+ cliDefault。
        let cli = CliModels {
            cli_default: Some("glm-4.6".into()),
            aliases: [
                ("sonnet".to_string(), "glm-4.6".to_string()),
                ("haiku".to_string(), "glm-4.5-air".to_string()),
            ]
            .into_iter()
            .collect(),
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &[],
            &CliSource::Claude(cli),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        let opts = snap["models"]["options"].as_array().unwrap();
        assert_eq!(
            opts.iter()
                .map(|o| (o["label"].as_str().unwrap(), o["target"].as_str().unwrap()))
                .collect::<Vec<_>>(),
            vec![("sonnet", "glm-4.6"), ("haiku", "glm-4.5-air")],
            "仅有映射的别名（opus 不出），展示序 sonnet→haiku"
        );
        assert_eq!(snap["models"]["cliDefault"], "glm-4.6");

        // 空 official 且无映射 → 整段缺席（旧形态字节不变）。
        let frames = run_action(&store, &default, InboundAction::WorkspaceList).await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert!(
            snap.get("models").is_none(),
            "空 options 整段缺席（契约）：{snap}"
        );
    }

    /// codex-app 链 models 段组装（codex-app 批验收项）：实时 list_models 闭包
    ///（经 build_workspaces_frame 的 spawn_blocking 通路）非空短路——options
    /// label=target=id；cliDefault 取 codex config 快照（与 options 来源解耦）；
    /// 实时空 → official.codex 接管（target null）。
    #[tokio::test]
    async fn workspace_snapshot_models_section_codex_app() {
        let store = test_store().await;
        let default = valid_dir();

        // 第①层：实时闭包非空 → 整表接管（target=Some(id)）。
        let ctx = ModelsContext {
            backend: Arc::new(TestBackend(Some("glm-5.1".into()))),
            official: imagent_core::OfficialModels {
                claude: vec![],
                codex: vec!["gpt-5-codex".into()],
            },
            list_models: Some(Arc::new(|| vec!["glm-5.1".into(), "gpt-5.3".into()])),
        };
        let codex = crate::models::CodexModels {
            cli_default: Some("gpt-5-codex".into()),
            catalog: vec!["gpt-5-codex".into()],
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &[],
            &CliSource::Codex(codex.clone()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        let models = &snap["models"];
        assert_eq!(models["current"], "glm-5.1", "current = backend.model()");
        assert_eq!(
            models["cliDefault"], "gpt-5-codex",
            "cliDefault 取 codex config"
        );
        let opts = models["options"].as_array().unwrap();
        assert_eq!(
            opts.iter()
                .map(|o| (o["label"].as_str().unwrap(), o["target"].as_str().unwrap()))
                .collect::<Vec<_>>(),
            vec![("glm-5.1", "glm-5.1"), ("gpt-5.3", "gpt-5.3")],
            "实时层短路（catalog 不出），label=target=id：{opts:?}"
        );

        // 第①层空回（失败降级形态）→ official.codex 接管，target null。
        let ctx_empty = ModelsContext {
            backend: Arc::new(TestBackend(None)),
            official: imagent_core::OfficialModels {
                claude: vec![],
                codex: vec!["gpt-5-codex".into(), "gpt-5.1-codex-mini".into()],
            },
            list_models: Some(Arc::new(Vec::new)),
        };
        let codex_empty = crate::models::CodexModels::default();
        let frames = run_action_with(
            &store,
            &default,
            &ctx_empty,
            &[],
            &CliSource::Codex(codex_empty),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        let opts = snap["models"]["options"].as_array().unwrap();
        assert_eq!(opts.len(), 2, "实时空 → 官方层接管：{opts:?}");
        assert!(
            opts.iter().all(|o| o["target"].is_null()),
            "官方层 target 恒 null：{opts:?}"
        );
    }

    /// v1.36 backends 段组装（任务验收项）：装配注入引擎名单后快照带
    /// `backends{current, options[]}`——current 恒 = 首位 default（未设
    /// `backend:<conv>` KV 的会话实际引擎），options 保序全名单；空名单 →
    /// 整段缺席（旧形态字节不变）。与 models 段同帧并存互不干扰（两段
    /// 数据源解耦：models 走 CLI/官方链，backends 纯名单直传）。
    #[tokio::test]
    async fn workspace_snapshot_backends_section() {
        let store = test_store().await;
        let default = valid_dir();

        // 注入名单：default 在首位 + extras 保序（main 装配形态）。
        let names = ["claude-cli".to_string(), "codex-app".to_string()];
        let frames = run_action_with(
            &store,
            &default,
            &empty_models(),
            &names,
            &CliSource::Claude(CliModels::default()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert_eq!(snap["machine"], TEST_MACHINE, "快照帧带本机 machine");
        let backends = &snap["backends"];
        assert_eq!(backends["current"], "claude-cli", "current = 首位 default");
        assert_eq!(
            backends["options"].as_array().map(Vec::len),
            Some(2),
            "options = 全注册表名单"
        );
        assert_eq!(backends["options"][0], "claude-cli");
        assert_eq!(backends["options"][1], "codex-app");

        // 与 models 段并存：两段各自独立成形（官方回退非空 + 名单非空）。
        let ctx = ModelsContext {
            backend: Arc::new(TestBackend(Some("glm-4.6".into()))),
            official: imagent_core::OfficialModels {
                claude: vec!["sonnet".into()],
                codex: vec![],
            },
            list_models: None,
        };
        let frames = run_action_with(
            &store,
            &default,
            &ctx,
            &names,
            &CliSource::Claude(CliModels::default()),
            InboundAction::WorkspaceList,
        )
        .await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert_eq!(
            snap["models"]["current"], "glm-4.6",
            "models 段不受名单影响"
        );
        assert_eq!(
            snap["backends"]["current"], "claude-cli",
            "backends 段独立成形"
        );

        // 空名单 → 整段缺席（未注入名单的装配形态，既有网关零感知）。
        let frames = run_action(&store, &default, InboundAction::WorkspaceList).await;
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert!(
            snap.get("backends").is_none(),
            "空名单整段缺席（契约）：{snap}"
        );
    }

    /// conv_workdir_set 校验链（任务说明验收项）：非绝对路径 / 目录不存在 /
    /// 过宽目录（/、home 根）→ error 帧 code=workspace_invalid 且
    /// `workdir:<conv>` 未写入 + 照常回快照（快照不变）。
    #[tokio::test]
    async fn conv_workdir_set_validation_chain_rejects() {
        let store = test_store().await;
        let default = valid_dir();
        let home = std::env::var("HOME").expect("测试环境应有 HOME");
        for bad in ["relative/x", "/definitely/not/exist/dir", "/", &home] {
            let frames = run_action(
                &store,
                &default,
                InboundAction::ConvWorkdirSet {
                    conv: "web:work".into(),
                    path: bad.to_string(),
                },
            )
            .await;
            let err = frames
                .iter()
                .find(|f| f["type"] == "error")
                .unwrap_or_else(|| panic!("{bad} 应回 error 帧：{frames:?}"));
            assert_eq!(err["code"], WORKSPACE_ERROR_CODE, "{bad}：{err}");
            assert_eq!(
                err["machine"], TEST_MACHINE,
                "{bad}：error 帧带本机 machine"
            );
            assert!(
                err["message"].as_str().is_some_and(|m| !m.is_empty()),
                "message 须为非空人话：{err}"
            );
            // 快照照常回（SPA 单一数据来源），但 workdir KV 未写入。
            assert!(
                frames.iter().any(|f| f["type"] == "workspaces"),
                "{bad} 失败也应回快照：{frames:?}"
            );
            assert!(
                store
                    .get_config(&workdir_key("web:work"))
                    .await
                    .unwrap()
                    .is_none(),
                "{bad} 不得写入 workdir:<conv>"
            );
            // conv_workdir 增量帧不出现（校验失败）。
            assert!(
                !frames.iter().any(|f| f["type"] == "conv_workdir"),
                "{bad} 校验失败不得推增量帧"
            );
        }
    }

    /// conv_workdir_set 成功链（任务说明验收项）：写 `workdir:<conv>`（与
    /// /cd 同键）；命中空间 path 时 bump lastUsedAt；额外推 conv_workdir
    /// 增量帧 + workspaces 快照（快照含 local: conv、含 legacy 裸路径值的
    /// 兼容读）。
    #[tokio::test]
    async fn conv_workdir_set_success_writes_bumps_and_replies() {
        let store = test_store().await;
        let default = valid_dir();
        let dir = valid_dir();
        // 种子：一个新格式空间（path 命中 dir，无 lastUsedAt）+ 一个旧格式
        // 裸路径空间（存量部署兼容读）+ 一条 local: conv 的 workdir（/cd 写）。
        store
            .set_config(
                &workspace_key("proj"),
                &WorkspaceRecord::new(dir.to_string_lossy()).encode(),
            )
            .await
            .unwrap();
        store
            .set_config(&workspace_key("legacy"), "/tmp/imagent-legacy-ws")
            .await
            .unwrap();
        store
            .set_config(&workdir_key("local:work"), "/tmp/imagent-local-ws")
            .await
            .unwrap();

        let frames = run_action(
            &store,
            &default,
            InboundAction::ConvWorkdirSet {
                conv: "local:work".into(),
                path: dir.to_string_lossy().into_owned(),
            },
        )
        .await;

        // KV：与 /cd 同键写入。
        assert_eq!(
            store
                .get_config(&workdir_key("local:work"))
                .await
                .unwrap()
                .as_deref(),
            Some(dir.to_string_lossy().as_ref()),
            "写 workdir:<conv>（裸路径，与 /cd 同形态）"
        );
        // bump：proj 的 lastUsedAt 出现。
        let bumped = WorkspaceRecord::decode(
            &store
                .get_config(&workspace_key("proj"))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert!(bumped.last_used_at.is_some(), "命中空间 path 须 bump");
        // 出站：增量帧 + 快照（均带 machine，v1.1 出站帧必带——SPA 按其
        // 归属机器）。
        let delta = frames.iter().find(|f| f["type"] == "conv_workdir").unwrap();
        assert_eq!(delta["convId"], "local:work");
        assert_eq!(delta["machine"], TEST_MACHINE, "增量帧带本机 machine");
        assert_eq!(delta["workdir"], dir.to_string_lossy().as_ref());
        let snap = frames.iter().find(|f| f["type"] == "workspaces").unwrap();
        assert_eq!(snap["machine"], TEST_MACHINE, "快照帧带本机 machine");
        assert_eq!(snap["default"], default.to_string_lossy().as_ref());
        // 快照 workspaces：name 稳定序 + legacy 兼容读（裸路径 + lastUsedAt 缺席）。
        let ws = snap["workspaces"].as_array().unwrap();
        assert_eq!(ws.len(), 2);
        assert_eq!(ws[0]["name"], "legacy", "name 稳定序（legacy < proj）");
        assert!(
            ws[0].get("lastUsedAt").is_none(),
            "旧值读出 lastUsedAt 缺席"
        );
        assert_eq!(ws[0]["path"], "/tmp/imagent-legacy-ws");
        assert_eq!(ws[1]["name"], "proj");
        assert!(ws[1]["lastUsedAt"].is_u64(), "bump 后快照携带 lastUsedAt");
        // 快照 convs：含 local: 会话。
        assert_eq!(snap["convs"]["local:work"], dir.to_string_lossy().as_ref());
    }

    /// workspace_save / remove / list：非法 name（空白/超长）与非法 path →
    /// error 帧；合法保存落库新 JSON 格式；remove 未命中幂等（仅快照，无
    /// error）；list 仅回快照。每帧必有快照。
    #[tokio::test]
    async fn workspace_save_remove_list_flow() {
        let store = test_store().await;
        let default = valid_dir();
        let dir = valid_dir();

        // 非法 name：空白 / 超 32 char。
        for bad_name in ["   ", &"x".repeat(33)] {
            let frames = run_action(
                &store,
                &default,
                InboundAction::WorkspaceSave {
                    name: bad_name.to_string(),
                    path: dir.to_string_lossy().into_owned(),
                },
            )
            .await;
            let err = frames.iter().find(|f| f["type"] == "error").unwrap();
            assert_eq!(err["code"], WORKSPACE_ERROR_CODE);
            assert!(
                store
                    .list_config(WORKSPACE_PREFIX)
                    .await
                    .unwrap()
                    .is_empty(),
                "非法 name 不得落库"
            );
        }

        // 合法保存（trim 生效：` proj ` → `proj`）。
        let frames = run_action(
            &store,
            &default,
            InboundAction::WorkspaceSave {
                name: " proj ".into(),
                path: dir.to_string_lossy().into_owned(),
            },
        )
        .await;
        assert!(
            !frames.iter().any(|f| f["type"] == "error"),
            "合法保存不应有 error：{frames:?}"
        );
        let raw = store
            .get_config(&workspace_key("proj"))
            .await
            .unwrap()
            .unwrap();
        let rec = WorkspaceRecord::decode(&raw).unwrap();
        assert_eq!(rec.path, dir.to_string_lossy().as_ref());
        assert_eq!(rec.last_used_at, None, "刚保存 lastUsedAt 缺席");
        assert!(
            frames.iter().any(|f| f["type"] == "workspaces"),
            "每帧回快照"
        );

        // remove：命中删除；再次 remove（未命中）幂等——只回快照无 error。
        let frames = run_action(
            &store,
            &default,
            InboundAction::WorkspaceRemove {
                name: "proj".into(),
            },
        )
        .await;
        assert!(!frames.iter().any(|f| f["type"] == "error"));
        assert!(store
            .get_config(&workspace_key("proj"))
            .await
            .unwrap()
            .is_none());
        let frames = run_action(
            &store,
            &default,
            InboundAction::WorkspaceRemove {
                name: "proj".into(),
            },
        )
        .await;
        assert!(
            !frames.iter().any(|f| f["type"] == "error"),
            "未命中 remove 幂等：{frames:?}"
        );
        assert!(frames.iter().any(|f| f["type"] == "workspaces"));

        // list：空表也回快照（default + 空集合）。
        let frames = run_action(&store, &default, InboundAction::WorkspaceList).await;
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0]["type"], "workspaces");
        assert_eq!(frames[0]["workspaces"].as_array().unwrap().len(), 0);
    }

    /// 快照 asr 能力位（任务验收项）：AsrContext 可用（bin+model 皆配置）→
    /// 快照带 `"asr":true`；未配置 → 整段缺席（既有快照形态字节不变）。
    #[tokio::test]
    async fn workspace_snapshot_asr_flag() {
        let store = test_store().await;
        let default = valid_dir();
        let run = |asr_enabled: bool| {
            let store = store.clone();
            let default = default.clone();
            async move {
                let (tx, mut rx) = mpsc::channel::<String>(32);
                handle_workspace_action(
                    TEST_MACHINE,
                    &store,
                    &default,
                    &empty_models(),
                    &[],
                    &CliSource::Claude(CliModels::default()),
                    &disabled_titles(&store),
                    asr_enabled,
                    // v1.41.3：asr 位测试不涉删除——空缓存 + 无探针槽位。
                    &Arc::new(Mutex::new(CardCache::default())),
                    &Arc::new(Mutex::new(None)),
                    InboundAction::WorkspaceList,
                    &tx,
                )
                .await;
                let mut out = Vec::new();
                while let Ok(json) = rx.try_recv() {
                    out.push(serde_json::from_str::<serde_json::Value>(&json).unwrap());
                }
                out
            }
        };
        // 已配置：快照带 asr:true。
        let frames = run(true).await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert_eq!(snap["asr"], true, "已配置 → asr:true：{snap}");

        // 未配置：整段缺席（既有形态）。
        let frames = run(false).await;
        let snap = frames
            .iter()
            .find(|f| f["type"] == "workspaces")
            .unwrap_or_else(|| panic!("应回快照：{frames:?}"));
        assert!(snap.get("asr").is_none(), "未配置 → asr 整段缺席：{snap}");
    }

    // ---- v1.7 sessions 段数据源（collect_session_entries 直测：真实 store，
    // upsert_session 同表写入主表+历史副表）----

    /// sessions 段数据源（任务验收项）：仅 `web:` 前缀；按 updated_at 降序
    /// （单调不增）；title 手动名优先 / first_prompt 摘要（历史副表最近行）
    /// 按码点截 24 / 皆无 → 空串。
    #[tokio::test]
    async fn collect_session_entries_filters_sorts_and_titles() {
        let store = test_store().await;
        let titles = disabled_titles(&store);
        // 非 web 会话：不进段。
        seed_session(&store, "ilink:u1", None, Some("不该出现")).await;
        seed_session(&store, "local:work", None, Some("也不该出现")).await;
        // web 会话：手动名 / 长 first_prompt（>24 中文）/ 两者皆无。
        seed_session(&store, "web:alpha", Some("手动名"), None).await;
        seed_session(
            &store,
            "web:beta",
            None,
            Some("这是一段超过二十四个字符长度的会话首条消息摘要样例文本"),
        )
        .await;
        seed_session(&store, "web:gamma", None, None).await;

        let entries = collect_session_entries(&store, &titles).await;
        let ids: Vec<&str> = entries.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(ids.len(), 3, "仅 web: 前缀：{ids:?}");
        assert!(ids.iter().all(|i| i.starts_with("web:")));
        // 降序（同秒并列按 conv_id 升序——alpha < beta < gamma）。
        assert_eq!(ids, vec!["web:alpha", "web:beta", "web:gamma"]);
        for w in entries.windows(2) {
            assert!(
                w[0].updated_at >= w[1].updated_at,
                "updated_at 降序：{entries:?}"
            );
        }
        let title_of = |id: &str| {
            entries
                .iter()
                .find(|e| e.id == id)
                .unwrap_or_else(|| panic!("{id} 缺席：{entries:?}"))
                .title
                .clone()
        };
        assert_eq!(title_of("web:alpha"), "手动名", "手动名优先");
        assert_eq!(
            title_of("web:beta"),
            "这是一段超过二十四个字符长度的会话首条消息摘要样",
            "first_prompt 摘要按码点截 24（中文）"
        );
        assert_eq!(title_of("web:gamma"), "", "无手动名无 first_prompt → 空串");
        assert!(
            entries.iter().all(|e| e.updated_at > 0),
            "updatedAt 为 unix 秒"
        );
    }

    /// sessions 段上限 50（契约）：种 52 条 web: 会话 → 恰 50 条。
    #[tokio::test]
    async fn collect_session_entries_caps_at_50() {
        let store = test_store().await;
        let titles = disabled_titles(&store);
        for i in 0..(WEB_SESSIONS_MAX + 2) {
            seed_session(&store, &format!("web:s{i:02}"), None, Some("首条")).await;
        }
        let entries = collect_session_entries(&store, &titles).await;
        assert_eq!(entries.len(), WEB_SESSIONS_MAX, "上限 50（52 条种子）");
        for w in entries.windows(2) {
            assert!(w[0].updated_at >= w[1].updated_at, "截断前已按降序排");
        }
    }

    /// v1.9 title 三档优先级（任务验收项）：手动名 > 语义标题
    ///（sessions.title 列）> first_prompt 摘要；语义标题已生成后不再查
    /// first_prompt（显示档位已定）。
    #[tokio::test]
    async fn collect_session_entries_title_priority_manual_semantic_prompt() {
        let store = test_store().await;
        let titles = disabled_titles(&store);
        // 手动名 + 语义标题 + first_prompt 三者齐备：手动名胜出。
        seed_session(&store, "web:p1", Some("手动名"), Some("首条摘要")).await;
        store.set_session_title("web:p1", "语义标题").await.unwrap();
        // 语义标题 + first_prompt：语义标题胜出。
        seed_session(&store, "web:p2", None, Some("首条摘要")).await;
        store.set_session_title("web:p2", "语义标题").await.unwrap();
        // 仅 first_prompt：机械摘要兜底（v1.7 行为不变）。
        seed_session(&store, "web:p3", None, Some("首条摘要")).await;

        let entries = collect_session_entries(&store, &titles).await;
        let title_of = |id: &str| {
            entries
                .iter()
                .find(|e| e.id == id)
                .unwrap_or_else(|| panic!("{id} 缺席：{entries:?}"))
                .title
                .clone()
        };
        assert_eq!(title_of("web:p1"), "手动名", "手动名 > 语义标题");
        assert_eq!(
            title_of("web:p2"),
            "语义标题",
            "语义标题 > first_prompt 摘要"
        );
        assert_eq!(title_of("web:p3"), "首条摘要", "first_prompt 摘要兜底");
    }

    /// v1.9 懒触发集成（任务验收项）：快照组装对「无手动名、无语义 title、
    /// first_prompt 非空」的 conv 逐批生成——假执行器记录调用，验证每快照
    /// 至多 3 个（防风暴）、手动名/已有语义标题/无 first_prompt 的 conv 不
    /// 触发、成功写库后下一条快照 title 升级为语义标题。「最旧优先」的精确
    /// 排序断言见 titles.rs 单测（此处种子同秒 upsert，秒界跨越会让「最旧」
    /// 组成抖动，故只钉批大小与收敛性）。
    #[tokio::test]
    async fn collect_session_entries_lazy_triggers_title_generation() {
        let store = test_store().await;
        // 5 个候选 + 三个不触发样本。
        for i in 1..=5 {
            seed_session(
                &store,
                &format!("web:t{i}"),
                None,
                Some(&format!("任务{i}的首条消息")),
            )
            .await;
        }
        seed_session(&store, "web:named", Some("手动名"), Some("不该触发的首条")).await; // 手动名：免生成
        seed_session(&store, "web:done", None, Some("已生成的首条")).await;
        store
            .set_session_title("web:done", "已有语义标题")
            .await
            .unwrap(); // 已有：免生成
        seed_session(&store, "web:empty", None, None).await; // 无 first_prompt：免生成

        // 记录型假执行器：按 prompt 末行（first_prompt 原文）回可辨认的标题。
        let calls: std::sync::Arc<Mutex<Vec<String>>> = std::sync::Arc::new(Mutex::new(Vec::new()));
        let rec = calls.clone();
        let runner = std::sync::Arc::new(move |argv: Vec<String>, _cwd: PathBuf| {
            let rec = rec.clone();
            let fut: futures::future::BoxFuture<'static, std::result::Result<String, String>> =
                Box::pin(async move {
                    let body = argv[2].lines().last().unwrap_or_default().to_string();
                    rec.lock().unwrap().push(body.clone());
                    // 从「任务N的…」提取 N 回标题（假「语义标题」）。
                    let n = body.chars().find_map(|c| c.to_digit(10)).unwrap_or(0);
                    Ok(format!("语义标题{n}"))
                });
            fut
        });
        let titles = TitleGen::with_runner(store.clone(), runner, Duration::from_secs(2));

        // 轮询：等待 5 个候选中恰 `want` 个已写语义标题。
        async fn wait_titled(store: &Store, want: usize) {
            for _ in 0..250 {
                let mut n = 0;
                for i in 1..=5 {
                    if store
                        .get_session_title(&format!("web:t{i}"))
                        .await
                        .unwrap()
                        .is_some()
                    {
                        n += 1;
                    }
                }
                if n >= want {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("等待 {want} 个语义标题写库超时（5s）");
        }

        // 第一条快照：5 个候选只 spawn 3 个（防风暴），且不含三个不触发样本。
        collect_session_entries(&store, &titles).await;
        wait_titled(&store, 3).await;
        let prompts = calls.lock().unwrap().clone();
        assert_eq!(
            prompts.len(),
            3,
            "每快照至多 3 个，手动名/已有语义标题/无首条的不触发：{prompts:?}"
        );
        assert!(
            prompts
                .iter()
                .all(|p| p.starts_with("任务") && p.ends_with("的首条消息")),
            "全部为候选 conv 的 first_prompt：{prompts:?}"
        );

        // 第二条快照：已生成的 3 个 title 升级为语义标题（网关权威，SPA merge
        // 靠快照带出），并补齐剩余 2 个候选。先定格库内 title 快照（第二批
        // spawn 发生在 collect 内，collect 后写入会造成比较竞态）。
        let mut db_titles: Vec<Option<String>> = Vec::new();
        for i in 1..=5 {
            db_titles.push(store.get_session_title(&format!("web:t{i}")).await.unwrap());
        }
        let entries = collect_session_entries(&store, &titles).await;
        let title_of = |entries: &[SessionEntryFrame], id: &str| {
            entries
                .iter()
                .find(|e| e.id == id)
                .unwrap_or_else(|| panic!("{id} 缺席：{entries:?}"))
                .title
                .clone()
        };
        for (i, expected) in db_titles.iter().enumerate() {
            let id = format!("web:t{}", i + 1);
            match expected {
                Some(t) => assert_eq!(title_of(&entries, &id), *t, "已生成的快照 title = 语义标题"),
                None => assert_eq!(
                    title_of(&entries, &id),
                    format!("任务{}的首条消息", i + 1),
                    "未及生成的仍是机械摘要"
                ),
            }
        }
        assert_eq!(
            title_of(&entries, "web:done"),
            "已有语义标题",
            "已有语义标题直读"
        );
        assert_eq!(title_of(&entries, "web:named"), "手动名", "手动名不受影响");
        wait_titled(&store, 5).await;
        assert_eq!(
            calls.lock().unwrap().len(),
            5,
            "第二条快照补齐剩余 2 个候选"
        );

        // 第三条快照：全部升级，不再有新 spawn（防重复）。
        let entries = collect_session_entries(&store, &titles).await;
        for i in 1..=5 {
            assert_eq!(
                title_of(&entries, &format!("web:t{i}")),
                format!("语义标题{i}"),
                "全部收敛为语义标题"
            );
        }
        assert_eq!(calls.lock().unwrap().len(), 5, "已生成/已登记的不再触发");
    }
}
