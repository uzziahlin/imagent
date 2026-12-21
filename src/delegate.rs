//! 委托编排装配（v1.31）：`[[delegate]]` 条目 → 副后端实例表 →
//! [`imagent_core::DelegateApi`] 实现，注入 Dispatcher（`set_delegate`）。
//!
//! core 只定契约（依赖倒置——backend crate 依赖 core，构造副后端只能在 bin
//! 侧），本模块是唯一的装配点：`ops::apply_delegates`（启动）与 SIGHUP 共用
//! [`apply`]，整体重建委托表（one-shot 后端无长驻资源，重建即热改语义）。
//!
//! 安全设计（MVP）：
//! - **副 claude = Off 档 + legacy mcp 通道 + 空 RuntimeOpts**：无审批接线
//!   （headless claude 对未批工具直接拒绝——真机校准语义，即副轮的「危险操作
//!   拒绝」）；`-p <prompt>` 单发不建 ControlIo，副子进程不碰共享的
//!   permission.sock；不注入 extra_mcp / bitable / delegates——副 claude 看不到
//!   delegate_run（防递归委托）与主轮的用户工具面（隔离默认，文档声明）。
//! - **预算 = min(调用方期望, 条目上限)**：agent 只能调低不能放大。
//! - **全局并发闸**：同时在飞副轮上限 4（agent 并行 fan-out 防护，与 core 的
//!   max_concurrent_rounds 主轮护栏同量级取舍）。
//! - **输出截断**：头尾窗 24k chars——claude 工具结果载荷有限，超长整体丢弃
//!   会丢结论，头尾保窗 + 截断标记。

use std::collections::BTreeMap;
use std::sync::Arc;

use imagent_core::metrics::METRICS;
use imagent_core::{Backend, Config, DelegateApi, DelegateDesc, DelegateRequest, RoundContext};

/// 全局并发闸：同时在飞的副轮上限（等待期间不影响其它委托名——按先来先得）。
const DELEGATE_MAX_CONCURRENT: usize = 4;

/// v14 P2-9：命令路径排队兜底上限（秒）——绑定 core 的
/// [`imagent_core::DELEGATE_SOCK_HARD_BUDGET_SECS`]（= 条目预算上限 3600 +
/// 回执余量 120，v14 P1-7 三常量派生，定义区含三处消费契约）。此前为本地
/// 3720 手抄「同值镜像」（core config 模块对 bin 私有无法引用）；lib.rs
/// re-export 三常量后改为派生常量引用——const 到 const 的编译期引用即天然
/// 单事实源（core 侧改动直接传导此处，无需同步核对，亦无需额外断言）。
const DELEGATE_QUEUE_WAIT_SECS: u64 = imagent_core::DELEGATE_SOCK_HARD_BUDGET_SECS;

/// 副轮输出回传上限（Unicode chars）与头/尾保窗。
const OUTPUT_MAX_CHARS: usize = 24_000;
const OUTPUT_HEAD_CHARS: usize = 18_000;
const OUTPUT_TAIL_CHARS: usize = 6_000;

/// 单个委托的运行目标（config 条目的装配产物）。
struct DelegateTarget {
    backend: Arc<dyn Backend>,
    /// 副后端类型名（describe 展示）。
    agent: String,
    allowed_tools: Vec<String>,
    timeout_secs: u64,
}

/// `DelegateApi` 的主进程实现：名 → 目标路由 + one-shot run + 预算/并发/截断。
pub struct MainDelegateRunner {
    /// BTreeMap：describe 输出按名稳定排序（HashMap 遍历序随机，工具描述/命令
    /// 列表不该每次抖动）。
    targets: BTreeMap<String, DelegateTarget>,
    workdir: std::path::PathBuf,
    gate: Arc<tokio::sync::Semaphore>,
    /// v14 P2-9：排队兜底上限（build 装配自 [`DELEGATE_QUEUE_WAIT_SECS`]）。
    /// 独立字段便于测试注入短值实测超时路径——3720s 不能真等。
    queue_wait: std::time::Duration,
}

impl MainDelegateRunner {
    /// 从 config 构建委托表。条目 agent 值域已过 config 校验
    /// （codex/gemini/claude-cli）；此处防御性兜底——未知值记 error 跳过
    ///（而非 panic：单条坏配置不该带走整个启动）。
    fn build(config: &Config, sandbox_plan: &imagent_core::SandboxPlan) -> Self {
        let sandbox_effective = match sandbox_plan {
            imagent_core::SandboxPlan::Off => None,
            p => Some(p.clone()),
        };
        let targets = config
            .delegates
            .iter()
            .filter_map(|entry| {
                match build_target(
                    entry,
                    sandbox_effective.clone(),
                    config.agent_sandbox_extra_write.clone(),
                ) {
                    Ok(t) => Some((entry.name.clone(), t)),
                    Err(e) => {
                        tracing::error!(
                            target: "imagent::delegate",
                            delegate = %entry.name,
                            agent = %entry.agent,
                            error = %e,
                            "委托条目装配失败，跳过（config 校验应已拦截，属防御兜底）"
                        );
                        None
                    }
                }
            })
            .collect();
        Self {
            targets,
            workdir: config.default_workdir.clone(),
            gate: Arc::new(tokio::sync::Semaphore::new(DELEGATE_MAX_CONCURRENT)),
            queue_wait: std::time::Duration::from_secs(DELEGATE_QUEUE_WAIT_SECS),
        }
    }
}

/// 单条目 → 副后端实例。三系 one-shot 后端的隔离缺省见模块文档。
/// `sandbox`（v1.32）：仅 claude 系副后端注入（codex/gemini 原生沙箱不叠加）。
fn build_target(
    entry: &imagent_core::DelegateEntry,
    sandbox: Option<imagent_core::SandboxPlan>,
    sandbox_extra_write: Vec<std::path::PathBuf>,
) -> anyhow::Result<DelegateTarget> {
    let backend: Arc<dyn Backend> = match entry.agent.as_str() {
        "codex" => {
            let b = imagent_codex::CodexBackend::new();
            b.set_model(entry.model.clone());
            Arc::new(b)
        }
        "gemini" => {
            let b = imagent_gemini::GeminiBackend::new();
            b.set_model(entry.model.clone());
            Arc::new(b)
        }
        "claude-cli" => {
            // Off 档 + legacy mcp 通道（`-p <prompt>` 单发）：无审批接线（headless
            // claude 对未批工具直接拒绝）、不建 ControlIo（不碰共享 permission.sock）、
            // RuntimeOpts 保持 default（无用户 MCP / bitable / delegates——防递归）。
            let b = imagent_claude::ClaudeBackend::with_permission_mode(
                imagent_core::PermissionMode::Off,
            );
            b.set_permission_channel("mcp");
            b.set_model(entry.model.clone());
            // v1.32：与主后端同款沙箱（mcp 通道 + 空 RuntimeOpts 下 Off 档无
            // mcp json 例外需求——profile 例外段对不存在的路径无害）。
            b.set_sandbox(sandbox, sandbox_extra_write);
            Arc::new(b)
        }
        other => {
            return Err(anyhow::anyhow!(
                "未知副后端 {other:?}（可用 codex | gemini | claude-cli）"
            ));
        }
    };
    Ok(DelegateTarget {
        backend,
        agent: entry.agent.clone(),
        allowed_tools: entry.allowed_tools.clone(),
        timeout_secs: entry.timeout_secs,
    })
}

/// 头尾窗截断：超长输出保留头部 + 尾部（结论通常在尾部），中段标记省略量。
fn truncate_output(text: &str) -> String {
    let total = text.chars().count();
    if total <= OUTPUT_MAX_CHARS {
        return text.to_string();
    }
    let head: String = text.chars().take(OUTPUT_HEAD_CHARS).collect();
    let tail: String = text
        .chars()
        .skip(total.saturating_sub(OUTPUT_TAIL_CHARS))
        .collect();
    format!(
        "{head}\n\n…[输出超长，中段截断约 {} 字符]…\n\n{tail}",
        total - OUTPUT_HEAD_CHARS - OUTPUT_TAIL_CHARS
    )
}

#[async_trait::async_trait]
impl DelegateApi for MainDelegateRunner {
    async fn run(&self, req: &DelegateRequest) -> std::result::Result<String, String> {
        let Some(target) = self.targets.get(&req.name) else {
            let names: Vec<&str> = self.targets.keys().map(String::as_str).collect();
            return Err(format!(
                "未配置的委托名 {:?}（可用：{}）",
                req.name,
                names.join(" | ")
            ));
        };
        // 生效预算 = min(调用方期望, 条目上限)——缺省用条目值；agent 只能调低。
        let budget_secs = req
            .timeout_secs
            .unwrap_or(target.timeout_secs)
            .min(target.timeout_secs);
        let budget = std::time::Duration::from_secs(budget_secs);

        // 并发闸：acquire 带排队兜底上限（v14 P2-9）。此前 acquire 无限期等待
        // ——闸位上限 4、满预算副轮在飞时第 5 条委托无限排队且零兜底（运行
        // 预算计时起点在过闸后，排队段不受任何预算约束，旧注释「预算超时兜底
        // 防永挂」并不成立——一并更正）。兜底上限 = queue_wait（build 装配自
        // DELEGATE_QUEUE_WAIT_SECS，引用 core 的
        // imagent_core::DELEGATE_SOCK_HARD_BUDGET_SECS，单事实源见常量注释）：
        // 单轮预算 ≤3600s 且闸位 ≤4，正常排队必在此值
        // 内轮到（并发释放，非串行累加）；超限属异常积压（副轮失控不释放闸
        // 位），回错误回执防永挂，超时 drop 掉的等待不占队列位。排队超时 =
        // 副轮
        // 未启动，不计 calls/errors——口径与未配置名 / 闸关闭早退一致（见下方
        // 布点注释）；文案与已启动副轮的「运行超时」（下方 Err(_) 分支）显式
        // 区分。socket 消费方（mcp.rs）读等待封顶同为 3720s——排队兜底耗满属
        // 异常积压（正常 4×3600 并发必先释放），该极端下回执输给客户端读等待
        // 竞速可接受；/delegate 命令路径无此约束。
        let permit = tokio::time::timeout(self.queue_wait, self.gate.acquire())
            .await
            .map_err(|_| {
                format!(
                    "委托 {:?} 排队超时（并发闸等待超 {DELEGATE_QUEUE_WAIT_SECS}s，\
                     副轮未启动）——在飞副轮长期占满闸位，可稍后重试或 /stop 中断在飞副轮",
                    req.name
                )
            })?
            .map_err(|_| "委托并发闸已关闭（主进程退出中）".to_string())?;

        // —— 三态布点（启动）：过闸即计 calls（含后续超时/失败/空输出的全量
        // 已启动副轮，作失败率分母）；未配置名与并发闸关闭的早退不计 calls 也
        // 不计 errors（口径：delegate_errors / delegate_calls = 已启动副轮的
        // 失败占比）。计时起点同点——排队等待不计入 duration。
        let start = std::time::Instant::now();
        METRICS.delegate_calls.inc();

        tracing::info!(
            target: "imagent::delegate",
            delegate = %req.name,
            agent = %target.agent,
            budget_secs = budget_secs,
            "委托副轮开始"
        );

        // chunks 消费：run() 返回前持续排空防背压阻塞；Text 累积作兜底
        //（RunOutcome.final_text 为空的非正常终止路径仍有部分输出可回）。
        let (chunks_tx, mut chunks_rx) = tokio::sync::mpsc::channel(64);
        let texts = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let drain_texts = texts.clone();
        let drain = tokio::spawn(async move {
            while let Some(chunk) = chunks_rx.recv().await {
                if let imagent_core::AgentChunk::Text(t) = chunk {
                    drain_texts
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(t);
                }
            }
        });
        // steer 通道立即丢 sender：副轮不接受运行中转向（一次性语义）。
        let (_steer_tx, steer_rx) = tokio::sync::mpsc::channel::<String>(1);
        drop(_steer_tx);

        let run_fut = target.backend.run(
            // v1.38 P1-a：环境参数收敛为 RoundContext（任务种子为空、模型覆盖
            // None = 副后端实例默认、无转向——副轮隔离语义不变）。
            RoundContext {
                // conv_id 仅用于后端内日志/MCP 标注；副后端 Off 档不挂审批，
                // 不会经它路由任何 IM 消息（见模块文档的隔离设计）。
                conv_id: "delegate",
                workdir: &self.workdir,
                allowed_tools: &target.allowed_tools,
                initial_todos: &[],
                model: None,
                // v1.38 P1-b：effort/permission_mode 与上注同语义——副轮隔离，
                // Off 档为实况（codex-app 作副后端时映射 never，不挂审批）。
                effort: None,
                permission_mode: imagent_core::PermissionMode::Off,
                steer: steer_rx,
            },
            &req.prompt,
            None,
            chunks_tx,
        );
        let outcome = tokio::time::timeout(budget, run_fut).await;
        // run 结束（或超时被 drop）→ chunks_tx 已释放 → drain 自然收尾。
        let _ = drain.await;
        drop(permit);

        let res = match outcome {
            Ok(Ok(o)) => {
                // usage 入账（主轮 record_run_usage 同款布点形态）：token/cost
                // 按实际执行引擎（backend.name()）维度累计；空输出的失败轮
                // token 已消耗，同样入账。
                if let Some(u) = o.usage.as_ref() {
                    let backend = target.backend.name();
                    METRICS
                        .token_usage
                        .with_label_values(&[backend, "input"])
                        .inc_by(u.input_tokens);
                    METRICS
                        .token_usage
                        .with_label_values(&[backend, "output"])
                        .inc_by(u.output_tokens);
                    if let Some(c) = u.cached_tokens {
                        METRICS
                            .token_usage
                            .with_label_values(&[backend, "cached"])
                            .inc_by(c);
                    }
                    if let Some(cost) = u.total_cost_usd {
                        METRICS.cost_usd.with_label_values(&[backend]).inc_by(cost);
                    }
                }
                let text = if o.final_text.is_empty() {
                    texts.lock().unwrap_or_else(|e| e.into_inner()).join("\n\n")
                } else {
                    o.final_text
                };
                if text.trim().is_empty() {
                    Err(format!(
                        "委托 {:?} 副轮无输出（{} 非正常终止；检查该后端 CLI 是否安装/登录）",
                        req.name, target.agent
                    ))
                } else {
                    let prefix = if o.terminal {
                        String::new()
                    } else {
                        "⚠️ 副轮非正常终止，以下为已收到的部分输出：\n\n".to_string()
                    };
                    let bg_suffix = match o.background_incomplete {
                        Some(issue) => format!("\n\n⚠️ {}", issue.user_notice()),
                        None => String::new(),
                    };
                    if let Some(issue) = o.background_incomplete {
                        tracing::warn!(
                            target: "imagent::delegate",
                            delegate = %req.name,
                            agent = %target.agent,
                            terminal = o.terminal,
                            bg_issue = issue.as_str(),
                            chars = text.chars().count(),
                            "委托副轮主回复完成，但后台任务未完成或状态未确认"
                        );
                    } else {
                        tracing::info!(
                            target: "imagent::delegate",
                            delegate = %req.name,
                            agent = %target.agent,
                            terminal = o.terminal,
                            chars = text.chars().count(),
                            "委托副轮完成"
                        );
                    }
                    Ok(format!("{prefix}{}{bg_suffix}", truncate_output(&text)))
                }
            }
            Ok(Err(e)) => Err(format!("委托 {:?} 副轮运行失败：{e}", req.name)),
            Err(_) => Err(format!(
                "委托 {:?} 运行超时（>{budget_secs}s，副进程已中止）——可调大 \
                 [[delegate]] 的 timeout_secs 或拆小子任务",
                req.name
            )),
        };
        // —— 三态布点（结束/失败，单点）：duration 于收尾观察（成功或失败均
        // 计，起点为过闸启动——超时路径时长恒为预算值，如实入分布）；errors
        // 汇聚所有已启动副轮的 Err 出口（运行失败/预算超时/空输出），全函数
        // 仅此一处，对齐 card_patch_fail 唯一出口纪律。
        METRICS
            .delegate_duration
            .observe(start.elapsed().as_secs_f64());
        if res.is_err() {
            METRICS.delegate_errors.inc();
        }
        res
    }

    fn describe(&self) -> Vec<DelegateDesc> {
        self.targets
            .iter()
            .map(|(name, t)| DelegateDesc {
                name: name.clone(),
                agent: t.agent.clone(),
                tools: if imagent_core::backend_common::tools_unrestricted(&t.allowed_tools) {
                    "全量".to_string()
                } else {
                    t.allowed_tools.join(",")
                },
            })
            .collect()
    }
}

/// 启动 / SIGHUP 共用的装配入口：重建委托表注入 Dispatcher。
/// 空表 = 显式置 None（SIGHUP 删光条目的语义——后续调用回「未配置」）。
/// `[[delegate]]` 非空而主后端非 claude-cli 时 warn（delegate_run 工具面只随
/// claude-cli 的 mcp 配置挂载；`/delegate` 命令仍可用——路由不依赖主后端）。
/// `sandbox_plan`（v1.32）：claude 副后端与主后端同注一份（Off 自然裸跑）。
pub(crate) fn apply(
    dispatcher: &imagent_core::Dispatcher,
    config: &Config,
    sandbox_plan: &imagent_core::SandboxPlan,
) {
    if config.delegates.is_empty() {
        dispatcher.set_delegate(None);
        return;
    }
    if config.agent != "claude-cli" {
        tracing::warn!(
            target: "imagent::delegate",
            agent = %config.agent,
            "[[delegate]] 已配置但主后端非 claude-cli：delegate_run MCP 工具不挂载 \
             （仅 claude-cli）；/delegate 命令仍可用"
        );
    }
    let runner = MainDelegateRunner::build(config, sandbox_plan);
    let descs = runner.describe();
    dispatcher.set_delegate(Some(Arc::new(runner)));
    tracing::info!(
        target: "imagent::delegate",
        delegates = ?descs.iter().map(|d| format!("{}({})", d.name, d.agent)).collect::<Vec<_>>(),
        "委托编排已启用（claude-cli agent 获得 delegate_run 工具；/delegate 命令可用）"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 布点单测触碰全局 registry 计数，断言用差量——触碰计数的测试（含既有
    /// bg_incomplete 用例）串行化防互相穿插污染差量窗口。
    static METRICS_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// 截断头尾窗：短文原样；超长保头尾 + 标记中段省略量。
    #[test]
    fn truncate_output_head_tail_window() {
        let short = "hello".repeat(100);
        assert_eq!(truncate_output(&short), short, "短文不截断");

        let long = format!(
            "{}{}{}",
            "a".repeat(OUTPUT_HEAD_CHARS),
            "M".repeat(6_000),
            "z".repeat(OUTPUT_TAIL_CHARS + 500)
        );
        let out = truncate_output(&long);
        assert!(out.contains("输出超长"), "应带截断标记");
        assert!(out.starts_with(&"a".repeat(100)), "头部保窗");
        assert!(out.ends_with(&"z".repeat(100)), "尾部保窗");
        // 头 18k + 尾 6k = 24k 上限内 + 标记行。
        assert!(out.chars().count() < OUTPUT_MAX_CHARS + 200);
    }

    /// 空表 build 出的 runner：run 回未配置（带空名单文案）、describe 为空。
    #[tokio::test]
    async fn empty_runner_reports_unconfigured() {
        let r = MainDelegateRunner::build(&test_config(""), &imagent_core::SandboxPlan::Off);
        assert!(r.describe().is_empty());
        let err = r
            .run(&DelegateRequest {
                name: "x".into(),
                prompt: "y".into(),
                timeout_secs: None,
                conv_id: None,
            })
            .await
            .unwrap_err();
        assert!(err.contains("未配置的委托名"), "{err}");
    }

    /// 三系合法 agent 均可装配；未知 agent 跳过（防御兜底，config 已拦）。
    #[test]
    fn build_targets_for_all_one_shot_backends() {
        let mk = |agent: &str| imagent_core::DelegateEntry {
            name: format!("d-{agent}"),
            agent: agent.into(),
            allowed_tools: vec!["Read".into()],
            model: None,
            timeout_secs: 60,
        };
        for agent in ["codex", "gemini", "claude-cli"] {
            assert!(
                build_target(&mk(agent), None, Vec::new()).is_ok(),
                "{agent} 应可装配"
            );
        }
        assert!(
            build_target(&mk("acp"), None, Vec::new()).is_err(),
            "acp 应被拒（防御）"
        );

        let cfg = test_config(
            r#"
[[delegate]]
name = "d-codex"
agent = "codex"
allowed_tools = ["Read"]
timeout_secs = 60

[[delegate]]
name = "d-claude-cli"
agent = "claude-cli"
allowed_tools = ["Read"]
timeout_secs = 60
"#,
        );
        let r = MainDelegateRunner::build(&cfg, &imagent_core::SandboxPlan::Off);
        let descs = r.describe();
        assert_eq!(descs.len(), 2);
        assert_eq!(descs[0].name, "d-claude-cli", "按名稳定排序");
        assert_eq!(descs[0].agent, "claude-cli");
        assert_eq!(descs[1].name, "d-codex");
        assert_eq!(descs[1].tools, "Read");
    }

    /// 测试用 Config（临时文件 + `Config::load`——与 core config 测试同款，
    /// 顺带覆盖 load 校验路径；条目按合法形态书写）。
    fn test_config(entries_toml: &str) -> Config {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "imagent_bin_delegate_{}_{}.toml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let raw = format!("default_workdir = \"/tmp/ws\"\n{entries_toml}");
        std::fs::write(&p, raw).expect("写测试 config");
        let cfg = Config::load(&p).expect("测试 config 应可加载");
        let _ = std::fs::remove_file(&p);
        cfg
    }

    /// 委托副轮主回复超长且后台未完成时：主回复先截断，后台告警尾缀附在截断之后不被裁掉。
    /// （run 会触碰全局 delegate 计数，持布点测试锁串行。）
    #[tokio::test]
    async fn delegate_appends_bg_incomplete_notice_after_truncation() {
        let _g = METRICS_TEST_LOCK.lock().await;
        struct BgIncompleteBackend;

        #[async_trait::async_trait]
        impl Backend for BgIncompleteBackend {
            async fn run(
                &self,
                _ctx: RoundContext<'_>,
                _prompt: &str,
                _session: Option<&imagent_core::SessionId>,
                _chunks: tokio::sync::mpsc::Sender<imagent_core::AgentChunk>,
            ) -> imagent_core::Result<imagent_core::RunOutcome> {
                Ok(imagent_core::RunOutcome {
                    session_id: imagent_core::SessionId("s-del".into()),
                    final_text: "A".repeat(OUTPUT_MAX_CHARS + 500),
                    terminal: true,
                    usage: None,
                    stop_reason: None,
                    background_incomplete: Some(imagent_core::BackgroundTaskIssue::PostZeroTimeout),
                })
            }

            fn name(&self) -> &'static str {
                "mock-del"
            }
        }

        let mut targets = BTreeMap::new();
        targets.insert(
            "bg".to_string(),
            DelegateTarget {
                backend: Arc::new(BgIncompleteBackend),
                agent: "claude-cli".into(),
                allowed_tools: vec!["Read".into()],
                timeout_secs: 30,
            },
        );
        let runner = MainDelegateRunner {
            targets,
            workdir: std::path::PathBuf::from("/tmp"),
            gate: Arc::new(tokio::sync::Semaphore::new(DELEGATE_MAX_CONCURRENT)),
            queue_wait: std::time::Duration::from_secs(DELEGATE_QUEUE_WAIT_SECS),
        };
        let out = runner
            .run(&DelegateRequest {
                name: "bg".into(),
                prompt: "test".into(),
                timeout_secs: None,
                conv_id: None,
            })
            .await
            .expect("副轮应返回 Ok 保留主回复");
        assert!(out.contains("输出超长"), "超长主回复应走头尾窗截断");
        assert!(
            out.ends_with("\n\n⚠️ 后台任务未完成或状态未确认"),
            "告警应附在截断之后不被裁掉: …{}",
            &out[out.len().saturating_sub(80)..]
        );
    }

    /// 布点单测（成功路径）：run 成功 → calls 过闸 +1、errors 不变、duration
    /// 结束态观测 +1，usage 按实际执行引擎（backend.name()）维度入账
    /// （token 三类 + 成本；主轮 record_run_usage 同款口径）。
    #[tokio::test]
    async fn run_records_metrics_and_usage_on_success() {
        let _g = METRICS_TEST_LOCK.lock().await;
        struct UsageBackend;

        #[async_trait::async_trait]
        impl Backend for UsageBackend {
            async fn run(
                &self,
                _ctx: RoundContext<'_>,
                _prompt: &str,
                _session: Option<&imagent_core::SessionId>,
                _chunks: tokio::sync::mpsc::Sender<imagent_core::AgentChunk>,
            ) -> imagent_core::Result<imagent_core::RunOutcome> {
                Ok(imagent_core::RunOutcome {
                    session_id: imagent_core::SessionId("s-usage".into()),
                    final_text: "结论".into(),
                    terminal: true,
                    usage: Some(imagent_core::UsageStats {
                        input_tokens: 10,
                        output_tokens: 5,
                        cached_tokens: Some(3),
                        total_cost_usd: Some(0.25),
                        context_window: None,
                    }),
                    stop_reason: None,
                    background_incomplete: None,
                })
            }

            fn name(&self) -> &'static str {
                "mock-usage"
            }
        }

        let calls = METRICS.delegate_calls.get();
        let errors = METRICS.delegate_errors.get();
        let dur = METRICS.delegate_duration.get_sample_count();
        let input = METRICS
            .token_usage
            .with_label_values(&["mock-usage", "input"])
            .get();
        let output = METRICS
            .token_usage
            .with_label_values(&["mock-usage", "output"])
            .get();
        let cached = METRICS
            .token_usage
            .with_label_values(&["mock-usage", "cached"])
            .get();
        let cost = METRICS.cost_usd.with_label_values(&["mock-usage"]).get();

        let mut targets = BTreeMap::new();
        targets.insert(
            "ok".to_string(),
            DelegateTarget {
                backend: Arc::new(UsageBackend),
                agent: "claude-cli".into(),
                allowed_tools: vec!["Read".into()],
                timeout_secs: 30,
            },
        );
        let runner = MainDelegateRunner {
            targets,
            workdir: std::path::PathBuf::from("/tmp"),
            gate: Arc::new(tokio::sync::Semaphore::new(DELEGATE_MAX_CONCURRENT)),
            queue_wait: std::time::Duration::from_secs(DELEGATE_QUEUE_WAIT_SECS),
        };
        let out = runner
            .run(&DelegateRequest {
                name: "ok".into(),
                prompt: "test".into(),
                timeout_secs: None,
                conv_id: None,
            })
            .await
            .expect("副轮应成功");
        assert_eq!(out, "结论");

        assert_eq!(METRICS.delegate_calls.get(), calls + 1, "calls 过闸启动 +1");
        assert_eq!(METRICS.delegate_errors.get(), errors, "成功不计 error");
        assert_eq!(
            METRICS.delegate_duration.get_sample_count(),
            dur + 1,
            "结束态观测 duration"
        );
        assert_eq!(
            METRICS
                .token_usage
                .with_label_values(&["mock-usage", "input"])
                .get(),
            input + 10
        );
        assert_eq!(
            METRICS
                .token_usage
                .with_label_values(&["mock-usage", "output"])
                .get(),
            output + 5
        );
        assert_eq!(
            METRICS
                .token_usage
                .with_label_values(&["mock-usage", "cached"])
                .get(),
            cached + 3
        );
        assert!(
            (METRICS.cost_usd.with_label_values(&["mock-usage"]).get() - (cost + 0.25)).abs()
                < 1e-9,
            "成本入账"
        );
    }

    /// 布点单测（失败路径）：backend Err → calls 过闸 +1、errors 收尾单点 +1、
    /// duration 仍观测（结束态含失败）；失败路径无 usage，token 计数不动。
    #[tokio::test]
    async fn run_records_metrics_on_backend_failure() {
        let _g = METRICS_TEST_LOCK.lock().await;
        struct FailingBackend;

        #[async_trait::async_trait]
        impl Backend for FailingBackend {
            async fn run(
                &self,
                _ctx: RoundContext<'_>,
                _prompt: &str,
                _session: Option<&imagent_core::SessionId>,
                _chunks: tokio::sync::mpsc::Sender<imagent_core::AgentChunk>,
            ) -> imagent_core::Result<imagent_core::RunOutcome> {
                Err(imagent_core::CoreError::Backend("mock-fail", "boom".into()))
            }

            fn name(&self) -> &'static str {
                "mock-fail"
            }
        }

        let calls = METRICS.delegate_calls.get();
        let errors = METRICS.delegate_errors.get();
        let dur = METRICS.delegate_duration.get_sample_count();
        let input = METRICS
            .token_usage
            .with_label_values(&["mock-fail", "input"])
            .get();

        let mut targets = BTreeMap::new();
        targets.insert(
            "fail".to_string(),
            DelegateTarget {
                backend: Arc::new(FailingBackend),
                agent: "codex".into(),
                allowed_tools: vec!["Read".into()],
                timeout_secs: 30,
            },
        );
        let runner = MainDelegateRunner {
            targets,
            workdir: std::path::PathBuf::from("/tmp"),
            gate: Arc::new(tokio::sync::Semaphore::new(DELEGATE_MAX_CONCURRENT)),
            queue_wait: std::time::Duration::from_secs(DELEGATE_QUEUE_WAIT_SECS),
        };
        let err = runner
            .run(&DelegateRequest {
                name: "fail".into(),
                prompt: "test".into(),
                timeout_secs: None,
                conv_id: None,
            })
            .await
            .unwrap_err();
        assert!(err.contains("副轮运行失败"), "{err}");

        assert_eq!(METRICS.delegate_calls.get(), calls + 1);
        assert_eq!(METRICS.delegate_errors.get(), errors + 1, "Err 出口 +1");
        assert_eq!(
            METRICS.delegate_duration.get_sample_count(),
            dur + 1,
            "结束态观测 duration（含失败）"
        );
        assert_eq!(
            METRICS
                .token_usage
                .with_label_values(&["mock-fail", "input"])
                .get(),
            input,
            "失败无 usage 入账"
        );
    }

    /// v14 P2-9：排队兜底——闸位全满（4 个「在飞副轮」长期占住，直接持有
    /// permit 模拟）时第 5 条 run 的排队等待超兜底上限 → 回「排队超时」错误
    /// 回执（注明副轮未启动——与已启动副轮的「运行超时」显式区分）；口径：
    /// 副轮未启动，calls/errors/duration 均不计。queue_wait 注入 80ms 实测
    /// 超时路径（生产值 3720s 不能真等，tokio test-util 未启用亦无 paused
    /// 钟）。释放闸位后重试 → 正常获得闸位成功，calls +1（兜底不影响正常
    /// 路径，此路 queue_wait 不触发）。
    #[tokio::test]
    async fn run_reports_queue_timeout_when_gate_saturated_then_recovers() {
        let _g = METRICS_TEST_LOCK.lock().await;
        struct OkBackend;

        #[async_trait::async_trait]
        impl Backend for OkBackend {
            async fn run(
                &self,
                _ctx: RoundContext<'_>,
                _prompt: &str,
                _session: Option<&imagent_core::SessionId>,
                _chunks: tokio::sync::mpsc::Sender<imagent_core::AgentChunk>,
            ) -> imagent_core::Result<imagent_core::RunOutcome> {
                Ok(imagent_core::RunOutcome {
                    session_id: imagent_core::SessionId("s-queue".into()),
                    final_text: "结论".into(),
                    terminal: true,
                    usage: None,
                    stop_reason: None,
                    background_incomplete: None,
                })
            }

            fn name(&self) -> &'static str {
                "mock-queue"
            }
        }

        let calls = METRICS.delegate_calls.get();
        let errors = METRICS.delegate_errors.get();
        let dur = METRICS.delegate_duration.get_sample_count();

        // 4 个闸位全占（不经 run——直接持有 permit 模拟长期在飞副轮）。
        let gate = Arc::new(tokio::sync::Semaphore::new(DELEGATE_MAX_CONCURRENT));
        let mut holders = Vec::new();
        for _ in 0..DELEGATE_MAX_CONCURRENT {
            holders.push(gate.clone().acquire_owned().await.expect("闸位可用"));
        }
        let runner = MainDelegateRunner {
            targets: BTreeMap::from([(
                "q".to_string(),
                DelegateTarget {
                    backend: Arc::new(OkBackend),
                    agent: "claude-cli".into(),
                    allowed_tools: vec!["Read".into()],
                    timeout_secs: 30,
                },
            )]),
            workdir: std::path::PathBuf::from("/tmp"),
            gate: gate.clone(),
            queue_wait: std::time::Duration::from_millis(80),
        };

        // 闸满排队 → 兜底超时回执（queue_wait 注入 80ms，真实等待 ~80ms）。
        let err = runner
            .run(&DelegateRequest {
                name: "q".into(),
                prompt: "test".into(),
                timeout_secs: None,
                conv_id: None,
            })
            .await
            .unwrap_err();
        assert!(err.contains("排队超时"), "文案区分排队与运行: {err}");
        assert!(
            err.contains(&DELEGATE_QUEUE_WAIT_SECS.to_string()),
            "文案带兜底上限: {err}"
        );
        assert!(err.contains("副轮未启动"), "排队超时 = 副轮未启动: {err}");
        assert!(!err.contains("运行超时"), "不与运行超时混淆: {err}");
        // 口径：排队超时不计 calls / errors / duration（未过闸、未启动）。
        assert_eq!(METRICS.delegate_calls.get(), calls, "未启动不计 calls");
        assert_eq!(METRICS.delegate_errors.get(), errors, "未启动不计 errors");
        assert_eq!(
            METRICS.delegate_duration.get_sample_count(),
            dur,
            "排队段不观测 duration"
        );

        // 释放闸位后重试 → 正常获得闸位成功（排队兜底不影响正常路径）。
        drop(holders);
        let out = runner
            .run(&DelegateRequest {
                name: "q".into(),
                prompt: "test".into(),
                timeout_secs: None,
                conv_id: None,
            })
            .await
            .expect("闸位释放后应正常获得闸位并成功");
        assert_eq!(out, "结论");
        assert_eq!(
            METRICS.delegate_calls.get(),
            calls + 1,
            "正常路径过闸启动 +1"
        );
        assert_eq!(METRICS.delegate_errors.get(), errors, "成功不计 error");
        assert_eq!(
            METRICS.delegate_duration.get_sample_count(),
            dur + 1,
            "正常路径结束态观测 duration"
        );
    }
}
