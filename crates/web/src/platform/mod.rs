//! [`WebPlatform`]：实现 [`imagent_core::Platform`]，接入 Dispatcher 全管线。
//!
//! 组织方式参照 wecom（client 任务 + 双 mpsc + 平台薄壳），但 web 无 proto
//! 加密、无 outbox、无 IM 协议——出站即 JSON 帧：
//! - `recv()`：inbound channel 前端（client 已把浏览器帧映射成
//!   [`InboundMessage`]）；断线期间无消息天然 pending（与 IM 平台断线一致）。
//! - `send_text` / `send_card` / `update_card` / `send_permission_ask` 族 /
//!   `reconnect` / `doctor_probes`：覆写为对应帧（见 lib.rs 帧药化函数），
//!   经出站 channel（容量 256）交给 client。断线期帧排队（client 重连后按序
//!   发出）；队列满（relay 长时间不可达）→ Err 上抛。
//! - sync 重发（D6 故障语义）：per-conv 缓存最近卡片（send_card / update_card
//!   更新，上限 32 conv 淘汰最旧），浏览器发 `sync` 时由独立 responder 任务
//!   全量重发 card 帧。relay 保证单浏览器连接，无定向问题。v1.42：该 responder
//!   同时消费 `approvals_query`（[`SyncRequest::ApprovalsQuery`]）——按
//!   [`PendingAsks`] 登记表回 `approvals` 待审批快照（离线期间到达的审批
//!   重连后可批 / 离开期间已超时的审批收敛）。v1.43：同一 responder 再消费
//!   `windows_query`（[`SyncRequest::Windows`]）——按 peer 共享态
//!   （`PeerState`，main 经 [`WebPlatform::set_peer_state`] 后填）回 `windows`
//!   本地窗口快照；peer 通道未启用时不回帧。
//! - 审批闭环自 v1.45 起区分**问题卡**（工具是 AskUserQuestion 且入参可解析）：
//!   `approval_request` / `approvals` 快照带 `questions`；用户的结构化答案使
//!   `approval_resolved` 为 `answered`（message = 答案摘要）；取消文案为
//!   「提问已取消…」。普通审批的帧字节不变。
//! - workspace 泵（v1.6 工作空间）：消费 client 转来的
//!   workspace_list/save/remove/conv_workdir_set 动作，直接读写 store KV
//!   （`workspace:`/`workdir:` 表，与终端 /ws /cd 同源互通）+
//!   [`imagent_core::validate_workdir`] 校验（复用 /cd 护栏，不经 dispatch
//!   命令链），每帧回 workspaces 全量快照（失败前置 error 帧）。构造注入
//!   store 句柄 + default_workdir（main 装配处传入）。
//! - 媒体泵（v1.7 媒体上行）：消费 client 转来的 message+media 动作——校验
//!   （mime 须 image/*、b64 解码 ≤8MB）→ 落盘 `<imagent_home>/media/
//!   up-<unix_ms>-<安全化name>`（目录 0755、文件 0600）→ 合成
//!   InboundMessage（text 非空才 Some）投回 inbound channel；任一步失败回
//!   error 帧（media_too_large / media_invalid）且不投递。v1.44：帧带合规
//!   `clientId` 时，合成消息进入 inbound channel 成功后回一帧 `ack{received}`
//!   （纯文本消息的同一回执由 client 层发——`Platform::on_message_rejected`
//!   的 `ack{rejected}` 在本平台覆写里出站）。
//! - 出站落盘 + history 泵（v1.8 会话历史重放）：send_text / card 终态帧
//!   （state=="done"）出站成功后异步落 store `outbound_log`（spawn 短任务
//!   不阻塞热路径；同 messageId 终态只落一次；流式中间帧 / sync 重发不落）；
//!   history_query 动作查 `list_outbound_since` 回 history 帧（增量重放，
//!   浏览器按本地高水位拉取）。v1.41.8：`send_user_text`（用户自发文本
//!   镜像，peer 通道）出站带 `"self":true` 的 text 帧，落盘 payload 同带
//!   标记——history 重放条目仍是用户气泡。
//! - ASR 泵（v1.40 语音转写 whisper 方案网关侧）：消费 asr_request 动作——
//!   b64 解码（坏 → asr_invalid；解码后 >8MB 复用 media 上限 →
//!   asr_too_large）→ 写 `<imagent_home>/tmp/asr-<unix_ms>.wav` 临时文件 →
//!   spawn `whisper-cli`（30s 超时 kill，逐次拉起用完即退不常驻）→ stdout
//!   多行合并单行空格拼接 → 回 asr_result 帧（空文本也算成功）；失败回
//!   error 帧（asr_unconfigured / asr_failed）。泵单消费者逐条 await 天然
//!   串行（单用户语音，重入排队即可），临时文件 finally 删除。

mod asr;
mod history;
mod media;
mod shared;
mod sync;
mod workspace;

pub use asr::AsrContext;
pub(crate) use shared::lock_or_recover;
pub(crate) use sync::{ApprovalSnapshotItem, PendingAsks, SyncRequest};

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use imagent_store::Store;
use tokio::sync::{mpsc, Mutex as AsyncMutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use imagent_core::peer::{PeerState, WindowEvent, WindowEventKind, WindowInfo};
use imagent_core::{
    ConvId, CoreError, InboundMessage, MediaRef, MessageRejectReason, OutboundCard,
    PermissionReply, Platform, PlatformCaps, ReplyHint, Result,
};

use crate::client::WebClient;
use crate::e2e::E2eIdentity;
use crate::models::ModelsContext;
use crate::titles::TitleGen;
use crate::{
    encode_ack_frame, encode_approval_request_frame, encode_approval_resolved_frame,
    encode_card_frame, encode_conv_workdir_frame, encode_error_frame, encode_text_frame,
    encode_user_text_frame, encode_windows_frame, frame_text_of, push_notify_title, AckStatus,
    CardPayload, GatewayCredential, InboundAction, PushEvent, PushNotifyKind, TARGET,
};

use asr::serve_asr_requests;
use history::serve_history_queries;
use media::serve_media_messages;
use shared::{
    enqueue_ack_best_effort, peer_channel_frame_health, unix_millis, unix_ms_now, CardCache,
    LoggedCardIds, RoundProbe, ASR_CHANNEL_CAPACITY, HISTORY_CHANNEL_CAPACITY,
    INBOUND_CHANNEL_CAPACITY, MEDIA_CHANNEL_CAPACITY, OUTBOUND_CHANNEL_CAPACITY, PLATFORM,
    PUSH_CHANNEL_CAPACITY, SYNC_CHANNEL_CAPACITY, WORKSPACE_CHANNEL_CAPACITY,
};
use sync::{
    ask_cancel_text, ask_push_title, ask_questions, resolved_decision, serve_sync_requests,
    PendingAsk,
};
use workspace::serve_workspace_actions;

// ---------------------------------------------------------------------------
// WebPlatform
// ---------------------------------------------------------------------------

/// Web 平台适配器（网关侧薄壳：两条 channel + 后台 client / sync responder）。
pub struct WebPlatform {
    /// relay 地址（doctor_probes 展示用）。
    relay_url: String,
    /// 本机 machine 身份（v1.1 多终端管理）：hello 自报 + 全部出站帧携带。
    machine_id: String,
    /// 出站帧通道（发给 client → relay → 浏览器）。
    outbound_tx: mpsc::Sender<String>,
    /// workspace 动作通道前端（v1.41.3 会话删除钩子复用：`on_conv_deleted`
    /// 经它触发一次 WorkspaceList——泵回全量快照，SPA 侧栏权威收敛）。
    workspace_tx: mpsc::Sender<InboundAction>,
    /// v1.10 push_notify 埋点事件通道（发给 client → relay，明文管理帧族；
    /// client select 直消费——不经 outbound 的 E2E seal 路径）。
    push_tx: mpsc::Sender<PushEvent>,
    /// `/reconnect` 强制重连信号（与 client run task 共享）。
    reconnect: Arc<Notify>,
    /// 入站消息 channel 前端（`recv` 直接 await；AsyncMutex 跨 await 持锁）。
    inbound_rx: Arc<AsyncMutex<mpsc::Receiver<InboundMessage>>>,
    /// 在线标志（client 维护）——doctor_probes / 测试用。
    online: Arc<AtomicBool>,
    /// per-conv 最近卡片缓存（sync 重发）。
    cards: Arc<Mutex<CardCache>>,
    /// v1.8 出站落盘句柄（text / card 终态帧异步写 outbound_log；与
    /// workspace / history 泵共享同一 store 连接）。
    store: Store,
    /// v1.8 已落盘终态卡片 messageId 查重集（同 messageId 终态只落一次）。
    logged_cards: Arc<Mutex<LoggedCardIds>>,
    /// 合成卡片 id 进程序号段：`web-card-<boot_ms>-<n>` 的 `<n>`，进程内
    /// 单调递增（§4.2 顺序可读性）；时间锚段见 [`Self::card_epoch_ms`]。
    card_seq: Arc<AtomicU64>,
    /// 合成卡片 id 时间锚（构造期取一次的 unix 毫秒，[`unix_millis`]）：
    /// 跨重启（重新构造平台实例）必不同。messageId 是 SPA 同 conv 卡片的
    /// 幂等 key（`web-ui/src/lib/protocol.ts` 按它整卡替换 / 重放去重），
    /// 纯进程自增 `web-card-<n>` 重启归零必与 outbound_log 存量行撞号，
    /// 顶掉/吞掉老卡片——时间锚保证跨代不重号，同代顺序可读性由 `<n>` 段
    /// 维持，热路径零 store IO（锚构造期一次取定）。
    card_epoch_ms: u64,
    /// pending 审批记录（cancel_all 收敛用；v1.42 起同时是 approvals 快照的
    /// 数据源，与 sync responder 共享同一 Arc）。
    pending_asks: Arc<Mutex<PendingAsks>>,
    /// v1.37：审批超时预算（秒，= config `permission_ask_timeout_secs`，main
    /// 装配处注入）——approval_request 帧的 timeoutSecs 数据源（SPA 倒计时；
    /// web 不经 dispatcher，无法从运行时取该值，构造期注入）。v1.42 起同时是
    /// approvals 快照里各条剩余时限的预算（见 [`approvals_snapshot`]）。
    approval_timeout_secs: u64,
    /// v1.41.3 活跃轮探测槽位（main 在 dispatcher 建立后经
    /// [`WebPlatform::set_round_probe`] 后填——平台构造早于 dispatcher，无法
    /// 构造期注入；缺席 = 无法核实，conv_delete fail-open 放行删除）。
    /// 与 workspace 泵共享同一 Arc（泵的删除分支读）。
    round_probe: Arc<Mutex<Option<RoundProbe>>>,
    /// v1.43 本地窗口看板的 peer 共享态槽位（[`PeerState`]：最近快照 / 关注
    /// 名单 / 钩子安装态）。与 client、sync 泵共享同一 Arc；平台构造早于
    /// `PeerServer::start`（共享态在那里才创建），故 main 在 peer server 起来
    /// 后经 [`WebPlatform::set_peer_state`] 后填。`None` = peer 通道未启用
    /// （`windows_query` 不回帧、`window_watch` 忽略）——同 `round_probe`
    /// 的后填理由。
    peer_state: Arc<Mutex<Option<Arc<PeerState>>>>,
    /// 停机信号（Drop 时 cancel，client / sync responder 连动退出）。
    shutdown: CancellationToken,
}

impl WebPlatform {
    /// 构造并后台 spawn client 任务（建连/认证/心跳/重连/收发）与 sync
    /// responder / workspace 泵任务。`relay_url` 形如 `wss://…/imagent/gateway`；
    /// `credential` 为网关认证凭证（v1.3：key 优先 token 回退，main 经
    /// [`crate::key::load_gateway_credential`] 装配——密钥文件
    /// `<imagent_home>/web-gateway-key` 缺省自动生成；`IMAGENT_WEB_GATEWAY_TOKEN`
    /// 为兼容回退）；`machine_id` 为本机 machine 身份（v1.1，main 经
    /// [`crate::resolve_machine_id`] 解析：config 显式值 / hostname 短名）；
    /// `default_session` 为无 convId 浏览器消息的落点（缺省 "default"）；
    /// `store` / `default_workdir` 为 v1.6 工作空间泵所需（store KV 句柄 +
    /// 快照 default 字段来源，main 装配处注入）；`models` 为 v1.8 模型目录
    /// 上下文（backend 句柄 + config official_models，main 装配处传现有
    /// backend clone——快照 models.current 取 backend.model()；测试传 mock）；
    /// `backends` 为 v1.36 引擎名单（default 在首位 + extras 保序去重的纯
    /// 名单，main 装配处随 ModelsContext 一并注入——快照 backends 段数据源，
    /// 空名单整段缺席；测试传 `Vec::new()`）；`asr` 为 v1.40 语音转写上下文
    ///（config `whisper_bin` / `whisper_model` 原样透传，main 装配处构造——
    /// 两者皆配置才启用：快照 asr 能力位 + ASR 泵 spawn whisper-cli，未配置
    /// 时泵回 asr_unconfigured；测试传 `AsrContext::default()`）；
    /// `approval_timeout_secs` 为 v1.37 审批超时预算（秒，= config
    /// `permission_ask_timeout_secs`——approval_request 帧 timeoutSecs 数据源）。
    /// `socks5_proxy` 为 v1.53 出站 SOCKS5 代理地址（= config
    /// `web_socks5_proxy`，load 期已校验 `host:port` 形态；None = 直连，
    /// 建连分流见 client.rs）。
    ///
    /// E2E 密钥（v1.4）锚定 `<imagent_home>/web-e2e-key`（main 不感知——
    /// E2E 是内容保密增强，装配失败不阻断网关启动，仅降级明文 + warn；
    /// 测试经 [`Self::new_with_e2e`] 注入临时路径）。
    #[allow(clippy::too_many_arguments)] // 参数已达 11——v1.40 注入 asr、v1.53 注入 socks5_proxy（先例 new_with_e2e）
    pub fn new(
        relay_url: String,
        credential: GatewayCredential,
        default_session: String,
        machine_id: String,
        store: Store,
        default_workdir: PathBuf,
        models: ModelsContext,
        backends: Vec<String>,
        asr: AsrContext,
        approval_timeout_secs: u64,
        socks5_proxy: Option<String>,
    ) -> Self {
        let e2e_key = imagent_core::paths::imagent_home().join("web-e2e-key");
        Self::new_with_e2e(
            relay_url,
            credential,
            default_session,
            machine_id,
            &e2e_key,
            store,
            default_workdir,
            models,
            backends,
            asr,
            approval_timeout_secs,
            socks5_proxy,
        )
    }

    /// [`Self::new`] 的全参形态（E2E 密钥路径可注入——集成测试用临时目录，
    /// 不落真实 `~/.imagent`）。
    #[allow(clippy::too_many_arguments)] // 参数已达 12——v1.40 注入 asr、v1.53 注入 socks5_proxy（历史演化提醒）
    pub fn new_with_e2e(
        relay_url: String,
        credential: GatewayCredential,
        default_session: String,
        machine_id: String,
        e2e_key_path: &std::path::Path,
        store: Store,
        default_workdir: PathBuf,
        models: ModelsContext,
        backends: Vec<String>,
        asr: AsrContext,
        approval_timeout_secs: u64,
        socks5_proxy: Option<String>,
    ) -> Self {
        let (inbound_tx, inbound_rx) = mpsc::channel::<InboundMessage>(INBOUND_CHANNEL_CAPACITY);
        let (outbound_tx, outbound_rx) = mpsc::channel::<String>(OUTBOUND_CHANNEL_CAPACITY);
        let (sync_tx, sync_rx) = mpsc::channel::<SyncRequest>(SYNC_CHANNEL_CAPACITY);
        let (workspace_tx, workspace_rx) =
            mpsc::channel::<InboundAction>(WORKSPACE_CHANNEL_CAPACITY);
        let (media_tx, media_rx) = mpsc::channel::<InboundAction>(MEDIA_CHANNEL_CAPACITY);
        let (history_tx, history_rx) = mpsc::channel::<InboundAction>(HISTORY_CHANNEL_CAPACITY);
        let (asr_tx, asr_rx) = mpsc::channel::<InboundAction>(ASR_CHANNEL_CAPACITY);
        let (push_tx, push_rx) = mpsc::channel::<PushEvent>(PUSH_CHANNEL_CAPACITY);

        // E2E 身份装配（v1.4）：e2e_ack 签名复用 v1.3 认证 ed25519 私钥——
        // 仅 key 凭证形态可用；token 回退形态无签名密钥，E2E 不可用（出站
        // 恒明文 = v1.3 行为，浏览器侧 10s fail-closed 自行提示明文选择）。
        // 密钥文件损坏同理降级不阻断（认证不受影响——两把密钥独立）。
        let e2e = match &credential {
            GatewayCredential::Key(sk) => {
                match E2eIdentity::load_or_generate(e2e_key_path, sk.clone()) {
                    Ok(id) => Some(id),
                    Err(e) => {
                        warn!(
                            target: TARGET,
                            key_path = %e2e_key_path.display(),
                            error = %e,
                            "E2E 密钥装配失败，业务帧保持明文中继（网关认证不受影响）"
                        );
                        None
                    }
                }
            }
            GatewayCredential::Token(_) => {
                debug!(
                    target: TARGET,
                    "token 凭证（v1.2 兼容路径）无 ed25519 签名密钥，E2E 加密不可用（明文）"
                );
                None
            }
        };

        let reconnect = Arc::new(Notify::new());
        let online = Arc::new(AtomicBool::new(false));
        let shutdown = CancellationToken::new();
        // v1.43：peer 共享态槽位——client（window_watch 改关注名单）、sync 泵
        // （windows_query 回帧）、平台主体（on_windows_changed 推帧）三方共享。
        let peer_state: Arc<Mutex<Option<Arc<PeerState>>>> = Arc::new(Mutex::new(None));

        // client 任务：连接立即开始（断线自动重连）。workspace_tx 留一份
        // clone 给平台主体（v1.41.3 on_conv_deleted 快照触发用）；outbound_tx
        // 也留一份给 client（v1.44：ack / gateway_info 自发帧入队）。
        let client = WebClient {
            relay_url: relay_url.clone(),
            // v1.53 出站 SOCKS5 代理（None = 直连原路径）——启动期装配值，
            // 重连沿用（config 改动需重启）。
            socks5_proxy,
            credential,
            machine_id: machine_id.clone(),
            default_session,
            online: online.clone(),
            e2e,
            inbound_tx: inbound_tx.clone(),
            outbound_tx: outbound_tx.clone(),
            sync_tx,
            workspace_tx: workspace_tx.clone(),
            media_tx,
            history_tx,
            asr_tx,
            peer_state: peer_state.clone(),
        };
        tokio::spawn(client.run(outbound_rx, push_rx, reconnect.clone(), shutdown.clone()));

        // sync responder（D6 会话恢复 + v1.42 approvals 快照 + v1.43 windows
        // 快照）。cards / pending_asks / peer_state 与平台主体共享同一 Arc——
        // sync 重发看到的卡片缓存、approvals 快照看到的待审批表、windows 快照
        // 看到的窗口清单，都是同一份状态。
        let cards: Arc<Mutex<CardCache>> = Arc::new(Mutex::new(CardCache::default()));
        let pending_asks: Arc<Mutex<PendingAsks>> = Arc::new(Mutex::new(PendingAsks::default()));
        tokio::spawn(serve_sync_requests(
            sync_rx,
            machine_id.clone(),
            cards.clone(),
            pending_asks.clone(),
            approval_timeout_secs,
            peer_state.clone(),
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // workspace 泵（v1.6 工作空间 + v1.8 models 段 + v1.9 语义标题懒触发 +
        // v1.36 backends 段 + v1.40 asr 能力位 + v1.41.3 会话删除；出站帧带
        // machine，v1.1 语义）。cards / probe 与平台主体共享同一 Arc——sync
        // 重发（responder）与删除钩子（on_conv_deleted）看到同一份缓存状态。
        let titles = TitleGen::new(store.clone());
        let asr_enabled = asr.enabled();
        let round_probe: Arc<Mutex<Option<RoundProbe>>> = Arc::new(Mutex::new(None));
        tokio::spawn(serve_workspace_actions(
            workspace_rx,
            machine_id.clone(),
            store.clone(),
            default_workdir,
            models,
            backends,
            titles,
            asr_enabled,
            cards.clone(),
            round_probe.clone(),
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // history 泵（v1.8 会话历史重放）：history_query → outbound_log 增量
        // 拉取 → history 帧回放（出站帧带 machine，v1.1 语义）。
        tokio::spawn(serve_history_queries(
            history_rx,
            machine_id.clone(),
            store.clone(),
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // 媒体泵（v1.7 上行图片落盘；落盘目录 <imagent_home>/media 与 ilink
        // 入站媒体共享，7 天 GC 同源兜底。error 帧带 machine，v1.1 语义）。
        let media_dir = imagent_core::paths::imagent_home().join("media");
        tokio::spawn(serve_media_messages(
            media_rx,
            machine_id.clone(),
            media_dir,
            inbound_tx,
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        // ASR 泵（v1.40 语音转写：b64 解码 + 临时 WAV（<imagent_home>/tmp，
        // 处理完即删）+ spawn whisper-cli 30s 超时；未配置时逐条回
        // asr_unconfigured。error/asr_result 帧带 machine，v1.1 语义）。
        let asr_tmp_dir = imagent_core::paths::imagent_home().join("tmp");
        tokio::spawn(serve_asr_requests(
            asr_rx,
            machine_id.clone(),
            asr,
            asr_tmp_dir,
            outbound_tx.clone(),
            shutdown.clone(),
        ));

        Self {
            relay_url,
            machine_id,
            outbound_tx,
            workspace_tx,
            push_tx,
            reconnect,
            inbound_rx: Arc::new(AsyncMutex::new(inbound_rx)),
            online,
            cards,
            store,
            logged_cards: Arc::new(Mutex::new(LoggedCardIds::default())),
            card_seq: Arc::new(AtomicU64::new(0)),
            card_epoch_ms: unix_millis(),
            pending_asks,
            approval_timeout_secs,
            round_probe,
            peer_state,
            shutdown,
        }
    }

    /// relay 连接是否在线（doctor_probes / 测试用）。
    pub fn is_online(&self) -> bool {
        self.online.load(Ordering::Relaxed)
    }

    /// 本机 machine 身份（测试用）。
    pub fn machine_id(&self) -> &str {
        &self.machine_id
    }

    /// v1.41.3 注入活跃轮探测（main 装配处：dispatcher 建立后调用——平台
    /// 构造早于 dispatcher，无法构造期注入）。注入后 conv_delete 帧的删除
    /// 前置检查经 [`RoundProbe`] 查 dispatcher 在飞轮；未注入（测试/装配
    /// 窗口）时 fail-open 放行删除（见 [`handle_conv_delete`]）。
    pub fn set_round_probe(&self, probe: RoundProbe) {
        *lock_or_recover(&self.round_probe) = Some(probe);
    }

    /// v1.43 注入本地窗口看板的 peer 共享态（main 装配处：`PeerServer::start`
    /// 成功后调用——共享态在那里才创建，晚于平台构造；未装 web 平台时无此
    /// 步）。注入后 `windows_query` 才会回帧、`window_watch` 才生效、轮询变化
    /// 才能推 `windows` 帧；未注入 = peer 通道未启用，前端收不到任何 windows
    /// 帧（看板不显示，契约的兼容语义）。
    pub fn set_peer_state(&self, state: Arc<PeerState>) {
        *lock_or_recover(&self.peer_state) = Some(state);
    }

    /// 出站帧入队（§5.1 断线语义）：try_send——断线期帧排队（Ok），队列满 /
    /// client 退出才 Err，不挂起 dispatch。
    fn enqueue(&self, json: String) -> Result<()> {
        match self.outbound_tx.try_send(json) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(CoreError::Platform(
                PLATFORM,
                "出站队列满：relay 长时间不可达".into(),
            )),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(CoreError::Platform(
                PLATFORM,
                "出站通道已关闭（client 已退出）".into(),
            )),
        }
    }

    /// 登记一条 pending 审批（cancel_all 逐条收敛 + v1.42 approvals 快照数据
    /// 源）。调用点唯一：[`Self::send_permission_ask`]，且在出站成功之后——
    /// 表里有的必须是浏览器确实收到过请求帧的审批。
    fn track_ask(&self, conv: &str, ask: PendingAsk) {
        lock_or_recover(&self.pending_asks)
            .entry(conv.to_string())
            .or_default()
            .push(ask);
    }

    /// 移除 pending 记录（已 resolve / 已 cancel），返回被移除的记录（未登记
    /// 过 / 已被移除 → None）。v1.45：`cancel_permission_ask` 据返回值是否带
    /// `questions` 选取消文案。
    fn untrack_ask(&self, conv: &str, request_id: &str) -> Option<PendingAsk> {
        let mut map = lock_or_recover(&self.pending_asks);
        let list = map.get_mut(conv)?;
        let idx = list.iter().position(|a| a.request_id == request_id)?;
        let removed = list.remove(idx);
        if list.is_empty() {
            map.remove(conv);
        }
        Some(removed)
    }

    // —— v1.8 出站落盘（outbound_log）：send 成功后异步写库，不阻塞热路径 ——

    /// text 帧出站成功后落盘（契约：kind='text'，payload=`{"text":<实时帧
    /// 同文>,"at":<unix_ms>}`——v1.59 三方同文化：`text` 由调用方经
    /// [`crate::frame_text_of`] 从发出的那帧解析（帧 ≤ 软限即原文，超限即
    /// encode_frame 截断支路的 truncate_text 产出）。v1.8 原口径「落盘取截断
    /// 前原文」在 >180KB 单条上与实时帧不同文，SPA (text, at) 精确去重 miss
    /// → 重放显示两次。`at` 由调用方传入，与实时帧同源同值，不再单独取时刻
    /// ——v1.36 起 SPA 靠它跨帧去重）。spawn 短任务写库：出站队列是 try_send
    /// 语义，落盘绝不在 dispatch 热路径上 await。
    fn log_outbound_text(&self, conv: &str, text: &str, at: u64) {
        let payload = serde_json::json!({"text": text, "at": at}).to_string();
        self.spawn_outbound_log(conv.to_string(), "text", payload);
    }

    /// v1.41.8 用户自发文本镜像帧出站成功后落盘（契约：kind='text'，payload
    /// = `{"text":<实时帧同文>,"at":<unix_ms>,"self":true}`——与
    /// [`Self::log_outbound_text`] 同形同口径、仅多 `self` 标记；
    /// [`history_entry_from_row`] 透传该键，重放条目仍按用户气泡渲染）。
    fn log_outbound_user_text(&self, conv: &str, text: &str, at: u64) {
        let payload = serde_json::json!({"text": text, "at": at, "self": true}).to_string();
        self.spawn_outbound_log(conv.to_string(), "text", payload);
    }

    /// card 终态帧（state=="done"，含 done/error 两终态）出站成功后收口
    ///（v1.8 落盘 + v1.10 push_notify 埋点，**同一查重闸**——同 messageId
    /// 终态只落一次也只推一次；sync 重发不经本路径）。查重登记在 spawn 前
    /// 同步完成——两条同 id 终态连发不会都过闸。
    fn on_terminal_card(&self, conv: &str, message_id: &str, card: &CardPayload) {
        if !lock_or_recover(&self.logged_cards).register(conv, message_id) {
            return;
        }
        // v1.10 push_notify：终态 → round_done / round_error；title 取
        // task_digest 优先、正文兜底（≤32 码点摘要，契约帧注）。
        let kind = if card.terminal == "error" {
            PushNotifyKind::RoundError
        } else {
            PushNotifyKind::RoundDone
        };
        let title = push_notify_title(card.task_digest.as_deref().unwrap_or(&card.text));
        self.spawn_push_notify(kind, conv, title);
        // v1.8 落盘主体（payload=encode 截断前的完整卡片 JSON）。
        let card_json = match serde_json::to_value(card) {
            Ok(v) => v,
            Err(e) => {
                // CardPayload 纯数据字段，序列化不可失败；兜底不阻断。
                warn!(target: TARGET, error = %e, "card payload 序列化失败，跳过落盘");
                return;
            }
        };
        let payload = serde_json::json!({"messageId": message_id, "card": card_json}).to_string();
        self.spawn_outbound_log(conv.to_string(), "card", payload);
    }

    /// v1.10 push_notify 埋点出站（spawn 短任务——对齐 spawn_outbound_log
    /// 纪律：dispatch 热路径零阻塞、绝不在通知上等待；try_send 打满即丢帧
    /// warn 不重试——丢一条通知无正确性影响，下一事件天然重试）。
    fn spawn_push_notify(&self, kind: PushNotifyKind, conv: &str, title: String) {
        let tx = self.push_tx.clone();
        let conv = conv.to_string();
        tokio::spawn(async move {
            let event = PushEvent {
                kind,
                conv_id: conv,
                title,
            };
            if let Err(e) = tx.try_send(event) {
                warn!(target: TARGET, error = %e, "push_notify 事件入队失败，丢弃");
            }
        });
    }

    /// 落盘执行体：spawn 短任务写 outbound_log。best-effort——写失败仅 warn
    /// 不阻断出站（契约纪律），也不重试（下一条出站消息 / SPA 重连重查兜底）。
    fn spawn_outbound_log(&self, conv: String, kind: &'static str, payload: String) {
        let store = self.store.clone();
        tokio::spawn(async move {
            if let Err(e) = store.append_outbound(&conv, kind, &payload).await {
                warn!(
                    target: TARGET,
                    conv = %conv,
                    kind,
                    error = %e,
                    "outbound_log 落盘失败（best-effort，不影响出站）"
                );
            }
        });
    }
}

/// 平台 drop 即 cancel：后台 client / sync responder 任务感知退出，不再无限
/// 重连（wecom P3-g 同款停机通路——测试隔离与多 profile 热替换不泄漏旧连接
/// 循环）。
impl Drop for WebPlatform {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

#[async_trait]
impl Platform for WebPlatform {
    /// B1 能力声明：CARDS | ASK | RECONNECT，与覆写清单逐族对照：
    /// - CARDS：send_card（card 帧 + 缓存终态供 sync 重发）/ update_card
    ///   （card_patch 帧 + 同步更新缓存）✅。（supports_streaming_card 恒 true
    ///   是 per-conv 细化方法，非能力位——core CardSession 据它分支建会话。）
    /// - ASK：send_permission_ask（approval_request）/ resolve_permission_ask /
    ///   cancel_permission_ask / cancel_all_permission_asks（approval_resolved）
    ///   ✅。（note_queued_on_ask / send_permission_ask_text 不覆写，走 default
    ///   ——web 卡无 note 行需求 / 纯文本降级路径无需平台实现。）
    /// - RECONNECT：reconnect（Notify 唤醒 client task 重连）✅。
    /// - ❌ 不声明（走 default 降级）：COMMAND_CARDS / FORMS（纯文本降级对
    ///   本平台已够——SPA 的按钮在浏览器侧由 approval/command 帧渲染）、
    ///   REACTIONS / TYPING / URGENT_TEXT / GROUP_CHATS（无对应语义）；
    ///   MEDIA_UPLOAD：send_media 覆写但显式 Err（MVP 无媒体上行）——声明
    ///   必须与实际能力一致（wecom send_media 同款处理），不声明。
    /// 一致性测试 `web_caps_match_overrides` 钉住本值。
    fn capabilities(&self) -> PlatformCaps {
        PlatformCaps::CARDS | PlatformCaps::ASK | PlatformCaps::RECONNECT
    }

    fn name(&self) -> &'static str {
        PLATFORM
    }

    async fn recv(&self) -> Result<InboundMessage> {
        self.inbound_rx.lock().await.recv().await.ok_or_else(|| {
            CoreError::Platform(PLATFORM, "入站 channel 已关闭（client 已退出）".into())
        })
    }

    async fn send_text(&self, conv: &ConvId, text: &str, _hint: &ReplyHint) -> Result<()> {
        // v1.36：一次取值同源——实时 text 帧与落盘行共享同一 at（SPA 按
        // (text, at) 精确去重防 history 重放重复；unix 毫秒恒非负，u64 契约）。
        let at = unix_ms_now() as u64;
        let json = encode_text_frame(&self.machine_id, &conv.0, text, at)?;
        // v1.59 三方同文：落盘取实时帧实际下发的正文（frame_text_of——帧未
        // 超软限即原文，超限即同一 truncate_text 产出），实时帧行为不变。
        let frame_text = frame_text_of(&json, text);
        self.enqueue(json)?;
        // v1.8：出站成功后异步落盘（实时帧同文；不阻塞 try_send 热路径）。
        self.log_outbound_text(&conv.0, &frame_text, at);
        Ok(())
    }

    /// v1.41.8 用户自发文本镜像（peer 通道两处镜像调用，语义见 trait 文档）：
    /// 出站 `self: true` 的 text 帧 + 落盘 payload 同带 `"self":true`（history
    /// 重放后仍是用户气泡）。与 [`Self::send_text`] 同款：`at` 一次取值同源
    /// （实时帧与落盘行共享）、落盘与实时帧同文（v1.59 三方同文化，见
    /// log_outbound_user_text）、try_send 热路径不阻塞。
    /// 走同一出站 channel——E2E 会话活跃时随 `send_business` 逐 sid 加密，
    /// 中继盲化不受新字段影响。
    async fn send_user_text(&self, conv: &ConvId, text: &str, _hint: &ReplyHint) -> Result<()> {
        let at = unix_ms_now() as u64;
        let json = encode_user_text_frame(&self.machine_id, &conv.0, text, at)?;
        // v1.59 三方同文：落盘取实时帧实际下发的正文（与 send_text 同款）。
        let frame_text = frame_text_of(&json, text);
        self.enqueue(json)?;
        self.log_outbound_user_text(&conv.0, &frame_text, at);
        Ok(())
    }

    /// v1.41：网关侧错误码 error 帧（peer_unreachable——peer 出站投递失败等）。
    /// 形态与 ASR error 帧同源（encode_error_frame）；SPA 侧走 lastError 全局
    /// toast（ERROR_HINTS 有 peer_unreachable 词条）。与 send_text 不同：error
    /// 帧不落 outbound_log（瞬时事件非会话消息，重放无意义）。
    async fn send_error_note(&self, _conv: &ConvId, code: &str, message: &str) {
        match encode_error_frame(&self.machine_id, code, message) {
            Ok(json) => {
                if let Err(e) = self.enqueue(json) {
                    warn!(
                        target: TARGET,
                        code,
                        error = %e,
                        "error 帧发送失败（驾驶舱不可达）"
                    );
                }
            }
            Err(e) => warn!(target: TARGET, error = %e, "error 帧序列化失败"),
        }
    }

    /// v1.42 peer 入站回复通知（trait 语义见 `Platform::on_peer_reply`）：窗口
    /// 回信已落 `peer:<窗口名>` 会话 → push_notify kind=peer_reply，把「窗口
    /// 回信了」推到离线设备——窗口回信是纯文本帧、没有卡片终态，不经此钩子
    /// 永远不推送（出门等窗口回信手机不响）。convId = 该 peer 会话（完整
    /// conv，SPA 据此深链回会话）；title = 回信正文 trim 后前 32 码点（空白
    /// 正文 → 空串，前端有兜底文案）。经既有 push 通道 → client 明文管理帧
    /// （见 [`Self::spawn_push_notify`]：spawn 短任务 + try_send 打满即丢，
    /// 不在通知上等待）。
    async fn on_peer_reply(&self, conv: &ConvId, body: &str) {
        self.spawn_push_notify(PushNotifyKind::PeerReply, &conv.0, push_notify_title(body));
    }

    /// v1.43 本地窗口快照变更（trait 语义见 `Platform::on_windows_changed`）：
    /// 编成 `windows` 帧入队。同步 best-effort（try_send 入队，队列满丢帧
    /// warn——前端有 `windows_query` 兜底；trait 约定本方法不得 IO/await）。
    /// `hookInstalled` 取共享态当前值（peer 通道未启用时槽位为空 → false，
    /// 但此时也不存在轮询任务，本钩子无人调）。帧带本机 machine（v1.1 出站
    /// 业务帧约定），E2E 会话活跃时随 `send_business` 逐 sid 加密。
    fn on_windows_changed(&self, windows: &[WindowInfo]) {
        let peer_state = lock_or_recover(&self.peer_state);
        let hook_installed = peer_state
            .as_ref()
            .is_some_and(|state| state.hook_installed());
        let health = peer_channel_frame_health(peer_state.as_ref());
        // v1.53：本机最近一次后台任务判定断面（core 单槽纯读；钩子约定不得
        // IO/await——纯内存读满足）。
        let bg_task = imagent_core::backend_common::background_task_info();
        match encode_windows_frame(&self.machine_id, hook_installed, windows, health, bg_task) {
            Ok(json) => {
                if let Err(e) = self.enqueue(json) {
                    warn!(
                        target: TARGET,
                        error = %e,
                        "windows 快照帧入队失败，丢弃（前端有 windows_query 兜底）"
                    );
                }
            }
            Err(e) => warn!(target: TARGET, error = %e, "windows 快照帧序列化失败"),
        }
    }

    /// v1.43 窗口事件推送（trait 语义见 `Platform::on_window_event`）：跑完
    /// 一轮 → push_notify kind=window_turn_end，进入 waiting → kind=
    /// window_waiting。convId = 该窗口的 `peer:<窗口名>` 会话（SPA 据此深链回
    /// 会话）；title = 窗口名（conv 剥 `peer:` 前缀，trim 后截 32 码点）——两个
    /// kind 的正文都不涉窗口输出，手机通知栏只露窗口名。经既有 push 通道 →
    /// client 明文管理帧（见 [`Self::spawn_push_notify`]）。
    async fn on_window_event(&self, conv: &ConvId, event: &WindowEvent) {
        let kind = match event.kind {
            WindowEventKind::TurnEnd => PushNotifyKind::WindowTurnEnd,
            WindowEventKind::Waiting => PushNotifyKind::WindowWaiting,
        };
        let window = conv.0.strip_prefix("peer:").unwrap_or(&conv.0);
        self.spawn_push_notify(kind, &conv.0, push_notify_title(window));
    }

    /// v1.44 消息拒绝回执（trait 语义见 `Platform::on_message_rejected`）：入队
    /// 一帧 `ack{rejected, reason, message}`，SPA 在该 conv 里按 clientId 把
    /// 用户那条消息标成「未送达：<原因>」+ 重发按钮。字面量取 core 的
    /// `MessageRejectReason`（单一事实源）。同步钩子：只做一次 `try_send`，
    /// best-effort——出站队列满只 debug（浏览器超时判定兜底）。与既有的
    /// `peer_unreachable` error 帧 / 白名单引导文案 / 排队告警文本**并存**：
    /// 那些不带关联 id，回执只是多一条能落到具体消息上的信号。
    fn on_message_rejected(&self, conv: &ConvId, client_id: &str, reason: MessageRejectReason) {
        let frame = encode_ack_frame(
            &self.machine_id,
            client_id,
            &conv.0,
            AckStatus::Rejected {
                reason: reason.code(),
                message: reason.text(),
            },
        );
        match frame {
            Ok(json) => enqueue_ack_best_effort(&self.outbound_tx, json),
            Err(e) => warn!(target: TARGET, error = %e, "ack 帧序列化失败"),
        }
    }

    /// v1.41.3 会话删除钩子（/rm 命令收尾——dispatch 已删完 store 两处）：
    /// 卡片缓存按 conv 移除（sync 重发不再复活已删会话）+ 触发一次
    /// workspaces 快照（经 workspace 通道让泵回全量快照，SPA 侧栏权威收敛）。
    /// 同步 best-effort（非阻塞——try_send 打满即丢 warn，下一条快照兜底），
    /// 钩子纪律同 on_workdir_changed（不得 IO/await）。
    fn on_conv_deleted(&self, conv: &ConvId) {
        lock_or_recover(&self.cards).remove(&conv.0);
        if let Err(e) = self.workspace_tx.try_send(InboundAction::WorkspaceList) {
            warn!(
                target: TARGET,
                conv = %conv.0,
                error = %e,
                "conv_delete 快照触发入队失败（丢弃，下一条快照兜底）"
            );
        }
    }

    async fn send_media(&self, _conv: &ConvId, _media: &MediaRef, _hint: &ReplyHint) -> Result<()> {
        // MVP 无媒体上行通道（relay 帧协议 v1 只有文本帧）。显式报错而非谎报
        // Ok——core 命令层（/img /file）会把文案回给用户。
        Err(CoreError::Platform(
            PLATFORM,
            "web 暂不支持媒体发送（M2 无媒体上行）".into(),
        ))
    }

    /// web 无 per-conv 差异：SPA 恒走流式卡片路径。
    fn supports_streaming_card(&self, _conv: &ConvId) -> bool {
        true
    }

    async fn send_card(
        &self,
        conv: &ConvId,
        card: &OutboundCard,
        _hint: &ReplyHint,
    ) -> Result<Option<String>> {
        // 时间锚 + 进程序号（见 card_epoch_ms 字段注）：跨重启必不同、
        // 同代内 `<n>` 单调递增；SPA/relay 均视 messageId 为不透明串，无
        // 协议变更。update_card / 缓存 / 落盘沿用本 ID，无需感知格式。
        let message_id = format!(
            "web-card-{}-{}",
            self.card_epoch_ms,
            self.card_seq.fetch_add(1, Ordering::Relaxed) + 1
        );
        let payload = CardPayload::from_card(card);
        // v1.8：终态帧（state=="done"）出站成功后落盘——先留完整 clone
        //（encode 内截断不影响落盘原文），非终态不 clone 不落盘。
        let log_card = (payload.state() == "done").then(|| payload.clone());
        let json = encode_card_frame(&self.machine_id, "card", &conv.0, &message_id, &payload)?;
        lock_or_recover(&self.cards).upsert(&conv.0, &message_id, payload);
        self.enqueue(json)?;
        if let Some(card) = log_card {
            self.on_terminal_card(&conv.0, &message_id, &card);
        }
        Ok(Some(message_id))
    }

    async fn update_card(
        &self,
        conv: &ConvId,
        message_id: &str,
        card: &OutboundCard,
        _hint: &ReplyHint,
    ) -> Result<()> {
        let payload = CardPayload::from_card(card);
        // v1.8：同 send_card——仅终态（state=="done"）落盘，同 messageId 幂等。
        let log_card = (payload.state() == "done").then(|| payload.clone());
        let json = encode_card_frame(
            &self.machine_id,
            "card_patch",
            &conv.0,
            message_id,
            &payload,
        )?;
        // 缓存语义是「该 conv 最近卡片」，patch 后直接覆盖（message_id 不匹配
        // 的陈旧 patch 也覆盖为最新——终态以最后一次为准）。
        lock_or_recover(&self.cards).upsert(&conv.0, message_id, payload);
        self.enqueue(json)?;
        if let Some(card) = log_card {
            self.on_terminal_card(&conv.0, message_id, &card);
        }
        Ok(())
    }

    async fn send_permission_ask(
        &self,
        conv: &ConvId,
        request_id: &str,
        tool_name: &str,
        input_summary: &str,
        _hint: &ReplyHint,
    ) -> Result<Option<String>> {
        // inputSummary 压成人可读单行（P8-1，与 feishu 审批卡同源）。
        // v1.37：timeoutSecs 下发本次审批的超时预算（SPA 倒计时数据源）。
        let summary = imagent_core::render::tool_summary(tool_name, input_summary);
        // v1.45：问题卡数据取自**入参原文**（不是压过的 summary）——仅
        // AskUserQuestion 且入参可解析时携带，帧字节位置见 encode 函数注释。
        let questions = ask_questions(tool_name, input_summary);
        let json = encode_approval_request_frame(
            &self.machine_id,
            &conv.0,
            request_id,
            tool_name,
            &summary,
            questions.as_deref(),
            Some(self.approval_timeout_secs),
        )?;
        // v1.42：**先出站成功、后登记**。待审批表是 approvals 快照的权威数据
        // 源——登记一条没发出去的请求，重连后的 SPA 会看到一个点开即 route
        // miss 的幽灵审批（回执字面 y/n 被当普通 prompt 跑一轮 agent）。出站
        // 失败时 core 直接撤 router 占位，不会再回调 cancel_permission_ask，
        // 此处留下的记录将无人清除。enqueue 与登记之间没有 await，不存在
        // 「帧已发出、登记未落」的窗口（与 core 侧「先 register 占位再发卡」
        // 不矛盾：那边防的是网络往返级的极速回调）。
        self.enqueue(json)?;
        // v1.10 push_notify：审批请求出站即埋点（title=工具名，≤32 码点；v1.45
        // 问题卡取第一题题面）。网关无脑发——SPA 在线免打扰判定在中继（订阅
        // session 有活跃 WS 则跳过投递）。
        let title = ask_push_title(tool_name, questions.as_deref());
        self.track_ask(
            &conv.0,
            PendingAsk {
                request_id: request_id.to_string(),
                tool_name: tool_name.to_string(),
                summary,
                created_at: Instant::now(),
                questions,
            },
        );
        self.spawn_push_notify(PushNotifyKind::Approval, &conv.0, title);
        // 返回 request_id 作 card_msg_id 锚点：浏览器审批回复带 requestId
        // （ask_req）精确路由，SPA 无「引用回复」形态，锚点即请求 id 本身。
        Ok(Some(request_id.to_string()))
    }

    async fn resolve_permission_ask(
        &self,
        conv: &ConvId,
        request_id: &str,
        reply: &PermissionReply,
    ) -> Result<()> {
        // v1.45：问题卡已回答（reply.answers 为 Some）→ decision "answered" +
        // 去前缀的答案摘要；映射见 [`resolved_decision`]。
        let (decision, message) = resolved_decision(reply);
        let json = encode_approval_resolved_frame(
            &self.machine_id,
            &conv.0,
            request_id,
            decision,
            message.as_deref(),
        )?;
        self.untrack_ask(&conv.0, request_id);
        self.enqueue(json)
    }

    async fn cancel_permission_ask(&self, conv: &ConvId, request_id: &str) -> Result<()> {
        // v1.45：先移除记录（core 侧 pending 已收敛，平台表无论如何都要清），
        // 据它是否为问题卡选取消文案；未登记过（幂等重入）按普通审批。
        let removed = self.untrack_ask(&conv.0, request_id);
        let text = ask_cancel_text(removed.is_some_and(|a| a.questions.is_some()), false);
        let json = encode_approval_resolved_frame(
            &self.machine_id,
            &conv.0,
            request_id,
            "cancelled",
            Some(text),
        )?;
        self.enqueue(json)
    }

    async fn cancel_all_permission_asks(&self, conv: &ConvId) -> Result<()> {
        // 该 conv 记录中的全部 pending 逐条发 approval_resolved(cancelled)
        // （按请求先后；v1.42 记录升级为完整 PendingAsk，request_id 取字段）。
        let drained = lock_or_recover(&self.pending_asks)
            .remove(&conv.0)
            .unwrap_or_default();
        for ask in drained {
            // v1.45：问题卡说「提问已取消」，普通审批文案不变。
            let text = ask_cancel_text(ask.questions.is_some(), true);
            let json = encode_approval_resolved_frame(
                &self.machine_id,
                &conv.0,
                &ask.request_id,
                "cancelled",
                Some(text),
            )?;
            self.enqueue(json)?;
        }
        Ok(())
    }

    /// 强制重连：notify_one 存 permit，client run task 的 select 消费后丢弃
    /// 连接 future 断开重连（退避重置为 1s）。
    async fn reconnect(&self) -> Result<()> {
        self.reconnect.notify_one();
        Ok(())
    }

    async fn doctor_probes(&self) -> Vec<String> {
        let state = if self.is_online() {
            "在线"
        } else {
            "重连中"
        };
        vec![format!(
            "✅ relay 连接：{state}（{}，machine={}）",
            self.relay_url, self.machine_id
        )]
    }

    /// v1.6 工作空间：终端 `/cd` 成功后实时推 conv_workdir 增量帧（同步
    /// best-effort——try_send 入队，队列满丢帧 warn，下条消息触发的快照
    /// 兜底；trait 约定本方法不得 IO/await）。帧带本机 machine（v1.1 出站
    /// 帧必带——SPA 增量合并按来源机器）。
    fn on_workdir_changed(&self, conv: &ConvId, path: &str) {
        match encode_conv_workdir_frame(&self.machine_id, &conv.0, path) {
            Ok(json) => {
                if let Err(e) = self.enqueue(json) {
                    warn!(
                        target: TARGET,
                        conv = %conv.0,
                        error = %e,
                        "conv_workdir 增量帧入队失败，丢弃（下条快照兜底）"
                    );
                }
            }
            Err(e) => warn!(
                target: TARGET,
                conv = %conv.0,
                error = %e,
                "conv_workdir 增量帧序列化失败"
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    //! 逻辑测试不连真实 relay（地址用 loopback 拒连端口，后台任务退避空转，
    //! wecom 同款手法）；端到端行为见 tests/web_loopback.rs。

    use super::*;
    use std::path::{Path, PathBuf};
    use std::time::Duration;

    use crate::models::{CliModels, CliSource};
    use imagent_core::peer::{WindowEvent, WindowEventKind, WindowStatus};
    use imagent_core::{Backend, CardPhase, CardTerminal};
    use imagent_store::{OutboundRow, SessionRow, OUTBOUND_RETAIN};

    use super::workspace::handle_workspace_action;

    /// 工作空间直测的 machine 断言锚点（出站帧必带，v1.1 语义）。
    pub(crate) const TEST_MACHINE: &str = "test-mac";

    /// 测试用临时 store（真实 sqlite，临时目录——工作空间泵的 KV 读写走
    /// 与生产同一条路径）。路径唯一性不能依赖 SystemTime 纳秒（实际分辨率
    /// 约微秒级，并行测试同时构造 store 会碰撞同名 db 文件导致测试间数据
    /// 互串——曾致 collect_session_entries_* 族 1/5~1/10 偶发失败）；
    /// pid + 原子计数器 = 进程内绝对唯一。
    pub(crate) static STORE_SEQ: std::sync::atomic::AtomicU64 =
        std::sync::atomic::AtomicU64::new(0);

    pub(crate) async fn test_store() -> Store {
        let n = STORE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "imagent-web-platform-{}-{n}.sqlite",
            std::process::id()
        ));
        Store::open(&p).await.expect("open store")
    }

    /// 通过 validate_workdir 的测试目录（绝对 + is_dir + 非过宽）。
    pub(crate) fn valid_dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("imagent-web-ws-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    pub(crate) async fn offline_platform() -> WebPlatform {
        offline_platform_with_store(test_store().await).await
    }

    /// [`offline_platform`] 的 store 注入形态（v1.8 落盘测试用：平台与断言
    /// 共享同一 store 句柄——落盘是 spawn 出去的异步任务，只能从库侧观测）。
    async fn offline_platform_with_store(store: Store) -> WebPlatform {
        // Token 凭证 → E2E 身份不装配（无文件 IO），new_with_e2e 的路径仅
        // 满足签名（避免 new 的缺省路径锚定真实 ~/.imagent）。
        let e2e_key = std::env::temp_dir().join("imagent-web-platform-e2e-unused");
        WebPlatform::new_with_e2e(
            "ws://127.0.0.1:1/gateway".into(),
            GatewayCredential::Token("unused-token".into()),
            "default".into(),
            "test-mac".into(),
            &e2e_key,
            store,
            valid_dir(),
            empty_models(),
            Vec::new(),            // 空名单 → 快照 backends 段整段缺席（既有测试零感知）
            AsrContext::default(), // 未配置 → 快照 asr 段整段缺席（既有测试零感知）
            300,                   // 审批超时预算（timeoutSecs 断言数据源）
            None,                  // v1.53 未配 SOCKS5 代理 → 直连（既有测试零感知）
        )
    }

    /// 出站帧注入的测试夹具（v1.36 at 同源测试用）：替换平台的 outbound_tx
    ///（子模块直取私有字段，同 offline_platform_with_push_capture 手法；
    /// client 持有的原 rx 随假连接空转），实时帧可从 test rx 观察。
    pub(crate) async fn offline_platform_with_outbound_capture(
        store: Store,
    ) -> (WebPlatform, mpsc::Receiver<String>) {
        let mut p = offline_platform_with_store(store).await;
        let (tx, rx) = mpsc::channel::<String>(OUTBOUND_CHANNEL_CAPACITY);
        p.outbound_tx = tx;
        (p, rx)
    }

    /// v1.44 `on_message_rejected`：三种原因各入队恰一帧 `ack{rejected}`
    /// （字节级；reason / message 取 core 的 `MessageRejectReason` 字面量），
    /// machine 为本机身份，不带任何其它出站帧。
    #[tokio::test]
    async fn on_message_rejected_enqueues_rejected_ack() {
        use imagent_core::MessageRejectReason::{NotAllowed, PeerUnreachable, QueueFull};
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        for (reason, code, text) in [
            (NotAllowed, "not_allowed", "发送者未获授权，消息未被处理"),
            (QueueFull, "queue_full", "排队消息过多，这条被丢弃"),
            (
                PeerUnreachable,
                "peer_unreachable",
                "窗口不在线或已退出，消息未送达",
            ),
        ] {
            p.on_message_rejected(&ConvId("web:s-1".into()), "m_1a2b3c4d", reason);
            let frame = rx.try_recv().expect("应恰有一帧 ack 入队");
            assert_eq!(
                frame,
                format!(
                    r#"{{"v":1,"type":"ack","machine":"test-mac","clientId":"m_1a2b3c4d","convId":"web:s-1","status":"rejected","reason":"{code}","message":"{text}"}}"#
                )
            );
        }
        assert!(rx.try_recv().is_err(), "恰三帧，无多余出站帧");
        drop(p);
    }

    /// Drop 平台必须 cancel 停机信号（后台任务连动退出）。
    #[tokio::test]
    async fn drop_platform_cancels_shutdown_token() {
        let p = offline_platform().await;
        let token = p.shutdown.clone();
        assert!(!token.is_cancelled());
        drop(p);
        assert!(token.is_cancelled(), "Drop 必须 cancel 停机信号");
    }

    /// B1：caps 声明与覆写清单一致性（钉值防漂移，对照 capabilities() 旁注释）。
    #[tokio::test]
    async fn web_caps_match_overrides() {
        let p = offline_platform().await;
        assert_eq!(
            p.capabilities(),
            PlatformCaps::CARDS | PlatformCaps::ASK | PlatformCaps::RECONNECT,
            "web 声明 cards+ask+reconnect"
        );
        assert_eq!(p.name(), "web");
        assert!(p.supports_streaming_card(&ConvId("web:x".into())));
        // send_media 覆写为显式 Err → MEDIA_UPLOAD 不声明（覆写≠支持）。
        assert!(!p.capabilities().contains(PlatformCaps::MEDIA_UPLOAD));
        drop(p);
    }

    /// doctor_probes：离线（初始未连接）显示重连中；在线标志翻转后显示在线。
    #[tokio::test]
    async fn doctor_probes_reflect_online_state() {
        let p = offline_platform().await;
        let probes = p.doctor_probes().await;
        assert_eq!(probes.len(), 1);
        assert!(
            probes[0].contains("重连中") && probes[0].contains("ws://127.0.0.1:1/gateway"),
            "{}",
            probes[0]
        );
        // 直接翻 client 维护的标志（在线翻转路径由回环测试覆盖真连接）。
        p.online.store(true, Ordering::Relaxed);
        let probes = p.doctor_probes().await;
        assert!(probes[0].contains("在线"), "{}", probes[0]);
        drop(p);
    }

    /// send_media 显式 Err（不谎报 Ok）。
    #[tokio::test]
    async fn send_media_errors_explicitly() {
        let p = offline_platform().await;
        let e = p
            .send_media(
                &ConvId("web:x".into()),
                &MediaRef {
                    kind: "image".into(),
                    url: "/tmp/a.png".into(),
                },
                &ReplyHint::None,
            )
            .await
            .unwrap_err();
        assert!(format!("{e}").contains("媒体"), "{e}");
        drop(p);
    }

    /// v1.8 mock backend（只读 model()——models.current 数据源；run 不可达）。
    pub(crate) struct TestBackend(pub(crate) Option<String>);

    #[async_trait]
    impl Backend for TestBackend {
        async fn run(
            &self,
            _ctx: imagent_core::RoundContext<'_>,
            _prompt: &str,
            _session: Option<&imagent_core::SessionId>,
            _chunks: tokio::sync::mpsc::Sender<imagent_core::AgentChunk>,
        ) -> Result<imagent_core::RunOutcome> {
            Err(CoreError::Platform(
                "test",
                "mock backend 不执行 run".into(),
            ))
        }

        fn name(&self) -> &'static str {
            "test"
        }

        fn model(&self) -> Option<String> {
            self.0.clone()
        }
    }

    /// 既有动作测试的空模型上下文（official 两后端全空 + 无 CLI 映射 → models
    /// 段整段缺席，快照字节与 v1.6/v1.7 一致——断言不依赖运行机器的
    /// ~/.claude 状态，确定性钉住）。
    pub(crate) fn empty_models() -> ModelsContext {
        ModelsContext {
            backend: Arc::new(TestBackend(None)),
            official: imagent_core::OfficialModels::default(),
            list_models: None,
        }
    }

    /// 处理一条动作并取回全部出站帧（解析为 Value 便于断言）。
    /// machine 固定 TEST_MACHINE（出站帧 machine 断言锚点）。
    pub(crate) async fn run_action(
        store: &Store,
        default: &Path,
        act: InboundAction,
    ) -> Vec<serde_json::Value> {
        run_action_with(
            store,
            default,
            &empty_models(),
            &[],
            &CliSource::Claude(CliModels::default()),
            act,
        )
        .await
    }

    /// [`run_action`] 的 v1.8 全参形态（模型上下文 + CLI/codex 配置快照 +
    /// v1.36 引擎名单可注入）。v1.41.3 conv_delete 测试经
    /// [`run_action_with_probe`]（注入活跃轮探针）。
    pub(crate) async fn run_action_with(
        store: &Store,
        default: &Path,
        models: &ModelsContext,
        backends: &[String],
        cli: &CliSource,
        act: InboundAction,
    ) -> Vec<serde_json::Value> {
        run_action_with_probe(
            store,
            default,
            models,
            backends,
            cli,
            act,
            Arc::new(Mutex::new(CardCache::default())),
            Arc::new(Mutex::new(None)),
        )
        .await
    }

    /// [`run_action_with`] 的 v1.41.3 全参形态（卡片缓存 + 活跃轮探针槽位
    /// 可注入——conv_delete 三处删除/busy 拒绝断言用）。
    #[allow(clippy::too_many_arguments)] // 测试夹具透传生产参数表
    pub(crate) async fn run_action_with_probe(
        store: &Store,
        default: &Path,
        models: &ModelsContext,
        backends: &[String],
        cli: &CliSource,
        act: InboundAction,
        cards: Arc<Mutex<CardCache>>,
        probe: Arc<Mutex<Option<RoundProbe>>>,
    ) -> Vec<serde_json::Value> {
        let (tx, mut rx) = mpsc::channel::<String>(32);
        handle_workspace_action(
            TEST_MACHINE,
            store,
            default,
            models,
            backends,
            cli,
            &disabled_titles(store),
            false, // v1.40 asr 能力位：既有动作测试缺省关闭（快照字节与 v1.36 一致）
            &cards,
            &probe,
            act,
            &tx,
        )
        .await;
        let mut out = Vec::new();
        while let Ok(json) = rx.try_recv() {
            out.push(serde_json::from_str(&json).unwrap());
        }
        out
    }

    /// 禁用语义标题的生成器（既有动作测试注入）：假执行器恒失败——懒触发
    /// 路径走通但零副作用（不依赖运行机器上的 claude，确定性钉住）。
    pub(crate) fn disabled_titles(store: &Store) -> TitleGen {
        TitleGen::with_runner(
            store.clone(),
            std::sync::Arc::new(|_argv: Vec<String>, _cwd: PathBuf| {
                let fut: futures::future::BoxFuture<'static, std::result::Result<String, String>> =
                    Box::pin(async { Err("测试禁用语义标题".into()) });
                fut
            }),
            Duration::from_millis(10),
        )
    }

    pub(crate) fn media_b64(bytes: &[u8]) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    /// 种子一条 session 行（主表 + 历史副表同事务写入，updated_at=now）。
    pub(crate) async fn seed_session(
        store: &Store,
        conv: &str,
        name: Option<&str>,
        first_prompt: Option<&str>,
    ) {
        store
            .upsert_session(&SessionRow {
                conv_id: conv.into(),
                session_id: format!("s-{conv}"),
                agent_kind: "claude".into(),
                workdir: "/w".into(),
                name: name.map(String::from),
                created_at: 0,
                updated_at: 0, // upsert 实际落库取 now_secs()，此处不生效
                first_prompt: first_prompt.map(String::from),
                task_todos: None,
            })
            .await
            .unwrap();
    }

    // ---- v1.8 出站落盘 + history 泵（outbound_log 读写路径直测：store +
    // 出站 channel 注入，不经网络；帧映射/组帧字节级见 lib.rs 测试）----

    /// 测试用卡片骨架（phase/terminal 可调）。
    pub(crate) fn v18_card(text: &str, terminal: CardTerminal) -> OutboundCard {
        OutboundCard {
            text: text.into(),
            tool_calls: vec![],
            thoughts: vec![],
            todos: vec![],
            phase: CardPhase::Outputting,
            queued_hint: None,
            run_secs: 1,
            usage_display: None,
            task_digest: None,
            background_incomplete: None,
            terminal,
        }
    }

    /// 等待异步落盘达到目标行数（spawn 的短任务写库，只能轮询观测）。
    pub(crate) async fn wait_outbound_rows(
        store: &Store,
        conv: &str,
        want: usize,
    ) -> Vec<OutboundRow> {
        for _ in 0..250 {
            if let Ok(page) = store.list_outbound_since(conv, 0, OUTBOUND_RETAIN).await {
                if page.rows.len() >= want {
                    return page.rows;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("等待 outbound_log 落盘 {want} 行超时（5s）");
    }

    /// 落盘写入点（任务验收项）：text 帧落 kind=text（truncate_text 截断文 +
    /// at 毫秒——v1.59 三方同文口径，短文与原文逐字节一致）；card 流式中间帧
    ///（state=streaming）不落；card 终态帧（state=done）落 kind=card 且同
    /// messageId 幂等（重复终态只落一次）。
    #[tokio::test]
    async fn outbound_log_persists_text_and_terminal_card_idempotently() {
        let store = test_store().await;
        let p = offline_platform_with_store(store.clone()).await;
        let conv = ConvId("web:log".into());

        // text 出站成功 → 异步落一行 kind=text（payload 含正文与 at）。
        p.send_text(&conv, "你好，世界", &ReplyHint::None)
            .await
            .unwrap();
        let rows = wait_outbound_rows(&store, &conv.0, 1).await;
        assert_eq!(rows[0].kind, "text");
        let payload: serde_json::Value = serde_json::from_str(&rows[0].payload).unwrap();
        assert_eq!(
            payload["text"], "你好，世界",
            "落盘 = truncate_text 产出（短文恒等，与实时帧同文）"
        );
        assert!(
            payload["at"].as_i64().is_some_and(|a| a > 0),
            "at 为 unix 毫秒"
        );

        // 流式中间帧（Running → state=streaming）：不落盘（非终态无 spawn，
        // 此刻 text 行已确认入库，行数不变即证明）。
        let msg_id = p
            .send_card(
                &conv,
                &v18_card("流式中", CardTerminal::Running),
                &ReplyHint::None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            store
                .list_outbound_since(&conv.0, 0, OUTBOUND_RETAIN)
                .await
                .unwrap()
                .rows
                .len(),
            1,
            "流式中间帧不应落盘"
        );

        // 终态 patch（Done → state=done）：落一行 kind=card（messageId + 完整
        // CardPayload）。
        p.update_card(
            &conv,
            &msg_id,
            &v18_card("结论", CardTerminal::Done),
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let rows = wait_outbound_rows(&store, &conv.0, 2).await;
        assert_eq!(rows[1].kind, "card");
        let payload: serde_json::Value = serde_json::from_str(&rows[1].payload).unwrap();
        assert_eq!(payload["messageId"], msg_id);
        assert_eq!(payload["card"]["text"], "结论", "CardPayload 完整 JSON");
        assert_eq!(payload["card"]["terminal"], "done");

        // 同 messageId 重复终态（如 sync 后补 patch）：幂等跳过（register 同步
        // 拒绝、无 spawn），仍 2 行。
        p.update_card(
            &conv,
            &msg_id,
            &v18_card("结论2", CardTerminal::Done),
            &ReplyHint::None,
        )
        .await
        .unwrap();
        assert_eq!(
            store
                .list_outbound_since(&conv.0, 0, OUTBOUND_RETAIN)
                .await
                .unwrap()
                .rows
                .len(),
            2,
            "同 messageId 终态只落一次"
        );
        drop(p);
    }

    /// P0 修复回归：合成卡片 id 含构造期时间锚（`web-card-<boot_ms>-<n>`），
    /// 同代内时间锚段恒定、`<n>` 段单调递增——同代顺序可读性由 `<n>` 维持，
    /// 跨代唯一性由时间锚保证（跨代 / 同 store 重启形态用例见
    /// web_loopback `loopback_card_message_id_distinct_across_platform_restarts`）。
    #[tokio::test]
    async fn card_message_id_time_anchored_and_monotonic_within_generation() {
        let p = offline_platform().await;
        let conv = ConvId("web:id".into());

        let mut ids = Vec::new();
        for _ in 0..3 {
            ids.push(
                p.send_card(
                    &conv,
                    &v18_card("流式中", CardTerminal::Running),
                    &ReplyHint::None,
                )
                .await
                .unwrap()
                .unwrap(),
            );
        }

        // 格式：web-card-<unix_ms>-<n>，两段均为纯数字。
        let parsed: Vec<(u64, u64)> = ids
            .iter()
            .map(|id| {
                let rest = id
                    .strip_prefix("web-card-")
                    .unwrap_or_else(|| panic!("前缀 web-card-：{id}"));
                let (ms, n) = rest
                    .split_once('-')
                    .unwrap_or_else(|| panic!("时间锚-序号两段：{id}"));
                (
                    ms.parse().unwrap_or_else(|_| panic!("时间锚为数字：{id}")),
                    n.parse().unwrap_or_else(|_| panic!("序号为数字：{id}")),
                )
            })
            .collect();

        // 时间锚：构造期一次取定 → 同代恒定，且为近期 unix 毫秒。
        let now = unix_millis();
        for (ms, _) in &parsed {
            assert_eq!(*ms, parsed[0].0, "同代时间锚恒定：{ids:?}");
            assert!(
                now >= *ms && now - *ms < 60_000,
                "时间锚应为近期 unix 毫秒：{ms} vs now {now}"
            );
        }
        // 序号段：同代内单调递增。
        for w in parsed.windows(2) {
            assert!(w[0].1 < w[1].1, "同代序号单调递增：{ids:?}");
        }
        drop(p);
    }

    /// v1.36 at 同源（本批核心）：send_text 一次取值——实时 text 帧携带
    /// `at`（number），落盘行 payload 的 `at` 与实时帧**相等**（SPA 跨两路
    /// 按 (text, at) 精确去重的事实源）。帧侧观察经 outbound capture 夹具，
    /// 行侧经 wait_outbound_rows 轮询（spawn 落库有异步窗口）。
    #[tokio::test]
    async fn text_frame_at_matches_outbound_log_row() {
        let store = test_store().await;
        let (p, mut rx) = offline_platform_with_outbound_capture(store.clone()).await;
        let conv = ConvId("web:at".into());

        p.send_text(&conv, "你好，世界", &ReplyHint::None)
            .await
            .unwrap();

        // 实时帧 JSON 含 at（number）。
        let json = rx.recv().await.expect("实时 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "text");
        let at = v["at"]
            .as_u64()
            .expect("实时 text 帧应带 at（unix 毫秒 number）");

        // 落盘行 payload 的 at 与实时帧相等（同源断言）。
        let rows = wait_outbound_rows(&store, &conv.0, 1).await;
        assert_eq!(rows[0].kind, "text");
        let payload: serde_json::Value = serde_json::from_str(&rows[0].payload).unwrap();
        assert_eq!(
            payload["at"].as_u64(),
            Some(at),
            "落盘行 at 必须等于实时帧 at（一次取值同源）"
        );
        drop(p);
    }

    /// v1.41.8 用户自发文本镜像：`send_user_text` 出站帧带 `"self":true`，落盘
    /// 行 payload 同带 `"self":true` 且 `at` 与实时帧相等（同源，history 重放
    /// 条目据此仍是用户气泡）；同 conv 的普通 `send_text` 帧与落盘行均**不含**
    /// self 键（旧形态不变的回归钉）。落盘行按 payload 正文定位——两条落盘
    /// 是各自 spawn 的短任务，入库先后不保证。
    #[tokio::test]
    async fn user_text_frame_and_outbound_log_row_carry_self() {
        let store = test_store().await;
        let (p, mut rx) = offline_platform_with_outbound_capture(store.clone()).await;
        let conv = ConvId("peer:win-a".into());

        p.send_user_text(&conv, "帮我跑下构建", &ReplyHint::None)
            .await
            .unwrap();
        let json = rx.recv().await.expect("用户镜像 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "text");
        assert_eq!(v["self"], true, "用户自发文本镜像帧带 self:true：{v}");
        assert_eq!(v["convId"], "peer:win-a");
        assert_eq!(v["text"], "帮我跑下构建");
        let at = v["at"].as_u64().expect("实时帧应带 at（unix 毫秒 number）");

        // 同 conv 紧随其后的普通文本（窗口回复形态）：帧不带 self 键。
        p.send_text(&conv, "窗口的回复", &ReplyHint::None)
            .await
            .unwrap();
        let json = rx.recv().await.expect("普通 text 帧应入出站通道");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert!(v.get("self").is_none(), "普通 text 帧不得带 self 键：{v}");

        let rows = wait_outbound_rows(&store, &conv.0, 2).await;
        let payload_of = |text: &str| -> serde_json::Value {
            let row = rows
                .iter()
                .find(|r| r.payload.contains(text))
                .unwrap_or_else(|| panic!("outbound_log 应含「{text}」行：{rows:?}"));
            assert_eq!(row.kind, "text");
            serde_json::from_str(&row.payload).unwrap()
        };
        let mirror = payload_of("帮我跑下构建");
        assert_eq!(
            mirror["self"], true,
            "落盘 payload 带 self（history 重放仍为用户气泡）"
        );
        assert_eq!(
            mirror["text"], "帮我跑下构建",
            "落盘 = truncate_text 产出（短文恒等，v1.59 三方同文口径）"
        );
        assert_eq!(
            mirror["at"].as_u64(),
            Some(at),
            "落盘行 at 必须等于实时帧 at（一次取值同源）"
        );
        let plain = payload_of("窗口的回复");
        assert!(
            plain.get("self").is_none(),
            "普通文本落盘行不得带 self 键：{plain}"
        );
        drop(p);
    }

    // ---- v1.10 push_notify 埋点（mock 观察：替换 push 通道，直测事件触发
    // 与查重；帧字节级与中继侧解析见 lib.rs / relay push.rs 测试）----

    /// push 通道注入的测试夹具：替换平台的 push_tx（子模块直取私有字段，
    /// client 持有的原 rx 随假连接空转），事件可从 test rx 观察。
    pub(crate) async fn offline_platform_with_push_capture(
    ) -> (WebPlatform, mpsc::Receiver<PushEvent>) {
        let mut p = offline_platform().await;
        let (tx, rx) = mpsc::channel::<PushEvent>(PUSH_CHANNEL_CAPACITY);
        p.push_tx = tx;
        (p, rx)
    }

    /// 埋点触发矩阵（mock 观察）：流式中间帧不触发；终态 done/error 各触发
    /// round_done/round_error 且 title 取 task_digest；审批触发 approval 且
    /// title=工具名；同 messageId 重复终态不重复触发（与落盘同查重闸）。
    #[tokio::test]
    async fn push_notify_events_on_terminal_and_approval() {
        let (p, mut rx) = offline_platform_with_push_capture().await;
        let conv = ConvId("web:push".into());

        // 流式中间帧：不触发。
        let msg_id = p
            .send_card(
                &conv,
                &v18_card("流式中", CardTerminal::Running),
                &ReplyHint::None,
            )
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "流式中间帧不应触发 push");

        // 终态 done：round_done + title 取 task_digest 优先。
        let mut done_card = v18_card("结论文本", CardTerminal::Done);
        done_card.task_digest = Some("统计 Cargo 依赖".into());
        p.update_card(&conv, &msg_id, &done_card, &ReplyHint::None)
            .await
            .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("终态应触发 push 事件")
            .expect("通道开着");
        assert_eq!(ev.kind, PushNotifyKind::RoundDone);
        assert_eq!(ev.conv_id, "web:push");
        assert_eq!(ev.title, "统计 Cargo 依赖", "title 取 task_digest");

        // 同 messageId 重复终态：不重复触发（查重闸）。
        p.update_card(
            &conv,
            &msg_id,
            &v18_card("结论2", CardTerminal::Done),
            &ReplyHint::None,
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "同 messageId 终态只推一次");

        // 终态 error：round_error + title 兜底取正文。
        p.send_card(
            &conv,
            &v18_card("炸了", CardTerminal::Error("boom".into())),
            &ReplyHint::None,
        )
        .await
        .unwrap()
        .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("error 终态应触发")
            .expect("通道开着");
        assert_eq!(ev.kind, PushNotifyKind::RoundError);
        assert_eq!(ev.title, "炸了", "无 task_digest 时取正文");

        // 审批请求：approval + title=工具名。
        p.send_permission_ask(&conv, "req-1", "Bash", "rm -rf /tmp/x", &ReplyHint::None)
            .await
            .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("审批应触发")
            .expect("通道开着");
        assert_eq!(ev.kind, PushNotifyKind::Approval);
        assert_eq!(ev.conv_id, "web:push");
        assert_eq!(ev.title, "Bash");
        drop(p);
    }

    /// v1.37：approval_request 帧下发审批超时预算——platform 直测（构造注入
    /// 非零值 → send_permission_ask 出站帧含 timeoutSecs，SPA 倒计时数据源；
    /// 构造参 → 帧字段透传链路钉住。两形态编码断言在 lib.rs
    /// `approval_frames_shape`）。
    #[tokio::test]
    async fn send_permission_ask_frame_carries_timeout_secs() {
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        p.send_permission_ask(
            &ConvId("web:t".into()),
            "req-t",
            "Bash",
            "rm -rf /tmp/x",
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("帧应出站")
            .expect("通道开着");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["type"], "approval_request");
        assert_eq!(v["timeoutSecs"], 300, "构造注入的审批超时预算随帧下发");
        drop(p);
    }

    /// 埋点 title 规整贯通：审批工具名前后空白被 trim（push_notify_title
    /// 在埋点路径生效）。
    #[tokio::test]
    async fn push_notify_ask_title_is_trimmed() {
        let (p, mut rx) = offline_platform_with_push_capture().await;
        p.send_permission_ask(
            &ConvId("web:t".into()),
            "req-2",
            "  WebFetch  ",
            "https://…",
            &ReplyHint::None,
        )
        .await
        .unwrap();
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("审批应触发")
            .expect("通道开着");
        assert_eq!(ev.title, "WebFetch");
        drop(p);
    }

    /// v1.42 窗口回信推送：on_peer_reply → PushEvent{kind: PeerReply, conv_id =
    /// `peer:<窗口名>`（完整 conv）, title = 回信正文 trim 后的前 32 码点}；
    /// 每次钩子恰一条事件；超长正文截到 32 码点（中文不劈半）；空白正文 →
    /// title 空串（契约：前端有兜底文案）。
    #[tokio::test]
    async fn peer_reply_pushes_peer_reply_notify() {
        /// 读下一条推送事件（钩子经 spawn 短任务入队，2s 内必到）。
        async fn recv_event(rx: &mut mpsc::Receiver<PushEvent>) -> PushEvent {
            tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("on_peer_reply 应触发推送事件")
                .expect("通道开着")
        }

        let (p, mut rx) = offline_platform_with_push_capture().await;

        // 常规回信：kind / convId / title（trim 后）。
        p.on_peer_reply(&ConvId("peer:x".into()), "  已修好，测试全绿  ")
            .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::PeerReply);
        assert_eq!(ev.conv_id, "peer:x", "convId = peer:<窗口名> 完整 conv");
        assert_eq!(ev.title, "已修好，测试全绿", "回信正文 trim 后的摘要");
        // 恰一条（钩子不重复推送）。
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "on_peer_reply 恰推一条"
        );

        // 超长正文：title 截到 32 码点。
        let long = format!("{}尾巴", "修".repeat(40));
        p.on_peer_reply(&ConvId("peer:y".into()), &long).await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::PeerReply);
        assert_eq!(ev.conv_id, "peer:y");
        assert_eq!(
            ev.title.chars().count(),
            crate::PUSH_TITLE_MAX_CHARS,
            "超长回信截到 32 码点"
        );
        assert_eq!(ev.title, "修".repeat(32));

        // 空白正文：title 空串（契约）。
        p.on_peer_reply(&ConvId("peer:z".into()), " \n\t ").await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::PeerReply);
        assert_eq!(ev.conv_id, "peer:z");
        assert_eq!(ev.title, "", "空白正文的 title 为空串");
        drop(p);
    }

    // ---- v1.43 本地窗口快照（windows_query / window_watch → windows 帧）+ 窗口事件推送 ----
    // 真实 WS 回环（E2E enc 包裹、window_watch 经 client 层）见 tests/web_loopback.rs；
    // 此处直测 sync 泵的 Windows 分支与两个平台钩子。

    /// 测试用 peer 共享态：已建基线的两窗口快照（win-a idle / win-b busy）+ 钩子已装。
    pub(crate) fn windows_test_state() -> Arc<PeerState> {
        let state = Arc::new(PeerState::new());
        let w = |name: &str, status: WindowStatus, started: i64| WindowInfo {
            name: name.into(),
            status,
            waiting_for: None,
            cwd: format!("/tmp/{name}"),
            started_at: Some(started),
            status_updated_at: Some(1_000),
            watched: false,
        };
        let _ = state.apply_snapshot(
            &[
                w("win-a", WindowStatus::Idle, 200),
                w("win-b", WindowStatus::Busy, 100),
            ],
            Instant::now(),
        );
        state.set_hook_installed(true);
        state
    }

    /// `windows_test_state` 对应的 windows 帧（machine = test-mac）；`watched_b`
    /// = win-b 的关注态，`hook_installed` = 帧里的 hookInstalled。
    pub(crate) fn windows_frame_json(watched_b: bool, hook_installed: bool) -> String {
        format!(
            r#"{{"v":1,"type":"windows","machine":"{TEST_MACHINE}","hookInstalled":{hook_installed},"items":[{{"name":"win-a","status":"idle","cwd":"/tmp/win-a","startedAt":200,"statusUpdatedAt":1000,"watched":false}},{{"name":"win-b","status":"busy","cwd":"/tmp/win-b","startedAt":100,"statusUpdatedAt":1000,"watched":{watched_b}}}]}}"#
        )
    }

    /// v1.43 `on_windows_changed`（轮询发现快照变化时的主动推送）：编成同一
    /// 形态的 `windows` 帧入队，hookInstalled 取共享态当前值。
    #[tokio::test]
    async fn on_windows_changed_enqueues_windows_frame() {
        let (p, mut rx) = offline_platform_with_outbound_capture(test_store().await).await;
        let state = windows_test_state();
        p.set_peer_state(state.clone());
        p.on_windows_changed(&state.windows());
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("应出一帧 windows")
            .expect("通道开着");
        assert_eq!(json, windows_frame_json(false, true));
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "一次通知恰一帧"
        );
        // 空快照（窗口全部下线）：items 为空数组，键不省略。
        p.on_windows_changed(&[]);
        let json = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("空快照照常出帧")
            .expect("通道开着");
        assert_eq!(
            json,
            format!(
                r#"{{"v":1,"type":"windows","machine":"{TEST_MACHINE}","hookInstalled":true,"items":[]}}"#
            )
        );
        drop(p);
    }

    /// v1.43 `on_window_event`：跑完一轮 → push_notify kind=window_turn_end，
    /// 进入 waiting → kind=window_waiting；convId = `peer:<窗口名>` 完整 conv；
    /// title = conv 剥 `peer:` 前缀后的窗口名（截 32 码点）。每次钩子恰一条事件。
    #[tokio::test]
    async fn on_window_event_pushes_window_kinds() {
        async fn recv_event(rx: &mut mpsc::Receiver<PushEvent>) -> PushEvent {
            tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .expect("on_window_event 应触发推送事件")
                .expect("通道开着")
        }
        let (p, mut rx) = offline_platform_with_push_capture().await;
        let event = |kind: WindowEventKind| WindowEvent {
            name: "win-a".into(),
            kind,
            waiting_for: None,
            push: true,
        };

        p.on_window_event(
            &ConvId("peer:win-a".into()),
            &event(WindowEventKind::TurnEnd),
        )
        .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::WindowTurnEnd);
        assert_eq!(ev.conv_id, "peer:win-a", "convId = peer:<窗口名> 完整 conv");
        assert_eq!(ev.title, "win-a", "title = conv 剥 peer: 前缀");

        p.on_window_event(
            &ConvId("peer:win-b".into()),
            &event(WindowEventKind::Waiting),
        )
        .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.kind, PushNotifyKind::WindowWaiting);
        assert_eq!(ev.conv_id, "peer:win-b");
        assert_eq!(ev.title, "win-b");

        // 超长窗口名截到 32 码点；恰一条。
        let long = "窗".repeat(40);
        p.on_window_event(
            &ConvId(format!("peer:{long}")),
            &event(WindowEventKind::TurnEnd),
        )
        .await;
        let ev = recv_event(&mut rx).await;
        assert_eq!(ev.title, "窗".repeat(crate::PUSH_TITLE_MAX_CHARS));
        assert_eq!(ev.kind, PushNotifyKind::WindowTurnEnd);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), rx.recv())
                .await
                .is_err(),
            "on_window_event 恰推一条"
        );
        drop(p);
    }
}
