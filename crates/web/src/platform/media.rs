//! 媒体泵（v1.7 媒体上行：message 帧 media 段——校验 + 落盘 + 合成投递；v1.44 clientId 回执）。

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use imagent_core::{InboundMessage, MediaRef};

use crate::{encode_ack_frame, encode_error_frame, AckStatus, InboundAction, TARGET};

use super::shared::{
    enqueue_ack_best_effort, enqueue_best_effort, MEDIA_INVALID_CODE, MEDIA_MAX_BYTES,
    MEDIA_NAME_MAX_CHARS, MEDIA_TOO_LARGE_CODE,
};

// ---------------------------------------------------------------------------
// 媒体泵（v1.7 媒体上行：message 帧 media 段——校验 + 落盘 + 合成投递）
// ---------------------------------------------------------------------------

/// 媒体泵主循环：消费 client 转来的 MediaMessage 动作。文件系统 IO（b64
/// 解码 + 写盘）在本泵内 await——不阻塞 client 收发循环；平台 Drop 时经
/// shutdown token 连动退出。`media_dir` 生产为 `<imagent_home>/media`（与
/// ilink 入站媒体同目录，7 天 GC 同源兜底），测试注入临时目录。
pub(crate) async fn serve_media_messages(
    mut media_rx: mpsc::Receiver<InboundAction>,
    machine_id: String,
    media_dir: PathBuf,
    inbound_tx: mpsc::Sender<InboundMessage>,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            act = media_rx.recv() => {
                let Some(act) = act else {
                    break; // client 退出（platform drop 连动），无后续动作
                };
                process_media_message(&machine_id, &media_dir, act, &inbound_tx, &outbound_tx).await;
            }
        }
    }
    debug!(target: TARGET, "媒体泵退出");
}

/// 处理一条媒体消息（契约 A 全链）：b64 解码 → 校验（mime 须 image/*、解码
/// ≤8MB）→ 落盘（路径模板与安全化见 [`persist_up_media`]）→ 合成
/// InboundMessage（text 非空才 Some，media 引用落盘路径）投 inbound channel。
/// 任一步失败：回 error 帧（media_too_large / media_invalid）且**不投递消息**
/// （半途写坏的文件留给媒体目录 7 天 GC）。已知取舍：媒体消息经本泵多一跳，
/// 与随后到达的纯文本消息可能乱序——dispatch 按 conv 队列消费，影响仅为
/// 用户主动「先图后文」的展示序，不破坏正确性。
///
/// v1.44：帧带合规 `clientId` 时，合成消息**进入 inbound channel 成功之后**
/// 回一帧 `ack{received}`（与 client 层对纯文本消息的回执同一语义、同一时刻
/// 定义；媒体消息多这一跳，「已接下」的时刻在泵里而不是 client 层）。解码 /
/// 校验 / 落盘失败走 error 帧（toast），不发任何回执。
pub(crate) async fn process_media_message(
    machine: &str,
    media_dir: &Path,
    act: InboundAction,
    inbound_tx: &mpsc::Sender<InboundMessage>,
    outbound_tx: &mpsc::Sender<String>,
) {
    let InboundAction::MediaMessage {
        conv,
        text,
        media,
        client_id,
    } = act
    else {
        debug!(target: TARGET, "媒体泵收到非媒体动作，忽略");
        return;
    };
    // mime 白名单：本批仅图片（契约：其它类型拒绝）。
    if !media.mime.starts_with("image/") {
        reply_media_error(
            machine,
            outbound_tx,
            MEDIA_INVALID_CODE,
            &format!("仅支持图片（image/*），收到 {}", media.mime),
        );
        return;
    }
    // b64 解码（契约：单行无换行标准 base64，畸形即拒）。
    let bytes = {
        use base64::Engine as _;
        match base64::engine::general_purpose::STANDARD.decode(media.b64.as_bytes()) {
            Ok(b) => b,
            Err(e) => {
                reply_media_error(
                    machine,
                    outbound_tx,
                    MEDIA_INVALID_CODE,
                    &format!("base64 解码失败：{e}"),
                );
                return;
            }
        }
    };
    if bytes.len() > MEDIA_MAX_BYTES {
        // message 为契约原文（SPA 据此提示预压缩规避）。
        reply_media_error(
            machine,
            outbound_tx,
            MEDIA_TOO_LARGE_CODE,
            "图片超过 8MB 上限",
        );
        return;
    }
    let path = match persist_up_media(media_dir, &media.name, &bytes) {
        Ok(p) => p,
        Err(e) => {
            reply_media_error(
                machine,
                outbound_tx,
                MEDIA_INVALID_CODE,
                &format!("媒体落盘失败：{e}"),
            );
            return;
        }
    };
    // 回执要素在 client_id 被 move 进合成消息之前取出。
    let receipt = client_id
        .as_ref()
        .map(|client_id| (conv.clone(), client_id.clone()));
    let msg = crate::synth_media_message(
        conv.clone(),
        text,
        vec![MediaRef {
            // MediaRef 无独立 mime/name 字段（core 契约 kind+url）：kind 载
            // mime（media_hint_for 展示），name 已并入落盘文件名。
            kind: media.mime.clone(),
            url: path.to_string_lossy().into_owned(),
        }],
        client_id,
    );
    info!(
        target: TARGET,
        conv = %conv,
        path = %path.display(),
        bytes = bytes.len(),
        "媒体上行：已落盘并投递"
    );
    // 与 client 直投同款 1s 有界背压：dispatch 消费抖动不丢消息，持续满才丢弃。
    let mut delivered = false;
    match tokio::time::timeout(Duration::from_secs(1), inbound_tx.send(msg)).await {
        Ok(Ok(())) => delivered = true,
        Ok(Err(_)) => warn!(target: TARGET, "入站 channel 已关闭（platform 退出），丢弃媒体消息"),
        Err(_) => warn!(target: TARGET, "入站 channel 持续满 1s，丢弃媒体消息"),
    }
    // v1.44：只有真正进了入站 channel 才算「网关已收到」。
    if let Some((conv, client_id)) = receipt.filter(|_| delivered) {
        match encode_ack_frame(machine, &client_id, &conv, AckStatus::Received) {
            Ok(json) => enqueue_ack_best_effort(outbound_tx, json),
            Err(e) => warn!(target: TARGET, error = %e, "ack 帧序列化失败"),
        }
    }
}

/// 媒体 error 帧（复用既有 error 帧形态；code=media_too_large|media_invalid，
/// machine 为本机身份，v1.1 出站帧必带）。
pub(crate) fn reply_media_error(
    machine: &str,
    outbound_tx: &mpsc::Sender<String>,
    code: &str,
    message: &str,
) {
    match encode_error_frame(machine, code, message) {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, error = %e, "媒体 error 帧序列化失败"),
    }
}

/// media.name 安全化（契约：仅保留 [A-Za-z0-9._-]，其余替换 `_`；≤64 字符
/// 超长截断——按码点，非 ASCII 1 码点 → 1 个 `_`）。路径分隔符 `/` 同被
/// 替换，穿越片段（`../`）退化为无害平文件名。纯函数便于单测。
pub(crate) fn sanitize_media_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .take(MEDIA_NAME_MAX_CHARS)
        .collect()
}

/// 媒体落盘（契约路径模板 `<media_dir>/up-<unix_ms>-<安全化name>`）：目录
/// 不存在则创建（0755）；文件 0600（OpenOptions 带 mode 原子创建——无
/// 「先 write 后 chmod」的 umask 暴露窗口，ilink persist_media 同款纪律）。
/// 同毫秒同名重复上传按 truncate 覆盖（模板契约固定，不追加去重后缀）。
pub(crate) fn persist_up_media(
    media_dir: &Path,
    name: &str,
    bytes: &[u8],
) -> std::result::Result<PathBuf, String> {
    let build_dir = || -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut b = std::fs::DirBuilder::new();
            // recursive：父目录（<imagent_home>）缺失时一并创建；已存在不报错
            //（mode 只作用于新建目录——不动 ilink 既有目录的权限）。
            b.recursive(true).mode(0o755);
            b.create(media_dir)
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(media_dir)
        }
    };
    build_dir().map_err(|e| format!("创建媒体目录 {} 失败：{e}", media_dir.display()))?;

    let unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let path = media_dir.join(format!("up-{unix_ms}-{}", sanitize_media_name(name)));
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|e| format!("写媒体文件 {} 失败：{e}", path.display()))?;
        f.write_all(bytes)
            .map_err(|e| format!("写媒体文件 {} 失败：{e}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&path, bytes)
            .map_err(|e| format!("写媒体文件 {} 失败：{e}", path.display()))?;
    }
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::platform::tests::{media_b64, TEST_MACHINE};
    use imagent_core::ConvId;

    // ---- v1.7 媒体上行泵（process_media_message 直测：临时媒体目录 + 双通道
    // 注入，不经网络；端到端 enc 路径与 message 帧同链无需重复覆盖）----

    use crate::MediaPayload;

    /// 每测试独立的临时媒体目录（pid+nanos 防并行互踩）。
    fn media_dir() -> PathBuf {
        std::env::temp_dir().join(format!(
            "imagent-web-media-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    /// 构造一条媒体动作（text 缺省纯图形态）。
    fn media_act(name: &str, mime: &str, b64: &str) -> InboundAction {
        InboundAction::MediaMessage {
            conv: "web:work".into(),
            text: None,
            media: MediaPayload {
                name: name.into(),
                mime: mime.into(),
                b64: b64.into(),
            },
            client_id: None,
        }
    }

    /// 处理一条媒体动作，取回出站帧（解析为 Value）与投递的入站消息。
    async fn run_media(
        media_dir: &Path,
        act: InboundAction,
    ) -> (Vec<serde_json::Value>, Vec<InboundMessage>) {
        let (outbound_tx, mut outbound_rx) = mpsc::channel::<String>(32);
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<InboundMessage>(8);
        process_media_message(TEST_MACHINE, media_dir, act, &inbound_tx, &outbound_tx).await;
        let mut frames = Vec::new();
        while let Ok(json) = outbound_rx.try_recv() {
            frames.push(serde_json::from_str(&json).unwrap());
        }
        let mut msgs = Vec::new();
        while let Ok(m) = inbound_rx.try_recv() {
            msgs.push(m);
        }
        (frames, msgs)
    }

    /// 媒体上行正例（任务验收项）：image/png 合法 → 落盘（路径模板
    /// `up-<unix_ms>-<安全化name>`、0600、内容一致）+ InboundMessage 断言
    /// （media 引用落盘路径、kind 载 mime、text 非空才 Some）。无 error 帧。
    #[tokio::test]
    async fn media_message_persists_and_delivers() {
        let dir = media_dir();
        let bytes = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
        let (frames, msgs) = run_media(
            &dir,
            InboundAction::MediaMessage {
                conv: "web:work".into(),
                text: Some("看这张图".into()),
                media: MediaPayload {
                    name: "shot.png".into(),
                    mime: "image/png".into(),
                    b64: media_b64(&bytes),
                },
                client_id: None,
            },
        )
        .await;
        assert!(frames.is_empty(), "成功路径无出站帧：{frames:?}");
        assert_eq!(msgs.len(), 1);
        let m = &msgs[0];
        assert_eq!(m.conv_id, ConvId("web:work".into()));
        assert_eq!(m.client_id, None, "帧无 clientId → None");
        assert_eq!(m.text.as_deref(), Some("看这张图"));
        assert_eq!(m.media.len(), 1);
        assert_eq!(m.media[0].kind, "image/png");
        let path = Path::new(&m.media[0].url);
        assert!(path.is_file(), "媒体须落盘：{}", path.display());
        let fname = path.file_name().unwrap().to_str().unwrap();
        assert!(
            fname.starts_with("up-") && fname.ends_with("-shot.png"),
            "路径模板 up-<unix_ms>-<name>：{fname}"
        );
        assert_eq!(
            std::fs::read(path).unwrap(),
            bytes,
            "落盘内容与解码字节一致"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "媒体文件 0600");
        }

        // 纯图：text 空串 → None（契约：非空才 Some）。
        let (frames, msgs) = run_media(
            &dir,
            InboundAction::MediaMessage {
                conv: "web:work".into(),
                text: Some(String::new()),
                media: MediaPayload {
                    name: "shot2.png".into(),
                    mime: "image/png".into(),
                    b64: media_b64(&bytes),
                },
                client_id: None,
            },
        )
        .await;
        assert!(frames.is_empty());
        assert_eq!(msgs[0].text, None, "空串说明归一为 None");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// v1.44 媒体消息的 `received` 回执：带 clientId 的动作在合成消息进入
    /// inbound channel 之后，出站恰一帧 ack（字节级），且 client_id 随
    /// InboundMessage 带入；不带 clientId 的动作无任何出站帧（旧 SPA 如旧）。
    #[tokio::test]
    async fn media_message_received_ack_after_inbound_enqueue() {
        let dir = media_dir();
        let bytes = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
        let (frames, msgs) = run_media(
            &dir,
            InboundAction::MediaMessage {
                conv: "web:s-1".into(),
                text: Some("看图".into()),
                media: MediaPayload {
                    name: "shot.png".into(),
                    mime: "image/png".into(),
                    b64: media_b64(&bytes),
                },
                client_id: Some("m_img00001".into()),
            },
        )
        .await;
        assert_eq!(msgs.len(), 1, "合成消息进入入站 channel");
        assert_eq!(msgs[0].client_id.as_deref(), Some("m_img00001"));
        assert_eq!(frames.len(), 1, "恰一帧 received ack：{frames:?}");
        assert_eq!(frames[0]["type"], "ack");
        assert_eq!(frames[0]["clientId"], "m_img00001");
        assert_eq!(frames[0]["convId"], "web:s-1");
        assert_eq!(frames[0]["status"], "received");
        assert_eq!(frames[0]["machine"], TEST_MACHINE);
        assert!(
            frames[0].get("reason").is_none() && frames[0].get("message").is_none(),
            "received 不带 reason / message"
        );

        // 不带 clientId：无出站帧。
        let (frames, msgs) =
            run_media(&dir, media_act("b.png", "image/png", &media_b64(&bytes))).await;
        assert!(frames.is_empty(), "无 clientId 不发回执：{frames:?}");
        assert_eq!(msgs[0].client_id, None);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// v1.44 入站 channel 打满：媒体落盘后合成消息等 1s 被丢弃，**不得发
    /// received**（与 client 层纯文本消息同一纪律——回执只在真正进入 channel
    /// 之后发）。1s 是被测代码的有界背压常量。
    #[tokio::test]
    async fn media_message_no_received_ack_when_inbound_full() {
        let dir = media_dir();
        let bytes = b"\x89PNG\r\n\x1a\nfake-png-body".to_vec();
        let (outbound_tx, mut outbound_rx) = mpsc::channel::<String>(32);
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<InboundMessage>(1);
        // 占满唯一的槽位。
        inbound_tx
            .send(crate::synth_message(
                "web:x".into(),
                "占位".into(),
                None,
                None,
            ))
            .await
            .unwrap();
        let act = InboundAction::MediaMessage {
            conv: "web:s-1".into(),
            text: None,
            media: MediaPayload {
                name: "shot.png".into(),
                mime: "image/png".into(),
                b64: media_b64(&bytes),
            },
            client_id: Some("m_img00002".into()),
        };
        process_media_message(TEST_MACHINE, &dir, act, &inbound_tx, &outbound_tx).await;
        let mut frames = Vec::new();
        while let Ok(json) = outbound_rx.try_recv() {
            frames.push(serde_json::from_str::<serde_json::Value>(&json).unwrap());
        }
        assert!(
            frames.is_empty(),
            "没进 channel：不得发 received：{frames:?}"
        );
        let m = inbound_rx.try_recv().expect("占位消息仍在");
        assert_eq!(m.text.as_deref(), Some("占位"));
        assert!(
            inbound_rx.try_recv().is_err(),
            "被丢弃的合成消息不在 channel"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 媒体上行反例（任务验收项）：非 image/* mime / 坏 b64 / 超 8MB → 对应
    /// error 帧（media_invalid / media_too_large，后者 message 为契约原文），
    /// 不投递消息、不落盘。边界：恰好 8MB（= 上限）放行。
    #[tokio::test]
    async fn media_message_rejects_invalid() {
        let dir = media_dir();
        // 非 image/* mime。
        let (frames, msgs) =
            run_media(&dir, media_act("clip.mp4", "video/mp4", &media_b64(b"x"))).await;
        let err = frames
            .iter()
            .find(|f| f["type"] == "error")
            .unwrap_or_else(|| panic!("非 image mime 应回 error 帧：{frames:?}"));
        assert_eq!(err["code"], MEDIA_INVALID_CODE);
        assert_eq!(err["machine"], TEST_MACHINE, "error 帧带本机 machine");
        assert!(msgs.is_empty(), "不投递消息");

        // 坏 b64。
        let (frames, msgs) =
            run_media(&dir, media_act("a.png", "image/png", "!!!not-base64!!!")).await;
        assert_eq!(frames[0]["code"], MEDIA_INVALID_CODE, "{frames:?}");
        assert!(msgs.is_empty());

        // 超 8MB（上限 +1 字节）：契约原文 message。
        let oversized = media_b64(&vec![0u8; MEDIA_MAX_BYTES + 1]);
        let (frames, msgs) = run_media(&dir, media_act("big.png", "image/png", &oversized)).await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], MEDIA_TOO_LARGE_CODE);
        assert_eq!(err["message"], "图片超过 8MB 上限", "契约原文 message");
        assert!(msgs.is_empty());

        // 失败路径不落盘任何文件（目录尚未创建）。
        assert!(
            std::fs::read_dir(&dir)
                .map(|mut it| it.next().is_none())
                .unwrap_or(true),
            "校验失败不得落盘"
        );

        // 边界：恰好 8MB（≤ 上限）放行。
        let exact = media_b64(&vec![0u8; MEDIA_MAX_BYTES]);
        let (frames, msgs) = run_media(&dir, media_act("exact.png", "image/png", &exact)).await;
        assert!(frames.is_empty(), "恰 8MB 不超限：{frames:?}");
        assert_eq!(msgs.len(), 1);
        std::fs::remove_dir_all(&dir).ok();
    }

    /// media.name 安全化：非 [A-Za-z0-9._-] 替换 `_`（`/` 被替换——路径穿越
    /// 不可达）；≤64 字符按码点截断。
    #[test]
    fn sanitize_media_name_rules() {
        assert_eq!(sanitize_media_name("shot.png"), "shot.png");
        assert_eq!(sanitize_media_name("截 图 v1★.png"), "____v1_.png");
        let trav = sanitize_media_name("../../etc/passwd.png");
        assert!(!trav.contains('/'), "路径分隔符被替换：{trav}");
        assert_eq!(trav, ".._.._etc_passwd.png");
        assert_eq!(sanitize_media_name(&"a".repeat(70)), "a".repeat(64));
        assert_eq!(
            sanitize_media_name(&"中".repeat(80)),
            "_".repeat(64),
            "非 ASCII 按码点 1:1 替换后截 64"
        );
    }
}
