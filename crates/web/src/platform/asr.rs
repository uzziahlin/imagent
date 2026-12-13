//! ASR 泵（v1.40 语音转写 whisper 方案网关侧：b64 解码 + 临时 WAV + spawn whisper-cli + asr_result 回帧）+ [`AsrContext`] 转写上下文（main 装配处 注入；经 mod.rs re-export 保持 `crate::platform::AsrContext` 路径不变）。

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::{encode_asr_result_frame, encode_error_frame, InboundAction, TARGET};

use super::shared::{
    enqueue_best_effort, unix_ms_now, ASR_FAILED_CODE, ASR_INVALID_CODE, ASR_TIMEOUT,
    ASR_TOO_LARGE_CODE, ASR_UNCONFIGURED_CODE, MEDIA_MAX_BYTES,
};

/// v1.40 语音转写上下文（main 装配处注入——config `whisper_bin` /
/// `whisper_model` 原样透传）。两者皆 Some 才启用 ASR（快照 `asr` 能力位
/// 与泵 spawn 同以此为准；未配置时泵回 asr_unconfigured，不出进程）。构造
/// 型参参照 `ModelsContext` 先例（main 组装、WebPlatform 透传给泵）。
#[derive(Debug, Clone, Default)]
pub struct AsrContext {
    /// whisper-cli 可执行文件路径（如 `/opt/homebrew/bin/whisper-cli` 或
    /// PATH 里的 `whisper-cli`）。
    pub bin: Option<String>,
    /// whisper ggml 模型文件路径（如 `~/.imagent/models/ggml-medium.bin`）。
    pub model: Option<String>,
}

impl AsrContext {
    /// 是否已配置齐（bin 与 model 皆有非空白值——配置层不校验路径，空白串
    /// 视为未配置，与「缺省 None 不启用」同语义）。
    pub fn enabled(&self) -> bool {
        self.bin.as_deref().is_some_and(|s| !s.trim().is_empty())
            && self.model.as_deref().is_some_and(|s| !s.trim().is_empty())
    }
}

// ---------------------------------------------------------------------------
// ASR 泵（v1.40 语音转写 whisper 方案网关侧：b64 解码 + 临时 WAV + spawn
// whisper-cli + asr_result 回帧）
// ---------------------------------------------------------------------------

/// ASR 泵主循环：消费 client 转来的 asr_request 动作。解码/写盘/转写（秒级
/// 进程 IO）在本泵内 await——不阻塞 client 收发循环；平台 Drop 时经 shutdown
/// token 连动退出。**串行语义**：mpsc 单消费者逐条 await 处理（转写完成才
/// 收下一条）即天然串行排队，无需 Mutex/semaphore——单用户语音重入在
/// channel（容量 4）与 client 背压处分档消化。`asr` 为转写配置（未配置时
/// 每条请求回 asr_unconfigured，不出进程）；`tmp_dir` 生产为
/// `<imagent_home>/tmp`，测试注入临时目录。
pub(crate) async fn serve_asr_requests(
    mut asr_rx: mpsc::Receiver<InboundAction>,
    machine_id: String,
    asr: AsrContext,
    tmp_dir: PathBuf,
    outbound_tx: mpsc::Sender<String>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            act = asr_rx.recv() => {
                let Some(act) = act else {
                    break; // client 退出（platform drop 连动），无后续动作
                };
                process_asr_request(&machine_id, &asr, &tmp_dir, act, &outbound_tx).await;
            }
        }
    }
    debug!(target: TARGET, "ASR 泵退出");
}

/// 处理一条语音转写请求（契约 v1.40 全链）：配置检查（未配置 →
/// asr_unconfigured，不出进程）→ b64 解码（坏 → asr_invalid）→ 大小检查
///（解码后 >8MB 复用 media 上限 → asr_too_large）→ 写临时 WAV（
/// `<tmp_dir>/asr-<unix_ms>.wav`，0600）→ spawn whisper-cli（30s 超时 kill，
/// stdout 捕获）→ 多行合并单行空格拼接 → 回 asr_result 帧（空文本也算成功，
/// SPA 端提示「没听清」）；任一步失败回对应 error 帧且不出结果帧。临时文件
/// 无论成败 finally 删除（此处串行逐条处理，删除点即处理收尾——含超时/失败
/// 各 return 路径，统一经内部 future 完成后执行）。
pub(crate) async fn process_asr_request(
    machine: &str,
    asr: &AsrContext,
    tmp_dir: &Path,
    act: InboundAction,
    outbound_tx: &mpsc::Sender<String>,
) {
    let InboundAction::AsrRequest { audio, duration_ms } = act else {
        debug!(target: TARGET, "ASR 泵收到非转写动作，忽略");
        return;
    };
    // duration_ms 为 SPA 上报的录音时长（网关仅日志用——转写限制在字节数
    // 不在时长，60s 截断是 SPA 侧职责）；转写耗时另行计（elapsed_ms）。
    debug!(target: TARGET, reported_ms = duration_ms, "收到语音转写请求");
    // 配置检查（enabled 含空白串防御——config 层不校验路径，空白与 None 同
    // 归「未配置」）：不出进程。
    if !asr.enabled() {
        reply_asr_error(
            machine,
            outbound_tx,
            ASR_UNCONFIGURED_CODE,
            "语音转写未配置（whisper_bin / whisper_model 须同时设置）",
        );
        return;
    }
    let bin = asr.bin.as_deref().unwrap_or_default().trim();
    let model = asr.model.as_deref().unwrap_or_default().trim();
    // b64 解码（契约：单行无换行标准 base64，畸形即拒——media 泵同款纪律；
    // 字符集粗校验即解码本身，解码失败已涵盖坏字符/长度问题）。
    let bytes = {
        use base64::Engine as _;
        match base64::engine::general_purpose::STANDARD.decode(audio.as_bytes()) {
            Ok(b) => b,
            Err(e) => {
                reply_asr_error(
                    machine,
                    outbound_tx,
                    ASR_INVALID_CODE,
                    &format!("录音 base64 解码失败：{e}"),
                );
                return;
            }
        }
    };
    if bytes.len() > MEDIA_MAX_BYTES {
        // 复用 media 上限常量（契约：≤8MB）。60s 录音 b64 ≈2.5MB，正常路径
        // 不会触顶——恶意/异常帧防御位。
        reply_asr_error(
            machine,
            outbound_tx,
            ASR_TOO_LARGE_CODE,
            "录音超过 8MB 上限",
        );
        return;
    }
    // 写临时 WAV（目录不存在先建；0600 同 media 落盘纪律）。
    let wav = match persist_asr_tmp(tmp_dir, &bytes) {
        Ok(p) => p,
        Err(e) => {
            reply_asr_error(
                machine,
                outbound_tx,
                ASR_FAILED_CODE,
                &format!("录音临时文件写入失败：{e}"),
            );
            return;
        }
    };
    let started = unix_ms_now();
    // 转写体独立 future——完成后（无论成败）先删临时文件再回帧（finally 语义
    // 覆盖超时/失败/成功全部路径）。
    let outcome = run_whisper(bin, model, &wav).await;
    // 墙钟毫秒粒度下亚毫秒操作会得 0——转写确实发生了时间，报告下限 1ms
    // （durationMs=0 对 SPA 展示有误导；.max(1) 让毫秒粒度的取整伪影不外泄）。
    let elapsed_ms = u64::try_from(unix_ms_now().saturating_sub(started))
        .unwrap_or(0)
        .max(1);
    if let Err(e) = std::fs::remove_file(&wav) {
        // best-effort：删除失败仅 warn（tmp 目录无 GC，残留一份 ≤2.5MB 文件
        // 不构成积累面——转写请求频率低；保守记录便于人工排查）。
        warn!(target: TARGET, path = %wav.display(), error = %e, "ASR 临时文件删除失败（残留）");
    }
    match outcome {
        Ok(text) => {
            // 契约：stdout trim 后多行合并为单行空格拼接（whisper 分段换行）；
            // split_whitespace 同时折叠段内多余空白与空段。空文本也算成功。
            let merged = text.split_whitespace().collect::<Vec<_>>().join(" ");
            info!(
                target: TARGET,
                chars = merged.chars().count(),
                elapsed_ms,
                bytes = bytes.len(),
                "语音转写完成"
            );
            match encode_asr_result_frame(machine, &merged, elapsed_ms) {
                Ok(json) => enqueue_best_effort(outbound_tx, json),
                Err(e) => warn!(target: TARGET, error = %e, "asr_result 帧序列化失败"),
            }
        }
        Err(reason) => {
            warn!(
                target: TARGET,
                bin,
                elapsed_ms,
                reason = %reason,
                "语音转写失败"
            );
            reply_asr_error(machine, outbound_tx, ASR_FAILED_CODE, &reason);
        }
    }
}

/// spawn whisper-cli 转写一个 WAV（契约旗标，上游 whisper.cpp
/// examples/cli/cli.cpp 逐字核实：`-m/--model`、`-l/--language`、
/// `-nt/--no-timestamps`、`-np/--no-prints`、`-f/--file`）。**本机核实结论
/// （2026-11）：未装 brew whisper-cli（`which whisper-cli` 落空），无法
/// `--help` 实测；旗标拼写以上游 cli.cpp 源码为准（与任务说明一致），后续
/// 真机若旗标漂移以 `whisper-cli --help` 校准**。stdout 全量捕获（识别文本），
/// stderr 捕获丢弃（whisper 进度/日志——stderr 不消费会撑爆管道挂死子进程）；
/// 30s 超时 kill（kill_on_drop 兜底超时路径的进程回收）；语言定 zh（本方案
/// 面向中文语音，契约如此）。成功 = 退出码 0，text = stdout 原文（多行合并
/// 在调用方做——单测可直接断言本层原文）；失败 = 人话中文原因（回帧 message）。
pub(crate) async fn run_whisper(
    bin: &str,
    model: &str,
    wav: &Path,
) -> std::result::Result<String, String> {
    use std::process::Stdio;
    // output() future 在 timeout 内 await——30s 未完成即整体超时（future 被
    // drop，kill_on_drop 兜底终止子进程，不留孤儿 whisper）。
    let fut = tokio::process::Command::new(bin)
        .args(["-m", model])
        .args(["-l", "zh"])
        .args(["-nt", "--no-prints"])
        .arg("-f")
        .arg(wav)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(ASR_TIMEOUT, fut).await {
        Err(_) => Err(format!(
            "语音转写超时（{}s），进程已终止",
            ASR_TIMEOUT.as_secs()
        )),
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => Err(format!(
            "whisper-cli 不存在（{bin}）：请 `brew install whisper-cpp` 并配置 whisper_bin"
        )),
        Ok(Err(e)) => Err(format!("拉起 whisper-cli 失败：{e}")),
        Ok(Ok(out)) if out.status.success() => {
            Ok(String::from_utf8_lossy(&out.stdout).into_owned())
        }
        Ok(Ok(out)) => {
            // 失败原因取 stderr 尾部（whisper 报错在尾；全量回帧会淹没 UI）。
            let stderr = String::from_utf8_lossy(&out.stderr);
            let tail: String = {
                let chars: Vec<char> = stderr.chars().collect();
                let start = chars.len().saturating_sub(200);
                chars[start..].iter().collect()
            };
            Err(format!(
                "whisper-cli 退出码 {}：{}",
                out.status
                    .code()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "signal".into()),
                tail.trim()
            ))
        }
    }
}

/// 录音临时文件落盘（契约路径模板 `<tmp_dir>/asr-<unix_ms>.wav`）：目录不
/// 存在先建（0755 recursive，media 泵同款 cfg(unix) 纪律）；文件 0600
///（OpenOptions 带 mode 原子创建——无 umask 暴露窗口）。同毫秒重复请求不会
/// 并发（ASR 泵串行消费），且处理收尾即删文件，撞名窗口可忽略；万一同毫秒
/// 重复（手动并发调用），truncate 覆盖无害。
pub(crate) fn persist_asr_tmp(
    tmp_dir: &Path,
    bytes: &[u8],
) -> std::result::Result<PathBuf, String> {
    let build_dir = || -> std::io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            let mut b = std::fs::DirBuilder::new();
            // recursive：父目录（<imagent_home>）缺失时一并创建；已存在不报错
            //（mode 只作用于新建目录）。
            b.recursive(true).mode(0o755);
            b.create(tmp_dir)
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(tmp_dir)
        }
    };
    build_dir().map_err(|e| format!("创建临时目录 {} 失败：{e}", tmp_dir.display()))?;

    let unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let path = tmp_dir.join(format!("asr-{unix_ms}.wav"));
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
            .map_err(|e| format!("写录音临时文件 {} 失败：{e}", path.display()))?;
        f.write_all(bytes)
            .map_err(|e| format!("写录音临时文件 {} 失败：{e}", path.display()))?;
    }
    #[cfg(not(unix))]
    {
        std::fs::write(&path, bytes)
            .map_err(|e| format!("写录音临时文件 {} 失败：{e}", path.display()))?;
    }
    Ok(path)
}

/// ASR error 帧（复用既有 error 帧形态；code = asr_unconfigured |
/// asr_failed | asr_too_large | asr_invalid，machine 为本机身份，v1.1 出站
/// 帧必带）。
pub(crate) fn reply_asr_error(
    machine: &str,
    outbound_tx: &mpsc::Sender<String>,
    code: &str,
    message: &str,
) {
    match encode_error_frame(machine, code, message) {
        Ok(json) => enqueue_best_effort(outbound_tx, json),
        Err(e) => warn!(target: TARGET, error = %e, "ASR error 帧序列化失败"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::platform::tests::{media_b64, STORE_SEQ, TEST_MACHINE};

    // ---- v1.40 ASR 泵（process_asr_request 直测：mock whisper 可执行脚本
    // 注入 + 临时目录观察落盘/清理，不经网络；端到端路径见
    // tests/web_loopback.rs 的 asr e2e 回环用例）----

    /// ASR 测试的临时目录（唯一路径：pid + 计数器，STORE_SEQ 同款纪律）。
    fn asr_tmp_dir() -> PathBuf {
        let n = STORE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let d =
            std::env::temp_dir().join(format!("imagent-web-asr-tmp-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// 写一个可执行 mock 脚本（chmod +x）返回路径——whisper_bin 注入点。
    /// POSIX sh：`for last` 取最后一个位置参数（= `-f <wav>` 的 wav 路径，
    /// 泵把 `-f` 放最后）。
    fn write_mock_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }

    /// 处理一条 ASR 动作并取回全部出站帧（解析为 Value 便于断言）。
    async fn run_asr(
        tmp_dir: &Path,
        asr: &AsrContext,
        act: InboundAction,
    ) -> Vec<serde_json::Value> {
        let (tx, mut rx) = mpsc::channel::<String>(32);
        process_asr_request(TEST_MACHINE, asr, tmp_dir, act, &tx).await;
        let mut out = Vec::new();
        while let Ok(json) = rx.try_recv() {
            out.push(serde_json::from_str(&json).unwrap());
        }
        out
    }

    /// 目录是否无临时 WAV（临时文件清理断言用——只看 asr-*.wav，mock 脚本
    /// 同目录共存不计）。
    fn dir_is_empty(dir: &Path) -> bool {
        std::fs::read_dir(dir)
            .map(|mut it| {
                it.all(|e| {
                    let n = e.unwrap().file_name().to_string_lossy().into_owned();
                    !(n.starts_with("asr-") && n.ends_with(".wav"))
                })
            })
            .unwrap_or(true)
    }

    /// mock whisper 全链（任务验收项）：帧入 → b64 解码 → 写临时 WAV（mock
    /// 脚本校验文件存在非空）→ spawn → asr_result 出——断言多行合并单行
    /// 空格拼接、durationMs>0、带 machine、恰 5 键；临时文件 finally 删除
    ///（目录空）。
    #[tokio::test]
    async fn asr_request_full_chain_with_mock_whisper() {
        let dir = asr_tmp_dir();
        let bin = write_mock_script(
            &dir,
            "whisper-ok",
            "# 校验 -f 的 wav 存在且非空（最后位置参数）\nfor last; do :; done\ntest -s \"$last\" || exit 3\nprintf '你好 世界\\n第二行\\n'\n",
        );
        let asr = AsrContext {
            bin: Some(bin.to_string_lossy().into_owned()),
            model: Some("/fake/ggml-medium.bin".into()),
        };
        let act = InboundAction::AsrRequest {
            audio: media_b64(b"RIFF....WAVEfmt fake-bytes"),
            duration_ms: 3210,
        };
        let frames = run_asr(&dir, &asr, act).await;
        let result = frames
            .iter()
            .find(|f| f["type"] == "asr_result")
            .unwrap_or_else(|| panic!("应回 asr_result 帧：{frames:?}"));
        assert_eq!(result["machine"], TEST_MACHINE, "出站帧带本机 machine");
        assert_eq!(
            result["text"], "你好 世界 第二行",
            "stdout 多行合并单行空格拼接（whisper 分段换行）"
        );
        let ms = result["durationMs"].as_u64().unwrap();
        assert!(ms > 0, "durationMs > 0（spawn+读 stdout 至少毫秒级）：{ms}");
        assert_eq!(
            result.as_object().map(|m| m.len()),
            Some(5),
            "恰好 5 键（v/type/machine/text/durationMs）"
        );
        // 临时文件 finally 删除（目录只剩 mock 脚本？——脚本也在同目录会被
        // 误判。脚本写在 dir 下但非 asr-*.wav；用条目名断言更准）。
        let leftovers: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with("asr-") && n.ends_with(".wav"))
            .collect();
        assert!(leftovers.is_empty(), "临时 WAV 已删除：{leftovers:?}");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 未配置（bin/model 任一 None 或空白串）→ asr_unconfigured，不出进程
    ///（mock 脚本不被执行——若执行会 exit 0 产生 asr_result，断言可区分）。
    #[tokio::test]
    async fn asr_request_unconfigured_replies_error() {
        let dir = asr_tmp_dir();
        let bin = write_mock_script(&dir, "whisper-should-not-run", "printf 'SHOULD NOT RUN'\n");
        let bin_s = bin.to_string_lossy().into_owned();
        for asr in [
            AsrContext::default(),
            AsrContext {
                bin: Some(bin_s.clone()),
                model: None,
            },
            AsrContext {
                bin: None,
                model: Some("/fake/model.bin".into()),
            },
            AsrContext {
                bin: Some("  ".into()),
                model: Some("/fake/model.bin".into()),
            },
        ] {
            let frames = run_asr(
                &dir,
                &asr,
                InboundAction::AsrRequest {
                    audio: media_b64(b"x"),
                    duration_ms: 0,
                },
            )
            .await;
            let err = frames
                .iter()
                .find(|f| f["type"] == "error")
                .unwrap_or_else(|| panic!("未配置应回 error 帧：{frames:?}"));
            assert_eq!(err["code"], ASR_UNCONFIGURED_CODE, "{frames:?}");
            assert_eq!(err["machine"], TEST_MACHINE);
            assert!(frames.len() == 1, "只回 error 不回结果帧：{frames:?}");
        }
        assert!(dir_is_empty(&dir), "未配置不出进程不落盘");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// 坏 b64 → asr_invalid；解码后 >8MB（复用 media 上限）→ asr_too_large
    ///（契约原文 message）；两者均不写临时文件不 spawn。
    #[tokio::test]
    async fn asr_request_bad_b64_and_oversized() {
        let dir = asr_tmp_dir();
        let asr = AsrContext {
            bin: Some("/nonexistent/whisper-cli".into()),
            model: Some("/fake/model.bin".into()),
        };
        // 坏 b64（非法字符集）。
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: "!!!not-base64!!!".into(),
                duration_ms: 0,
            },
        )
        .await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], ASR_INVALID_CODE, "{frames:?}");
        assert!(frames.len() == 1);
        // 超 8MB（上限 +1 字节）：契约原文 message。
        let oversized = media_b64(&vec![0u8; MEDIA_MAX_BYTES + 1]);
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: oversized,
                duration_ms: 0,
            },
        )
        .await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], ASR_TOO_LARGE_CODE, "{frames:?}");
        assert_eq!(err["message"], "录音超过 8MB 上限", "契约原文 message");
        assert!(frames.len() == 1);
        assert!(dir_is_empty(&dir), "校验失败不落盘");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// whisper 失败（退出码非 0 / 二进制不存在）→ asr_failed 带人话原因；
    /// 空文本也算成功（契约：text=""，SPA 端提示「没听清」）；失败路径同样
    /// 删临时文件。
    #[tokio::test]
    async fn asr_request_whisper_failure_and_empty_text() {
        let dir = asr_tmp_dir();
        // 退出码 1：stderr 尾部进 message。
        let bin = write_mock_script(
            &dir,
            "whisper-fail",
            "echo 'model load failed' >&2\nexit 1\n",
        );
        let asr = AsrContext {
            bin: Some(bin.to_string_lossy().into_owned()),
            model: Some("/fake/model.bin".into()),
        };
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: media_b64(b"RIFF...."),
                duration_ms: 0,
            },
        )
        .await;
        let err = frames
            .iter()
            .find(|f| f["type"] == "error")
            .unwrap_or_else(|| panic!("非零退出应回 error 帧：{frames:?}"));
        assert_eq!(err["code"], ASR_FAILED_CODE, "{frames:?}");
        assert!(
            err["message"].as_str().unwrap().contains("退出码 1"),
            "message 带退出码：{}",
            err["message"]
        );
        assert!(
            err["message"]
                .as_str()
                .unwrap()
                .contains("model load failed"),
            "message 带 stderr 尾部：{}",
            err["message"]
        );
        assert!(frames.len() == 1, "失败不回 asr_result：{frames:?}");

        // 二进制不存在 → asr_failed（提示配置 whisper_bin）。
        let asr = AsrContext {
            bin: Some("/nonexistent/whisper-cli-xyz".into()),
            model: Some("/fake/model.bin".into()),
        };
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: media_b64(b"RIFF...."),
                duration_ms: 0,
            },
        )
        .await;
        let err = frames.iter().find(|f| f["type"] == "error").unwrap();
        assert_eq!(err["code"], ASR_FAILED_CODE, "{frames:?}");
        assert!(
            err["message"]
                .as_str()
                .unwrap()
                .contains("whisper-cli 不存在"),
            "message 提示可操作方向：{}",
            err["message"]
        );

        // 退出码 0 + 空 stdout → 成功帧 text=""。
        let bin = write_mock_script(&dir, "whisper-silent", "true\n");
        let asr = AsrContext {
            bin: Some(bin.to_string_lossy().into_owned()),
            model: Some("/fake/model.bin".into()),
        };
        let frames = run_asr(
            &dir,
            &asr,
            InboundAction::AsrRequest {
                audio: media_b64(b"RIFF...."),
                duration_ms: 0,
            },
        )
        .await;
        let result = frames
            .iter()
            .find(|f| f["type"] == "asr_result")
            .unwrap_or_else(|| panic!("空文本也算成功：{frames:?}"));
        assert_eq!(result["text"], "", "空文本 = 成功帧（SPA 提示没听清）");
        assert!(result["durationMs"].as_u64().is_some_and(|n| n > 0));

        assert!(dir_is_empty(&dir), "成功/失败路径临时文件均已删除");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// AsrContext::enabled() 语义：bin/model 皆非空白才 true（空白串视为
    /// 未配置——config 层不校验路径，空白与 None 同归「关闭」）。
    #[test]
    fn asr_context_enabled_semantics() {
        assert!(!AsrContext::default().enabled(), "全 None = 关闭");
        assert!(
            !AsrContext {
                bin: Some("/opt/homebrew/bin/whisper-cli".into()),
                model: None,
            }
            .enabled(),
            "缺 model = 关闭"
        );
        assert!(
            !AsrContext {
                bin: Some("  ".into()),
                model: Some("/m.bin".into()),
            }
            .enabled(),
            "空白 bin = 关闭"
        );
        assert!(
            AsrContext {
                bin: Some("whisper-cli".into()),
                model: Some("/m.bin".into()),
            }
            .enabled(),
            "皆配置 = 启用"
        );
    }
}
