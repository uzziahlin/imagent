import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ClipboardEvent, type KeyboardEvent } from "react";
import type { ConnStatus } from "../lib/ws";
import type { AsrUiEvent, MediaPayload, ModelsInfo } from "../lib/protocol";
import { compressImage } from "../lib/imageCompress";
import { currentModelText, filterCommands, modelChips, type SlashCommand } from "../lib/commands";
import type { DraftStore } from "../lib/drafts";
import { isCoarsePointer } from "../lib/viewport";
import {
  getSpeechRecognitionCtor,
  isIosStandalone,
  useSpeechRecognition,
  type SpeechErrorKind,
} from "./useSpeechRecognition";
import { useVoiceRecorder } from "./useVoiceRecorder";

/**
 * 输入区自适应高度上限：10 行（text-base 行高 24px × 10 + 上下 padding 20px =
 * 260px，v1.50.3 从 6 行/164px 加高——长文输入少翻页）。text-base（16px）：
 * 字号 <16px 时 iOS Safari 聚焦会自动放大整页。
 */
const MAX_TEXTAREA_HEIGHT = 260;

/** 占位文案按连接态分流：ready 可用；connecting 过渡态；reconnecting/superseded
 *  明确告知断线（superseded 引导点上方「重新连接」）；e2eBlocked 引导看横幅。 */
const PLACEHOLDER: Record<ConnStatus, string> = {
  ready: "发消息给 Mac…（Enter 发送，/ 唤起命令）",
  connecting: "连接中…（恢复后可发送）",
  reconnecting: "连接中断，恢复后可发送",
  superseded: "已在其它窗口连接，重新连接后可发送",
};

/** v1.50.2 触屏形态的 ready 占位：软键盘回车=换行不发送，键位提示改指向发送
 *  按钮（/ 唤起命令保留）；桌面文案原样沿用 PLACEHOLDER.ready。 */
const PLACEHOLDER_TOUCH_READY = "发消息给 Mac…（点发送键发送，/ 唤起命令）";

const E2E_BLOCKED_PLACEHOLDER = "加密连接未确认，暂不能发送（见上方提示）";

/** v1.39 语音错误码 → 人话文案（行内 alert 展示；aborted 属主动终止语义，
 *  hook 层静默不回调，此表仅占位全键）。 */
const SPEECH_ERROR_TEXT: Record<SpeechErrorKind, string> = {
  "not-allowed": "麦克风权限被拒，请在系统设置允许后重试",
  "service-not-allowed": "麦克风权限被拒，请在系统设置允许后重试",
  "no-speech": "没有听到说话，请再试一次",
  network: "语音服务网络异常，请检查网络后重试",
  "audio-capture": "未检测到麦克风设备",
  aborted: "",
  unknown: "语音识别出错，请重试",
};

/** v1.39.2：iOS 主屏（standalone）语音受限提示——真机实证主屏模式并非绝对
 *  不支持（首次识别可用，授权后出字），后续会话因 WebKit 连续会话 bug 静默
 *  失败。v1.39 的入口抢先拦截已撤（实证推翻前提）：点 🎤 照常发起识别，仅
 *  静默重试耗尽（v1.39.1 自动重试仍无果）后经 onSilentFailExhausted 呈现
 *  行内 alert（复用既有错误行 + 4s 消退）；title 同步提示。措辞从「不支持」
 *  改「受限」。未命中环境静默耗尽不提示（真实无语音不误报）。 */
const IOS_STANDALONE_HINT = "主屏模式下语音受 iOS 系统限制可能不稳定，建议用 Safari 打开使用";

/** v1.40 语音转写（whisper 主路径）error 帧 code → 人话文案（行内 alert，复用
 *  既有 speechError 管道；未列 code 兜底 ASR_UNKNOWN_TEXT）。文案与 App 层
 *  ERROR_HINTS 同款（toast 兜底 + 行内贴近操作位置双显示）。 */
const ASR_ERROR_TEXT: Record<string, string> = {
  asr_unconfigured: "网关未启用语音转写",
  asr_failed: "语音转写失败，请重试",
  asr_too_large: "录音超过大小上限，请缩短后重试",
  asr_invalid: "录音数据无效，请重试",
};
const ASR_UNKNOWN_TEXT = "语音转写出错，请重试";
/** asr_request 发出后 asr_result 无回包的超时（契约同族上限 60s：录音 60s +
 *  转写预算——旧网关无此帧也在此收敛，不给「识别中」死等）。 */
const ASR_TIMEOUT_MS = 60_000;
const ASR_TIMEOUT_TEXT = "语音识别超时，请重试";
const ASR_SEND_FAIL_TEXT = "语音识别请求发送失败，请重试";

/**
 * composer：多行输入，Enter 发送 / Shift+Enter 换行（中文输入法组词中的
 * Enter 不发送）；「停止」发 control stop。发送即本地回显（上层 send_echo）。
 * 输入区高度随内容自适应（1-6 行，超出滚动）；底部安全区 padding（刘海屏
 * home bar 场景，移动端优先）。
 * 断线置灰：非 ready 全量禁用（输入/发送/停止）+ 状态化占位文案 + 灰底。
 * v1.4 e2eBlocked：当前机器处于 fail-closed 态（未确认指纹/不支持加密且
 * 未放行/身份告警）→ 同样全量禁用，占位引导看上方横幅。
 * v1.7 媒体上行：📷 选图 → canvas 压缩（lib/imageCompress）→ 输入框上方
 * 缩略预览（可移除）→ 随消息一起发（onSend 第二参 media；纯图消息 text
 * 为空串，发送按钮不因此禁用）。
 * v1.7 命令面板：输入以 / 开头（且未进入参数位——含空白即不弹）→ 输入框
 * 上方浮出命令面板（lib/commands 表按名称前缀/描述过滤）：↑↓ 选中、Tab/
 * Enter 填充（`/name ` 光标留参数位）、点击同效；Esc 或清掉 / 关闭；/model
 * 行附模型快捷 chips（v1.8 动态化：优先当前机器快照 models 段的 options
 * label 前置 default，无快照回退内置 default/sonnet/opus/haiku）+ 行尾
 * 当前模型文本（current / 默认 · cliDefault / 默认）+ 有映射 target 的 chip
 * 加 title 提示。
 * v1.43 完整命令名直接发送：命令名已完整敲出（去首尾空白后恰为高亮那条）时
 * 回车不再补全而是直接发送（见 onKeyDown）；Tab 与只敲了前缀 / 高亮换了条目
 * 的回车照旧补全。
 * 条目 ≥40px 触控高度、面板 max-h 滚动（移动端友好）。
 * v1.39 语音转文字（P1.5）：Web Speech API（原生，零服务端改动）。支持环境
 * （Chrome / iOS Safari 16.4+）在 📷 旁渲染 🎤 入口，点击开始（zh-CN 单句
 * 模式）：interim 实时小字灰色预览（不进输入框），final 前置空格追加到当前
 * 输入内容——只填入框绝不自动发送；再点停止（stop 优雅收尾保留最后一段）或
 * 静音自动断。错误（权限/没说话/网络）行内 alert 人话提示 + 4s 消退 + 状态
 * 复位。不支持环境（Firefox/旧 iOS）不渲染按钮。iOS 主屏（standalone）模式
 * 照常发起识别（v1.39.2 事实修正：真机实证并非绝对不支持，撤除 v1.39 抢先
 * 拦截）——静默失败由 v1.39.1 自动重试兜底，重试耗尽（WebKit 连续会话 bug
 * 仍无果）经 onSilentFailExhausted 呈现受限提示（仅 iOS 主屏命中，其余环境
 * 静默不误报；title 同步）。逻辑在 useSpeechRecognition（构造器注入，可测）。
 * v1.40 语音转写 whisper 主路径：快照 asr===true（网关能力通告）时 🎤 分流
 * 录音模式——useVoiceRecorder（Web Audio 采 PCM → 16k/mono/16bit WAV 纯前端
 * 编码，不走 MediaRecorder；iOS 主屏 PWA 可用是核心卖点）：点 🎤 开始录音
 * （呼吸点同款），再点停止 → 编码 → onAsr 发 asr_request → 🎤 转「识别中」
 * （disabled + ⏳）→ asr_result（经 App asrEvent prop 路由，不进消息流）文本
 * 前置空格追加输入框（与 Web Speech 既有行为一致，不自动发送）→ 归位；
 * error 帧 asr_* code 行内 alert 人话映射（复用 speechError 管道）；60s 无
 * 回包超时提示重试。快照无 asr（缺席/false = 旧网关/未配置）→ Web Speech
 * 既有路径零变化（iOS 主屏 WebKit 连续会话 bug 场景由网关通告 asr 后自然
 * 迁移到 whisper，fallback 代码原样保留）。
 * v1.42 草稿按「机器 + 会话」保存：输入框文本与待发图片仍留在本组件（输入不
 * 卡 App），但所有写入一律经 writeText / writeMedia 落到 DraftStore（lib/
 * drafts，App 层创建、整棵树共用）——store 恒为当前会话的最新值。draftKey 变化
 * （切会话 / 切机器）即从 store 载入该会话的草稿；文字草稿由 store 防抖落盘
 * localStorage，刷新 / iOS 杀进程后可恢复，切换会话不再把草稿带到别的会话。
 * v1.44 draftReload：App 在 Composer 之外改了当前会话的草稿（重发时连接未就绪，
 * 把文字放回输入框）后递增它，本组件据此从 store 重读——store 恒为最新值，
 * 输入框只是它的镜像。
 * v1.50.2 触屏（软键盘）回车=换行：pointer:coarse（主指针为触摸，手机/平板）
 * 形态下 Enter 一律不拦截——不 preventDefault、不 submit、不 fill，浏览器原生
 * 往输入框插换行，发送只认「发送」按钮（软键盘没有 Shift+Enter；IME 组词中的
 * Enter 原生提交组词，同样不碰）。面板打开时回车同样换行，候选条目用点击选
 * （onSelect 同效；方向键/Esc/Tab 保留给外接硬键盘）。/stop 这类命令尾部带回车
 * 时经 submit() 的 text.trim() 剔除，网关收到干净命令（协议零变化）。ready 占位
 * 文案触屏形态改指向发送按钮（不再暗示回车发送），桌面键位提示原样。桌面
 * （pointer: fine/none）回车发送 / Shift+Enter 换行 / 命令面板 v1.43 语义全部
 * 零变化。判定 mount 时探测一次（matchMedia 缺席按桌面计，同 isIosStandalone
 * 先例；iPad 触屏 coarse 按触屏规则走，属预期边界）。
 * v1.50.3 输入框加高 + 键盘态上限：自适应上限 164→260px（6→10 行）、默认
 * rows 1→3；高度上限随键盘收缩——min(260, vv.height×0.4)，键盘弹起时
 * ≈132px，消息区保留 60%；视口跟踪加固（键盘顶起留白修复）在 lib/viewport.ts。
 * v1.50.4 两行布局（v1.50.3 blocked 决策的用户拍板落点）：390px 视口下单行
 * 五元素挤压（📷47 + 🎤47 + 输入框134 + 发送52 + 停止54 + 间距32 + 页边24），
 * 输入框宽度仅 134px。改为上行 textarea 独占整行（flex-1→w-full），下行
 * 工具栏行（role=toolbar：📷 🎤 靠左、发送 ml-auto 停止靠右）——标准 IM
 * 形态，桌面 max-w-3xl 限制下同样受益（输入框更宽）。命令面板（absolute
 * bottom-full）与待发图片预览锚在 relative 容器上，两行后仍浮于输入框上方；
 * 自适应高度逻辑零改动。
 */
export function Composer({
  status,
  e2eBlocked,
  models,
  asr,
  asrEvent,
  drafts,
  draftKey,
  draftReload,
  onAsr,
  onSend,
  onStop,
}: {
  status: ConnStatus;
  /** v1.4：当前机器 e2e 发送被阻（状态化占位 + 全量禁用）。 */
  e2eBlocked?: boolean;
  /** v1.8：当前机器快照的模型目录（/model chips 与当前模型文本；缺省内置兜底）。 */
  models?: ModelsInfo;
  /** v1.40：当前机器快照 asr 能力通告（true = 网关 whisper 可用，🎤 走录音
   *  上行模式；缺席/false = 旧网关/未配置 → Web Speech 既有路径零变化）。 */
  asr?: boolean;
  /** v1.40：语音转写 UI 事件流（asr_result 回包 / error 帧 asr_* code，App
   *  层经 ws onAsrResult 回调 + onFrame 旁路转发；每次事件新对象，引用变化
   *  驱动本组件 effect）。 */
  asrEvent?: AsrUiEvent | null;
  /** v1.42：草稿存储（App 层 useMemo 创建、全组件树共用一份）。 */
  drafts: DraftStore;
  /** v1.42：当前草稿归属键（机器 + 会话，lib/drafts 的 draftKey）。变化即
   *  切换到该会话的草稿——本组件不自己推导键，由 App 按当前机器 + 会话给出。 */
  draftKey: string;
  /** v1.44 草稿重读信号：变化即从 store 重新载入**当前**会话的草稿（App 在
   *  Composer 之外写了当前会话的草稿时递增——重发时连接未就绪，文字被放回
   *  输入框）。缺省 / 不变化时行为与此前完全一致。 */
  draftReload?: number;
  /** v1.40：发送 asr_request（App 层转 wsRef.sendAsrRequest + outMachine()，
   *  Composer 不直接持 WsManager——同 onSend 的回调形态）；false = 未发出
   *  （连接未就绪等），Composer 就地归位 + 行内提示。 */
  onAsr?: (audioB64: string, durationMs: number) => boolean;
  /** v1.7：可选 media 随 message 帧发送；text 空串 + media 合法（纯图消息）。 */
  onSend: (text: string, media?: MediaPayload) => boolean;
  onStop: () => void;
}) {
  const disabled = status !== "ready" || e2eBlocked === true;
  /** 输入框文本（v1.42：初值即当前会话的草稿）。 */
  const [text, setTextState] = useState(() => drafts.text(draftKey));
  /** 待发图片（压缩产物；null = 无附件）。v1.42：初值即当前会话的图片，仅内存。 */
  const [media, setMediaState] = useState<MediaPayload | null>(() => drafts.media(draftKey));
  /** v1.42 当前 state 对应的草稿键。draftKey 变化的那次渲染里它仍是旧键——
   *  与仍显示旧内容的 state 一致，这期间的写入不会串到新会话；它随下方
   *  effect 与 state 一同切换。 */
  const keyRef = useRef(draftKey);
  /** 附件处理失败提示（选下一张/发送后清除）。 */
  const [attachError, setAttachError] = useState<string | null>(null);
  /** 命令面板：Esc 显式关闭标记（清掉 / 或重新到空输入时复位）。 */
  const [dismissed, setDismissed] = useState(false);
  /** 面板键盘选中序号（过滤串变化经 onChange 归零）。 */
  const [sel, setSel] = useState(0);
  const taRef = useRef<HTMLTextAreaElement>(null);
  const fileRef = useRef<HTMLInputElement>(null);

  // ---- v1.42 草稿：文本 / 图片写入的唯一入口 ----
  /** 写文字草稿：先落 store（不变量：store 恒为当前会话最新值），再同步本地
   *  state。next 为函数时以 **store 里的当前值**为基准做函数式追加——语音识别
   *  结果等异步回调的闭包里拿不到最新 state，直接拼会覆盖掉期间手动输入的内容。 */
  const writeText = useCallback(
    (next: string | ((prev: string) => string)): void => {
      if (typeof next === "function") {
        drafts.appendText(keyRef.current, next);
      } else {
        drafts.setText(keyRef.current, next);
      }
      setTextState(drafts.text(keyRef.current));
    },
    [drafts],
  );
  /** 写待发图片（仅内存，按会话隔离）。 */
  const writeMedia = useCallback(
    (next: MediaPayload | null): void => {
      drafts.setMedia(keyRef.current, next);
      setMediaState(next);
    },
    [drafts],
  );

  // v1.42 切换会话 / 机器：换键 → 载入该会话的草稿 → 复位命令面板相关状态。
  // 不需要「先把旧的存回去」：旧会话的内容每次写入时已在 store 里。
  // 键与 state 在同一个 effect 里切换，二者不会错位。
  // v1.44：draftReload 变化同样走这里——store 已被 App 改过，输入框重新对齐它。
  useEffect(() => {
    keyRef.current = draftKey;
    setTextState(drafts.text(draftKey));
    setMediaState(drafts.media(draftKey));
    setDismissed(false);
    setSel(0);
    setAttachError(null);
  }, [draftKey, drafts, draftReload]);

  // ---- v1.39 语音转文字（P1.5）：Web Speech API，能力探测决定入口渲染 ----
  /** 构造器惰性探测一次（mount 期间环境不变；测试经 window 注入 stub）。 */
  const [speechCtor] = useState(getSpeechRecognitionCtor);
  /** iOS 主屏（standalone）检测：mount 时探测一次（环境运行期不变；测试经
   *  matchMedia/navigator.standalone/UA 注入）。v1.39.2 不再拦入口——仅作
   *  静默重试耗尽后兜底提示的条件（title 同步受限提示）。 */
  const [iosStandalone] = useState(isIosStandalone);
  /** v1.50.2 触屏形态判定：mount 时惰性探测一次（语义不变，v1.50.4 抽到
   *  lib/viewport 的 isCoarsePointer 共享——MessageList 空态键位提示同源分流；
   *  测试经 matchMedia 注入）。pointer:coarse = 主指针为触摸（手机/平板软键盘）
   *  ——回车换行不发送，发送只认按钮；桌面（fine/none）键位零变化。iPad 触屏
   *  （coarse）按触屏规则走，属预期边界。matchMedia 缺席（旧环境/jsdom）按
   *  桌面计不抛错（typeof 防御在探测函数内）。 */
  const [coarsePointer] = useState(isCoarsePointer);
  /** 语音错误提示（人话文案；4s 自动消退，对齐 App toast 节奏）。 */
  const [speechError, setSpeechError] = useState<string | null>(null);
  const speech = useSpeechRecognition({
    ctor: speechCtor,
    // final 只追加输入框（前置空格拼接，保留已输入内容）——绝不自动发送，
    // 由用户确认后手动发；追加后焦点回输入框便于确认/修改（同 fill 先例）。
    // v1.42：追加到**当前**会话的草稿（写入时取 keyRef）。识别进行中切换了
    // 会话，识别结果落在用户此刻看着的输入框——保持这个行为：原会话的草稿
    // 原样保留，不会被迟到的识别结果改写。
    onFinal: (t) => {
      writeText((prev) => (prev ? `${prev} ${t}` : t));
      setSel(0);
      setDismissed(false);
      taRef.current?.focus();
    },
    onError: (kind) => setSpeechError(SPEECH_ERROR_TEXT[kind] || SPEECH_ERROR_TEXT.unknown),
    // v1.39.2 静默重试耗尽兜底：iOS 主屏命中 → 受限提示（复用行内 alert +
    // 4s 消退管道）；未命中环境静默——真实无语音等场景不误报。
    onSilentFailExhausted: () => {
      if (iosStandalone) {
        setSpeechError(IOS_STANDALONE_HINT);
      }
    },
  });
  // 语音错误 4s 自动消退（对齐 error/notice toast 节奏）
  useEffect(() => {
    if (!speechError) {
      return;
    }
    const t = setTimeout(() => setSpeechError(null), 4000);
    return () => clearTimeout(t);
  }, [speechError]);

  // ---- v1.40 语音转写（whisper 主路径）：快照 asr 能力分流 🎤 模式 ----
  /** true = 网关通告 asr 能力（快照 asr===true 严格判定，缺席/false = Web
   *  Speech 既有路径零变化）。 */
  const asrWhisper = asr === true;
  /** asr_request 发出后的无回包超时定时器（60s；asrEvent 到达/超时/unmount 清）。 */
  const asrTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const clearAsrTimeout = useCallback(() => {
    if (asrTimeoutRef.current !== null) {
      clearTimeout(asrTimeoutRef.current);
      asrTimeoutRef.current = null;
    }
  }, []);
  // 录音 hook（无条件调用——React hook 规则；非 whisper 模式不 start，零开销）。
  // onRecorded 闭包引用下方 voice 变量属前向引用：回调仅在录音停止后异步触发，
  // 求值时 voice/voiceReset 已初始化（同 speechCtor 惰性探测模式）。
  const voice = useVoiceRecorder({
    // 停止 → 编码完成：上行 asr_request。发出成功 → 「识别中」+ 启动 60s 无
    // 回包超时；未发出（连接未就绪等）→ 就地归位 + 行内提示。
    onRecorded: ({ audioB64, durationMs }) => {
      const ok = onAsr ? onAsr(audioB64, durationMs) : false;
      if (!ok) {
        voice.reset();
        setSpeechError(ASR_SEND_FAIL_TEXT);
        return;
      }
      clearAsrTimeout();
      asrTimeoutRef.current = setTimeout(() => {
        asrTimeoutRef.current = null;
        voice.reset();
        setSpeechError(ASR_TIMEOUT_TEXT);
      }, ASR_TIMEOUT_MS);
    },
    // 录音侧错误归一人话（与 SPEECH_ERROR_TEXT 同措辞复用语义）。
    onError: (kind) => {
      setSpeechError(
        kind === "mic-denied"
          ? "麦克风权限被拒，请在系统设置允许后重试"
          : kind === "no-device"
            ? "未检测到麦克风设备"
            : "录音失败，请重试",
      );
    },
  });
  const { status: voiceStatus, reset: voiceReset } = voice;
  // asr_result / asr_* error 事件（App 经 asrEvent prop 转发，每次事件新对象
  // 引用变化驱动）：回包 → 文本前置空格追加输入框（与 Web Speech final 既有
  // 行为一致，不自动发送）+ 焦点回输入框；error → 行内人话映射；两者都清
  // 超时 + hook 归位（transcribing → idle）。
  useEffect(() => {
    if (!asrEvent) {
      return;
    }
    clearAsrTimeout();
    voiceReset();
    if (asrEvent.kind === "result") {
      // v1.42：与语音 final 同规——追加到当前会话的草稿
      writeText((prev) => (prev ? `${prev} ${asrEvent.text}` : asrEvent.text));
      setSel(0);
      setDismissed(false);
      taRef.current?.focus();
    } else {
      setSpeechError(ASR_ERROR_TEXT[asrEvent.code] ?? ASR_UNKNOWN_TEXT);
    }
  }, [asrEvent, voiceReset, clearAsrTimeout, writeText]);
  // unmount 清超时定时器（录音资源由 hook 自清理）
  useEffect(() => () => clearAsrTimeout(), [clearAsrTimeout]);

  /** 🎤 点击分流：whisper 模式录音态点击 = 停止（编码 + 上行），其余 = 开始；
   *  Web Speech 模式走既有 toggle（零变化）。 */
  const micClick = () => {
    if (asrWhisper) {
      if (voiceStatus === "recording") {
        voice.stop();
      } else {
        voice.start();
      }
      return;
    }
    speech.toggle();
  };

  // 面板查询串：以 / 开头且不含空白（含空白 = 已在参数输入态，不弹）
  const query = text.startsWith("/") && !/\s/.test(text) ? text : null;
  const matches = query !== null && !dismissed ? filterCommands(query) : [];
  const paletteOpen = matches.length > 0;
  const selIdx = Math.min(sel, matches.length - 1);

  // 内容变化即重算高度（发送清空后回缩到默认 3 行）。v1.42：切换会话后载入的
  // 草稿同样改变 text，高度随之重算（两段草稿恰好同文时无需重算）。
  // v1.50.3 键盘态上限：min(260, vv.height×0.4)——键盘弹起时（iPhone 键盘
  // 可视高 ~330px）上限 ≈132px，0.4 的取舍是给消息区留 60% 不被输入框吃光；
  // 桌面 vv.height 大，恒为 260。
  useLayoutEffect(() => {
    const el = taRef.current;
    if (!el) {
      return;
    }
    const cap = Math.min(
      MAX_TEXTAREA_HEIGHT,
      Math.round((window.visualViewport?.height ?? 800) * 0.4),
    );
    el.style.height = "auto";
    el.style.height = `${Math.min(el.scrollHeight, cap)}px`;
  }, [text]);

  const submit = () => {
    const t = text.trim();
    if (!t && !media) {
      return;
    }
    if (onSend(t, media ?? undefined)) {
      // v1.42：发送成功 → 该会话的草稿清空（文字与图片随这两次写入自然完成，
      // 等价于 drafts.clear(key)）
      writeText("");
      writeMedia(null);
      setAttachError(null);
      setDismissed(false);
      setSel(0);
    }
  };

  /** 填充命令（`/name ` 尾随空格留参数位）/ 模型 chip（`/model <名> `）。 */
  const fill = (filled: string) => {
    writeText(filled);
    setDismissed(false);
    setSel(0);
    taRef.current?.focus();
  };

  const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    // v1.50.2 触屏（coarsePointer=true）：Enter 恒不进下面的拦截分支——不
    // preventDefault（浏览器原生往输入框插 \n）、不 submit、不 fill；发送只认
    // 「发送」按钮。面板的方向键/Esc/Tab 保留（iPad 外接硬键盘仍可导航），
    // 候选条目在触屏上用点击选（onSelect 同效）。桌面分支行为零变化。
    if (paletteOpen) {
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        const n = matches.length;
        setSel(e.key === "ArrowDown" ? (selIdx + 1) % n : (selIdx - 1 + n) % n);
        return;
      }
      // v1.43：命令名已经完整敲出来（去首尾空白后恰为高亮那条）时，回车不再补全，
      // 而是落到下方的发送分支。此前面板打开时回车一律补一个空格：/stop、/peers、
      // /tasks 这类无参命令把名字敲全再回车，什么都没发出去，得按两次——对「停止」
      // 这种命令尤其误导。只敲了前缀、或用 ↑↓ 把高亮移到了别的条目，照旧补全；
      // 需要参数的命令（/to、/model）想要「补全 + 空格」：敲一个空格或按 Tab
      // （Tab 恒只补全）。
      const enter =
        e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing && !coarsePointer;
      const typedExact = query !== null && query.trim() === matches[selIdx].name;
      if (e.key === "Tab" || (enter && !typedExact)) {
        e.preventDefault();
        fill(`${matches[selIdx].name} `);
        return;
      }
      if (e.key === "Escape") {
        e.preventDefault();
        setDismissed(true);
        return;
      }
    }
    // 触屏同样放行（触屏命令尾部换行经 submit() 的 text.trim() 剔除，协议零变化）
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing && !coarsePointer) {
      e.preventDefault();
      submit();
    }
  };

  /** 选图 → 压缩 → 待发预览；失败给行内提示（不动既有输入内容）。
   *  v1.42：图片归属**发起选图时**所在的会话（压缩是异步的——完成前用户可能
   *  已切走）。完成后若已不在该会话：只落 store、不动当前输入框（图片属于
   *  原会话的草稿，切回去时仍在；落到当前会话会让用户在没选过图的会话里
   *  突然看到一张图，正是「发错会话」的一种）。 */
  const pickImage = (file: File | undefined) => {
    if (!file) {
      return;
    }
    const key = keyRef.current;
    setAttachError(null);
    if (!file.type.startsWith("image/")) {
      setAttachError("仅支持图片文件");
      return;
    }
    compressImage(file)
      .then((m) => {
        drafts.setMedia(key, m);
        if (keyRef.current === key) {
          setMediaState(m);
        }
      })
      .catch(() => {
        if (keyRef.current === key) {
          setAttachError("图片处理失败，换一张试试");
        }
      });
  };

  /** v1.37 粘贴图片直进上行管道：剪贴板含图片文件时 preventDefault 并送入
   *  既有选图管道（pickImage：压缩→预览→随帧上行，不复制逻辑）；非图片
   *  文件/纯文本忽略（保持默认粘贴行为）。既有管道为单附件（media 单值），
   *  多文件粘贴取第一张（跟随现有能力边界）。 */
  const onPaste = (e: ClipboardEvent<HTMLTextAreaElement>) => {
    const files = Array.from(e.clipboardData?.files ?? []);
    const image = files.find((f) => f.type.startsWith("image/"));
    if (!image) {
      return;
    }
    e.preventDefault();
    pickImage(image);
  };

  return (
    <div
      className="border-t border-line bg-panel px-3 pt-2 backdrop-blur"
      style={{ paddingBottom: "max(env(safe-area-inset-bottom), 0.5rem)" }}
    >
      <div className="relative mx-auto w-full max-w-3xl">
        {/* v1.7 命令面板：输入框上方浮出（absolute 锚 bottom-full，不挤压
            消息区），max-h 滚动；条目 ≥40px 触控高度 */}
        {paletteOpen && (
          <div
            role="listbox"
            aria-label="命令面板"
            className="absolute bottom-full left-0 right-0 z-40 mb-2 max-h-72 overflow-y-auto overscroll-contain rounded-xl border border-line bg-panel shadow-2xl"
          >
            {matches.map((c, i) => (
              <CommandRow
                key={c.name}
                cmd={c}
                selected={i === selIdx}
                models={models}
                onSelect={() => fill(`${c.name} `)}
                onChip={(m) => fill(`/model ${m} `)}
              />
            ))}
          </div>
        )}

        {/* v1.7 待发图片预览：48px 缩略 + 文件名 + 移除 */}
        {(media || attachError) && (
          <div className="mb-2 flex items-center gap-2 rounded-xl border border-line bg-surface p-2">
            {media && (
              <>
                <img
                  src={`data:${media.mime};base64,${media.b64}`}
                  alt={media.name}
                  className="h-12 w-12 shrink-0 rounded-lg border border-line object-cover"
                />
                <div className="min-w-0 flex-1">
                  <p className="truncate text-xs font-medium text-ink">{media.name}</p>
                  <p className="text-[11px] text-ghost">已压缩，随消息一起发送</p>
                </div>
                <button
                  type="button"
                  onClick={() => writeMedia(null)}
                  aria-label="移除图片"
                  className="press shrink-0 rounded-lg p-1.5 text-muted transition-colors hover:bg-panel2 hover:text-err"
                >
                  <svg viewBox="0 0 20 20" className="h-4 w-4" fill="none" stroke="currentColor" strokeWidth="1.8" aria-hidden="true">
                    <line x1="5" y1="5" x2="15" y2="15" strokeLinecap="round" />
                    <line x1="15" y1="5" x2="5" y2="15" strokeLinecap="round" />
                  </svg>
                </button>
              </>
            )}
            {!media && attachError && (
              <p role="alert" className="px-1 text-xs text-err">
                {attachError}
              </p>
            )}
          </div>
        )}

        {/* v1.50.4 两行布局上行：textarea 独占整行（flex-1→w-full）——390px
            视口下单行五元素挤压，输入框宽度仅 134px；桌面 max-w-3xl 下同样受益 */}
        <textarea
          ref={taRef}
          value={text}
          onChange={(e) => {
            const v = e.target.value;
            writeText(v);
            setSel(0);
            // 清掉 / 前缀（或清空输入）即解除 Esc 关闭态，下次输入 / 重新弹
            if (!v.startsWith("/")) {
              setDismissed(false);
            }
          }}
          onKeyDown={onKeyDown}
          onPaste={onPaste}
          /* v1.50.3：默认 3 行起步（text-base 24px×3 + padding ≈92px，
             无内容也占 3 行——自适应以 scrollHeight 计，空态兜底
             clientHeight，不会塌到 0 高） */
          rows={3}
          placeholder={
            e2eBlocked
              ? E2E_BLOCKED_PLACEHOLDER
              : coarsePointer && status === "ready"
                ? PLACEHOLDER_TOUCH_READY
                : PLACEHOLDER[status]
          }
          disabled={disabled}
          aria-label="消息输入框"
          className="max-h-[260px] min-h-[2.75rem] w-full resize-none overflow-y-auto rounded-xl border border-line-strong bg-surface px-3 py-2.5 text-base leading-6 text-ink outline-none transition-colors placeholder:text-ghost focus:border-emerald-500 disabled:cursor-not-allowed disabled:border-line disabled:bg-panel2 disabled:opacity-60"
        />
        {/* v1.50.4 下行工具栏行：📷 🎤 靠左，发送（ml-auto）停止靠右——
            面板/预览锚在上方 relative 容器，浮出位置不受两行影响 */}
        <div role="toolbar" aria-label="输入工具栏" className="mt-2 flex items-center gap-2">
          {/* v1.7 图片附件入口（accept=image/*；隐藏 file input 由按钮触发） */}
          <input
            ref={fileRef}
            type="file"
            accept="image/*"
            aria-label="选择图片"
            className="hidden"
            onChange={(e) => {
              pickImage(e.target.files?.[0]);
              e.target.value = ""; // 同文件可重复选择
            }}
          />
          <button
            type="button"
            onClick={() => fileRef.current?.click()}
            disabled={disabled}
            title="添加图片（自动压缩后随消息发送）"
            aria-label="添加图片"
            className="press h-11 shrink-0 rounded-xl border border-line-strong px-3 text-lg leading-none transition-colors hover:border-emerald-500/60 disabled:opacity-40 dark:border-slate-700"
          >
            📷
          </button>
          {/* v1.39 语音输入入口（v1.40 分流）：快照 asr=true → whisper 录音
              模式（点开始呼吸点 → 再点停止编码上行 →「识别中」disabled +
              ⏳ → asr_result 回填归位）；无 asr → Web Speech 既有路径零变化
              （title/aria 三元原样，仅 Web Speech 可用环境渲染的旧 gating 改
              为两模式或）。断线/e2eBlocked 与输入框同规则禁用；录音态切呼吸
              点（与侧栏运行中同款视觉语汇）+ 强调色 */}
          {(asrWhisper || speech.supported) && (
            <button
              type="button"
              onClick={micClick}
              disabled={disabled || (asrWhisper && voiceStatus === "transcribing")}
              title={
                asrWhisper
                  ? voiceStatus === "recording"
                    ? "停止录音"
                    : voiceStatus === "transcribing"
                      ? "语音识别中…"
                      : "语音输入（说完点此停止）"
                  : iosStandalone
                    ? IOS_STANDALONE_HINT
                    : speech.status === "listening"
                      ? "停止语音输入"
                      : "语音输入（说完自动停）"
              }
              aria-label={
                asrWhisper
                  ? voiceStatus === "recording"
                    ? "停止录音"
                    : voiceStatus === "transcribing"
                      ? "语音识别中"
                      : "开始语音输入"
                  : speech.status === "listening"
                    ? "停止语音输入"
                    : "开始语音输入"
              }
              aria-pressed={
                asrWhisper ? voiceStatus === "recording" : speech.status === "listening"
              }
              className="press relative h-11 shrink-0 rounded-xl border border-line-strong px-3 text-lg leading-none transition-colors hover:border-emerald-500/60 disabled:opacity-40 dark:border-slate-700"
            >
              <span
                aria-hidden="true"
                className={
                  (asrWhisper ? voiceStatus === "recording" : speech.status === "listening")
                    ? "text-emerald-600 dark:text-emerald-400"
                    : undefined
                }
              >
                {asrWhisper && voiceStatus === "transcribing" ? "⏳" : "🎤"}
              </span>
              {(asrWhisper ? voiceStatus === "recording" : speech.status === "listening") && (
                <span
                  aria-hidden="true"
                  className="absolute right-1 top-1 h-2 w-2 rounded-full bg-emerald-400 animate-pulse"
                />
              )}
            </button>
          )}
          <button
            onClick={submit}
            disabled={disabled || (!text.trim() && !media)}
            className="press ml-auto h-11 shrink-0 rounded-xl bg-emerald-600 px-3 text-sm font-semibold text-white transition-colors hover:bg-emerald-500 active:bg-emerald-700 disabled:opacity-40 md:px-4"
          >
            发送
          </button>
          <button
            onClick={onStop}
            disabled={disabled}
            title="停止当前任务（control stop）"
            className="press h-11 shrink-0 rounded-xl border border-line-strong px-3 text-sm text-muted transition-colors hover:border-rose-400/60 hover:text-err disabled:opacity-40 dark:border-slate-700"
          >
            停止
          </button>
        </div>
        {/* v1.39 语音 interim 预览：小字灰色暂显（不进输入框，final 追加后
            清除）；错误行内 alert（人话文案，4s 消退）——两者互斥（错误
            复位时 interim 已清），独立渲染互不纠缠 */}
        {speech.interim && (
          <p className="mt-1.5 truncate px-1 text-xs text-ghost" aria-live="polite">
            🎙 {speech.interim}…
          </p>
        )}
        {speechError && (
          <p role="alert" className="mt-1.5 px-1 text-xs text-err">
            {speechError}
          </p>
        )}
      </div>
    </div>
  );
}

/** 面板单行：命令名 + 参数提示 + 描述；/model 行额外附模型快捷 chips
 *  （v1.8 动态化：modelChips(models) 三层来源，点击直接填 `/model <名> `，
 *  不占用行本身的选择语义；有映射 target 的 chip 加 title 提示）+ 行尾
 *  当前模型文本（currentModelText：current / 默认 · cliDefault / 默认）。 */
function CommandRow({
  cmd,
  selected,
  models,
  onSelect,
  onChip,
}: {
  cmd: SlashCommand;
  selected: boolean;
  models?: ModelsInfo;
  onSelect: () => void;
  onChip: (model: string) => void;
}) {
  return (
    <div
      role="option"
      aria-selected={selected}
      className={`cursor-pointer border-b border-line/60 last:border-b-0 ${
        selected ? "bg-emerald-500/10" : "hover:bg-panel2"
      }`}
      onClick={onSelect}
    >
      <div className="flex min-h-[40px] items-center gap-2 px-3 py-1.5">
        <span className="shrink-0 font-mono text-sm text-ink">
          {cmd.name}
          {cmd.args ? <span className="text-muted"> {cmd.args}</span> : null}
        </span>
        <span className="min-w-0 flex-1 truncate text-right text-xs text-muted">{cmd.desc}</span>
      </div>
      {cmd.name === "/model" && (
        <div className="flex flex-wrap items-center gap-1.5 px-3 pb-2">
          {modelChips(models).map((m) => {
            const target = models?.options.find((o) => o.label === m)?.target;
            return (
              <button
                key={m}
                type="button"
                onClick={(e) => {
                  e.stopPropagation();
                  onChip(m);
                }}
                title={target ? `映射 → ${target}` : undefined}
                className="press rounded-lg border border-line-strong bg-surface px-2 py-1 font-mono text-[11px] text-muted transition-colors hover:border-emerald-500/60 hover:text-ink"
              >
                {m}
              </button>
            );
          })}
          <span className="ml-auto shrink-0 text-[11px] text-ghost">
            当前 {currentModelText(models)}
          </span>
        </div>
      )}
    </div>
  );
}
