import { memo, useState } from "react";
import type {
  BackgroundTaskState,
  CardEntry,
  CardPhase,
  CardTerminal,
  TodoItem,
  TodoStatus,
  ToolCallPayload,
} from "../lib/protocol";
import { CopyButton } from "./CopyButton";
import { MarkdownText } from "./MarkdownText";

const PHASE_META: Record<CardPhase, { label: string; cls: string }> = {
  thinking: { label: "思考中", cls: "bg-violet-500/15 text-think" },
  tool_running: { label: "工具运行", cls: "bg-sky-500/15 text-info" },
  outputting: { label: "输出中", cls: "bg-emerald-500/15 text-ok" },
  waiting_approval: { label: "等待审批", cls: "bg-amber-500/15 text-warn" },
};

const TERMINAL_META: Record<CardTerminal, { label: string; cls: string }> = {
  running: { label: "进行中", cls: "text-muted" },
  done: { label: "已完成", cls: "text-ok" },
  error: { label: "出错", cls: "text-err" },
};

/** v1.56 终态卡 🌙 后台未完成 mark 的文案与配色（Record 穷举六变体——网关加
 *  新变体即编译错，逼着同步这条映射）：人话短语与 /status 的 bg_issue_text 词表
 *  逐字对齐（core dispatch/commands/misc.rs，飞书卡面同源）；配色语义对齐侧栏
 *  BG_TASK_BADGE——超时类 amber（有界等待到点收尾）/ 退出异常类 rose。
 *  与侧栏徽标的语义差：侧栏是**进程级**最近判定断面（旧值跨 run 复用、重启
 *  清零），本 mark 是**这条卡片对应 run** 的精确判定（每轮独立、随卡到达）——
 *  用户据此看出哪条具体回复带了后台未完成。缺席（本轮无告警 / 旧网关）不渲染。
 *  网关不变式 bg 存在 ⟺ 终态必为 done，故 mark 实际只出现在成功终态 footer。 */
const BG_ISSUE_MARK: Record<BackgroundTaskState, { text: string; cls: string }> = {
  unconfirmed_timeout: {
    text: "后台启动未确认（等待权威快照超时）",
    cls: "text-amber-600 dark:text-amber-300",
  },
  exited_while_unconfirmed: {
    text: "后台启动未确认时进程已退出",
    cls: "text-rose-600 dark:text-rose-300",
  },
  exited_while_active: {
    text: "后台任务仍在跑时进程已退出",
    cls: "text-rose-600 dark:text-rose-300",
  },
  post_zero_timeout: {
    text: "后台收尾超时（未等到最后一轮通知）",
    cls: "text-amber-600 dark:text-amber-300",
  },
  post_zero_abnormal_exit: {
    text: "后台收尾期间进程异常退出",
    cls: "text-rose-600 dark:text-rose-300",
  },
  // v14 批B 第六变体（Active 态等待超 BG_ACTIVE_MAX 上限的主动收尾）：超时类
  // amber。人话短语与 /status bg_issue_text（misc.rs）逐字对齐。
  bg_active_timeout: {
    text: "后台任务活跃等待超上限（主动收尾）",
    cls: "text-amber-600 dark:text-amber-300",
  },
};

const TODO_GLYPH: Record<TodoStatus, string> = {
  pending: "○",
  in_progress: "◐",
  completed: "✔",
};

const TODO_CLS: Record<TodoStatus, string> = {
  pending: "text-faint",
  in_progress: "text-warn font-medium",
  completed: "text-ok line-through decoration-line-strong",
};

function formatSecs(secs: number): string {
  if (secs < 60) {
    return `${secs}s`;
  }
  const m = Math.floor(secs / 60);
  const s = secs % 60;
  return s === 0 ? `${m}m` : `${m}m${s}s`;
}

// ---------------------------------------------------------------------------
// 流式渲染优化：子组件各自 memo，card_patch 整卡替换时只有内容变化的区块
// 重渲（text 流式打字不重渲时间线，tool_calls 变化不重渲 markdown 正文）。
// card_patch 每帧都是新 JSON 对象，数组/对象引用必变，故比较器按值比较。
// ---------------------------------------------------------------------------

function toolCallsEqual(a: ToolCallPayload[], b: ToolCallPayload[]): boolean {
  if (a === b) {
    return true;
  }
  if (a.length !== b.length) {
    return false;
  }
  // diff 按值比较（字符串 === 逐字符）：流式补丁下 diff 增量到达时时间线
  // 必须重渲（徽标统计与展开内容随 diff 更新），仅 name/summary/done 不够。
  return a.every(
    (x, i) =>
      x.name === b[i].name && x.summary === b[i].summary && x.done === b[i].done && x.diff === b[i].diff,
  );
}

function thoughtsEqual(a: string[], b: string[]): boolean {
  return a === b || (a.length === b.length && a.every((x, i) => x === b[i]));
}

function todosEqual(a: TodoItem[], b: TodoItem[]): boolean {
  if (a === b) {
    return true;
  }
  if (a.length !== b.length) {
    return false;
  }
  return a.every((x, i) => x.text === b[i].text && x.status === b[i].status && x.id === b[i].id);
}

function Spinner() {
  return (
    <svg
      className="h-3.5 w-3.5 animate-spin shrink-0 text-info"
      viewBox="0 0 24 24"
      fill="none"
      aria-hidden="true"
    >
      <circle className="opacity-25" cx="12" cy="12" r="10" stroke="currentColor" strokeWidth="4" />
      <path
        className="opacity-90"
        d="M12 2a10 10 0 0 1 10 10"
        stroke="currentColor"
        strokeWidth="4"
        strokeLinecap="round"
      />
    </svg>
  );
}

// ---------------------------------------------------------------------------
// 执行链 diff（v1.39）：文件修改类工具（claude Edit/MultiEdit/Write、codex
// fileChange）完成条目携带 unified 风格纯文本 diff（每行 +/-/空格 开头）。
// 条目默认收起一行（右侧 +n/−m 徽标），点击展开 diff 体——与整块折叠
// （finished 摘要按钮）正交；无 diff 条目渲染零变化。
// ---------------------------------------------------------------------------

/** 渲染上限：超出行数尾部「…」截断提示（Rust 侧已整体截断，此处为渲染层
 *  二次上限，保证超大 diff 不拖垮 DOM）。 */
const DIFF_MAX_LINES = 400;

/** diff 增删统计：+ 开头行数 / - 开头行数（unified 风格；「…（已截断）」等
 *  非增删行不计入）。 */
function diffStats(diff: string): { add: number; del: number } {
  let add = 0;
  let del = 0;
  for (const line of diff.split("\n")) {
    if (line.startsWith("+")) {
      add += 1;
    } else if (line.startsWith("-")) {
      del += 1;
    }
  }
  return { add, del };
}

/** diff 体：等宽逐行渲染，+ 行 emerald 底 / - 行 rose 底 / 其余素色；长行
 *  不折行（whitespace-pre）+ 容器横向滚动（iOS 长行可滑）；超 DIFF_MAX_LINES
 *  行尾部截断提示。memo 按 diff 值比较——单条展开时流式补丁不重渲。 */
const DiffBody = memo(function DiffBody({ diff }: { diff: string }) {
  const lines = diff.split("\n");
  const truncated = lines.length > DIFF_MAX_LINES;
  const shown = truncated ? lines.slice(0, DIFF_MAX_LINES) : lines;
  return (
    <div
      className="mt-1 overflow-x-auto rounded-lg bg-code/60 py-1 font-mono text-xs leading-5"
      aria-label="变更内容"
    >
      {shown.map((l, i) => (
        <div
          key={i}
          className={l.startsWith("+") ? "bg-emerald-500/15" : l.startsWith("-") ? "bg-rose-500/15" : ""}
        >
          <span className="whitespace-pre px-2">{l === "" ? " " : l}</span>
        </div>
      ))}
      {truncated && <div className="px-2 text-faint">…（已截断，共 {lines.length} 行）</div>}
    </div>
  );
});

/** 完成且带 diff 的执行链条目：默认收起一行（✓ 工具名 · summary，右侧
 *  emerald +n / rose −m 徽标，增删为零的侧不显示），点击展开 diff 体、再点
 *  收起。自持 open 状态并独立 memo——单条展开/其余条目或正文更新互不重渲。 */
const DiffCall = memo(
  function DiffCall({ name, summary, diff }: { name: string; summary: string; diff: string }) {
    const [open, setOpen] = useState(false);
    const stats = diffStats(diff);
    return (
      <li className="font-mono text-xs">
        <button
          type="button"
          onClick={() => setOpen((v) => !v)}
          aria-expanded={open}
          className="flex w-full items-baseline gap-1.5 rounded-md px-1.5 py-0.5 text-left text-faint transition-colors hover:bg-panel2 hover:text-muted"
        >
          <span className="shrink-0 text-ok" aria-hidden="true">
            ✓
          </span>
          <span className="shrink-0">{name}</span>
          {summary && (
            <>
              <span className="shrink-0 text-ghost" aria-hidden="true">
                ·
              </span>
              <span className="min-w-0 truncate">{summary}</span>
            </>
          )}
          {(stats.add > 0 || stats.del > 0) && (
            <span className="ml-auto shrink-0" aria-label="增删行数">
              {stats.add > 0 && <span className="text-ok">+{stats.add}</span>}
              {stats.add > 0 && stats.del > 0 && " "}
              {stats.del > 0 && <span className="text-err">−{stats.del}</span>}
            </span>
          )}
        </button>
        {open && <DiffBody diff={diff} />}
      </li>
    );
  },
  (prev, next) => prev.diff === next.diff && prev.name === next.name && prev.summary === next.summary,
);

/**
 * 执行链时间线（Claude Code 终端式）：流式中运行项自动展开（spinner + 工具名 +
 * summary，高亮当前活动项），完成后自动折叠为单行 ✓（低对比度）——完全由
 * done 标志驱动，无需用户交互。带 diff 的完成条目（v1.39 文件修改类工具）
 * 另有单条目级折叠：默认收起一行（右侧 +n/−m 增删徽标），点击展开 diff 体。
 * 卡片终态（finished）后整块收起为一行摘要按钮（全部完成「✓ 执行了 N 个
 * 工具」；存在未完成即 error 中断场景用 ⚠️「N 个工具调用 · M 个未完成」），
 * 点击展开完整时间线、再点收起——终态后时间线不再整块占版面；流式期间
 * 行为不变。无 diff 条目渲染零变化。
 */
const ToolTimeline = memo(
  function ToolTimeline({ calls, finished }: { calls: ToolCallPayload[]; finished: boolean }) {
    // 终态折叠的展开态：卡片流式→终态是同一组件实例翻转（key 不变），useState
    // 初值 false 恰为默认收起，无需 effect 同步。
    const [open, setOpen] = useState(false);
    if (calls.length === 0) {
      return null;
    }
    const timeline = (
      <ol className="relative my-2 space-y-0.5 border-l-2 border-line pl-3" aria-label="执行链">
        {calls.map((c, i) => {
          // 带 diff 的完成条目走单条目折叠（默认收起，点击展开 diff 体）；
          // 历史 sync 重放等宽松路径可能带非 string diff，按无 diff 渲染。
          const diff = typeof c.diff === "string" && c.diff.length > 0 ? c.diff : null;
          if (!c.done) {
            return (
              <li
                key={c.id ?? i}
                className="rounded-lg bg-sky-500/10 px-2 py-1.5"
                aria-current="step"
              >
                <div className="flex items-center gap-2">
                  <Spinner />
                  <span className="font-mono text-xs font-semibold text-ink">{c.name}</span>
                </div>
                {c.summary && (
                  <p className="mt-1 break-all font-mono text-xs leading-5 text-muted">{c.summary}</p>
                )}
              </li>
            );
          }
          if (diff !== null) {
            return <DiffCall key={c.id ?? i} name={c.name} summary={c.summary} diff={diff} />;
          }
          return (
            <li
              key={c.id ?? i}
              className="flex items-baseline gap-1.5 rounded-md px-1.5 py-0.5 font-mono text-xs text-faint"
            >
              <span className="shrink-0 text-ok" aria-hidden="true">
                ✓
              </span>
              <span className="shrink-0">{c.name}</span>
              {c.summary && (
                <>
                  <span className="shrink-0 text-ghost" aria-hidden="true">
                    ·
                  </span>
                  <span className="min-w-0 truncate">{c.summary}</span>
                </>
              )}
            </li>
          );
        })}
      </ol>
    );
    if (!finished) {
      return timeline;
    }
    const unfinished = calls.filter((c) => !c.done).length;
    return (
      <div className="my-2">
        <button
          type="button"
          onClick={() => setOpen((v) => !v)}
          aria-expanded={open}
          className="flex w-full items-center gap-1.5 rounded-lg px-1.5 py-1 text-xs text-faint transition-colors hover:bg-panel2 hover:text-muted"
        >
          {unfinished === 0 ? (
            <>
              <span className="shrink-0 text-ok" aria-hidden="true">
                ✓
              </span>
              <span>执行了 {calls.length} 个工具</span>
            </>
          ) : (
            <>
              <span aria-hidden="true">⚠️</span>
              <span>
                {calls.length} 个工具调用 · {unfinished} 个未完成
              </span>
            </>
          )}
          <span className="ml-auto text-ghost" aria-hidden="true">
            {open ? "▾" : "▸"}
          </span>
        </button>
        {open && timeline}
      </div>
    );
  },
  (prev, next) => prev.finished === next.finished && toolCallsEqual(prev.calls, next.calls),
);

/** 思考过程：默认折叠单行（运行时「思考中…」/ 完成后「思考过程（N 条）」），点击展开。 */
const Thoughts = memo(
  function Thoughts({ thoughts, active }: { thoughts: string[]; active: boolean }) {
    const [open, setOpen] = useState(false);
    if (thoughts.length === 0) {
      return null;
    }
    return (
      <div className="my-2">
        <button
          type="button"
          onClick={() => setOpen((v) => !v)}
          aria-expanded={open}
          className="flex w-full items-center gap-1.5 rounded-lg px-1.5 py-1 text-xs text-faint transition-colors hover:bg-panel2 hover:text-muted"
        >
          <span aria-hidden="true">💭</span>
          <span>{active ? "思考中…" : `思考过程（${thoughts.length} 条）`}</span>
          <span className="ml-auto text-ghost" aria-hidden="true">
            {open ? "▾" : "▸"}
          </span>
        </button>
        {open && (
          <div className="mt-1 space-y-1.5 rounded-xl bg-panel2 p-2.5">
            {thoughts.map((t, i) => (
              <p key={i} className="break-words text-xs leading-relaxed text-muted">
                {t}
              </p>
            ))}
          </div>
        )}
      </div>
    );
  },
  (prev, next) => prev.active === next.active && thoughtsEqual(prev.thoughts, next.thoughts),
);

/** 任务清单：紧凑样式（小字号，进行中高亮）。status 同受 v1.61 P2-13 前向
 *  容忍守卫：未知字面量降级中性渲染（○ + faint），条目不缺、不崩。 */
const Todos = memo(
  function Todos({ todos }: { todos: TodoItem[] }) {
    if (todos.length === 0) {
      return null;
    }
    return (
      <ul className="mt-2 space-y-0.5 rounded-xl bg-code/60 p-2">
        {todos.map((t, i) => {
          const glyph = t.status in TODO_GLYPH ? TODO_GLYPH[t.status] : "○";
          const cls = t.status in TODO_CLS ? TODO_CLS[t.status] : "text-faint";
          return (
            <li key={t.id ?? i} className={`flex gap-1.5 text-xs leading-5 ${cls}`}>
              <span aria-hidden="true">{glyph}</span>
              <span className="min-w-0 break-words">{t.text}</span>
            </li>
          );
        })}
      </ul>
    );
  },
  (prev, next) => todosEqual(prev.todos, next.todos),
);

/** markdown 正文：按 text 值 memo（字符串值比较，流式时间线/页脚变化不重渲）。
 *  key={text} + animate-fade-in：card_patch 正文变化时轻微淡入（120ms、起始
 *  0.55——流式高频补丁下是柔和的「呼吸更新」而非闪烁；prefers-reduced-motion
 *  下由全局规则禁用）。 */
const MarkdownBody = memo(function MarkdownBody({
  text,
  streaming,
}: {
  text: string;
  streaming: boolean;
}) {
  if (!text) {
    return null;
  }
  return (
    <div key={text} className="animate-fade-in">
      <MarkdownText source={text} />
      {streaming && (
        <span className="ml-0.5 inline-block animate-pulse align-baseline text-ok" aria-label="生成中">
          ▍
        </span>
      )}
    </div>
  );
});

const Footer = memo(function Footer({
  terminal,
  runSecs,
  usage,
  queuedHint,
  backgroundIssue,
}: {
  terminal: CardTerminal;
  runSecs: number;
  usage?: string;
  queuedHint?: string;
  backgroundIssue?: BackgroundTaskState;
}) {
  // v1.61 P2-13 前向容忍：terminal 词表成员守卫——历史 sync 重放 / IndexedDB
  // 恢复等宽松路径不经 reducer 落表净化，网关未来新增终态字面量时按**中性
  // 降级**渲染（「未知状态」muted），不 undefined 直索引崩溃。footer 的终态
  // 标签是结构性槽位（恒渲染），故降级而非跳过——与下方 🌙 mark（可选段，
  // 未知按缺席）的取舍不同。
  const meta = terminal in TERMINAL_META ? TERMINAL_META[terminal] : { label: "未知状态", cls: "text-muted" };
  // v1.56 🌙 mark：按字段缺席渲染（对齐飞书终态 done footer 的 `· 🌙 {人话}`）。
  // 渲染侧再查一次词表成员：历史 sync 重放 / IndexedDB 恢复等宽松路径不经
  // reducer 落表净化，未知 / 畸形字面量按缺席降级（与 ToolTimeline 的 diff
  // 非 string 兜底同款纪律），帧照常消费。
  const bgMark =
    backgroundIssue !== undefined && backgroundIssue in BG_ISSUE_MARK
      ? BG_ISSUE_MARK[backgroundIssue]
      : undefined;
  return (
    <div className="mt-2 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs">
      <span className={meta.cls}>{meta.label}</span>
      <span className="text-faint">{formatSecs(runSecs)}</span>
      {usage && <span className="text-faint">{usage}</span>}
      {queuedHint && <span className="text-warn">{queuedHint}</span>}
      {bgMark && (
        <span className={bgMark.cls}>🌙 {bgMark.text}</span>
      )}
    </div>
  );
});

/**
 * 工具/任务卡片：头部 phase 徽标（仅流式渲染——Rust finalize 终态帧 phase
 * 保留最后 chunk 状态不重置，对飞书平台有既有语义故不改协议；终态语义由
 * footer 已完成/出错承载）+ task_digest（右端整段复制，终态保留）；正文上方
 * 为执行链时间线（流式运行项展开高亮；终态整块折叠为一行摘要按钮，点击
 * 展开）与折叠的思考过程（thoughts）；markdown 正文经 MarkdownText 渲染
 * （rehype-sanitize 输出层消毒 + highlight.js 语法高亮），流式光标在正文
 * 末尾；footer 为终态/时长/用量/排队提示，v1.56 起终态卡携带后台未完成判定
 * （backgroundIssue）时追加 🌙 mark（见 BG_ISSUE_MARK）。流式更新 = 同 messageId 的
 * card_patch 整卡替换（上层已归并），子区块 memo 按值比较。
 */
export function CardView({ entry }: { entry: CardEntry }) {
  const { card, state } = entry;
  const streaming = state === "streaming";
  // v1.61 P2-13 前向容忍：phase 词表成员守卫（与 Footer 的 terminal 守卫、
  // bgMark 的成员检查同款纪律——宽松路径不经落表净化，网关未来新增 phase
  // 字面量时 undefined 直索引会在流式徽标处崩溃）。徽标是装饰性槽位，未知
  // 值按缺席跳过（时间线 / 正文 / footer 照常渲染），不像 terminal 那样中性
  // 降级——两者取舍差异见 Footer 注释。
  const phase = card.phase in PHASE_META ? PHASE_META[card.phase] : undefined;
  const borderCls = streaming
    ? "border-emerald-500/40"
    : card.terminal === "error"
      ? "border-rose-500/40"
      : "border-line";

  return (
    <div className={`group rounded-2xl border bg-panel p-3 ${borderCls}`}>
      <div className="mb-2 flex items-center gap-2">
        {streaming && phase && (
          <span className={`shrink-0 rounded-full px-2 py-0.5 text-xs font-medium ${phase.cls}`}>
            {phase.label}
          </span>
        )}
        {card.task_digest && (
          <span className="min-w-0 truncate text-xs text-faint">{card.task_digest}</span>
        )}
        {/* 整段复制卡片正文：桌面 hover 显现 / 移动常显（可长按） */}
        <span className="ml-auto shrink-0 opacity-60 transition-opacity duration-100 focus-within:opacity-100 md:opacity-0 md:group-hover:opacity-100">
          <CopyButton getText={() => card.text} label="复制整段" />
        </span>
      </div>

      {card.error && (
        <p className="mb-2 rounded-lg border border-rose-400/50 bg-rose-50 px-2.5 py-1.5 text-xs text-err dark:border-rose-500/30 dark:bg-rose-950/40">
          错误：{card.error}
        </p>
      )}

      <ToolTimeline calls={card.tool_calls} finished={!streaming} />
      <Thoughts thoughts={card.thoughts} active={streaming} />
      <MarkdownBody text={card.text} streaming={streaming} />
      <Todos todos={card.todos} />
      <Footer
        terminal={card.terminal}
        runSecs={card.run_secs}
        usage={card.usage_display}
        queuedHint={card.queued_hint}
        backgroundIssue={card.backgroundIssue}
      />
    </div>
  );
}
