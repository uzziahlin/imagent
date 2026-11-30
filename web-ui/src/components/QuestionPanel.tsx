import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import {
  ANSWER_MAX_CHARS,
  allAnswered,
  approvalRemainSecs,
  buildAnswerEntries,
  isQuestion,
  questionLabel,
  type AnswerEntry,
  type PendingApproval,
  type PendingQuestion,
  type QuestionPick,
} from "../lib/protocol";
import { useCountdownNow } from "./useNow";

/** 未作答状态的只读兜底（题目下标越界时用，不落 state；各处取值都返回新对象）。 */
const EMPTY_PICK: QuestionPick = { selected: [], text: "" };

/**
 * 问题卡弹层（v1.45）：Claude Code 的 AskUserQuestion 经网关到达浏览器时是带
 * questions 段的 approval_request，本组件把它渲染成「选项点选 + 自由输入」的
 * 问题卡，答案以 approval_response{decision:"answer", answers} 回传（App 注入
 * onSubmit 负责发帧与乐观移除；发不出去时卡片留在原地）。
 *
 * 与 ApprovalPanel 共用 App 里的同一个置顶定位容器，上下排列不重叠：本组件
 * 只输出卡片本身（外层 absolute 容器在 App）。pending 里只有 isQuestion 的条目
 * 在此渲染，其余是普通审批（ApprovalPanel）——两个面板按同一个判据互补分拣。
 *
 * 交互：
 * - 单选：点选高亮；多选：点选切换（答案恒按选项原序）。
 * - 每题下方一个自由输入框：输入非空时覆盖该题的选项选择（选中的选项仍高亮，
 *   但给出「以输入为准」的提示——不悄悄清掉用户的选择，也不让两个答案并存）。
 * - 最快路径（对齐飞书问题卡）：**恰好一题且单选**时点选项即提交，不出「提交
 *   回答」按钮；用户一旦在输入框里打了字，按钮出现（否则自定义回答无从提交）。
 *   此刻点选项不再即时提交——输入非空时选项本就不是最终答案，点了即发等于把
 *   用户正在写的回答丢掉；点选只移动高亮，提交仍走按钮。
 * - 其余情形（多题 / 多选）显示「提交回答」，每题都有答案（选了选项或填了
 *   文字）才可点；输入框内回车同样提交（输入法合成中的回车是选词，不算）。
 * - 未作答的题不进 answers（契约 §2.1）；但多题卡要求全部作答才可提交——
 *   半份答案发出去，剩下的题就只能靠超时取消了。
 *
 * 窄屏（iOS 390px）：头部徽标行 flex-wrap（放不下整体折行，不挤压标题）；选项
 * 与输入框全宽、min-h-10 触控面积、break-words 长文案换行不截断（选项文字必须
 * 读得全）；输入框 text-base——字号 <16px 时 iOS Safari 聚焦会自动放大整页。
 * 卡片 max-h-full + 题目区内部滚动：题多 / 键盘弹出把可视区压矮时，「提交回答」
 * 与「前往会话」恒在卡片底部可达，不会被顶出屏幕。
 *
 * 微动效 / 触觉：与 ApprovalPanel 同款（slide-in、0→非空出现时 vibrate 一次）。
 */
export function QuestionPanel({
  pending,
  showMachine,
  convTitleOf,
  onSubmit,
  onJump,
}: {
  /** 全部待审批条目（组件内按 isQuestion 分拣，只渲染问题卡）。 */
  pending: PendingApproval[];
  /** 多机模式显示机器徽标；单机模式不显示（与 ApprovalPanel 一致）。 */
  showMachine: boolean;
  /** conv 显示名解析（同 ApprovalPanel：pending 跨机器，按 machine 取状态）。 */
  convTitleOf: (convId: string, machine: string) => string;
  /** 提交答案：App 发 approval_response{decision:"answer"} 并在发出成功后乐观
   *  移除；发不出去（未 ready / 握手 fail-closed / answers 不合规）时卡片留在
   *  原地，用户可再点。 */
  onSubmit: (p: PendingQuestion, entries: AnswerEntry[]) => void;
  /** 「前往会话」（同 ApprovalPanel：仅视口切换，卡片不关闭）。 */
  onJump: (p: PendingApproval) => void;
}) {
  const cards = pending.filter(isQuestion);

  // 0→非空沿（卡片「出现」时机）触发一次触觉提示；非空→非空（追加新卡）不震
  const hadCards = useRef(false);
  useEffect(() => {
    const has = cards.length > 0;
    if (has && !hadCards.current) {
      try {
        navigator.vibrate?.([80, 40, 80]);
      } catch {
        // 无振动能力（桌面 / iOS Safari），静默跳过
      }
    }
    hadCards.current = has;
  }, [cards.length]);

  // 倒计时：帧带 timeoutSecs 的卡片才起定时器（与 ApprovalPanel 共用 hook）
  const now = useCountdownNow(cards.some((p) => p.timeoutSecs !== undefined));

  if (cards.length === 0) {
    return null;
  }
  return (
    <>
      {cards.map((p) => (
        <QuestionCard
          // requestId 只在单个会话内幂等；跨机器 / 跨会话可能撞号，键带上归属
          key={`${p.machine}:${p.convId}:${p.requestId}`}
          p={p}
          now={now}
          showMachine={showMachine}
          convTitleOf={convTitleOf}
          onSubmit={onSubmit}
          onJump={onJump}
        />
      ))}
    </>
  );
}

function QuestionCard({
  p,
  now,
  showMachine,
  convTitleOf,
  onSubmit,
  onJump,
}: {
  p: PendingQuestion;
  now: number;
  showMachine: boolean;
  convTitleOf: (convId: string, machine: string) => string;
  onSubmit: (p: PendingQuestion, entries: AnswerEntry[]) => void;
  onJump: (p: PendingApproval) => void;
}) {
  const { questions } = p;
  // 每题一份作答状态（下标即题号）。卡片按 requestId 挂载，状态随卡片生命周期：
  // 倒计时每秒重渲、别的卡到达 / 移除都不动它（正在输入的文字不丢、焦点不跳）。
  const [picks, setPicks] = useState<QuestionPick[]>(() => questions.map(() => EMPTY_PICK));
  const pickAt = (i: number): QuestionPick => picks[i] ?? EMPTY_PICK;
  const updateText = (i: number, text: string) =>
    setPicks((prev) =>
      questions.map((_, j) => (j === i ? { selected: prev[i]?.selected ?? [], text } : prev[j] ?? EMPTY_PICK)),
    );

  const quick = questions.length === 1 && !questions[0].multiSelect;
  const canSubmit = allAnswered(questions, picks);
  const typed = picks.some((k) => k.text.trim() !== "");
  const showSubmit = !quick || typed;
  const remain = approvalRemainSecs(p, now);

  /** 点选第 i 题的第 idx 个选项：多选切换、单选替换，文字输入保留。
   *  函数式更新——以**最新**状态为基准：从闭包里的旧状态算出整份数组再覆盖
   *  写入的话，同一批里连点两个选项会互相覆盖（只剩最后一次）。其余题的
   *  作答原样保留。 */
  const pickOption = (i: number, idx: number) => {
    setPicks((prev) =>
      questions.map((q, j) => {
        if (j !== i) {
          return prev[j] ?? EMPTY_PICK;
        }
        const cur = prev[i] ?? EMPTY_PICK;
        const selected = q.multiSelect
          ? cur.selected.includes(idx)
            ? cur.selected.filter((x) => x !== idx)
            : [...cur.selected, idx]
          : [idx];
        return { selected, text: cur.text };
      }),
    );
    // 最快路径：恰好一题且单选、且该题没有自定义输入 → 点选即提交。恰一题，
    // 答案只取决于这一下点选（不读作答状态，也就不受批处理时序影响）。
    if (quick && pickAt(i).text.trim() === "") {
      onSubmit(p, buildAnswerEntries([questions[i]], [{ selected: [idx], text: "" }]));
    }
  };

  const submit = () => {
    if (canSubmit) {
      onSubmit(p, buildAnswerEntries(questions, picks));
    }
  };

  const onInputKey = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === "Enter" && !e.nativeEvent.isComposing) {
      e.preventDefault();
      submit();
    }
  };

  return (
    <div
      role="alertdialog"
      aria-label={`问题卡 ${questionLabel(questions[0].question)}`}
      className="pointer-events-auto flex max-h-full animate-slide-in flex-col rounded-2xl border border-amber-400/70 bg-amber-50 shadow-2xl backdrop-blur dark:border-amber-500/50 dark:bg-amber-950/95"
    >
      {/* 头部：标题 + 机器 / 会话 / 倒计时徽标。flex-wrap：窄屏放不下时徽标整体
          折到下一行，而不是把标题挤没。 */}
      <div className="flex shrink-0 flex-wrap items-center gap-x-2 gap-y-1 px-3.5 pt-3 text-sm font-semibold text-amber-800 dark:text-amber-200">
        <span aria-hidden="true">❓</span>
        <span>agent 在等你回答</span>
        {showMachine && (
          <span
            className="max-w-full truncate rounded-full bg-amber-200/70 px-2 py-0.5 font-mono text-xs font-normal text-amber-800 dark:bg-amber-900/60 dark:text-amber-300/90"
            title={`机器 ${p.machine}`}
          >
            {p.machine}
          </span>
        )}
        <span className="ml-auto max-w-full truncate rounded-full bg-amber-200/70 px-2 py-0.5 font-mono text-xs font-normal text-amber-800 dark:bg-amber-900/60 dark:text-amber-300/90">
          {convTitleOf(p.convId, p.machine)}
        </span>
        {/* 倒计时徽标（帧带 timeoutSecs 才渲染；0 = 即将超时态，由网关超时兜底） */}
        {remain !== null && (
          <span
            className={`shrink-0 rounded-full px-2 py-0.5 font-mono text-xs font-normal ${
              remain > 0
                ? "bg-amber-200/70 text-amber-800 dark:bg-amber-900/60 dark:text-amber-300/90"
                : "bg-rose-500/90 font-semibold text-white dark:bg-rose-600/90"
            }`}
            title={remain > 0 ? `约 ${remain} 秒后超时，提问自动取消` : "即将超时"}
          >
            {remain > 0 ? `${remain}s` : "即将超时"}
          </span>
        )}
      </div>

      {/* 题目区：卡片被压矮（题多 / 键盘弹出）时在这里内部滚动，底部按钮恒可达。
          刻意**不**加 overscroll-contain（与弹窗表单体不同）：外层置顶容器本身
          可滚（审批条 + 问题卡叠起来超过消息区时整列滚动），这里若截断滚动链，
          手指落在大块题目区上就只能滚题目区自己、带不动整列，叠在下面的卡片
          footer 会够不着。默认链式 = 先滚题目区、到底再带整列，链条止于已锁
          滚动的 document（index.css：html/body overscroll-behavior: none）。 */}
      <div className="min-h-0 flex-1 space-y-3 overflow-y-auto px-3.5 py-3">
        {questions.map((q, i) => {
          const pick = pickAt(i);
          // 自定义输入覆盖了已选中的选项：明说以输入为准，不让两个答案并存却不提示
          const overridden = pick.text.trim() !== "" && pick.selected.length > 0;
          return (
            <div key={i}>
              <div className="mb-1 flex flex-wrap items-center gap-x-2 gap-y-0.5">
                {q.header !== "" && (
                  <span className="text-xs font-semibold tracking-wide text-amber-700 dark:text-amber-300">
                    {q.header}
                  </span>
                )}
                {q.multiSelect && (
                  <span className="rounded-full bg-amber-200/70 px-1.5 py-px text-[11px] font-normal text-amber-800 dark:bg-amber-900/60 dark:text-amber-300/90">
                    可多选
                  </span>
                )}
              </div>
              <p className="mb-2 whitespace-pre-wrap break-words text-sm font-medium text-amber-900 dark:text-amber-50">
                {q.question}
              </p>
              {q.options.length > 0 && (
                <div
                  role={q.multiSelect ? "group" : "radiogroup"}
                  aria-label={q.header !== "" ? q.header : `题目 ${i + 1}`}
                  className="flex flex-col gap-1.5"
                >
                  {q.options.map((o, idx) => {
                    const checked = pick.selected.includes(idx);
                    return (
                      <button
                        key={idx}
                        type="button"
                        role={q.multiSelect ? "checkbox" : "radio"}
                        aria-checked={checked}
                        aria-label={o.label}
                        onClick={() => pickOption(i, idx)}
                        className={`press min-h-10 w-full rounded-xl border px-3 py-2 text-left transition-colors ${
                          checked
                            ? "border-amber-600 bg-amber-200/80 dark:border-amber-300/70 dark:bg-amber-800/60"
                            : "border-amber-500/40 bg-white/70 hover:bg-amber-100/80 dark:border-amber-500/30 dark:bg-black/25 dark:hover:bg-amber-900/40"
                        }`}
                      >
                        <span className="block whitespace-pre-wrap break-words text-sm font-medium text-amber-900 dark:text-amber-50">
                          {/* 勾选态的视觉标记（状态同时以 aria-checked 暴露）；定宽，
                              选中时选项文字不横跳 */}
                          <span aria-hidden="true" className="inline-block w-4 shrink-0">
                            {checked ? "✓" : ""}
                          </span>
                          {o.label}
                        </span>
                        {o.description !== "" && (
                          <span className="mt-0.5 block whitespace-pre-wrap break-words text-xs text-amber-800/80 dark:text-amber-200/70">
                            {o.description}
                          </span>
                        )}
                      </button>
                    );
                  })}
                </div>
              )}
              <input
                type="text"
                aria-label={`题目 ${i + 1} 的自定义回答`}
                placeholder="或输入你的回答"
                value={pick.text}
                maxLength={ANSWER_MAX_CHARS}
                onChange={(e) => updateText(i, e.target.value)}
                onKeyDown={onInputKey}
                autoComplete="off"
                // text-base：字号 <16px 时 iOS Safari 聚焦会自动放大整页
                className="mt-1.5 w-full min-h-10 rounded-xl border border-amber-500/40 bg-white/80 px-3 py-2 text-base text-amber-950 outline-none transition-colors placeholder:text-amber-800/50 focus:border-amber-600 dark:border-amber-500/30 dark:bg-black/30 dark:text-amber-50 dark:placeholder:text-amber-200/40 dark:focus:border-amber-300/70"
              />
              {overridden && (
                <p className="mt-1 text-[11px] leading-4 text-amber-800/80 dark:text-amber-200/70">
                  已填自定义回答，提交时以它为准（不采用上面选中的选项）
                </p>
              )}
            </div>
          );
        })}
      </div>

      {/* 底部：提交回答（最快路径下仅在填了自定义回答时出现）+ 前往会话 */}
      <div className="flex shrink-0 gap-2 px-3.5 pb-3.5 pt-1">
        {showSubmit && (
          <button
            type="button"
            onClick={submit}
            disabled={!canSubmit}
            className="press flex-1 rounded-xl bg-emerald-600 py-2 text-sm font-semibold text-white transition-colors hover:bg-emerald-500 active:bg-emerald-700 disabled:opacity-50 disabled:hover:bg-emerald-600"
          >
            提交回答
          </button>
        )}
        <button
          type="button"
          onClick={() => onJump(p)}
          title="切换到该会话查看上下文（问题待回答，不关闭）"
          className="press shrink-0 rounded-xl border border-amber-500/50 bg-transparent px-3 py-2 text-sm font-medium text-amber-800 transition-colors hover:bg-amber-200/50 dark:text-amber-200 dark:hover:bg-amber-900/60"
        >
          前往会话
        </button>
      </div>
    </div>
  );
}
