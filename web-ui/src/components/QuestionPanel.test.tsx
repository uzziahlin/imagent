// v1.45 问题卡（QuestionPanel）：单问单选点选项即提交（最快路径）/ 多选需按
// 「提交回答」/ 自由输入覆盖选项 / 有题未答时提交禁用 / 倒计时（timeoutSecs
// 缺席不渲染）/ 多机模式机器徽标 / 上抛的 answers 载荷形状（App 据此发帧）。
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { QuestionPanel } from "./QuestionPanel";
import type { AnswerEntry, PendingApproval, PendingQuestion, Question } from "../lib/protocol";

afterEach(() => {
  cleanup();
  vi.useRealTimers();
  delete (navigator as { vibrate?: unknown }).vibrate;
});

const opt = (label: string, description = "") => ({ label, description });
/** 单选两选项（带小标题与描述——契约 §2.2 示例形状）。 */
const ENV: Question = {
  header: "环境",
  question: "要查哪个环境的日志？",
  multiSelect: false,
  options: [opt("国服生产（cn）", "国服生产环境"), opt("国际（global）", "国际环境")],
};
/** 多选三选项。 */
const CHECKS: Question = {
  header: "检查项",
  question: "跑哪些检查？",
  multiSelect: true,
  options: [opt("单测"), opt("性能回归"), opt("Lint")],
};
/** 纯自由输入题（无选项、无小标题）。 */
const FREE: Question = { header: "", question: "补充说明？", multiSelect: false, options: [] };

const card = (questions: Question[], extra: Partial<PendingApproval> = {}): PendingQuestion => ({
  machine: "mac-demo",
  convId: "web:s-1",
  requestId: "req-9",
  tool: "AskUserQuestion",
  inputSummary: "{}",
  at: Date.now(),
  questions,
  ...extra,
});

function mount(
  pending: PendingApproval[],
  opts: { showMachine?: boolean; convTitleOf?: (convId: string, machine: string) => string } = {},
) {
  const onSubmit = vi.fn();
  const onJump = vi.fn();
  render(
    <QuestionPanel
      pending={pending}
      showMachine={opts.showMachine ?? false}
      convTitleOf={opts.convTitleOf ?? (() => "s-1")}
      onSubmit={onSubmit}
      onJump={onJump}
    />,
  );
  return { onSubmit, onJump };
}

/** 第 n 次 onSubmit 上抛的 answers 载荷 JSON（键序即契约 §2.1：question, header?, answers）。 */
const submitted = (onSubmit: ReturnType<typeof vi.fn>, n = 0): string =>
  JSON.stringify((onSubmit.mock.calls[n] as [PendingQuestion, AnswerEntry[]])[1]);

describe("QuestionPanel 提交路径（v1.45）", () => {
  it("单问单选：点选项即提交（最快路径，无「提交回答」按钮）；上抛 [{question, header, answers:[label]}]", () => {
    const { onSubmit } = mount([card([ENV])]);
    const dialog = screen.getByRole("alertdialog", { name: "问题卡 要查哪个环境的日志？" });
    expect(within(dialog).getByText("agent 在等你回答")).toBeTruthy();
    expect(within(dialog).getByText("环境")).toBeTruthy(); // 小标题
    expect(within(dialog).getByText("国服生产环境")).toBeTruthy(); // 选项描述小字
    expect(screen.queryByRole("button", { name: "提交回答" })).toBeNull();
    const cn = screen.getByRole("radio", { name: "国服生产（cn）" });
    const global = screen.getByRole("radio", { name: "国际（global）" });
    expect(cn.getAttribute("aria-checked")).toBe("false");
    fireEvent.click(cn);
    expect(onSubmit).toHaveBeenCalledTimes(1);
    expect(cn.getAttribute("aria-checked")).toBe("true"); // 点选高亮
    expect(global.getAttribute("aria-checked")).toBe("false");
    expect(onSubmit.mock.calls[0][0]).toMatchObject({ requestId: "req-9", convId: "web:s-1", machine: "mac-demo" });
    expect(submitted(onSubmit)).toBe('[{"question":"要查哪个环境的日志？","header":"环境","answers":["国服生产（cn）"]}]');
    // 单选只取一项：改点另一项上抛的是另一项
    fireEvent.click(global);
    expect(submitted(onSubmit, 1)).toBe('[{"question":"要查哪个环境的日志？","header":"环境","answers":["国际（global）"]}]');
  });

  it("多选：点选切换高亮、不即时提交；全部作答后「提交回答」才可点，上抛多项答案且恒按选项原序", () => {
    const { onSubmit } = mount([card([CHECKS])]);
    const dialog = screen.getByRole("alertdialog", { name: "问题卡 跑哪些检查？"});
    expect(within(dialog).getByText("可多选")).toBeTruthy();
    const submit = screen.getByRole("button", { name: "提交回答" }) as HTMLButtonElement;
    const unit = screen.getByRole("checkbox", { name: "单测" });
    const perf = screen.getByRole("checkbox", { name: "性能回归" });
    const lint = screen.getByRole("checkbox", { name: "Lint" });
    expect(submit.disabled).toBe(true); // 一题未答 → 禁用
    fireEvent.click(lint); // 先点 Lint
    fireEvent.click(unit); // 再点 单测
    expect(onSubmit).not.toHaveBeenCalled();
    expect(lint.getAttribute("aria-checked")).toBe("true");
    expect(unit.getAttribute("aria-checked")).toBe("true");
    expect(perf.getAttribute("aria-checked")).toBe("false");
    expect(submit.disabled).toBe(false);
    fireEvent.click(lint); // 再点一次取消
    expect(lint.getAttribute("aria-checked")).toBe("false");
    expect(submit.disabled).toBe(false); // 单测仍选中
    fireEvent.click(lint);
    fireEvent.click(submit);
    expect(onSubmit).toHaveBeenCalledTimes(1);
    // 答案按选项原序（单测在 Lint 前），与点选顺序无关
    expect(submitted(onSubmit)).toBe('[{"question":"跑哪些检查？","header":"检查项","answers":["单测","Lint"]}]');
  });

  it("多题：每题都有答案才可提交；只答一题时禁用（禁用态点击不上抛）；全答后按题序各一条", () => {
    const { onSubmit } = mount([card([ENV, CHECKS])]);
    const submit = screen.getByRole("button", { name: "提交回答" }) as HTMLButtonElement;
    expect(screen.getAllByRole("radio")).toHaveLength(2);
    expect(screen.getAllByRole("checkbox")).toHaveLength(3);
    expect(submit.disabled).toBe(true);
    fireEvent.click(submit);
    expect(onSubmit).not.toHaveBeenCalled();
    fireEvent.click(screen.getByRole("radio", { name: "国服生产（cn）" })); // 只答第一题
    expect(onSubmit).not.toHaveBeenCalled(); // 多题卡没有最快路径
    expect(submit.disabled).toBe(true);
    fireEvent.click(screen.getByRole("checkbox", { name: "性能回归" }));
    expect(submit.disabled).toBe(false);
    fireEvent.click(submit);
    expect(onSubmit).toHaveBeenCalledTimes(1);
    expect(submitted(onSubmit)).toBe(
      '[{"question":"要查哪个环境的日志？","header":"环境","answers":["国服生产（cn）"]},{"question":"跑哪些检查？","header":"检查项","answers":["性能回归"]}]',
    );
  });

  it("自由输入覆盖选项：填了文字答案取文字（trim）；覆盖了已选中的选项时明示以输入为准；清空后回到选项", () => {
    const { onSubmit } = mount([card([ENV, FREE])]); // 两题：无最快路径，提交按钮常驻
    const input = screen.getByRole("textbox", { name: "题目 1 的自定义回答" });
    expect(input.getAttribute("placeholder")).toBe("或输入你的回答");
    const submit = screen.getByRole("button", { name: "提交回答" }) as HTMLButtonElement;
    // 选中选项后提交按钮因第二题未答仍禁用
    fireEvent.click(screen.getByRole("radio", { name: "国服生产（cn）" }));
    expect(submit.disabled).toBe(true);
    expect(screen.queryByText(/已填自定义回答/)).toBeNull();
    fireEvent.change(input, { target: { value: "  预发环境  " } });
    expect(screen.getByText(/已填自定义回答，提交时以它为准/)).toBeTruthy();
    expect(screen.getByRole("radio", { name: "国服生产（cn）" }).getAttribute("aria-checked")).toBe("true"); // 选择不被悄悄清掉
    expect(submit.disabled).toBe(true); // 第二题仍未答
    fireEvent.change(screen.getByRole("textbox", { name: "题目 2 的自定义回答" }), { target: { value: "只看报错" } });
    fireEvent.click(submit);
    expect(submitted(onSubmit)).toBe(
      '[{"question":"要查哪个环境的日志？","header":"环境","answers":["预发环境"]},{"question":"补充说明？","answers":["只看报错"]}]',
    );
    // 清空文字 → 提示消失，答案回到选中的选项
    fireEvent.change(input, { target: { value: "" } });
    expect(screen.queryByText(/已填自定义回答/)).toBeNull();
    fireEvent.click(submit);
    expect(JSON.parse(submitted(onSubmit, 1))[0].answers).toEqual(["国服生产（cn）"]);
  });

  it("最快路径下先打字再点选项：不即时提交（输入非空时选项不是最终答案），「提交回答」把文字发出去", () => {
    const { onSubmit } = mount([card([ENV])]);
    const input = screen.getByRole("textbox", { name: "题目 1 的自定义回答" });
    // 没打字前：单问单选卡不出提交按钮
    expect(screen.queryByRole("button", { name: "提交回答" })).toBeNull();
    fireEvent.change(input, { target: { value: "自定义回答" } });
    const submit = screen.getByRole("button", { name: "提交回答" }) as HTMLButtonElement;
    expect(submit.disabled).toBe(false); // 打了字即已作答
    fireEvent.click(screen.getByRole("radio", { name: "国际（global）" }));
    expect(onSubmit).not.toHaveBeenCalled();
    fireEvent.click(submit);
    expect(onSubmit).toHaveBeenCalledTimes(1);
    expect(submitted(onSubmit)).toBe('[{"question":"要查哪个环境的日志？","header":"环境","answers":["自定义回答"]}]');
  });

  it("纯自由输入题（无选项）：没有选项按钮，也就没有点选即提交——填字后「提交回答」才出现；header 空串不显示小标题", () => {
    const { onSubmit } = mount([card([FREE])]);
    const dialog = screen.getByRole("alertdialog", { name: "问题卡 补充说明？"});
    expect(screen.queryByRole("radio")).toBeNull();
    expect(screen.queryByRole("checkbox")).toBeNull();
    expect(within(dialog).queryByText("可多选")).toBeNull();
    const input = screen.getByRole("textbox", { name: "题目 1 的自定义回答" });
    // 单题单选卡的最快路径：没打字前不出提交按钮
    expect(screen.queryByRole("button", { name: "提交回答" })).toBeNull();
    // 仅空白不算作答：按钮仍不出现
    fireEvent.change(input, { target: { value: "   " } });
    expect(screen.queryByRole("button", { name: "提交回答" })).toBeNull();
    fireEvent.change(input, { target: { value: "没有别的要补充" } });
    const submit = screen.getByRole("button", { name: "提交回答" }) as HTMLButtonElement;
    expect(submit.disabled).toBe(false);
    fireEvent.click(submit);
    expect(onSubmit).toHaveBeenCalledTimes(1);
    // header 空串不带键
    expect(submitted(onSubmit)).toBe('[{"question":"补充说明？","answers":["没有别的要补充"]}]');
  });

  it("输入框回车提交；输入法合成中的回车（选词）不提交；未全部作答时回车不提交", () => {
    const { onSubmit } = mount([card([ENV])]);
    const input = screen.getByRole("textbox", { name: "题目 1 的自定义回答" });
    fireEvent.keyDown(input, { key: "Enter" }); // 未作答
    expect(onSubmit).not.toHaveBeenCalled();
    fireEvent.change(input, { target: { value: "预发" } });
    fireEvent.keyDown(input, { key: "Enter", isComposing: true });
    expect(onSubmit).not.toHaveBeenCalled();
    fireEvent.keyDown(input, { key: "Enter", isComposing: false });
    expect(onSubmit).toHaveBeenCalledTimes(1);
    expect(submitted(onSubmit)).toBe('[{"question":"要查哪个环境的日志？","header":"环境","answers":["预发"]}]');
  });

  it("多张卡各自独立作答：在一张卡里的选择不影响另一张；分别上抛各自的条目", () => {
    const { onSubmit } = mount([card([CHECKS], { requestId: "req-1" }), card([CHECKS], { requestId: "req-2", convId: "web:s-2" })]);
    const dialogs = screen.getAllByRole("alertdialog");
    expect(dialogs).toHaveLength(2);
    fireEvent.click(within(dialogs[0]).getByRole("checkbox", { name: "单测" }));
    const submits = screen.getAllByRole("button", { name: "提交回答" }) as HTMLButtonElement[];
    expect(submits[0].disabled).toBe(false);
    expect(submits[1].disabled).toBe(true);
    fireEvent.click(submits[0]);
    expect(onSubmit).toHaveBeenCalledTimes(1);
    expect(onSubmit.mock.calls[0][0]).toMatchObject({ requestId: "req-1" });
    expect(submitted(onSubmit)).toBe('[{"question":"跑哪些检查？","header":"检查项","answers":["单测"]}]');
  });

  it("同一批里连点两个选项不互相覆盖（函数式更新，以最新状态为基准）", () => {
    const { onSubmit } = mount([card([CHECKS])]);
    const unit = screen.getByRole("checkbox", { name: "单测" });
    const lint = screen.getByRole("checkbox", { name: "Lint" });
    // 两次点击落在同一批（中间不重渲）。真实点击之间 React 必然重渲，这里压成
    // 一批是回归钉：从闭包里的旧状态算出整份再覆盖写入的写法会让第一次点选丢失
    act(() => {
      unit.click();
      lint.click();
    });
    expect(unit.getAttribute("aria-checked")).toBe("true");
    expect(lint.getAttribute("aria-checked")).toBe("true");
    fireEvent.click(screen.getByRole("button", { name: "提交回答" }));
    expect(submitted(onSubmit)).toBe('[{"question":"跑哪些检查？","header":"检查项","answers":["单测","Lint"]}]');
  });

  it("先打字再点选项：输入框里的文字保留（答案以文字为准），点选不清空", () => {
    const { onSubmit } = mount([card([CHECKS])]);
    const input = screen.getByRole("textbox", { name: "题目 1 的自定义回答" }) as HTMLInputElement;
    fireEvent.change(input, { target: { value: "都跑" } });
    fireEvent.click(screen.getByRole("checkbox", { name: "单测" }));
    expect(input.value).toBe("都跑");
    expect(screen.getByRole("checkbox", { name: "单测" }).getAttribute("aria-checked")).toBe("true");
    expect(screen.getByText(/已填自定义回答，提交时以它为准/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "提交回答" }));
    expect(submitted(onSubmit)).toBe('[{"question":"跑哪些检查？","header":"检查项","answers":["都跑"]}]');
  });
});

describe("QuestionPanel 呈现（v1.45）", () => {
  it("timeoutSecs 缺席（旧网关）：不渲染倒计时，也不起定时器", () => {
    const setIntervalSpy = vi.spyOn(window, "setInterval");
    mount([card([ENV])]);
    expect(screen.queryByText(/^\d+s$/)).toBeNull();
    expect(screen.queryByText("即将超时")).toBeNull();
    expect(setIntervalSpy).not.toHaveBeenCalled();
    setIntervalSpy.mockRestore();
  });

  it("带 timeoutSecs：渲染剩余秒数并随时间递减，到 0 显「即将超时」不再负数", () => {
    vi.useFakeTimers();
    const setIntervalSpy = vi.spyOn(window, "setInterval");
    const T0 = 1_795_000_000_000;
    vi.setSystemTime(T0);
    mount([card([ENV], { at: T0, timeoutSecs: 10 })]);
    expect(setIntervalSpy).toHaveBeenCalledTimes(1); // 有倒计时条目才起 1s tick
    expect(screen.getByText("10s")).toBeTruthy();
    act(() => {
      vi.advanceTimersByTime(1000);
    });
    expect(screen.getByText("9s")).toBeTruthy();
    act(() => {
      vi.advanceTimersByTime(9_000);
    });
    expect(screen.getByText("即将超时")).toBeTruthy();
    act(() => {
      vi.advanceTimersByTime(5_000);
    });
    expect(screen.getByText("即将超时")).toBeTruthy();
    expect(screen.queryByText(/^-/)).toBeNull();
    setIntervalSpy.mockRestore();
  });

  it("倒计时每秒重渲不打断输入：正在输入的文字与焦点保持（输入框没有被重挂）", () => {
    vi.useFakeTimers();
    const T0 = 1_795_000_000_000;
    vi.setSystemTime(T0);
    mount([card([ENV], { at: T0, timeoutSecs: 600 })]);
    const input = screen.getByRole("textbox", { name: "题目 1 的自定义回答" });
    input.focus();
    fireEvent.change(input, { target: { value: "正在写" } });
    act(() => {
      vi.advanceTimersByTime(3_000);
    });
    const after = screen.getByRole("textbox", { name: "题目 1 的自定义回答" });
    expect(after).toBe(input); // 同一个 DOM 节点（没有被重挂）
    expect(after).toHaveProperty("value", "正在写");
    expect(document.activeElement).toBe(input);
    expect(screen.getByText("597s")).toBeTruthy();
  });

  it("多机模式显示机器徽标；单机模式不显示；会话名徽标取自 convTitleOf（按条目的机器解析）", () => {
    mount([card([ENV])], {
      showMachine: true,
      convTitleOf: (convId, machine) => `${machine}/${convId}`,
    });
    expect(screen.getByText("mac-demo")).toBeTruthy();
    expect(screen.getByText("mac-demo/web:s-1")).toBeTruthy();
    cleanup();
    mount([card([ENV])], { showMachine: false, convTitleOf: (convId) => `会话 ${convId}` });
    expect(screen.queryByText("mac-demo")).toBeNull();
    expect(screen.getByText("会话 web:s-1")).toBeTruthy();
  });

  it("「前往会话」上抛该条目（App 负责切机器 + 切会话，卡片不关闭）", () => {
    const { onJump } = mount([card([ENV], { convId: "web:proj", machine: "mac-alt" })]);
    fireEvent.click(screen.getByRole("button", { name: "前往会话" }));
    expect(onJump).toHaveBeenCalledWith(expect.objectContaining({ convId: "web:proj", machine: "mac-alt", requestId: "req-9" }));
    expect(screen.getByRole("alertdialog", { name: "问题卡 要查哪个环境的日志？" })).toBeTruthy();
  });

  it("只渲染问题卡：普通审批条目（无 questions）不出现在本面板；没有问题卡时什么都不渲染", () => {
    const plain: PendingApproval = {
      machine: "mac-demo",
      convId: "web:s-1",
      requestId: "req-bash",
      tool: "Bash",
      inputSummary: "rm -rf /tmp/x",
      at: Date.now(),
    };
    const { container } = render(
      <QuestionPanel pending={[plain]} showMachine={false} convTitleOf={() => "s-1"} onSubmit={vi.fn()} onJump={vi.fn()} />,
    );
    expect(container.innerHTML).toBe("");
    cleanup();
    mount([plain, card([ENV])]);
    expect(screen.getAllByRole("alertdialog")).toHaveLength(1);
    expect(screen.queryByText("需要审批：Bash")).toBeNull();
    expect(screen.queryByRole("button", { name: "允许" })).toBeNull();
  });

  it("长题面 / 长选项原文完整呈现不截断；aria-label 的题面按 40 字截断加省略号", () => {
    const longQuestion = "很长的题面".repeat(20); // 100 字
    const longLabel = "很长的选项".repeat(30); // 150 字
    mount([
      card([{ header: "", question: longQuestion, multiSelect: false, options: [opt(longLabel)] }], { requestId: "req-long" }),
    ]);
    expect(screen.getByRole("alertdialog", { name: `问题卡 ${"很长的题面".repeat(8)}…` })).toBeTruthy();
    expect(screen.getByText(longQuestion)).toBeTruthy();
    expect(screen.getByRole("radio", { name: longLabel })).toBeTruthy();
  });

  it("0→非空出现时触觉提示一次（navigator.vibrate）；非空→非空（追加新卡）不震", () => {
    const vibrate = vi.fn();
    Object.defineProperty(navigator, "vibrate", { value: vibrate, configurable: true });
    const { rerender } = render(
      <QuestionPanel pending={[]} showMachine={false} convTitleOf={() => "s-1"} onSubmit={vi.fn()} onJump={vi.fn()} />,
    );
    expect(vibrate).not.toHaveBeenCalled();
    rerender(
      <QuestionPanel pending={[card([ENV])]} showMachine={false} convTitleOf={() => "s-1"} onSubmit={vi.fn()} onJump={vi.fn()} />,
    );
    expect(vibrate).toHaveBeenCalledTimes(1);
    expect(vibrate).toHaveBeenCalledWith([80, 40, 80]);
    rerender(
      <QuestionPanel
        pending={[card([ENV]), card([ENV], { requestId: "req-2" })]}
        showMachine={false}
        convTitleOf={() => "s-1"}
        onSubmit={vi.fn()}
        onJump={vi.fn()}
      />,
    );
    expect(vibrate).toHaveBeenCalledTimes(1);
  });
});
