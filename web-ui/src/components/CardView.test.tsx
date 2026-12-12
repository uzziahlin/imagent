// CardView 终态收敛（真机反馈回归锁）：
// - Rust core finalize 的终态 card_patch 保留最后 chunk 的 phase（对飞书平台
//   有既有语义，协议不改），SPA 侧终态（state=done）不得再渲染头部 phase
//   徽章——终态语义由 footer 已完成/出错承载，否则「已完成 + 输出中」并存；
// - 完成工具的时间线终态整块折叠为一行摘要按钮（流式行为不变）。
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import { CardView } from "./CardView";
import type { BackgroundTaskState, CardEntry, CardPhase, CardPayload, CardTerminal, TodoStatus } from "../lib/protocol";

function makeCard(overrides: Partial<CardPayload> = {}): CardPayload {
  return {
    text: "",
    tool_calls: [],
    thoughts: [],
    todos: [],
    phase: "outputting",
    run_secs: 3,
    terminal: "done",
    ...overrides,
  };
}

function makeEntry(card: CardPayload, state: "streaming" | "done"): CardEntry {
  return { kind: "card", key: "card:test:m1", messageId: "m1", card, state };
}

// vitest 未开 globals：RTL 不会自动注册 cleanup，须手动
afterEach(() => {
  cleanup();
});

describe("CardView 终态收敛", () => {
  it("流式态：渲染「输出中」徽章，时间线展开（运行项 aria-current），正文带流式光标", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({
            text: "流式正文",
            phase: "outputting",
            tool_calls: [
              { name: "read_file", summary: "读取配置", done: true },
              { name: "edit_file", summary: "修改配置", done: false },
            ],
          }),
          "streaming",
        )}
      />,
    );
    expect(screen.getByText("输出中")).toBeTruthy();
    // 时间线展开：运行中项高亮（aria-current=step），完成项单行可见
    expect(container.querySelector('li[aria-current="step"]')).toBeTruthy();
    expect(screen.getByText("read_file")).toBeTruthy();
    // 正文末尾流式光标 ▍
    expect(container.querySelector('[aria-label="生成中"]')).toBeTruthy();
  });

  it("终态 done：phase 残留 outputting 也不渲染徽章；时间线整块折叠，点击展开/收起", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({
            text: "最终回复",
            phase: "outputting", // 复现真机：finalize 终态帧 phase 不重置
            tool_calls: [
              { name: "read_file", summary: "读取配置", done: true },
              { name: "edit_file", summary: "修改配置", done: true },
            ],
          }),
          "done",
        )}
      />,
    );
    // phase 徽章不再出现，终态由 footer「已完成」承载；复制按钮终态保留
    expect(screen.queryByText("输出中")).toBeNull();
    expect(screen.getByText("已完成")).toBeTruthy();
    expect(screen.getByRole("button", { name: "复制整段" })).toBeTruthy();
    // 时间线默认折叠为一行摘要：无运行项、无流式光标、工具名不可见
    expect(screen.getByText("执行了 2 个工具")).toBeTruthy();
    expect(container.querySelector('li[aria-current="step"]')).toBeNull();
    expect(container.querySelector('[aria-label="生成中"]')).toBeNull();
    expect(screen.queryByText("read_file")).toBeNull();
    // 点击展开：完整时间线可见；再点收起
    fireEvent.click(screen.getByText("执行了 2 个工具"));
    expect(screen.getByText("read_file")).toBeTruthy();
    expect(screen.getByText("edit_file")).toBeTruthy();
    fireEvent.click(screen.getByText("执行了 2 个工具"));
    expect(screen.queryByText("read_file")).toBeNull();
  });

  it("终态 error 带未完成工具：折叠行用 ⚠️ 标注未完成，点击展开可见工具名", () => {
    render(
      <CardView
        entry={makeEntry(
          makeCard({
            text: "中途出错",
            terminal: "error",
            error: "工具执行失败",
            tool_calls: [
              { name: "bash", summary: "跑构建", done: true },
              { name: "write_file", summary: "写产物", done: false },
            ],
          }),
          "done",
        )}
      />,
    );
    const collapsed = screen.getByText("2 个工具调用 · 1 个未完成");
    // 存在未完成 → ⚠️ 前缀（不用 ✓）
    expect(collapsed.closest("button")?.textContent).toContain("⚠️");
    expect(collapsed.closest("button")?.textContent).not.toContain("执行了");
    fireEvent.click(collapsed);
    expect(screen.getByText("bash")).toBeTruthy();
    expect(screen.getByText("write_file")).toBeTruthy();
  });

  it("工具列表为空：流式与终态均不渲染时间线（无 ol、无摘要按钮）", () => {
    const { container, rerender } = render(
      <CardView entry={makeEntry(makeCard({ text: "纯文本回复" }), "streaming")} />,
    );
    expect(container.querySelector('[aria-label="执行链"]')).toBeNull();
    rerender(<CardView entry={makeEntry(makeCard({ text: "纯文本回复" }), "done")} />);
    expect(container.querySelector('[aria-label="执行链"]')).toBeNull();
    expect(screen.queryByText(/个工具/)).toBeNull();
  });
});

// 执行链 diff 渲染（v1.39）：文件修改类工具（claude Edit/MultiEdit/Write、
// codex fileChange）完成条目带 unified 纯文本 diff——徽标 +n/−m、单条目默认
// 收起、展开着色渲染、超 400 行截断；无 diff 条目渲染零变化。
describe("CardView 执行链 diff 渲染", () => {
  const DIFF = [" context", "+added one", "-removed one", "+added two"].join("\n");

  it("终态：徽标统计正确（+2 −1）、默认收起；展开后 + 行 emerald 底、- 行 rose 底、其余素色，再点收起", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({ tool_calls: [{ name: "Edit", summary: "src/a.ts", done: true, diff: DIFF }] }),
          "done",
        )}
      />,
    );
    // 整块折叠语义不变：先展开块再见条目
    fireEvent.click(screen.getByText("执行了 1 个工具"));
    // 徽标数字正确；默认收起 diff 体不可见
    expect(screen.getByText("+2")).toBeTruthy();
    expect(screen.getByText("−1")).toBeTruthy();
    expect(screen.queryByText("+added one")).toBeNull();
    // 展开：+ 行 emerald 底、- 行 rose 底、context 行素色
    fireEvent.click(screen.getByText("Edit"));
    expect(screen.getByText("+added one")).toBeTruthy();
    expect(screen.getByText("-removed one")).toBeTruthy();
    const body = container.querySelector('[aria-label="变更内容"]') as HTMLElement;
    const lines = Array.from(body.children) as HTMLElement[];
    expect(lines).toHaveLength(4);
    expect(lines[0].className).not.toContain("bg-emerald-500/15");
    expect(lines[0].className).not.toContain("bg-rose-500/15");
    expect(lines[1].className).toContain("bg-emerald-500/15");
    expect(lines[2].className).toContain("bg-rose-500/15");
    expect(lines[3].className).toContain("bg-emerald-500/15");
    // 再点收起
    fireEvent.click(screen.getByText("Edit"));
    expect(screen.queryByText("+added one")).toBeNull();
    expect(container.querySelector('[aria-label="变更内容"]')).toBeNull();
  });

  it("混合条目：无 diff 条目零变化（原单行、无徽标、非按钮），带 diff 条目可展开", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({
            tool_calls: [
              { name: "read_file", summary: "读取配置", done: true },
              { name: "Edit", summary: "src/a.ts", done: true, diff: "+one\n-one" },
            ],
          }),
          "done",
        )}
      />,
    );
    fireEvent.click(screen.getByText("执行了 2 个工具"));
    expect(screen.getByText("read_file")).toBeTruthy();
    expect(screen.getByText("Edit")).toBeTruthy();
    expect(screen.getByText("+1")).toBeTruthy();
    expect(screen.getByText("−1")).toBeTruthy();
    // 默认收起：diff 行不可见
    expect(screen.queryByText("+one")).toBeNull();
    // 仅带 diff 条目有单条目折叠按钮（无 diff 条目仍是原单行 li）
    expect(container.querySelectorAll('[aria-label="执行链"] button[aria-expanded]')).toHaveLength(1);
    fireEvent.click(screen.getByText("Edit"));
    expect(screen.getByText("+one")).toBeTruthy();
    expect(screen.getByText("-one")).toBeTruthy();
  });

  it("超 400 行：徽标按全量统计（+405），展开仅渲染 400 行并显示尾部截断提示", () => {
    const diff = Array.from({ length: 405 }, (_, i) => `+line ${i}`).join("\n");
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({ tool_calls: [{ name: "Write", summary: "big.txt", done: true, diff }] }),
          "done",
        )}
      />,
    );
    fireEvent.click(screen.getByText("执行了 1 个工具"));
    // 徽标统计全量行数；无删除行不渲染 −m 侧
    expect(screen.getByText("+405")).toBeTruthy();
    expect(screen.queryByText(/−\d+/)).toBeNull();
    fireEvent.click(screen.getByText("Write"));
    expect(screen.getByText("…（已截断，共 405 行）")).toBeTruthy();
    const body = container.querySelector('[aria-label="变更内容"]') as HTMLElement;
    const lines = Array.from(body.children) as HTMLElement[];
    expect(lines).toHaveLength(401); // 400 行 + 1 截断提示
    expect(lines.filter((d) => d.className.includes("bg-emerald-500/15"))).toHaveLength(400);
  });

  it("流式：带 diff 完成条目徽标直接可见（时间线未整块折叠），点击展开 diff 体", () => {
    render(
      <CardView
        entry={makeEntry(
          makeCard({
            phase: "tool_running",
            tool_calls: [{ name: "Edit", summary: "a.ts", done: true, diff: "+新行\n-旧行" }],
          }),
          "streaming",
        )}
      />,
    );
    expect(screen.getByText("+1")).toBeTruthy();
    expect(screen.getByText("−1")).toBeTruthy();
    fireEvent.click(screen.getByText("Edit"));
    expect(screen.getByText("+新行")).toBeTruthy();
    expect(screen.getByText("-旧行")).toBeTruthy();
  });
});

// v1.56 后台未完成 mark（🌙）：终态卡 footer 消费 CardPayload.backgroundIssue
// （本轮 run 的精确判定，finalize 随卡写入）。
//
// 与侧栏徽标（Sidebar BG_TASK_BADGE）的**语义差**——侧栏消费 windows 帧的
// backgroundTask，是**进程级**最近判定断面（全局单槽、旧值跨 run 复用、重启
// 清零），回答「最近有没有告警」；卡面 mark 是**这条卡片对应 run** 的判定
// （每轮独立），回答「哪条具体回复带了后台未完成」——同一轮 run 两者取值
// 相同，但不同轮次下侧栏可能残留旧值而卡面 mark 精确归属。
//
// 词表对齐：六变体人话短语与 /status 的 bg_issue_text（core
// dispatch/commands/misc.rs）逐字一致；配色语义对齐侧栏——超时类 amber /
// 退出异常类 rose。缺席（本轮无告警 / 旧网关）不渲染。
describe("CardView 后台未完成 mark 渲染", () => {
  const AMBER = "text-amber-600 dark:text-amber-300";
  const ROSE = "text-rose-600 dark:text-rose-300";

  it("done 卡带 post_zero_timeout：footer 渲染 🌙 + /status 词表短语，超时类 amber 配色", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(makeCard({ text: "完成", backgroundIssue: "post_zero_timeout" }), "done")}
      />,
    );
    const mark = screen.getByText("🌙 后台收尾超时（未等到最后一轮通知）");
    expect(mark.className).toBe(AMBER);
    // 终态语义不被动摇：footer 仍是「已完成」行
    expect(screen.getByText("已完成")).toBeTruthy();
    expect(container.textContent).toContain("🌙");
  });

  it("done 卡带 exited_while_active：退出异常类 rose 配色（与超时类区分）", () => {
    render(
      <CardView
        entry={makeEntry(makeCard({ text: "完成", backgroundIssue: "exited_while_active" }), "done")}
      />,
    );
    expect(screen.getByText("🌙 后台任务仍在跑时进程已退出").className).toBe(ROSE);
  });

  it("六变体词表锁定：逐变体渲染与 /status bg_issue_text 对齐的短语（配色按超时 amber / 退出异常 rose）", () => {
    // 词表穷举锁定（v14 批B：键类型 = BackgroundTaskState 联合的 Record——
    // 网关加变体而本表缺臂即 tsc 编译错；Object.keys 断言钉住条目数，
    // 防误删 / 误增键）。
    const CASES: Record<BackgroundTaskState, [string, string]> = {
      unconfirmed_timeout: ["后台启动未确认（等待权威快照超时）", AMBER],
      exited_while_unconfirmed: ["后台启动未确认时进程已退出", ROSE],
      exited_while_active: ["后台任务仍在跑时进程已退出", ROSE],
      post_zero_timeout: ["后台收尾超时（未等到最后一轮通知）", AMBER],
      post_zero_abnormal_exit: ["后台收尾期间进程异常退出", ROSE],
      bg_active_timeout: ["后台任务活跃等待超上限（主动收尾）", AMBER],
    };
    expect(Object.keys(CASES).length, "词表穷举条目数").toBe(6);
    for (const [issue, [text, cls]] of Object.entries(CASES) as Array<
      [BackgroundTaskState, [string, string]]
    >) {
      const { unmount } = render(
        <CardView entry={makeEntry(makeCard({ text: "完成", backgroundIssue: issue }), "done")} />,
      );
      expect(screen.getByText(`🌙 ${text}`).className, issue).toBe(cls);
      unmount();
    }
  });

  it("缺席不渲染：旧网关 / 本轮无告警形态（backgroundIssue 缺省）无 🌙 段，footer 其余段不变", () => {
    render(<CardView entry={makeEntry(makeCard({ text: "干净完成" }), "done")} />);
    expect(screen.queryByText(/🌙/)).toBeNull();
    expect(screen.getByText("已完成")).toBeTruthy();
  });

  it("未知变体字面量按缺席降级不渲染（宽松路径前向容忍——历史 sync 重放 / 恢复不经落表净化，渲染侧查词表成员兜底）", () => {
    render(
      <CardView
        entry={makeEntry(
          makeCard({ text: "完成", backgroundIssue: "future_variant" as BackgroundTaskState }),
          "done",
        )}
      />,
    );
    expect(screen.queryByText(/🌙/)).toBeNull();
    expect(screen.getByText("已完成")).toBeTruthy();
  });
});

// v1.61 P2-13 前向容忍统一：PHASE_META / TERMINAL_META / TODO_GLYPH / TODO_CLS
// 直索引补成员守卫（此前同文件只有 bgMark 有 `in` 守卫——两种风格并存）。
// 网关未来新增 phase / terminal / todo status 字面量时，历史 sync 重放 /
// IndexedDB 恢复等宽松路径不经落表净化，渲染侧必须降级而非崩溃。
// 词表直索引清点：tool_calls（name/done/summary 直用，diff 已有 typeof string
// 兜底）、thoughts（纯字符串）无 Record 直索引，无需处理。
describe("CardView 前向容忍（P2-13 未知字面量降级）", () => {
  it("未知 phase 字面量：流式态不渲染徽章不崩，时间线/正文照常", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({
            text: "未来 phase 的流式卡",
            phase: "summarizing" as CardPhase,
            tool_calls: [{ name: "bash", summary: "跑构建", done: false }],
          }),
          "streaming",
        )}
      />,
    );
    // 徽章按缺席跳过（既不崩也不显示原始字面量）
    expect(screen.queryByText("未知状态")).toBeNull();
    expect(container.textContent).not.toContain("summarizing");
    // 其余段照常：运行项时间线、流式光标、正文
    expect(container.querySelector('li[aria-current="step"]')).toBeTruthy();
    expect(screen.getByText("bash")).toBeTruthy();
    expect(container.querySelector('[aria-label="生成中"]')).toBeTruthy();
  });

  it("已知 phase 照常渲染（守卫不误伤）", () => {
    render(<CardView entry={makeEntry(makeCard({ text: "正文", phase: "thinking" }), "streaming")} />);
    expect(screen.getByText("思考中")).toBeTruthy();
  });

  it("未知 terminal 字面量：footer 中性降级为「未知状态」muted，不崩，时长照常", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({ text: "完成", terminal: "cancelled" as CardTerminal, run_secs: 7 }),
          "done",
        )}
      />,
    );
    expect(container.textContent).not.toContain("cancelled");
    const label = screen.getByText("未知状态");
    expect(label.className).toBe("text-muted");
    expect(screen.getByText("7s")).toBeTruthy();
    expect(container.textContent).not.toContain("undefined");
  });

  it("未知 todo status：降级 ○ + faint，条目不缺；已知 status 照常", () => {
    const { container } = render(
      <CardView
        entry={makeEntry(
          makeCard({
            text: "带清单",
            todos: [
              { id: "t1", text: "未知态条目", status: "blocked" as TodoStatus },
              { id: "t2", text: "进行中条目", status: "in_progress" },
            ],
          }),
          "done",
        )}
      />,
    );
    const items = container.querySelectorAll("ul li");
    expect(items).toHaveLength(2);
    expect(items[0].className).toBe("flex gap-1.5 text-xs leading-5 text-faint");
    expect(items[0].textContent).toBe("○未知态条目");
    expect(items[1].className).toContain("text-warn");
    expect(items[1].textContent).toContain("◐");
  });
});
