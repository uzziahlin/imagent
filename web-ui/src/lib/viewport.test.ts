// lib/viewport 单测（v1.50.3 自 main.tsx 抽出的视觉视口跟踪）。钉住的机制：
// ① scale=1 写 --vvh + 防御归零、scale≠1 移除且不碰滚动（双指缩放不塌缩）；
// ② resize/scroll/focusin 三触发都能驱动 update + settle 压制窗（键盘已开时
//    聚焦平移无 resize 事件的缺口由 scroll/focusin 补上）；
// ③ 压制窗 12 帧内跨帧归位（Safari 键盘动画期多帧自动平移压得住）、帧尽即停；
// ④ 新触发 cancel 未完旧窗（不叠窗，帧链恒为单份）；
// ⑤ 无 visualViewport 直接返回零副作用。
// jsdom 事实：window.scrollTo 原生是 not-implemented 占位（调用即报错）——
// defineProperty 注入 vi.fn；visualViewport 无真实实现——defineProperty 注入
// fake（监听器捕获后直驱 fire，不经真实事件派发，顺带隔离跨用例遗留的
// document focusin 监听器——trackViewportHeight 是 app 生命周期单例，不解绑）；
// rAF/cAF 用 vi.stubGlobal 注入手动泵帧的 fake（压制窗是单链，按入队顺序泵）。
import { afterEach, describe, expect, it, vi } from "vitest";
import { isCoarsePointer, trackViewportHeight } from "./viewport";

/** fake visualViewport：height/scale/offsetTop 测试内可改；事件监听捕获后
 *  直驱（fire）；removeEventListener 仅形状完整（实现为 app 生命周期不解绑）。 */
class FakeVV {
  height = 800;
  scale = 1;
  offsetTop = 0;
  listeners = new Map<string, Array<() => void>>();
  removeEventListener = vi.fn();
  addEventListener = (type: string, cb: () => void) => {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), cb]);
  };
  fire(type: string): void {
    for (const cb of this.listeners.get(type) ?? []) cb();
  }
}

let vv: FakeVV;
let scrollTo: ReturnType<typeof vi.fn>;
let rafSpy: ReturnType<typeof vi.fn>;
let rafQueue: Map<number, FrameRequestCallback>;
let cancelRaf: ReturnType<typeof vi.fn>;
let scrollY = 0;

/** 每用例注入全套 fake：vv / scrollTo（defineProperty）/ scrollY（可写
 *  getter）/ rAF + cAF（stubGlobal，手动泵帧）。 */
const inject = (): void => {
  vv = new FakeVV();
  Object.defineProperty(window, "visualViewport", { value: vv, configurable: true });
  scrollTo = vi.fn();
  Object.defineProperty(window, "scrollTo", {
    value: scrollTo,
    configurable: true,
    writable: true,
  });
  scrollY = 0;
  Object.defineProperty(window, "scrollY", { get: () => scrollY, configurable: true });
  rafQueue = new Map();
  cancelRaf = vi.fn((id: number) => {
    rafQueue.delete(id);
  });
  rafSpy = vi.fn((cb: FrameRequestCallback): number => {
    const id = rafSpy.mock.calls.length + 1;
    rafQueue.set(id, cb);
    return id;
  });
  vi.stubGlobal("requestAnimationFrame", rafSpy);
  vi.stubGlobal("cancelAnimationFrame", cancelRaf);
};

/** 按入队顺序泵 n 帧（压制窗是单链，队首即下一帧；队列空即提前停）。 */
const pump = (n = 1): void => {
  for (let i = 0; i < n; i += 1) {
    const head = rafQueue.keys().next();
    if (head.done) {
      break;
    }
    const cb = rafQueue.get(head.value)!;
    rafQueue.delete(head.value);
    cb(head.value);
  }
};

const vvh = () => document.documentElement.style.getPropertyValue("--vvh");

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  document.documentElement.style.removeProperty("--vvh");
  delete (window as { visualViewport?: unknown }).visualViewport;
  delete (window as { scrollTo?: unknown }).scrollTo;
  delete (window as { scrollY?: unknown }).scrollY;
});

describe("viewport 视口跟踪（v1.50.3）", () => {
  it("① resize 写 --vvh 并防御归零；vv scroll（聚焦平移）settle 帧内归零", () => {
    inject();
    vv.height = 335;
    trackViewportHeight();
    vv.fire("resize");
    expect(vvh()).toBe("335px");
    expect(scrollTo).toHaveBeenLastCalledWith(0, 0);
    // 键盘已开着再点输入框：高度不变 → 无 resize，只有平移（scroll 触发兜住）
    scrollTo.mockClear();
    scrollY = 120;
    vv.fire("scroll");
    expect(scrollTo).toHaveBeenCalledWith(0, 0); // 触发即 update 一次
    scrollTo.mockClear();
    pump(); // settle 第 1 帧：scrollY 仍 120 → 跨帧归零
    expect(scrollTo).toHaveBeenCalledTimes(1);
    expect(scrollTo).toHaveBeenLastCalledWith(0, 0);
  });

  it("② 双指缩放 scale≠1：移除 --vvh、不 scrollTo（缩放不塌缩既有语义）", () => {
    inject();
    trackViewportHeight();
    expect(vvh()).toBe("800px");
    scrollTo.mockClear();
    vv.scale = 1.5;
    vv.fire("resize");
    expect(vvh()).toBe("");
    expect(scrollTo).not.toHaveBeenCalled();
    pump(3); // settle 帧内同样不碰滚动（scale≠1 不归位）
    expect(scrollTo).not.toHaveBeenCalled();
  });

  it("③ settle 压制窗：动画期再平移 → 后续帧再归零；12 帧后窗尽停止", () => {
    inject();
    trackViewportHeight();
    vv.height = 335;
    vv.fire("resize");
    scrollTo.mockClear();
    for (let i = 0; i < 4; i += 1) pump(); // 前 4 帧无残留，无动作
    expect(scrollTo).not.toHaveBeenCalled();
    // Safari 键盘动画中段再次自动平移（单次 handler scrollTo 会被它覆盖的场景）
    scrollY = 90;
    pump(); // 第 5 帧检出残留 → 归零
    expect(scrollTo).toHaveBeenCalledTimes(1);
    scrollY = 0;
    pump(7); // 第 6..12 帧：窗恰好走完，无更多动作
    expect(scrollTo).toHaveBeenCalledTimes(1);
    expect(rafQueue.size).toBe(0);
    // 窗已尽：再平移再泵帧不再触发（只有新触发才开新窗，不无限连转）
    scrollY = 77;
    pump(3);
    expect(scrollTo).toHaveBeenCalledTimes(1);
  });

  it("④ 新触发 cancel 未完旧压制窗：连发两次 resize 不叠窗（帧链单份）", () => {
    inject();
    trackViewportHeight();
    vv.fire("resize"); // 窗 A：1 个待执行帧
    expect(rafQueue.size).toBe(1);
    vv.fire("resize"); // 窗 B：cancel A 的待执行帧后重开
    expect(cancelRaf).toHaveBeenCalledTimes(1);
    expect(rafQueue.size).toBe(1); // 只剩 B 的下一帧（A 的已出队）
    pump(12); // B 窗 12 帧恰好走完
    expect(rafQueue.size).toBe(0);
    // 单窗帧账：两次触发各排 1 帧（2）+ B 链内重排 11 次 = 13；若叠窗必翻倍
    expect(rafSpy).toHaveBeenCalledTimes(13);
    pump(5); // 窗尽再泵：无帧可执行
    expect(rafSpy).toHaveBeenCalledTimes(13);
  });

  it("⑤ focusin（document 级）触发 update + settle；无 visualViewport 直接返回无副作用", () => {
    inject();
    const addSpy = vi.spyOn(document, "addEventListener");
    trackViewportHeight();
    const registered = addSpy.mock.calls.find(([type]) => type === "focusin");
    expect(registered).toBeTruthy(); // focusin 挂在 document 上（聚焦瞬间即开窗）
    scrollTo.mockClear();
    scrollY = 60;
    (registered![1] as () => void)(); // 直驱（不真 dispatch，隔离跨用例遗留监听器）
    expect(vvh()).toBe("800px");
    expect(scrollTo).toHaveBeenLastCalledWith(0, 0); // update 立即归零
    scrollY = 30;
    pump(); // settle 帧内再归零
    expect(scrollTo).toHaveBeenCalledTimes(2);
    addSpy.mockRestore();

    // 无 visualViewport（旧浏览器）：直接 return——不写属性、不挂 focusin、不开 rAF
    const rafBefore = rafSpy.mock.calls.length;
    Object.defineProperty(window, "visualViewport", { value: undefined, configurable: true });
    document.documentElement.style.removeProperty("--vvh");
    const addSpy2 = vi.spyOn(document, "addEventListener");
    trackViewportHeight();
    expect(vvh()).toBe("");
    expect(addSpy2.mock.calls.some(([type]) => type === "focusin")).toBe(false);
    expect(rafSpy.mock.calls.length).toBe(rafBefore);
    addSpy2.mockRestore();
  });

  it("⑥ 移除属性分支：scale=1 先写入，scale≠1 再触发 → --vvh 属性移除；缩放结束恢复", () => {
    inject();
    trackViewportHeight();
    expect(vvh()).toBe("800px");
    vv.scale = 1.5;
    vv.fire("resize");
    expect(vvh()).toBe("");
    // 回到 scale=1（捏合结束、键盘仍在）：属性恢复写入
    vv.scale = 1;
    vv.height = 300;
    vv.fire("resize");
    expect(vvh()).toBe("300px");
  });
});

// v1.50.4 共享探测 isCoarsePointer（Composer 触屏判定 / MessageList 空态键位
// 提示的同源分流依据）。jsdom 无 matchMedia——defineProperty 注入 stub 钉 true、
// delete 还原「缺席」钉 false（按桌面计的兜底语义）。
describe("viewport isCoarsePointer（v1.50.4）", () => {
  afterEach(() => {
    delete (window as { matchMedia?: unknown }).matchMedia;
  });

  it("pointer: coarse 命中 → true", () => {
    Object.defineProperty(window, "matchMedia", {
      value: (query: string) => ({
        matches: query.includes("pointer: coarse"),
        media: query,
        onchange: null,
        addListener: vi.fn(),
        removeListener: vi.fn(),
        addEventListener: vi.fn(),
        removeEventListener: vi.fn(),
        dispatchEvent: vi.fn(),
      }),
      configurable: true,
      writable: true,
    });
    expect(isCoarsePointer()).toBe(true);
  });

  it("matchMedia 缺席（旧环境/jsdom）→ false（按桌面计，不抛错）", () => {
    delete (window as { matchMedia?: unknown }).matchMedia;
    expect(isCoarsePointer()).toBe(false);
  });
});
