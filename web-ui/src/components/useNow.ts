import { useEffect, useState } from "react";

/**
 * 每秒跳动的当前时刻（Date.now()）：配对等待码 / 配对请求卡的倒计时用。
 * 无消费者倒计时语义时避免滥用——纯展示 ticking。
 */
export function useNow(intervalMs = 1_000): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const t = window.setInterval(() => setNow(Date.now()), intervalMs);
    return () => window.clearInterval(t);
  }, [intervalMs]);
  return now;
}

/** 剩余毫秒 → "m:ss" 倒计时文案（负值按 0 处理）。 */
export function countdownText(remainMs: number): string {
  const total = Math.max(0, Math.floor(remainMs / 1_000));
  const m = Math.floor(total / 60);
  const s = total % 60;
  return `${m}:${String(s).padStart(2, "0")}`;
}

/**
 * v1.45 从 ApprovalPanel 提出（审批条与问题卡共用）：**有倒计时条目时**才每秒
 * 跳动的当前时刻。active 为 false 时既不更新也不起定时器——没有倒计时条目的
 * 常态不引入定时器（与 useNow 的恒定 tick 不同，倒计时条目只是少数）。
 * active 变 true 的瞬间先对齐一次 now，防首帧用旧 tick 显多 1s。
 */
export function useCountdownNow(active: boolean): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) {
      return;
    }
    setNow(Date.now());
    const t = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(t);
  }, [active]);
  return now;
}
