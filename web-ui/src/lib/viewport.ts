/*
 * 移动端键盘高度跟随 + 滚动残留压制（v1.50.3 自 main.tsx 抽出）：iOS Safari /
 * Android Chrome（默认 resizes-visual）下软键盘只缩小 visualViewport，100dvh
 * 不收缩，聚焦底部输入框时页面被顶起、失焦弹回。这里把 visualViewport 实际
 * 高度写入 --vvh（index.css 满高容器消费），键盘收展时布局高度平滑跟随。
 * 双指缩放（scale≠1，页面 meta 未禁用的无障碍能力）时不改布局高度，避免
 * 捏合缩放导致容器塌缩。
 *
 * v1.50.3 三触发 + settle 压制窗（修「聚焦输入框被顶起、原位留白，有时候才
 * 出现」）：线上三个时序缺口叠加——① 只听 resize：iOS 聚焦底部输入框时先
 * 平移文档（scrollY>0）让输入框「入视」，键盘已开着再点时高度不变→无
 * resize 事件，这次平移无人清理；② 单次 scrollTo(0,0) 与 Safari「滚动聚焦
 * 元素入视」赛跑：自动平移发生在键盘动画的多个帧里，handler 内一次 scrollTo
 * 会被后续帧覆盖；③ 回调只跑一次，无短窗重试压住动画期的多次自动平移。
 * 对策：resize/scroll/focusin 三触发（focusin 在键盘动画尚未开始、resize 未
 * 到的窗口期就提前开窗；focusout 不挂——键盘收起必伴随 vv resize，挂了只会
 * 空转），每次触发先 update 一次，再进入 SETTLE_FRAMES 帧 rAF 连发的压制窗：
 * 帧内 scale===1 且出现滚动残留（scrollY≠0 或 vv.offsetTop≠0——后者对应
 * Safari 只平移文档不下推布局的形态）即 scrollTo(0,0) 跨帧持续归位；新触发
 * cancel 未完旧窗，不叠窗。index.css 已锁 document 滚动（overflow:hidden），
 * 任何滚动残留都属异常态，一律归零。
 */

/** 压制窗帧数：12 帧 ≈ 200ms @60fps，覆盖 Safari 键盘动画期的自动平移连发。 */
const SETTLE_FRAMES = 12;

export function trackViewportHeight(): void {
  const vv = window.visualViewport;
  if (!vv) {
    return; // 无 visualViewport 的旧浏览器：CSS 侧回退 100dvh / 100vh
  }
  /** 未完压制窗的待执行帧 id（null = 无活动窗）。 */
  let settleHandle: number | null = null;
  /** 当前压制窗剩余帧数。 */
  let settleFrames = 0;

  const update = () => {
    if (vv.scale === 1) {
      document.documentElement.style.setProperty("--vvh", `${vv.height}px`);
      // 防御性归位：任何原因导致 document 出现 scrollY 残留，键盘收展瞬间即清零
      window.scrollTo(0, 0);
    } else {
      document.documentElement.style.removeProperty("--vvh");
    }
  };

  /** 压制窗单帧：检出滚动残留即归零；帧数用尽即停（不无限连转）。 */
  const settleFrame = () => {
    settleFrames -= 1;
    if (vv.scale === 1 && (window.scrollY !== 0 || vv.offsetTop !== 0)) {
      window.scrollTo(0, 0);
    }
    if (settleFrames > 0) {
      settleHandle = window.requestAnimationFrame(settleFrame);
    } else {
      settleHandle = null;
    }
  };

  /** 触发入口（resize/scroll/focusin 共用）：立即 update + 开新压制窗
   *  （cancel 未完旧窗——连续触发不叠窗，帧链恒为单份）。 */
  const trigger = () => {
    update();
    if (settleHandle !== null) {
      window.cancelAnimationFrame(settleHandle);
      settleHandle = null;
    }
    settleFrames = SETTLE_FRAMES;
    settleHandle = window.requestAnimationFrame(settleFrame);
  };

  vv.addEventListener("resize", trigger);
  vv.addEventListener("scroll", trigger);
  // focusin 冒泡到 document：输入框聚焦即命中，赶在键盘动画开始前开窗
  document.addEventListener("focusin", trigger);
  update();
}

/** 主指针为触摸（手机/平板软键盘）判定：pointer:coarse。matchMedia 缺席
 *  （旧环境/jsdom）按桌面计——调用方据此分流键位提示文案。 */
export function isCoarsePointer(): boolean {
  return (
    typeof window.matchMedia === "function" &&
    window.matchMedia("(pointer: coarse)").matches
  );
}
