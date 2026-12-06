import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import { ErrorBoundary } from "./components/ErrorBoundary";
import { initTheme } from "./lib/theme";
import { trackViewportHeight } from "./lib/viewport";
import "./index.css";

/*
 * 主题初始化（三态：跟随系统/浅色/深色，lib/theme.ts）：必须在 React 渲染前
 * 执行——首帧即终态（html[data-theme] 属性 + theme-color meta），深色偏好不
 * 闪白。缺省 "system" 移除属性，深浅色交还 CSS media 查询实时跟随。
 */
initTheme();

/*
 * 移动端键盘高度跟随（实现在 lib/viewport.ts，v1.50.3 自本文件抽出）：
 * resize/scroll/focusin 三触发 + settle 压制窗——visualViewport 实际高度写入
 * --vvh（index.css 满高容器消费），键盘收展与 Safari 聚焦平移时布局高度平滑
 * 跟随、滚动残留跨帧归零（三个时序缺口的分析与对策详见 lib/viewport.ts 头
 * 注释）。双指缩放（scale≠1，页面 meta 未禁用的无障碍能力）时不改布局高度，
 * 避免捏合缩放导致容器塌缩。
 */
trackViewportHeight();

ReactDOM.createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <ErrorBoundary>
      <App />
    </ErrorBoundary>
  </React.StrictMode>,
);
