import type { Metadata, Viewport } from "next";
import type { ReactNode } from "react";
import MessageHost from "@/components/MessageHost";
// 全局样式沿用旧静态页：element-ui 样式（图标字体、el-* 组件）+ main.css（页面基础样式与底部导航）
import "../styles/element.css";
import "../styles/main.css";

export const metadata: Metadata = {
  title: "黑马点评",
  description: "黑马点评：本地生活点评平台（商铺检索、优惠券秒杀、探店笔记）",
};

export const viewport: Viewport = {
  width: "device-width",
  initialScale: 1,
  maximumScale: 1,
  userScalable: false,
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="zh-CN">
      <body>
        <div id="app">{children}</div>
        <MessageHost />
      </body>
    </html>
  );
}
