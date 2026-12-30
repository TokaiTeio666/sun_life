import type { Metadata } from "next";
import type { ReactNode } from "react";
import Nav from "@/components/Nav";
import "./globals.css";

export const metadata: Metadata = {
  title: "Sun-life 本地生活",
  description: "本地生活点评平台：商户检索、优惠券秒杀、探店内容与关注流",
};

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="zh-CN">
      <body>
        <Nav />
        <main className="container">{children}</main>
      </body>
    </html>
  );
}
