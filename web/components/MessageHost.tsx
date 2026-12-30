"use client";

import { useEffect, useState } from "react";
import { subscribeMessages, type MessageItem, type MessageType } from "@/lib/message";

const ICON: Record<MessageType, string> = {
  success: "el-icon-success",
  error: "el-icon-error",
  info: "el-icon-info",
  warning: "el-icon-warning",
};

/** 全局轻提示容器（挂在根布局），渲染样式与 element-ui $message 一致 */
export default function MessageHost() {
  const [items, setItems] = useState<MessageItem[]>([]);

  useEffect(() => subscribeMessages(setItems), []);

  if (items.length === 0) return null;
  return (
    <>
      {items.map((m, i) => (
        <div
          key={m.id}
          role="alert"
          className={`el-message el-message--${m.type}`}
          style={{ top: 20 + i * 54, zIndex: 2000 }}
        >
          <i className={`el-message__icon ${ICON[m.type]}`} />
          <p className="el-message__content">{m.text}</p>
        </div>
      ))}
    </>
  );
}
