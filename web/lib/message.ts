// element-ui $message 的等价实现：页面里调用 message.success / error / info / warning，
// 由根布局里的 <MessageHost /> 渲染成 .el-message（样式沿用 element.css，顶部居中、3 秒自动消失）。

export type MessageType = "success" | "error" | "info" | "warning";

export interface MessageItem {
  id: number;
  type: MessageType;
  text: string;
}

type Listener = (items: MessageItem[]) => void;

let items: MessageItem[] = [];
let seed = 0;
const listeners = new Set<Listener>();

function emit() {
  for (const l of listeners) l(items);
}

function toText(v: unknown): string {
  if (typeof v === "string") return v;
  if (v instanceof Error) return v.message;
  if (v === null || v === undefined) return "";
  return String(v);
}

function push(type: MessageType, text: unknown, duration = 3000) {
  const item: MessageItem = { id: ++seed, type, text: toText(text) };
  items = [...items, item];
  emit();
  if (typeof window !== "undefined") {
    window.setTimeout(() => {
      items = items.filter((i) => i.id !== item.id);
      emit();
    }, duration);
  }
}

export const message = {
  success: (text: unknown, duration?: number) => push("success", text, duration),
  error: (text: unknown, duration?: number) => push("error", text, duration),
  info: (text: unknown, duration?: number) => push("info", text, duration),
  warning: (text: unknown, duration?: number) => push("warning", text, duration),
};

export function subscribeMessages(listener: Listener): () => void {
  listeners.add(listener);
  listener(items);
  return () => {
    listeners.delete(listener);
  };
}
