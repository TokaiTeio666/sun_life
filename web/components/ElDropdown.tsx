"use client";

import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";

export interface DropdownItem {
  key: string | number;
  label: ReactNode;
}

/**
 * element-ui el-dropdown（trigger="click"）的等价实现。
 * 与 element-ui 的 Popper 一致：菜单 append 到 document.body（避免被 trigger 宽度压缩、
 * 不被父级定位/层叠上下文裁切），placement="bottom-end"（菜单右缘对齐触发元素右缘，
 * 超出视口时按 5px 平移），与触发元素间距 12px（.el-popper[x-placement^=bottom] 的 margin-top），
 * 带 el-popper / x-placement / popper__arrow 箭头。
 */
export default function ElDropdown({
  label,
  items,
  onCommand,
  menuClassName,
}: {
  label: ReactNode;
  items: DropdownItem[];
  onCommand?: (key: string | number) => void;
  menuClassName?: string;
}) {
  const [open, setOpen] = useState(false);
  const rootRef = useRef<HTMLDivElement | null>(null);
  const menuRef = useRef<HTMLUListElement | null>(null);
  const [pos, setPos] = useState<{ left: number; top: number; arrowLeft: number } | null>(null);

  const update = useCallback(() => {
    const trigger = rootRef.current;
    const menu = menuRef.current;
    if (!trigger || !menu) return;
    const r = trigger.getBoundingClientRect();
    const sx = window.scrollX;
    const sy = window.scrollY;
    const mw = menu.offsetWidth;
    const vw = document.documentElement.clientWidth;
    // bottom-end：右缘对齐，boundariesPadding 5px
    let left = r.right + sx - mw;
    if (left < sx + 5) left = sx + 5;
    if (left > sx + vw - mw - 5) left = sx + vw - mw - 5;
    const top = r.bottom + sy + 12;
    // 箭头指向触发元素中心（.popper__arrow 宽 12px），并夹在菜单可见范围内
    let arrowLeft = r.left + sx + r.width / 2 - left - 6;
    arrowLeft = Math.max(12, Math.min(mw - 12, arrowLeft));
    setPos((prev) =>
      prev && prev.left === left && prev.top === top && prev.arrowLeft === arrowLeft
        ? prev
        : { left, top, arrowLeft },
    );
  }, []);

  useLayoutEffect(() => {
    if (!open) return;
    update();
    const onWin = () => update();
    window.addEventListener("resize", onWin);
    window.addEventListener("scroll", onWin, true);
    return () => {
      window.removeEventListener("resize", onWin);
      window.removeEventListener("scroll", onWin, true);
    };
  }, [open, update]);

  useEffect(() => {
    if (!open) return;
    const onDocClick = (e: MouseEvent) => {
      const t = e.target as Node;
      if (rootRef.current?.contains(t)) return;
      if (menuRef.current?.contains(t)) return;
      setOpen(false);
    };
    document.addEventListener("click", onDocClick);
    return () => document.removeEventListener("click", onDocClick);
  }, [open]);

  return (
    <div className="el-dropdown" ref={rootRef}>
      <span className="el-dropdown-link" onClick={() => setOpen((o) => !o)}>
        {label}
      </span>
      {open
        ? createPortal(
            <ul
              ref={menuRef}
              className={`el-dropdown-menu el-popper${menuClassName ? ` ${menuClassName}` : ""}`}
              x-placement="bottom-end"
              role="menu"
              style={{
                position: "absolute",
                top: pos ? pos.top : 0,
                left: pos ? pos.left : 0,
                margin: 0,
                zIndex: 2000,
                visibility: pos ? "visible" : "hidden",
              }}
            >
              {items.map((it) => (
                <li
                  key={String(it.key)}
                  role="menuitem"
                  className="el-dropdown-menu__item"
                  onClick={(e) => {
                    e.stopPropagation();
                    setOpen(false);
                    onCommand?.(it.key);
                  }}
                >
                  {it.label}
                </li>
              ))}
              <div className="popper__arrow" x-arrow="" style={{ left: pos ? pos.arrowLeft : undefined }} />
            </ul>,
            document.body,
          )
        : null}
    </div>
  );
}
