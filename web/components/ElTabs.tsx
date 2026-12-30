"use client";

import {
  Children,
  isValidElement,
  useCallback,
  useEffect,
  useRef,
  useState,
  type ReactElement,
  type ReactNode,
} from "react";

export interface ElTabPaneProps {
  name: string;
  label?: ReactNode;
  children?: ReactNode;
}

/** 仅作为 ElTabs 的声明式标签页节点；内容由 ElTabs 统一渲染（非激活页 display:none，保持挂载） */
export function ElTabPane(_props: ElTabPaneProps): null {
  return null;
}

interface TabMeta {
  name: string;
  label: ReactNode;
  content: ReactNode;
}

/** element-ui el-tabs（top 模式）的等价实现，DOM 结构与 class 名与 element-ui 2.x 一致 */
export default function ElTabs({
  active,
  onTabClick,
  children,
}: {
  active: string;
  onTabClick?: (name: string) => void;
  children: ReactNode;
}) {
  const panes: TabMeta[] = [];
  Children.forEach(children, (child) => {
    if (isValidElement(child)) {
      const props = (child as ReactElement<ElTabPaneProps>).props;
      if (props && props.name !== undefined) {
        panes.push({ name: String(props.name), label: props.label, content: props.children });
      }
    }
  });

  const itemRefs = useRef<Record<string, HTMLDivElement | null>>({});
  const [bar, setBar] = useState<{ width: number; x: number }>({ width: 0, x: 0 });

  const measure = useCallback(() => {
    const el = itemRefs.current[active];
    if (!el) return;
    // element-ui TabBar 的算法：下划线宽度 = clientWidth 扣掉左右 padding（仅文字部分），
    // 偏移 = 前面各 tab 的 clientWidth 之和 + 当前 tab 的 paddingLeft（即 offsetLeft + paddingLeft）
    const cs = window.getComputedStyle(el);
    const pl = parseFloat(cs.paddingLeft) || 0;
    const pr = parseFloat(cs.paddingRight) || 0;
    const width = panes.length > 1 ? el.clientWidth - pl - pr : el.clientWidth;
    const x = el.offsetLeft + pl;
    setBar((prev) => (prev.width === width && prev.x === x ? prev : { width, x }));
  }, [active, panes.length]);

  useEffect(() => {
    measure();
    const timer = window.setTimeout(measure, 120); // 字体/布局稳定后再量一次
    window.addEventListener("resize", measure);
    return () => {
      window.clearTimeout(timer);
      window.removeEventListener("resize", measure);
    };
  }, [measure]);

  return (
    <div className="el-tabs el-tabs--top">
      <div className="el-tabs__header is-top">
        <div className="el-tabs__nav-wrap is-top">
          <div className="el-tabs__nav-scroll">
            <div className="el-tabs__nav is-top" role="tablist">
              <div
                className="el-tabs__active-bar is-top"
                style={{ width: bar.width, transform: `translateX(${bar.x}px)` }}
              />
              {panes.map((p) => {
                const isActive = p.name === active;
                return (
                  <div
                    key={p.name}
                    ref={(el) => {
                      itemRefs.current[p.name] = el;
                    }}
                    id={`tab-${p.name}`}
                    aria-controls={`pane-${p.name}`}
                    role="tab"
                    tabIndex={0}
                    aria-selected={isActive}
                    className={`el-tabs__item is-top${isActive ? " is-active" : ""}`}
                    onClick={() => onTabClick?.(p.name)}
                    onKeyDown={(e) => {
                      if (e.key === "Enter" || e.key === " ") {
                        e.preventDefault();
                        onTabClick?.(p.name);
                      }
                    }}
                  >
                    {p.label}
                  </div>
                );
              })}
            </div>
          </div>
        </div>
      </div>
      <div className="el-tabs__content">
        {panes.map((p) => (
          <div
            key={p.name}
            id={`pane-${p.name}`}
            role="tabpanel"
            aria-hidden={p.name !== active}
            className="el-tab-pane"
            style={p.name === active ? undefined : { display: "none" }}
          >
            {p.content}
          </div>
        ))}
      </div>
    </div>
  );
}
