"use client";

/**
 * element-ui 2.x el-rate 的等价实现（DOM / class / 颜色与 element-ui 一致）。
 * value 满分为 5（后端 score 满分 50，调用方传 score/10）。
 *
 * 与 element-ui 相同的两条渲染规则：
 * - disabled（只读展示）：底星一律 el-icon-star-on，未点亮部分用 disabledVoidColor #EFF2F7；
 *   小数部分以 el-rate__decimal 子节点按百分比宽度裁剪出 activeColor #F7BA2A。
 * - 非 disabled：不渲染 decimal，点亮星 el-icon-star-on #F7BA2A，空星 el-icon-star-off #C6D1DE。
 * showScore 时显示原始数值（element-ui 的 scoreTemplate "{value}"，整数不补 ".0"）。
 */
const MAX = 5;
const ACTIVE_COLOR = "#F7BA2A";
const DISABLED_VOID_COLOR = "#EFF2F7";
const VOID_COLOR = "#C6D1DE";

export default function ElRate({
  value,
  disabled = false,
  showScore = false,
  textColor,
}: {
  value: number;
  disabled?: boolean;
  showScore?: boolean;
  textColor?: string;
}) {
  const v = Number.isFinite(value) ? Math.max(0, Math.min(MAX, value)) : 0;
  // element-ui 的 valueDecimal：小数部分换算成百分比
  const valueDecimal = 100 * v - 100 * Math.floor(v);
  const text = String(v);

  return (
    <div
      role="slider"
      aria-valuenow={v}
      aria-valuetext={text}
      aria-valuemin={0}
      aria-valuemax={MAX}
      tabIndex={0}
      className="el-rate"
    >
      {Array.from({ length: MAX }, (_, idx) => {
        const item = idx + 1;
        // el-rate classes：t < value 为 activeClass，其余为 voidClass（disabled 时仍是 el-icon-star-on）
        const iconClass = disabled || idx < v ? "el-icon-star-on" : "el-icon-star-off";
        // getIconStyle(item)：item <= value 为 activeColor，否则 voidColor / disabledVoidColor
        const color = item <= v ? ACTIVE_COLOR : disabled ? DISABLED_VOID_COLOR : VOID_COLOR;
        // showDecimalIcon(item)：仅 disabled 且小数落在 (item-1, item) 区间时渲染
        const decimal = disabled && valueDecimal > 0 && item - 1 < v && item > v;
        return (
          <span key={item} className="el-rate__item" style={{ cursor: disabled ? "auto" : "pointer" }}>
            <i className={`el-rate__icon ${iconClass}`} style={{ color }}>
              {decimal ? (
                <i
                  className="el-rate__decimal el-icon-star-on"
                  style={{ color: ACTIVE_COLOR, width: `${valueDecimal}%` }}
                />
              ) : null}
            </i>
          </span>
        );
      })}
      {showScore ? (
        <span className="el-rate__text" style={{ color: textColor }}>
          {text}
        </span>
      ) : null}
    </div>
  );
}
