// 与旧静态页 js/common.js 的 util 等价的格式化工具

/** images 字段是逗号分隔的 URL，取第一张；没有则返回空串 */
export function firstImage(images?: string | null): string {
  if (!images) return "";
  return (
    images
      .split(",")
      .map((s) => s.trim())
      .find(Boolean) ?? ""
  );
}

/** images 字段按逗号拆成图片列表（去掉空项） */
export function splitImages(images?: string | null): string[] {
  if (!images) return [];
  return images
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

/** 类型图标：后端 icon 可能带前导 "/"（"/types/ms.png"）也可能不带（"types/ms.png"），统一映射到 /imgs 下 */
export function typeIconSrc(icon?: string | null): string {
  if (!icon) return "";
  return icon.startsWith("/") ? `/imgs${icon}` : `/imgs/${icon}`;
}

/**
 * 分 → 元字符串（与旧静态页 util.formatPrice 的数字分支一致）：
 * 1000 → "10.00"，4750 → "47.50"，500 → "5.00"，50 → "0.50"
 */
export function formatPrice(val: number | string | null | undefined): string {
  if (val === null || val === undefined || val === "") return "";
  if (typeof val === "string") {
    const n = Number(val);
    if (!Number.isFinite(n)) return "";
    return formatPrice(n);
  }
  if (!val) return "";
  const s = String(val);
  if (s.length === 1) return `0.0${val}`;
  if (s.length === 2) return `0.${val}`;
  const i = s.indexOf(".");
  if (i < 0) {
    return `${s.substring(0, s.length - 2)}.${s.substring(s.length - 2)}`;
  }
  const num = s.substring(0, i) + s.substring(i + 1);
  if (i === 1) return `0.0${num}`;
  if (i === 2) return `0.${num}`;
  return `${num.substring(0, i - 2)}.${num.substring(i - 2)}`;
}

function pad2(n: number): string {
  return String(n).padStart(2, "0");
}

/**
 * 秒杀券活动时间区间（与旧静态页 shop-detail.html 的 formatTime 一致）：
 * "12月30日 10:00 ~ 11:42"
 */
export function formatVoucherRange(beginTime?: string, endTime?: string): string {
  const begin = beginTime ? new Date(beginTime) : null;
  const end = endTime ? new Date(endTime) : null;
  if (!begin || Number.isNaN(begin.getTime()) || !end || Number.isNaN(end.getTime())) return "";
  return `${begin.getMonth() + 1}月${begin.getDate()}日 ${begin.getHours()}:${pad2(begin.getMinutes())} ~ ${end.getHours()}:${pad2(end.getMinutes())}`;
}

/** 笔记发布时间（与旧静态页 blog-detail.html 的 formatTime 一致）："2026年12月30日 " */
export function formatBlogDate(s?: string): string {
  if (!s) return "";
  const d = new Date(s);
  if (Number.isNaN(d.getTime())) return "";
  return `${d.getFullYear()}年${d.getMonth() + 1}月${d.getDate()}日 `;
}
