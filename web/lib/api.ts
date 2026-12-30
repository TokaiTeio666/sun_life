// 与旧静态页（js/common.js 的 axios 封装）等价：同源 /api 前缀、authorization 头带 token、
// 401 延时整页跳登录页（与旧静态页 axios 拦截器一致，不清 token）、业务失败（success=false）抛错、统一错误文案。

/** 登录 token 存 sessionStorage（键名与旧静态页一致） */
export const TOKEN_KEY = "token";

export function getToken(): string | null {
  if (typeof window === "undefined") return null;
  try {
    return window.sessionStorage.getItem(TOKEN_KEY);
  } catch {
    return null;
  }
}

export function setToken(token: string | null) {
  if (typeof window === "undefined") return;
  try {
    if (token) window.sessionStorage.setItem(TOKEN_KEY, token);
    else window.sessionStorage.removeItem(TOKEN_KEY);
  } catch {
    // sessionStorage 不可用（隐私模式等）时忽略
  }
}

/** 接口错误：message 可直接展示给用户；status 是 HTTP 状态码（0 表示网络异常 / 超时）；business 表示业务失败（success=false） */
export class ApiError extends Error {
  status: number;
  business: boolean;
  constructor(message: string, status: number, business = false) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.business = business;
  }
}

export type QueryValue = string | number | boolean | null | undefined;

export interface RequestOptions {
  method?: string;
  /** 普通对象 → JSON；FormData → 原样 multipart 上传 */
  body?: unknown;
  params?: Record<string, QueryValue>;
  headers?: Record<string, string>;
  timeoutMs?: number;
  /**
   * 响应 data 是超过 JS 安全整数（2^53）的 int64 时设为 true：按原始 JSON 数字字面量以字符串返回。
   * 秒杀订单号（雪花号，约 4.4e16）超过 2^53，JSON.parse 成 number 会丢精度，必须用这个选项取原样数字串。
   */
  rawNumber?: boolean;
}

interface RawResult<T> {
  success: boolean;
  errorMsg?: string;
  data?: T;
  total?: number;
}

function errorText(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

interface TextResponse {
  ok: boolean;
  status: number;
  text: string;
}

/** 发请求并读完响应体文本（不解析）；401 在这里统一处理：200ms 后整页跳 /login（与旧页一致，不清 token） */
async function fetchText(path: string, opts: RequestOptions): Promise<TextResponse> {
  let url = `/api${path}`;
  if (opts.params) {
    const qs = Object.entries(opts.params)
      .filter(([, v]) => v !== undefined && v !== null && v !== "")
      .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`)
      .join("&");
    if (qs) url += (url.includes("?") ? "&" : "?") + qs;
  }

  const headers: Record<string, string> = { ...(opts.headers ?? {}) };
  const token = getToken();
  // 后端约定：authorization 头直接放 token，不带 Bearer 前缀
  if (token) headers["authorization"] = token;

  let body: BodyInit | undefined;
  if (typeof FormData !== "undefined" && opts.body instanceof FormData) {
    body = opts.body; // Content-Type 交给浏览器生成（带 boundary）
  } else if (opts.body !== undefined) {
    headers["Content-Type"] = "application/json";
    body = JSON.stringify(opts.body);
  }

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), opts.timeoutMs ?? 10000);
  let resp: Response;
  try {
    resp = await fetch(url, {
      method: opts.method ?? "GET",
      headers,
      body,
      signal: controller.signal,
      cache: "no-store",
    });
  } catch (e) {
    const name = (e as { name?: string } | null)?.name;
    if (name === "AbortError") throw new ApiError("请求超时，请稍后重试", 0);
    throw new ApiError("服务器异常", 0);
  } finally {
    clearTimeout(timer);
  }

  if (resp.status === 401) {
    // 与旧页 common.js 的 401 拦截器一致：只延时跳登录页，不主动清 token
    // （Redis 短暂不可用时后端也会回 401，清掉 token 会让有效登录态在故障恢复后也丢失）
    if (typeof window !== "undefined") {
      window.setTimeout(() => {
        window.location.href = "/login";
      }, 200);
    }
    throw new ApiError("请先登录", 401);
  }

  let text = "";
  try {
    text = await resp.text();
  } catch {
    text = "";
  }
  return { ok: resp.ok, status: resp.status, text };
}

/**
 * 发请求并返回 Result.data；任何失败都抛 ApiError。
 * - 401：200ms 后整页跳 /login（与旧静态页 axios 拦截器一致，不清 token）
 * - HTTP 非 2xx：抛 ApiError(status)；业务失败（HTTP 200 且 success=false）：抛 business=true 的 ApiError
 */
export async function api<T = unknown>(path: string, opts: RequestOptions = {}): Promise<T> {
  const resp = await fetchText(path, opts);
  let json: RawResult<T> | undefined;
  try {
    json = resp.text ? (JSON.parse(resp.text) as RawResult<T>) : undefined;
  } catch {
    json = undefined;
  }

  if (!resp.ok) {
    const fallback =
      resp.status === 429
        ? "操作过于频繁，请稍后再试"
        : resp.status === 503
          ? "系统繁忙，请稍后再试"
          : `服务器异常（HTTP ${resp.status}）`;
    throw new ApiError(json?.errorMsg ?? fallback, resp.status);
  }
  if (!json) throw new ApiError("服务器异常", resp.status);
  if (!json.success) throw new ApiError(json.errorMsg ?? "服务器异常", resp.status, true);
  if (opts.rawNumber && typeof json.data === "number") {
    // 直接取原始 JSON 数字字面量（JSON.parse 已经把超过 2^53 的整数舍入了）
    const m = /"data"\s*:\s*(-?\d+)/.exec(resp.text);
    return (m ? m[1] : String(json.data)) as unknown as T;
  }
  return json.data as T;
}

/** 把 catch 到的错误转成可展示的文案（axios 拦截器里 reject 的就是字符串） */
export function errText(e: unknown): string {
  if (e instanceof ApiError) return e.message;
  return errorText(e) || "服务器异常";
}

/**
 * 用响应头 Date 估算「服务器时间 − 本机时间」的毫秒差，供秒杀倒计时使用。
 * 只影响页面上的倒计时显示；活动是否开始 / 结束最终由服务端 Lua 里的 Redis TIME 判断。
 */
export async function serverTimeOffset(): Promise<number> {
  const t0 = Date.now();
  const resp = await fetch("/api/shop-type/list", { cache: "no-store" });
  const t1 = Date.now();
  if (!resp.ok) throw new ApiError("服务器时间同步失败", resp.status);
  const date = resp.headers.get("Date");
  const server = date ? new Date(date).getTime() : NaN;
  if (!Number.isFinite(server)) return 0;
  // 按单程耗时的一半修正
  return server - Math.round((t0 + t1) / 2);
}

/**
 * 后端 LocalTime（"2026-12-30T12:00:00"，无时区）按固定 UTC+8 解析为毫秒时间戳。
 * 后端时间是不带时区的墙上时间（服务器进程 TZ=Asia/Shanghai），不能按浏览器本地时区解释，
 * 否则浏览器不在 UTC+8 时，倒计时 / 开始结束判定会整体偏移。
 */
export function parseLocalTime(s?: string | null): number | null {
  if (!s) return null;
  const m = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?/.exec(s);
  if (m) return Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +(m[6] ?? 0)) - 8 * 3600 * 1000;
  const t = new Date(s).getTime();
  return Number.isFinite(t) ? t : null;
}
