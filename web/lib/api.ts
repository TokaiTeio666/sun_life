import type { Result } from "./types";

// 登录 token 存 localStorage，请求头沿用后端约定的 authorization（不带 Bearer 前缀）
export const TOKEN_KEY = "hmdp_token";

export function getToken(): string | null {
  if (typeof window === "undefined") return null;
  return window.localStorage.getItem(TOKEN_KEY);
}

export function setToken(token: string | null) {
  if (typeof window === "undefined") return;
  if (token) window.localStorage.setItem(TOKEN_KEY, token);
  else window.localStorage.removeItem(TOKEN_KEY);
}

/** 接口错误：message 可直接展示给用户，status 是 HTTP 状态码（0 表示网络异常 / 超时） */
export class ApiError extends Error {
  status: number;
  constructor(message: string, status: number) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

export interface RequestOptions {
  method?: string;
  body?: unknown;
  headers?: Record<string, string>;
  timeoutMs?: number;
}

/**
 * 统一的 fetch 封装：同源 /api/** 前缀、自动带 authorization、401 清登录态、非 2xx 与网络异常统一抛 ApiError。
 * 业务失败（HTTP 200 且 success=false）不抛异常，由调用方根据 success / errorMsg 处理。
 */
export async function api<T>(path: string, opts: RequestOptions = {}): Promise<Result<T>> {
  const headers: Record<string, string> = { ...(opts.headers ?? {}) };
  const token = getToken();
  if (token) headers["authorization"] = token;
  if (opts.body !== undefined) headers["Content-Type"] = "application/json";

  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), opts.timeoutMs ?? 15000);
  let resp: Response;
  try {
    resp = await fetch(`/api${path}`, {
      method: opts.method ?? "GET",
      headers,
      body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
      signal: controller.signal,
      cache: "no-store",
    });
  } catch {
    throw new ApiError("网络异常或请求超时，请稍后重试", 0);
  } finally {
    window.clearTimeout(timer);
  }

  if (resp.status === 401) {
    setToken(null);
    throw new ApiError("请先登录", 401);
  }
  let json: Result<T> | undefined;
  try {
    json = (await resp.json()) as Result<T>;
  } catch {
    json = undefined;
  }
  if (!resp.ok || !json) {
    const msg =
      json?.errorMsg ??
      (resp.status === 429
        ? "请求过于频繁，请稍后再试"
        : resp.status === 503
          ? "系统繁忙，请稍后再试"
          : `服务异常（HTTP ${resp.status}）`);
    throw new ApiError(msg, resp.status);
  }
  return json;
}

/**
 * 用响应头 Date 估算「服务器时间 − 本机时间」的毫秒差，供秒杀页倒计时使用。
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
  // 粗略按单程耗时的一半修正
  return server - Math.round((t0 + t1) / 2);
}

/** 后端 LocalTime（"2026-12-30T12:00:00"，无时区）按浏览器本地时区解析为毫秒时间戳 */
export function parseLocalTime(s?: string | null): number | null {
  if (!s) return null;
  const ms = new Date(s).getTime();
  return Number.isFinite(ms) ? ms : null;
}

export function formatLocalTime(s?: string | null): string {
  if (!s) return "";
  return s.replace("T", " ");
}
