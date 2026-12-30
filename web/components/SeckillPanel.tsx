"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { ApiError, api, formatLocalTime, parseLocalTime, serverTimeOffset } from "@/lib/api";
import type { Voucher } from "@/lib/types";
import { yuan } from "@/lib/types";

const POLL_INTERVAL_MS = 1000;
const MAX_POLLS = 60;

// 订单状态（GET /voucher-order/status/{orderId}）：-1 下单失败（库存已退回，可重新抢）；0 尚未创建（消息排队中）；
// 1 未支付；2 已支付；3 已核销；4 已取消；5 退款中；6 已退款
function orderStatusText(status: number): string {
  switch (status) {
    case -1:
      return "下单失败，库存已退回，可重新抢购";
    case 0:
      return "排队中，正在创建订单…";
    case 1:
      return "下单成功，待支付";
    case 2:
      return "已支付";
    case 3:
      return "已核销";
    case 4:
      return "已取消";
    case 5:
      return "退款中";
    case 6:
      return "已退款";
    default:
      return `未知状态（${status}）`;
  }
}

function newIdemKey(): string {
  // 后端限制 1~64 位字母、数字、-、_；crypto.randomUUID() 带连字符，满足要求
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") return crypto.randomUUID();
  return `k-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

function two(n: number): string {
  return String(n).padStart(2, "0");
}

function formatCountdown(ms: number): string {
  const s = Math.max(0, Math.ceil(ms / 1000));
  return `${two(Math.floor(s / 3600))}:${two(Math.floor((s % 3600) / 60))}:${two(s % 60)}`;
}

type Phase = "syncing" | "before" | "open" | "ended";

/**
 * 秒杀券面板：倒计时用「服务器时间」判断（HTTP Date 校准偏移，最终以服务端 Redis TIME 为准），
 * 提交带 Idempotency-Key（重试复用同一个，后端返回同一订单号），成功后轮询订单状态直到落库。
 */
export default function SeckillPanel({ voucher }: { voucher: Voucher }) {
  const beginAt = parseLocalTime(voucher.beginTime);
  const endAt = parseLocalTime(voucher.endTime);

  const [offset, setOffset] = useState<number | null>(null); // 服务器时间 − 本机时间（ms），null = 同步中
  const [now, setNow] = useState<number>(() => Date.now());
  const [submitting, setSubmitting] = useState(false);
  const [orderId, setOrderId] = useState<number | null>(null);
  const [status, setStatus] = useState<number | null>(null);
  const [message, setMessage] = useState("");

  // 幂等键：一次「新的提交」生成一个 UUID；网络异常 / 超时 / 5xx 后重试沿用同一个 key（后端返回同一订单号），
  // 只有业务失败（success=false，后端未写幂等键）或订单最终失败（-1）才丢弃，下一次点击重新生成。
  const idemKeyRef = useRef<string | null>(null);
  const statusRef = useRef<number | null>(null);
  const pollTimerRef = useRef<number | null>(null);
  const aliveRef = useRef(true);

  useEffect(() => {
    aliveRef.current = true;
    serverTimeOffset()
      .then((off) => {
        if (aliveRef.current) setOffset(off);
      })
      .catch(() => {
        if (aliveRef.current) setOffset(0);
      });
    const clock = window.setInterval(() => setNow(Date.now()), 250);
    return () => {
      aliveRef.current = false;
      window.clearInterval(clock);
      if (pollTimerRef.current !== null) window.clearTimeout(pollTimerRef.current);
    };
  }, []);

  const stopPoll = useCallback(() => {
    if (pollTimerRef.current !== null) {
      window.clearTimeout(pollTimerRef.current);
      pollTimerRef.current = null;
    }
  }, []);

  // poll 轮询订单状态：0（消息排队中）继续等，-1（下单失败，库存已退回）允许重新抢，其余为终态停止轮询
  const poll = useCallback(
    (id: number, attempt: number) => {
      stopPoll();
      pollTimerRef.current = window.setTimeout(async () => {
        if (!aliveRef.current) return;
        try {
          const res = await api<number>(`/voucher-order/status/${id}`, { timeoutMs: 5000 });
          if (!aliveRef.current) return;
          if (!res.success) {
            if (attempt + 1 < MAX_POLLS) poll(id, attempt + 1);
            else setMessage("查询订单状态失败，请稍后重试");
            return;
          }
          const st = Number(res.data);
          statusRef.current = st;
          setStatus(st);
          setMessage(orderStatusText(st));
          if (st === 0) {
            if (attempt + 1 >= MAX_POLLS) {
              setMessage("订单确认超时，请稍后在订单页查看结果（同一幂等键不会重复下单）");
              return;
            }
            poll(id, attempt + 1);
            return;
          }
          if (st === -1) {
            // 最终失败：后端已回补库存，整个提交当作没发生，换新幂等键允许重新抢
            idemKeyRef.current = null;
            setOrderId(null);
          }
        } catch (e) {
          if (!aliveRef.current) return;
          if (e instanceof ApiError && e.status === 401) {
            setMessage("登录已失效，请重新登录后查看订单");
            return;
          }
          if (attempt + 1 < MAX_POLLS) poll(id, attempt + 1);
          else setMessage("查询订单状态失败，请稍后重试");
        }
      }, POLL_INTERVAL_MS);
    },
    [stopPoll],
  );

  const phase: Phase =
    offset === null
      ? "syncing"
      : beginAt !== null && now + offset < beginAt
        ? "before"
        : endAt !== null && now + offset > endAt
          ? "ended"
          : "open";

  const submit = useCallback(async () => {
    if (submitting || phase !== "open") return;
    // 已成功下单（未支付及之后的状态）或正在排队时不允许重复提交
    if (statusRef.current !== null && statusRef.current !== -1) return;
    const key = idemKeyRef.current ?? newIdemKey();
    idemKeyRef.current = key;
    setSubmitting(true);
    setMessage("正在抢购…");
    statusRef.current = null;
    setStatus(null);
    try {
      const res = await api<number>(`/voucher-order/seckill/${voucher.id}`, {
        method: "POST",
        headers: { "Idempotency-Key": key },
        timeoutMs: 8000,
      });
      if (!aliveRef.current) return;
      if (!res.success) {
        // 业务失败（库存不足 / 重复下单 / 未开始 / 已结束）：后端没有写幂等键，丢弃后下次点击重新生成
        idemKeyRef.current = null;
        setMessage(res.errorMsg ?? "抢购失败");
        return;
      }
      const id = Number(res.data);
      if (!Number.isFinite(id) || id <= 0) {
        idemKeyRef.current = null;
        setMessage("抢购结果异常，请稍后重试");
        return;
      }
      setOrderId(id);
      statusRef.current = 0;
      setStatus(0);
      setMessage(orderStatusText(0));
      poll(id, 0);
    } catch (e) {
      if (!aliveRef.current) return;
      if (e instanceof ApiError && e.status === 401) {
        idemKeyRef.current = null;
        setMessage("请先登录后再抢购");
        return;
      }
      // 网络异常 / 超时 / 5xx：请求可能已经到达服务端并下单成功 —— 保留同一个幂等键，
      // 重试时后端直接返回同一个订单号，不会扣两次库存
      const reason = e instanceof ApiError ? e.message : "网络异常";
      setMessage(`${reason}，点击重试（同一幂等键，不会重复下单）`);
    } finally {
      if (aliveRef.current) setSubmitting(false);
    }
  }, [phase, poll, submitting, voucher.id]);

  const pay = useCallback(async () => {
    if (orderId === null || submitting) return;
    setSubmitting(true);
    try {
      const res = await api(`/voucher-order/pay/${orderId}`, { method: "POST" });
      if (!aliveRef.current) return;
      if (!res.success) {
        setMessage(res.errorMsg ?? "支付失败");
        return;
      }
      statusRef.current = 2;
      setStatus(2);
      setMessage(orderStatusText(2));
    } catch (e) {
      if (aliveRef.current) setMessage(e instanceof ApiError ? e.message : "支付失败，请稍后重试");
    } finally {
      if (aliveRef.current) setSubmitting(false);
    }
  }, [orderId, submitting]);

  const countdown =
    phase === "before" && beginAt !== null
      ? `距开始 ${formatCountdown(beginAt - (now + (offset ?? 0)))}`
      : phase === "open" && endAt !== null
        ? `距结束 ${formatCountdown(endAt - (now + (offset ?? 0)))}`
        : "";

  let label = "立即抢购";
  if (phase === "syncing") label = "同步服务器时间…";
  else if (phase === "before") label = "未开始";
  else if (phase === "ended") label = "已结束";
  else if (submitting) label = "提交中…";
  else if (status === 0) label = "排队中…";
  else if (status === 1) label = "已抢到，待支付";
  else if (status !== null && status >= 2) label = "已下单";
  else if (status === -1) label = "重新抢购";

  const submitDisabled = phase !== "open" || submitting || (status !== null && status !== -1);

  return (
    <div className="card voucher seckill">
      <div className="row between">
        <div>
          <div className="voucher-title">{voucher.title}</div>
          {voucher.subTitle ? <div className="muted">{voucher.subTitle}</div> : null}
        </div>
        <div className="price">
          <span className="pay">¥{yuan(voucher.payValue)}</span>
          <span className="muted"> 抢 {yuan(voucher.actualValue)} 元代金券</span>
        </div>
      </div>
      {voucher.rules ? <div className="muted small">{voucher.rules}</div> : null}
      <div className="muted small">
        {voucher.beginTime ? <span>开始 {formatLocalTime(voucher.beginTime)}</span> : null}
        {voucher.endTime ? <span> · 结束 {formatLocalTime(voucher.endTime)}</span> : null}
        {countdown ? <strong> · {countdown}</strong> : null}
        {voucher.stock !== undefined ? <span> · 剩余 {voucher.stock}</span> : null}
      </div>
      <div className="row gap">
        <button className="btn primary" onClick={submit} disabled={submitDisabled}>
          {label}
        </button>
        {status === 1 && orderId !== null ? (
          <button className="btn" onClick={pay} disabled={submitting}>
            去支付
          </button>
        ) : null}
        {message ? <span className="message">{message}</span> : null}
      </div>
    </div>
  );
}
