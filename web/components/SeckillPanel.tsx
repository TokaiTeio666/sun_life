"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { ApiError, api, getToken, parseLocalTime, serverTimeOffset } from "@/lib/api";
import { formatPrice, formatVoucherRange } from "@/lib/format";
import { message } from "@/lib/message";
import type { Voucher } from "@/lib/types";

const POLL_INTERVAL_MS = 1000;
const MAX_POLLS = 60;

function two(n: number): string {
  return String(n).padStart(2, "0");
}

function formatCountdown(ms: number): string {
  const s = Math.max(0, Math.ceil(ms / 1000));
  return `${two(Math.floor(s / 3600))}:${two(Math.floor((s % 3600) / 60))}:${two(s % 60)}`;
}

function newIdemKey(): string {
  // 后端限制 1~64 位字母、数字、-、_；crypto.randomUUID() 带连字符，满足要求
  if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") return crypto.randomUUID();
  return `k-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

type Phase = "syncing" | "before" | "open" | "ended";

/**
 * 秒杀券（优惠券列表里的 .voucher-box，外观与旧静态页 shop-detail.html 的秒杀券一致）。
 * 行为沿用后端增强后的秒杀链路：
 * - 用 HTTP Date 头校准「服务器时间 − 本机时间」判断未开始 / 可抢 / 已结束并显示倒计时
 *   （最终是否可抢仍由服务端 Lua 里的 Redis TIME 判定）；
 * - 提交带 Idempotency-Key（crypto.randomUUID()）：网络异常 / 超时重试复用同一个 key，
 *   业务失败（库存不足等）或订单最终失败（-1）才换新 key；
 * - 提交成功后每 1s 轮询 GET /voucher-order/status/{orderId}（最多 60 次，终态停止），
 *   status=1 时按钮变成「去支付」，点击调 POST /voucher-order/pay/{orderId}。
 */
export default function SeckillPanel({ voucher }: { voucher: Voucher }) {
  const beginAt = parseLocalTime(voucher.beginTime);
  const endAt = parseLocalTime(voucher.endTime);

  const [offset, setOffset] = useState<number | null>(null); // 服务器时间 − 本机时间（ms），null = 同步中
  const [now, setNow] = useState<number>(() => Date.now());
  const [submitting, setSubmitting] = useState(false);
  // 订单号是雪花号（约 4.4e16，超过 JS 安全整数 2^53）：从接口按原始 JSON 数字字面量以字符串保存，后续 URL 原样拼接
  const [orderId, setOrderId] = useState<string | null>(null);
  const [status, setStatus] = useState<number | null>(null);
  // 轮询 60 次仍未到终态（或连续 60 次查询失败）时为 true：按钮恢复可点，文案变「重新查询」，点击继续轮询
  const [pollStopped, setPollStopped] = useState(false);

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

  // 轮询订单状态：0 排队中继续等，-1 下单失败（库存已退回，可重抢），1 待支付，其余终态停止
  const poll = useCallback(
    (id: string, attempt: number) => {
      stopPoll();
      pollTimerRef.current = window.setTimeout(async () => {
        if (!aliveRef.current) return;
        try {
          const st = Number(await api<number>(`/voucher-order/status/${id}`, { timeoutMs: 5000 }));
          if (!aliveRef.current) return;
          statusRef.current = st;
          setStatus(st);
          if (st === 0) {
            if (attempt + 1 >= MAX_POLLS) {
              setPollStopped(true);
              message.error("订单确认超时，可点击「重新查询」查看结果");
              return;
            }
            poll(id, attempt + 1);
            return;
          }
          if (st === -1) {
            // 最终失败：后端已回补库存，整个提交当作没发生，换新幂等键允许重新抢
            idemKeyRef.current = null;
            setOrderId(null);
            message.error("下单失败，库存已退回，可重新抢购");
            return;
          }
          if (st === 1) {
            message.success("订单已创建，请点击「去支付」");
          }
        } catch (e) {
          if (!aliveRef.current) return;
          if (e instanceof ApiError && e.status === 401) return; // api 已清登录态并跳登录页
          if (attempt + 1 < MAX_POLLS) poll(id, attempt + 1);
          else {
            setPollStopped(true);
            message.error("查询订单状态失败，可点击「重新查询」重试");
          }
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

  const payable = status === 1 && orderId !== null;
  // 排队中但轮询已停止：允许手动重新查询（订单可能已创建，只是确认超时）
  const requery = status === 0 && pollStopped && orderId !== null;
  const stockOut = (voucher.stock ?? 0) < 1;
  const disabled =
    !payable && !requery && (phase !== "open" || submitting || (status !== null && status !== -1) || stockOut);

  const submit = useCallback(async () => {
    const key = idemKeyRef.current ?? newIdemKey();
    idemKeyRef.current = key;
    setSubmitting(true);
    statusRef.current = null;
    setStatus(null);
    setPollStopped(false);
    try {
      const data = await api<string>(`/voucher-order/seckill/${voucher.id}`, {
        method: "POST",
        headers: { "Idempotency-Key": key },
        timeoutMs: 8000,
        rawNumber: true, // 订单号超过 2^53，取原始数字串避免 JSON.parse 丢精度
      });
      if (!aliveRef.current) return;
      const id = String(data ?? "");
      if (!/^\d+$/.test(id)) {
        idemKeyRef.current = null;
        message.error("抢购结果异常，请稍后重试");
        return;
      }
      setOrderId(id);
      statusRef.current = 0;
      setStatus(0);
      message.success(`抢购成功，订单id：${id}`);
      poll(id, 0);
    } catch (e) {
      if (!aliveRef.current) return;
      if (e instanceof ApiError && e.business) {
        // 业务失败（库存不足 / 重复下单 / 未开始 / 已结束）：后端没有写幂等键，丢弃后下次点击重新生成
        idemKeyRef.current = null;
        message.error(e.message);
        return;
      }
      if (e instanceof ApiError && e.status === 401) {
        idemKeyRef.current = null;
        return;
      }
      if (e instanceof ApiError && e.status === 429) {
        message.error(e.message);
        return;
      }
      // 网络异常 / 超时 / 5xx：请求可能已到达服务端并下单成功 —— 保留同一个幂等键，
      // 重试时后端直接返回同一个订单号，不会扣两次库存
      const reason = e instanceof ApiError ? e.message : "网络异常";
      message.error(`${reason}，点击重试（同一幂等键，不会重复下单）`);
    } finally {
      if (aliveRef.current) setSubmitting(false);
    }
  }, [poll, voucher.id]);

  const pay = useCallback(async () => {
    if (orderId === null) return;
    setSubmitting(true);
    try {
      await api(`/voucher-order/pay/${orderId}`, { method: "POST" });
      if (!aliveRef.current) return;
      statusRef.current = 2;
      setStatus(2);
      message.success("支付成功");
    } catch (e) {
      if (aliveRef.current) message.error(e instanceof Error ? e.message : "支付失败，请稍后重试");
    } finally {
      if (aliveRef.current) setSubmitting(false);
    }
  }, [orderId]);

  const onClick = () => {
    if (submitting) return;
    if (!getToken()) {
      message.error("请先登录");
      window.setTimeout(() => {
        window.location.href = "/login";
      }, 200);
      return;
    }
    // 待支付订单不依赖活动时间：活动结束后仍处在 30 分钟支付窗口内，先去支付
    if (payable) {
      void pay();
      return;
    }
    // 轮询超时后手动重新查询订单状态（复用同一订单号，不会重复下单）
    if (requery && orderId !== null) {
      setPollStopped(false);
      poll(orderId, 0);
      return;
    }
    if (phase === "syncing") return;
    if (phase === "before") {
      message.error("优惠券抢购尚未开始！");
      return;
    }
    if (phase === "ended") {
      message.error("优惠券抢购已经结束！");
      return;
    }
    if (stockOut) {
      message.error("库存不足，请刷新再试试！");
      return;
    }
    // 已下单（排队 / 待支付 / 已支付…）但不处于可支付状态时不重复提交
    if (status !== null && status !== -1) return;
    void submit();
  };

  let buttonLabel = "限时抢购";
  if (submitting) buttonLabel = "提交中…";
  else if (status === 0) buttonLabel = pollStopped ? "重新查询" : "排队中…";
  else if (status === 1) buttonLabel = "去支付";
  else if (status === 2) buttonLabel = "已支付";
  else if (status !== null && status > 2) buttonLabel = "已下单";
  else if (status === -1) buttonLabel = "重新抢购";

  const range = formatVoucherRange(voucher.beginTime, voucher.endTime);
  const remainText =
    offset !== null && phase === "before" && beginAt !== null
      ? `（距开始 ${formatCountdown(beginAt - (now + offset))}）`
      : offset !== null && phase === "open" && endAt !== null
        ? `（距结束 ${formatCountdown(endAt - (now + offset))}）`
        : "";

  return (
    <div className="voucher-box">
      <div className="voucher-circle">
        <div className="voucher-b" />
        <div className="voucher-b" />
        <div className="voucher-b" />
      </div>
      <div className="voucher-left">
        <div className="voucher-title">{voucher.title}</div>
        <div className="voucher-subtitle">{voucher.subTitle}</div>
        <div className="voucher-price">
          <div>￥ {formatPrice(voucher.payValue)}</div>{" "}
          <span>{(voucher.payValue * 10) / voucher.actualValue}折</span>
        </div>
      </div>
      <div className="voucher-right">
        <div className="seckill-box">
          <div className={`voucher-btn${disabled ? " disable-btn" : ""}`} onClick={onClick}>
            {buttonLabel}
          </div>
          <div className="seckill-stock">
            剩余 <span>{voucher.stock ?? 0}</span> 张
          </div>
          <div className="seckill-time">
            {range}
            {remainText}
          </div>
        </div>
      </div>
    </div>
  );
}
