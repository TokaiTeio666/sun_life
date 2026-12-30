"use client";

import { useRouter } from "next/navigation";
import { useEffect, useState, type FormEvent } from "react";
import { ApiError, api, setToken } from "@/lib/api";

/** 登录页：手机号 + 验证码（POST /user/code?phone=、POST /user/login），成功后把 token 写进 localStorage */
export default function LoginPage() {
  const router = useRouter();
  const [phone, setPhone] = useState("");
  const [code, setCode] = useState("");
  const [message, setMessage] = useState("");
  const [sending, setSending] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [cooldown, setCooldown] = useState(0);

  useEffect(() => {
    if (cooldown <= 0) return;
    const timer = window.setInterval(() => setCooldown((c) => Math.max(0, c - 1)), 1000);
    return () => window.clearInterval(timer);
  }, [cooldown]);

  const sendCode = async () => {
    if (sending || cooldown > 0) return;
    if (!phone.trim()) {
      setMessage("请先输入手机号");
      return;
    }
    setSending(true);
    setMessage("");
    try {
      const res = await api(`/user/code?phone=${encodeURIComponent(phone.trim())}`, { method: "POST" });
      if (!res.success) {
        setMessage(res.errorMsg ?? "验证码发送失败");
        return;
      }
      setCooldown(60);
      setMessage("验证码已发送（演示环境不真正发短信，验证码见 user-service 日志）");
    } catch (e) {
      setMessage(e instanceof ApiError ? e.message : "验证码发送失败，请稍后重试");
    } finally {
      setSending(false);
    }
  };

  const login = async (e: FormEvent) => {
    e.preventDefault();
    if (submitting) return;
    setSubmitting(true);
    setMessage("");
    try {
      const res = await api<string>("/user/login", {
        method: "POST",
        body: { phone: phone.trim(), code: code.trim() },
      });
      if (!res.success || !res.data) {
        setMessage(res.errorMsg ?? "登录失败");
        return;
      }
      setToken(res.data);
      router.push("/");
    } catch (e) {
      setMessage(e instanceof ApiError ? e.message : "登录失败，请稍后重试");
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="card" style={{ maxWidth: 420, margin: "24px auto" }}>
      <h2 style={{ marginTop: 0 }}>手机号登录</h2>
      <form onSubmit={login}>
        <div className="field">
          <label htmlFor="phone">手机号</label>
          <input id="phone" value={phone} onChange={(e) => setPhone(e.target.value)} placeholder="11 位手机号" autoComplete="tel" />
        </div>
        <div className="field">
          <label htmlFor="code">验证码</label>
          <div className="row">
            <input id="code" value={code} onChange={(e) => setCode(e.target.value)} placeholder="6 位验证码" autoComplete="one-time-code" />
            <button type="button" className="btn" onClick={sendCode} disabled={sending || cooldown > 0} style={{ flex: "none" }}>
              {cooldown > 0 ? `${cooldown}s` : sending ? "发送中…" : "获取验证码"}
            </button>
          </div>
        </div>
        <button type="submit" className="btn primary" disabled={submitting}>
          {submitting ? "登录中…" : "登录"}
        </button>
        {message ? <div className="message" style={{ marginTop: 8 }}>{message}</div> : null}
      </form>
    </div>
  );
}
