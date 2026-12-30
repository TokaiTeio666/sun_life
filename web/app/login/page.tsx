"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useRef, useState } from "react";
import { api, errText, setToken } from "@/lib/api";
import { message } from "@/lib/message";
import "@/styles/page-login.css";

/**
 * 手机号验证码登录（对应旧静态页 login.html）：
 * POST /user/code?phone= 发送验证码（按钮 60s 倒计时）→ POST /user/login {phone, code} 拿 token
 * → 存 sessionStorage 并回首页。需勾选用户协议。
 */
export default function LoginPage() {
  const router = useRouter();
  const [radio, setRadio] = useState(false);
  const [disabled, setDisabled] = useState(false);
  const [codeBtnMsg, setCodeBtnMsg] = useState("发送验证码");
  const [phone, setPhone] = useState("");
  const [code, setCode] = useState("");
  const timers = useRef<{ interval?: number; timeout?: number }>({});

  useEffect(() => {
    const t = timers.current;
    return () => {
      if (t.interval) window.clearInterval(t.interval);
      if (t.timeout) window.clearTimeout(t.timeout);
    };
  }, []);

  const sendCode = () => {
    if (disabled) return;
    if (!phone) {
      message.error("手机号不能为空");
      return;
    }
    api("/user/code", { method: "POST", params: { phone } }).catch((err) => message.error(errText(err)));
    // 禁用按钮并倒计时
    setDisabled(true);
    let i = 60;
    setCodeBtnMsg(`${i--}秒后可重发`);
    timers.current.interval = window.setInterval(() => setCodeBtnMsg(`${i--}秒后可重发`), 1000);
    timers.current.timeout = window.setTimeout(() => {
      setDisabled(false);
      window.clearInterval(timers.current.interval);
      setCodeBtnMsg("发送验证码");
    }, 59000);
  };

  const login = () => {
    if (!radio) {
      message.error("请先确认阅读用户协议！");
      return;
    }
    if (!phone || !code) {
      message.error("手机号和验证码不能为空！");
      return;
    }
    api<string>("/user/login", { method: "POST", body: { phone, code } })
      .then((token) => {
        if (token) setToken(token);
        router.push("/");
      })
      .catch((err) => message.error(errText(err)));
  };

  return (
    <div className="pg-login">
      <div className="login-container">
        <div className="header">
          <div className="header-back-btn" onClick={() => router.back()}>
            <i className="el-icon-arrow-left" />
          </div>
          <div className="header-title">手机号码快捷登录&nbsp;&nbsp;&nbsp;</div>
        </div>
        <div className="content">
          <div className="login-form">
            <div style={{ display: "flex", justifyContent: "space-between" }}>
              <div className="el-input" style={{ width: "60%" }}>
                <input
                  type="text"
                  autoComplete="off"
                  placeholder="请输入手机号"
                  className="el-input__inner"
                  value={phone}
                  onChange={(e) => setPhone(e.target.value)}
                />
              </div>
              <button
                type="button"
                className={`el-button el-button--success${disabled ? " is-disabled" : ""}`}
                style={{ width: "38%" }}
                disabled={disabled}
                onClick={sendCode}
              >
                <span>{codeBtnMsg}</span>
              </button>
            </div>

            <div style={{ height: 5 }} />
            <div className="el-input">
              <input
                type="text"
                autoComplete="off"
                placeholder="请输入验证码"
                className="el-input__inner"
                value={code}
                onChange={(e) => setCode(e.target.value)}
              />
            </div>
            <div style={{ textAlign: "center", color: "#8c939d", margin: "5px 0" }}>
              未注册的手机号码验证后自动创建账户
            </div>
            <button
              type="button"
              className="el-button"
              onClick={login}
              style={{ width: "100%", backgroundColor: "#f63", color: "#fff" }}
            >
              <span>登录</span>
            </button>
            <div style={{ textAlign: "right", color: "#333333", margin: "5px 0" }}>
              <Link href="/login2">密码登录</Link>
            </div>
          </div>
          <div className="login-radio">
            <div>
              <input
                type="radio"
                id="readed"
                name="readed"
                value="1"
                checked={radio}
                onChange={(e) => setRadio(e.target.checked)}
              />
              <label htmlFor="readed" />
            </div>
            <div>
              我已阅读并同意
              <a href="#" onClick={(e) => e.preventDefault()}>《黑马点评用户服务协议》</a>、
              <a href="#" onClick={(e) => e.preventDefault()}>《隐私政策》</a>
              等，接受免除或者限制责任、诉讼管辖约定等粗体标示条款
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
