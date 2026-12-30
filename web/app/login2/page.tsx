"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState } from "react";
import { api, errText, setToken } from "@/lib/api";
import { message } from "@/lib/message";
import "@/styles/page-login.css";

/**
 * 密码登录（对应旧静态页 login2.html）：外观与交互与旧页一致，POST /user/login {phone, password}，
 * 成功后存 token 并跳 /info。注意：当前 Go user-service 的 /user/login 只实现了验证码校验（password 字段未使用），
 * 旧静态页对着这个后端也是同样的结果（后端返回「验证码错误」）。
 */
export default function Login2Page() {
  const router = useRouter();
  const [radio, setRadio] = useState(false);
  const [phone, setPhone] = useState("");
  const [password, setPassword] = useState("");

  const login = () => {
    if (!radio) {
      message.error("请先确认阅读用户协议！");
      return;
    }
    api<string>("/user/login", { method: "POST", body: { phone, password } })
      .then((token) => {
        if (token) setToken(token);
        router.push("/info");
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
          <div className="header-title">密码登录&nbsp;&nbsp;&nbsp;</div>
        </div>
        <div className="content">
          <div className="login-form">
            <div className="el-input">
              <input
                type="text"
                autoComplete="off"
                placeholder="请输入手机号"
                className="el-input__inner"
                value={phone}
                onChange={(e) => setPhone(e.target.value)}
              />
            </div>
            <div style={{ height: 5 }} />
            <div className="el-input">
              <input
                type="text"
                autoComplete="off"
                placeholder="请输入密码"
                className="el-input__inner"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
              />
            </div>
            <div style={{ textAlign: "center", color: "#8c939d", margin: "5px 0" }}>
              <a href="#" onClick={(e) => e.preventDefault()}>忘记密码</a>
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
              <Link href="/login">验证码登录</Link>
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
