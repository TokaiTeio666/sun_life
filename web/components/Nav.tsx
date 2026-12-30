"use client";

import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useEffect, useState } from "react";
import { api, getToken, setToken } from "@/lib/api";
import type { UserDTO } from "@/lib/types";

/** 顶部导航：登录态来自 GET /user/me（token 在 localStorage，请求头 authorization） */
export default function Nav() {
  const pathname = usePathname();
  const router = useRouter();
  const [me, setMe] = useState<UserDTO | null>(null);

  useEffect(() => {
    if (!getToken()) {
      setMe(null);
      return;
    }
    let alive = true;
    api<UserDTO>("/user/me")
      .then((res) => {
        if (!alive) return;
        if (res.success && res.data) setMe(res.data);
        else setMe(null);
      })
      .catch(() => {
        if (alive) setMe(null);
      });
    return () => {
      alive = false;
    };
  }, [pathname]);

  const logout = async () => {
    try {
      await api("/user/logout", { method: "POST" });
    } catch {
      // 忽略：本地登录态无论如何都清掉
    }
    setToken(null);
    setMe(null);
    router.push("/login");
  };

  return (
    <header className="nav">
      <Link href="/" className="brand">
        Sun-life 本地生活
      </Link>
      <nav className="links">
        <Link href="/">首页</Link>
        <Link href="/feed">关注 Feed</Link>
        <Link href="/blog/edit">发布笔记</Link>
      </nav>
      <div className="user">
        {me ? (
          <>
            <span>你好，{me.nickName || `用户${me.id}`}</span>
            <button className="btn link" onClick={logout}>
              退出
            </button>
          </>
        ) : (
          <Link href="/login" className="btn link">
            登录
          </Link>
        )}
      </div>
    </header>
  );
}
