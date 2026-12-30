"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useState, type FormEvent } from "react";
import { ApiError, api, getToken } from "@/lib/api";

/** 发布探店笔记：POST /blog（需登录），body {shopId, title, images, content}；images 为逗号分隔的 URL */
export default function BlogEditPage() {
  const router = useRouter();
  const [shopId, setShopId] = useState("");
  const [title, setTitle] = useState("");
  const [images, setImages] = useState("");
  const [content, setContent] = useState("");
  const [message, setMessage] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [needLogin, setNeedLogin] = useState(false);

  useEffect(() => {
    if (!getToken()) {
      setNeedLogin(true);
      return;
    }
    // 从店铺详情页「写探店笔记」跳过来时带 ?shopId=，避免用 useSearchParams 触发 Suspense 要求
    const q = new URLSearchParams(window.location.search).get("shopId");
    if (q) setShopId(q);
  }, []);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    if (submitting) return;
    const sid = Number(shopId);
    if (!Number.isFinite(sid) || sid <= 0) {
      setMessage("请填写正确的店铺 id");
      return;
    }
    if (!title.trim()) {
      setMessage("请填写标题");
      return;
    }
    setSubmitting(true);
    setMessage("");
    try {
      const res = await api<number>("/blog", {
        method: "POST",
        body: { shopId: sid, title: title.trim(), images: images.trim(), content },
      });
      if (!res.success || !res.data) {
        setMessage(res.errorMsg ?? "发布失败");
        return;
      }
      router.push(`/blog/${res.data}`);
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) {
        setNeedLogin(true);
        return;
      }
      setMessage(e instanceof ApiError ? e.message : "发布失败，请稍后重试");
    } finally {
      setSubmitting(false);
    }
  };

  if (needLogin) {
    return (
      <div className="card">
        请先 <Link href="/login" style={{ color: "#2563eb" }}>登录</Link> 后发布笔记。
      </div>
    );
  }

  return (
    <div className="card">
      <h2 style={{ marginTop: 0 }}>发布探店笔记</h2>
      <form onSubmit={submit}>
        <div className="field">
          <label htmlFor="shopId">店铺 id</label>
          <input id="shopId" value={shopId} onChange={(e) => setShopId(e.target.value)} inputMode="numeric" placeholder="例如 1" />
        </div>
        <div className="field">
          <label htmlFor="title">标题</label>
          <input id="title" value={title} onChange={(e) => setTitle(e.target.value)} placeholder="一句话推荐这家店" />
        </div>
        <div className="field">
          <label htmlFor="images">图片 URL（多张用英文逗号分隔）</label>
          <input id="images" value={images} onChange={(e) => setImages(e.target.value)} placeholder="https://example.com/a.jpg,https://example.com/b.jpg" />
        </div>
        <div className="field">
          <label htmlFor="content">正文</label>
          <textarea id="content" value={content} onChange={(e) => setContent(e.target.value)} placeholder="说说这家店怎么样…" />
        </div>
        <button className="btn primary" type="submit" disabled={submitting}>
          {submitting ? "发布中…" : "发布"}
        </button>
        {message ? <div className="message" style={{ marginTop: 8 }}>{message}</div> : null}
      </form>
    </div>
  );
}
