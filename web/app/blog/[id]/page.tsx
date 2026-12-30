"use client";

import Link from "next/link";
import { useParams } from "next/navigation";
import { useCallback, useEffect, useState } from "react";
import { ApiError, api, formatLocalTime, getToken } from "@/lib/api";
import type { Blog } from "@/lib/types";

/** 笔记详情：GET /blog/{id}（需登录），点赞 PUT /blog/like/{id}（原子切换） */
export default function BlogPage() {
  const params = useParams<{ id: string }>();
  const raw = params?.id;
  const id = Array.isArray(raw) ? raw[0] : (raw ?? "");

  const [blog, setBlog] = useState<Blog | null>(null);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);
  const [needLogin, setNeedLogin] = useState(false);
  const [liking, setLiking] = useState(false);

  const load = useCallback(async () => {
    if (!id) return;
    if (!getToken()) {
      setNeedLogin(true);
      setLoading(false);
      return;
    }
    setLoading(true);
    setError("");
    try {
      const res = await api<Blog>(`/blog/${id}`);
      if (!res.success || !res.data) {
        setError(res.errorMsg ?? "笔记不存在");
        setBlog(null);
        return;
      }
      setBlog(res.data);
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) setNeedLogin(true);
      else setError(e instanceof ApiError ? e.message : "加载失败，请稍后重试");
    } finally {
      setLoading(false);
    }
  }, [id]);

  useEffect(() => {
    void load();
  }, [load]);

  const toggleLike = async () => {
    if (!blog || liking) return;
    setLiking(true);
    try {
      const res = await api(`/blog/like/${blog.id}`, { method: "PUT" });
      if (!res.success) {
        setError(res.errorMsg ?? "点赞失败");
        return;
      }
      // 点赞数在 Redis 里原子切换、异步回写 DB，重新拉一次详情拿最新状态
      const fresh = await api<Blog>(`/blog/${blog.id}`);
      if (fresh.success && fresh.data) setBlog(fresh.data);
    } catch (e) {
      setError(e instanceof ApiError ? e.message : "点赞失败，请稍后重试");
    } finally {
      setLiking(false);
    }
  };

  if (needLogin) {
    return (
      <div className="card">
        请先 <Link href="/login" style={{ color: "#2563eb" }}>登录</Link> 后查看笔记。
      </div>
    );
  }
  if (loading) return <div className="muted">加载中…</div>;
  if (error) return <div className="error">{error}</div>;
  if (!blog) return <div className="muted">笔记不存在</div>;

  const images = (blog.images ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);

  return (
    <div className="card">
      <h2 style={{ marginTop: 0 }}>{blog.title}</h2>
      <div className="muted small">
        {blog.name ?? `用户 ${blog.userId}`} · {formatLocalTime(blog.createTime)}
        {blog.shopId ? (
          <>
            {" · "}
            <Link href={`/shop/${blog.shopId}`} style={{ color: "#2563eb" }}>
              查看店铺
            </Link>
          </>
        ) : null}
      </div>
      <div className="row gap">
        <button className="btn" onClick={toggleLike} disabled={liking}>
          {blog.isLike ? "取消点赞" : "点赞"}（{blog.liked}）
        </button>
      </div>
      {images.map((src) => (
        // eslint-disable-next-line @next/next/no-img-element
        <img key={src} className="cover" src={src} alt={blog.title} style={{ marginTop: 12 }} />
      ))}
      {blog.content ? <p style={{ whiteSpace: "pre-wrap" }}>{blog.content}</p> : null}
    </div>
  );
}
