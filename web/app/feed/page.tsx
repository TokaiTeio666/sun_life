"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import { ApiError, api, formatLocalTime, getToken } from "@/lib/api";
import type { Blog, ScrollResult } from "@/lib/types";
import { firstImage } from "@/lib/types";

type Tab = "follow" | "mine";

function BlogCard({ b }: { b: Blog }) {
  const img = firstImage(b.images);
  return (
    <Link href={`/blog/${b.id}`} className="card shop-card">
      {img ? (
        // eslint-disable-next-line @next/next/no-img-element
        <img className="thumb" src={img} alt={b.title} />
      ) : null}
      <div className="info">
        <div>
          <strong>{b.title}</strong>
        </div>
        <div className="muted small">
          {b.name ?? `用户 ${b.userId}`}
          {b.createTime ? ` · ${formatLocalTime(b.createTime)}` : ""}
        </div>
        <div className="muted small">
          赞 {b.liked}
          {b.comments !== undefined ? ` · 评论 ${b.comments}` : ""}
          {b.isLike ? " · 已赞" : ""}
        </div>
      </div>
    </Link>
  );
}

/**
 * 关注 Feed + 我的笔记（均需登录）。
 * - 关注流：GET /blog/of/follow?lastId=&offset= 滚动分页（推拉结合：普通作者进收件箱，大 V 读时合并发件箱），
 *   首屏 lastId=当前毫秒、offset=0，之后用上一页返回的 minTime / offset 作为游标；同一毫秒多条时靠 offset 续读；
 * - 我的笔记：GET /blog/of/me?current= 按页码分页。
 */
export default function FeedPage() {
  const [tab, setTab] = useState<Tab>("follow");
  const [needLogin, setNeedLogin] = useState(false);
  const [error, setError] = useState("");

  const [followList, setFollowList] = useState<Blog[]>([]);
  const [cursor, setCursor] = useState<{ lastId: number; offset: number } | null>(null);
  const [followDone, setFollowDone] = useState(false);
  const [followLoading, setFollowLoading] = useState(false);
  const followLoaded = useRef(false);

  const [mine, setMine] = useState<Blog[]>([]);
  const [minePage, setMinePage] = useState(1);
  const [mineDone, setMineDone] = useState(false);
  const [mineLoading, setMineLoading] = useState(false);
  const mineLoaded = useRef(false);

  const loadFollow = useCallback(async (lastId: number, offset: number, append: boolean) => {
    setFollowLoading(true);
    setError("");
    try {
      const res = await api<ScrollResult>(`/blog/of/follow?lastId=${lastId}&offset=${offset}`);
      if (!res.success) {
        setError(res.errorMsg ?? "加载关注流失败");
        return;
      }
      // 没有更多数据时后端返回 OKEmpty（data 为空）
      const page = res.data;
      const list = page?.list ?? [];
      setFollowList((prev) => (append ? [...prev, ...list] : list));
      if (list.length === 0 || !page) {
        setFollowDone(true);
        setCursor(null);
        return;
      }
      setCursor({ lastId: page.minTime, offset: page.offset });
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) {
        setNeedLogin(true);
        return;
      }
      setError(e instanceof ApiError ? e.message : "加载失败，请稍后重试");
    } finally {
      setFollowLoading(false);
    }
  }, []);

  const loadMine = useCallback(async (page: number) => {
    setMineLoading(true);
    setError("");
    try {
      const res = await api<Blog[]>(`/blog/of/me?current=${page}`);
      if (!res.success) {
        setError(res.errorMsg ?? "加载我的笔记失败");
        return;
      }
      const list = res.data ?? [];
      setMine((prev) => (page === 1 ? list : [...prev, ...list]));
      setMinePage(page);
      if (list.length === 0) setMineDone(true);
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) {
        setNeedLogin(true);
        return;
      }
      setError(e instanceof ApiError ? e.message : "加载失败，请稍后重试");
    } finally {
      setMineLoading(false);
    }
  }, []);

  useEffect(() => {
    if (!getToken()) {
      setNeedLogin(true);
      return;
    }
    if (!followLoaded.current) {
      followLoaded.current = true;
      void loadFollow(Date.now(), 0, false);
    }
  }, [loadFollow]);

  const switchTab = (next: Tab) => {
    setTab(next);
    if (next === "mine" && !mineLoaded.current) {
      mineLoaded.current = true;
      void loadMine(1);
    }
  };

  const loadMoreFollow = () => {
    if (!cursor || followLoading) return;
    void loadFollow(cursor.lastId, cursor.offset, true);
  };

  const loadMoreMine = () => {
    if (mineLoading || mineDone) return;
    void loadMine(minePage + 1);
  };

  if (needLogin) {
    return (
      <div className="card">
        请先{" "}
        <Link href="/login" style={{ color: "#2563eb" }}>
          登录
        </Link>{" "}
        后查看 Feed。
      </div>
    );
  }

  return (
    <div>
      <div className="tabs">
        <button className={`tab${tab === "follow" ? " active" : ""}`} onClick={() => switchTab("follow")}>
          关注动态
        </button>
        <button className={`tab${tab === "mine" ? " active" : ""}`} onClick={() => switchTab("mine")}>
          我的笔记
        </button>
      </div>

      {error ? <div className="error">{error}</div> : null}

      {tab === "follow" ? (
        <>
          {followList.map((b) => (
            <BlogCard key={b.id} b={b} />
          ))}
          {!followLoading && followList.length === 0 && !error ? (
            <div className="muted">关注的人还没有发布笔记，去首页逛逛或先关注几位作者吧</div>
          ) : null}
          {followLoading ? <div className="muted small">加载中…</div> : null}
          {cursor && !followLoading ? (
            <div style={{ textAlign: "center", margin: "12px 0" }}>
              <button className="btn" onClick={loadMoreFollow}>
                加载更多
              </button>
            </div>
          ) : null}
          {followDone && followList.length > 0 ? <div className="muted small" style={{ textAlign: "center" }}>没有更多了</div> : null}
        </>
      ) : (
        <>
          {mine.map((b) => (
            <BlogCard key={b.id} b={b} />
          ))}
          {!mineLoading && mine.length === 0 && !error ? <div className="muted">还没有发布过笔记</div> : null}
          {mineLoading ? <div className="muted small">加载中…</div> : null}
          {!mineDone && mine.length > 0 && !mineLoading ? (
            <div style={{ textAlign: "center", margin: "12px 0" }}>
              <button className="btn" onClick={loadMoreMine}>
                加载更多
              </button>
            </div>
          ) : null}
          {mineDone && mine.length > 0 ? <div className="muted small" style={{ textAlign: "center" }}>没有更多了</div> : null}
        </>
      )}
    </div>
  );
}
