"use client";

import { useCallback, useEffect, useRef, useState, type UIEvent } from "react";
import { useRouter } from "next/navigation";
import FootBar from "@/components/FootBar";
import LikeIcon from "@/components/LikeIcon";
import { api } from "@/lib/api";
import { firstImage, typeIconSrc } from "@/lib/format";
import { message } from "@/lib/message";
import type { Blog, ShopType } from "@/lib/types";
import "@/styles/page-index.css";

interface HotBlog extends Blog {
  /** 列表封面：images 的第一张 */
  img: string;
}

/**
 * 首页（对应旧静态页 index.html）：
 * 顶部搜索栏 → 商铺类型宫格（/shop-type/list）→ 热门探店笔记两列瀑布（/blog/hot 分页，滚动到底加载下一页）→ 底部导航。
 */
export default function IndexPage() {
  const router = useRouter();
  const [types, setTypes] = useState<ShopType[]>([]);
  const [blogs, setBlogs] = useState<HotBlog[]>([]);

  const currentRef = useRef(1);
  const loadingRef = useRef(false);
  const reachBottomRef = useRef(false);
  const noMoreRef = useRef(false);

  const queryHotBlogs = useCallback(() => {
    if (loadingRef.current || noMoreRef.current) return;
    loadingRef.current = true;
    api<Blog[]>("/blog/hot", { params: { current: currentRef.current } })
      .then((list) => {
        const rows = (list ?? []).map((b) => ({ ...b, img: firstImage(b.images) }));
        if (rows.length === 0) noMoreRef.current = true;
        setBlogs((prev) => prev.concat(rows));
      })
      .catch((e) => message.error(e instanceof Error ? e.message : e))
      .finally(() => {
        loadingRef.current = false;
      });
  }, []);

  useEffect(() => {
    api<ShopType[]>("/shop-type/list")
      .then((data) => setTypes(data ?? []))
      .catch((e) => message.error(e instanceof Error ? e.message : e));
    queryHotBlogs();
  }, [queryHotBlogs]);

  const onScroll = (e: UIEvent<HTMLDivElement>) => {
    const el = e.currentTarget;
    const atBottom = el.scrollTop + el.offsetHeight + 1 >= el.scrollHeight;
    if (atBottom && !reachBottomRef.current) {
      reachBottomRef.current = true;
      // 只有在真正会发请求时才推进页码，避免上一页在途时把 current 加空、永久跳页
      if (!loadingRef.current && !noMoreRef.current) {
        currentRef.current += 1;
        queryHotBlogs();
      }
    } else if (!atBottom) {
      reachBottomRef.current = false;
    }
  };

  const addLike = (b: HotBlog) => {
    api(`/blog/like/${b.id}`, { method: "PUT" })
      .then(() => api<Blog>(`/blog/${b.id}`))
      .then((fresh) => {
        setBlogs((prev) =>
          prev.map((x) => (x.id === b.id ? { ...x, liked: fresh.liked, isLike: fresh.isLike } : x)),
        );
      })
      .catch((e) => message.error(e instanceof Error ? e.message : e));
  };

  const toShopList = (t: ShopType) => {
    router.push(`/shop-list?type=${t.id}&name=${encodeURIComponent(t.name ?? "")}`);
  };

  return (
    <div className="pg-index">
      <div className="search-bar">
        <div className="city-btn">
          杭州 <i className="el-icon-arrow-down" />
        </div>
        <div className="search-input">
          <div className="el-input el-input--mini el-input--prefix">
            <input type="text" autoComplete="off" placeholder="请输入商户名、地点" className="el-input__inner" />
            <span className="el-input__prefix">
              <i className="el-input__icon el-icon-search" />
            </span>
          </div>
        </div>
        <div className="header-icon" onClick={() => router.push("/info")}>
          <i className="el-icon-user" />
        </div>
      </div>

      <div className="type-list">
        {types.map((t) => (
          <div className="type-box" key={t.id} onClick={() => toShopList(t)}>
            <div className="type-view">
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={typeIconSrc(t.icon)} alt="" />
            </div>
            <div className="type-text">{t.name}</div>
          </div>
        ))}
      </div>

      <div className="blog-list" onScroll={onScroll}>
        {blogs.map((b) => (
          <div className="blog-box" key={b.id}>
            <div className="blog-img" onClick={() => router.push(`/blog/${b.id}`)}>
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={b.img} alt="" />
            </div>
            <div className="blog-title">{b.title}</div>
            <div className="blog-foot">
              <div className="blog-user-icon">
                {/* eslint-disable-next-line @next/next/no-img-element */}
                <img src={b.icon || "/imgs/icons/default-icon.png"} alt="" />
              </div>
              <div className="blog-user-name">{b.name}</div>
              <div className="blog-liked" onClick={() => addLike(b)}>
                <LikeIcon size={14} fill={b.isLike ? "#ff6633" : "#82848a"} />
                {b.liked}
              </div>
            </div>
          </div>
        ))}
      </div>

      <FootBar activeBtn={1} />
    </div>
  );
}
