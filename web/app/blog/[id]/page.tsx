"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { useParams, useRouter } from "next/navigation";
import ElRate from "@/components/ElRate";
import LikeIcon from "@/components/LikeIcon";
import { api } from "@/lib/api";
import { firstImage, formatBlogDate, splitImages } from "@/lib/format";
import { message } from "@/lib/message";
import type { Blog, Shop, UserDTO } from "@/lib/types";
import "@/styles/page-blog-detail.css";

interface ShopBrief {
  name?: string;
  image?: string;
  score?: number;
  avgPrice?: number;
}

const SENSITIVITY = 60;
const RESISTANCE = 0.3;

/**
 * 笔记详情（对应旧静态页 blog-detail.html?id=）：
 * 顶部返回栏 → 图片轮播（可左右滑动）→ 作者行（关注 / 取消关注）→ 正文（HTML）→ 关联店铺卡片
 * → 点赞头像与人数 → 网友评价（静态示例）→ 底部点赞栏。
 * 接口：GET /blog/{id}（需登录）、GET /shop/{shopId}、GET /blog/likes/{id}、GET /user/me、
 *       GET /follow/or/not/{userId}、PUT /follow/{userId}/{bool}、PUT /blog/like/{id}。
 */
export default function BlogDetailPage() {
  const params = useParams<{ id: string }>();
  const router = useRouter();
  const rawId = params?.id;
  const id = Array.isArray(rawId) ? rawId[0] : (rawId ?? "");

  const [blog, setBlog] = useState<Blog | null>(null);
  const [images, setImages] = useState<string[]>([]);
  const [shop, setShop] = useState<ShopBrief>({});
  const [likes, setLikes] = useState<UserDTO[]>([]);
  const [user, setUser] = useState<UserDTO | null>(null);
  const [followed, setFollowed] = useState(false);

  // 图片轮播
  const boxRef = useRef<HTMLDivElement | null>(null);
  const [boxWidth, setBoxWidth] = useState(0);
  const [active, setActive] = useState(0);
  const touch = useRef({ startX: 0, startY: 0, dx: 0, moving: false });
  const [dragX, setDragX] = useState(0);
  const [dragging, setDragging] = useState(false);

  const queryShop = useCallback((shopId: number) => {
    api<Shop>(`/shop/${shopId}`)
      .then((data) => {
        if (data) setShop({ name: data.name, image: firstImage(data.images), score: data.score, avgPrice: data.avgPrice });
      })
      .catch((e) => message.error(e instanceof Error ? e.message : e));
  }, []);

  const queryLikes = useCallback((blogId: number) => {
    api<UserDTO[]>(`/blog/likes/${blogId}`)
      .then((data) => setLikes(data ?? []))
      .catch((e) => message.error(e instanceof Error ? e.message : e));
  }, []);

  useEffect(() => {
    if (!id) return;
    let alive = true;
    api<Blog>(`/blog/${id}`)
      .then((data) => {
        if (!alive || !data) return;
        setBlog(data);
        setImages(splitImages(data.images));
        queryShop(data.shopId);
        queryLikes(data.id);
        api<UserDTO>("/user/me")
          .then((me) => {
            if (!alive) return;
            setUser(me ?? null);
            if (me && me.id !== data.userId) {
              api<boolean>(`/follow/or/not/${data.userId}`)
                .then((f) => {
                  if (alive) setFollowed(!!f);
                })
                .catch(() => {});
            }
          })
          .catch(() => {});
      })
      .catch((e) => message.error(e instanceof Error ? e.message : e));
    return () => {
      alive = false;
    };
  }, [id, queryLikes, queryShop]);

  // 轮播容器宽度（对应旧页 init 时读取 offsetWidth）
  useEffect(() => {
    const measure = () => {
      if (boxRef.current) setBoxWidth(boxRef.current.offsetWidth || document.documentElement.offsetWidth);
    };
    measure();
    window.addEventListener("resize", measure);
    return () => window.removeEventListener("resize", measure);
  }, [images.length]);

  // 图片轮播触摸手势：与旧页一致，直接在 .blog-info-box 上挂非 passive 的原生监听，
  // touchmove / touchend 里 preventDefault + stopPropagation（React 在根容器上注册的 touch 监听是 passive 的，
  // 拦不住浏览器的滚动接管）；并处理 touchcancel：与 touchend 一样复位，避免图片停在半拖位置。
  useEffect(() => {
    const box = boxRef.current;
    if (!box) return;
    const onStart = (e: TouchEvent) => {
      touch.current.startX = e.changedTouches[0].pageX;
      touch.current.startY = e.changedTouches[0].pageY;
      touch.current.moving = false;
      touch.current.dx = 0;
      setDragging(true);
      setDragX(0);
    };
    const onMove = (e: TouchEvent) => {
      e.preventDefault();
      e.stopPropagation();
      const dx = e.changedTouches[0].pageX - touch.current.startX;
      const dy = e.changedTouches[0].pageY - touch.current.startY;
      if (Math.abs(dx) > Math.abs(dy)) {
        touch.current.moving = true;
        let moved = dx;
        // 首张向右 / 末张向左拖时加阻力（拉弹簧效果）
        if ((active === 0 && moved > 0) || (active === images.length - 1 && moved < 0)) {
          moved = moved * RESISTANCE;
        }
        touch.current.dx = moved;
        setDragX(moved);
      }
    };
    const onEnd = (e: TouchEvent) => {
      if (touch.current.moving) {
        e.preventDefault();
        e.stopPropagation();
        const dx = touch.current.dx;
        if (Math.abs(dx) > SENSITIVITY) {
          // 与旧页 go() 一致：下标夹紧在 [0, images.length - 1]
          if (dx < 0) setActive((a) => Math.max(0, Math.min(images.length - 1, a + 1)));
          else setActive((a) => Math.max(0, Math.min(images.length - 1, a - 1)));
        }
      }
      touch.current.moving = false;
      touch.current.dx = 0;
      setDragX(0);
      setDragging(false);
    };
    box.addEventListener("touchstart", onStart, { passive: true });
    box.addEventListener("touchmove", onMove, { passive: false });
    box.addEventListener("touchend", onEnd, { passive: false });
    box.addEventListener("touchcancel", onEnd, { passive: false });
    return () => {
      box.removeEventListener("touchstart", onStart);
      box.removeEventListener("touchmove", onMove);
      box.removeEventListener("touchend", onEnd);
      box.removeEventListener("touchcancel", onEnd);
    };
  }, [active, images.length]);

  const toOtherInfo = () => {
    if (!blog) return;
    if (user && user.id === blog.userId) router.push("/info");
    else router.push(`/other-info?id=${blog.userId}`);
  };

  const follow = () => {
    if (!blog) return;
    api(`/follow/${blog.userId}/${!followed}`, { method: "PUT" })
      .then(() => {
        message.success(followed ? "已取消关注" : "已关注");
        setFollowed((f) => !f);
      })
      .catch((e) => message.error(e instanceof Error ? e.message : e));
  };

  const addLike = () => {
    if (!blog) return;
    api(`/blog/like/${blog.id}`, { method: "PUT" })
      .then(() => api<Blog>(`/blog/${blog.id}`))
      .then((fresh) => {
        if (!fresh) return;
        setBlog(fresh);
        setImages(splitImages(fresh.images));
        queryLikes(fresh.id);
      })
      .catch((e) => message.error(e instanceof Error ? e.message : e));
  };

  return (
    <div className="pg-blog-detail">
      <div className="header">
        <div className="header-back-btn" onClick={() => router.back()}>
          <i className="el-icon-arrow-left" />
        </div>
        <div className="header-title" />
        <div className="header-share">...</div>
      </div>

      <div style={{ height: "85%", overflowY: "scroll", overflowX: "hidden" }}>
        <div
          className="blog-info-box"
          ref={boxRef}
        >
          {images.map((img, i) => (
            <div
              className="swiper-item"
              key={`${img}-${i}`}
              style={{
                transform: `translate3d(${(i - active) * boxWidth + dragX}px, 0, 0)`,
                transition: dragging ? "none" : "300ms",
              }}
            >
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={img} alt="" style={{ width: "100%" }} height="100%" />
            </div>
          ))}
        </div>

        <div className="basic">
          <div className="basic-icon" onClick={toOtherInfo}>
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img src={blog?.icon || "/imgs/icons/default-icon.png"} alt="" />
          </div>
          <div className="basic-info">
            <div className="name">{blog?.name}</div>
            <span className="time">{formatBlogDate(blog?.createTime)}</span>
          </div>
          <div style={{ width: "20%" }}>
            {!user || user.id !== blog?.userId ? (
              <div className="logout-btn" onClick={follow}>
                {followed ? "取消关注" : "关注"}
              </div>
            ) : null}
          </div>
        </div>

        <div className="blog-text" dangerouslySetInnerHTML={{ __html: blog?.content ?? "" }} />

        <div className="shop-basic">
          <div className="shop-icon">
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img src={shop.image} alt="" />
          </div>
          <div style={{ width: "80%" }}>
            <div className="name">{shop.name}</div>
            <div>
              <ElRate value={(shop.score ?? 0) / 10} />
            </div>
            <div className="shop-avg">￥{shop.avgPrice}/人</div>
          </div>
        </div>

        <div className="zan-box">
          <div>
            <LikeIcon size={20} fill={blog?.isLike ? "#ff6633" : "#82848a"} />
          </div>
          <div className="zan-list">
            {likes.map((u) => (
              <div className="user-icon-mini" key={u.id}>
                {/* eslint-disable-next-line @next/next/no-img-element */}
                <img src={u.icon || "/imgs/icons/default-icon.png"} alt="" />
              </div>
            ))}
            <div style={{ marginLeft: 10, textAlign: "center", lineHeight: "24px" }}>{blog?.liked ?? 0}人点赞</div>
          </div>
        </div>

        <div className="blog-divider" />
        <div className="blog-comments">
          <div className="comments-head">
            <div>
              网友评价 <span>（119）</span>
            </div>
            <div>
              <i className="el-icon-arrow-right" />
            </div>
          </div>
          <div className="comment-list">
            {[1, 2, 3].map((i) => (
              <div className="comment-box" key={i}>
                <div className="comment-icon">
                  {/* eslint-disable-next-line @next/next/no-img-element */}
                  <img
                    src="https://p0.meituan.net/userheadpicbackend/57e44d6eba01aad0d8d711788f30a126549507.jpg%4048w_48h_1e_1c_1l%7Cwatermark%3D0"
                    alt=""
                  />
                </div>
                <div className="comment-info">
                  <div className="comment-user">
                    叶小乙 <span>Lv5</span>
                  </div>
                  <div style={{ display: "flex" }}>
                    打分
                    <ElRate value={4.5} disabled />
                  </div>
                  <div style={{ padding: "5px 0", fontSize: 14 }}>
                    某平台上买的券，价格可以当工作餐吃，虽然价格便宜，但是这家店一点都没有...
                  </div>
                  <div className="comment-images">
                    {/* eslint-disable-next-line @next/next/no-img-element */}
                    <img
                      src="https://qcloud.dpfile.com/pc/6T7MfXzx7USPIkSy7jzm40qZSmlHUF2jd-FZUL6WpjE9byagjLlrseWxnl1LcbuSGybIjx5eX6WNgCPvcASYAw.jpg"
                      alt=""
                    />
                    {/* eslint-disable-next-line @next/next/no-img-element */}
                    <img
                      src="https://qcloud.dpfile.com/pc/sZ5q-zgglv4VXEWU71xCFjnLM_jUHq-ylq0GKivtrz3JksWQ1f7oBWZsxm1DWgcaGybIjx5eX6WNgCPvcASYAw.jpg"
                      alt=""
                    />
                    {/* eslint-disable-next-line @next/next/no-img-element */}
                    <img
                      src="https://qcloud.dpfile.com/pc/xZy6W4NwuRFchlOi43DVLPFsx7KWWvPqifE1JTe_jreqdsBYA9CFkeSm2ZlF0OVmGybIjx5eX6WNgCPvcASYAw.jpg"
                      alt=""
                    />
                    {/* eslint-disable-next-line @next/next/no-img-element */}
                    <img
                      src="https://qcloud.dpfile.com/pc/xZy6W4NwuRFchlOi43DVLPFsx7KWWvPqifE1JTe_jreqdsBYA9CFkeSm2ZlF0OVmGybIjx5eX6WNgCPvcASYAw.jpg"
                      alt=""
                    />
                  </div>
                  <div>浏览641 &nbsp;&nbsp;&nbsp;&nbsp;评论5</div>
                </div>
              </div>
            ))}
            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                padding: "15px 0",
                borderTop: "1px solid #f1f1f1",
                marginTop: 10,
              }}
            >
              <div>查看全部119条评价</div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
        </div>
        <div className="blog-divider" />
      </div>

      <div className="foot">
        <div className="foot-box">
          <div className="foot-view" onClick={addLike}>
            <LikeIcon size={26} fill={blog?.isLike ? "#ff6633" : "#82848a"} />
            <span className={blog?.isLike ? "liked" : undefined}>{blog?.liked ?? 0}</span>
          </div>
        </div>
        <div style={{ width: "40%" }} />
        <div className="foot-box">
          <div className="foot-view">
            <i className="el-icon-chat-square" />
          </div>
        </div>
      </div>
    </div>
  );
}
