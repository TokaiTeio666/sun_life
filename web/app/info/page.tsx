"use client";

import { useCallback, useEffect, useRef, useState, type UIEvent } from "react";
import { useRouter } from "next/navigation";
import ElTabs, { ElTabPane } from "@/components/ElTabs";
import FootBar from "@/components/FootBar";
import LikeIcon from "@/components/LikeIcon";
import { api, errText, setToken } from "@/lib/api";
import { firstImage } from "@/lib/format";
import { message } from "@/lib/message";
import type { Blog, ScrollResult, UserDTO, UserInfo } from "@/lib/types";
import "@/styles/page-info.css";

interface FeedBlog extends Blog {
  /** 封面：images 的第一张 */
  img: string;
}

/**
 * 个人主页（对应旧静态页 info.html）：
 * 头像 / 昵称 / 杭州 / 编辑资料 / 退出登录 → 个人简介 → 标签页：笔记（GET /blog/of/me）、评价、
 * 粉丝(0)、关注(0)（GET /blog/of/follow 滚动游标分页，滚到顶重拉、滚到底续拉）。底部导航「我的」高亮。
 */
export default function InfoPage() {
  const router = useRouter();
  const [user, setUser] = useState<UserDTO | null>(null);
  const [info, setInfo] = useState<UserInfo>({});
  const [blogs, setBlogs] = useState<Blog[]>([]);
  const [blogs2, setBlogs2] = useState<FeedBlog[]>([]);
  const [activeName, setActiveName] = useState("1");

  const cursorRef = useRef({ lastId: Date.now() + 1, offset: 0 });
  const reachBottomRef = useRef(false);
  const loadingRef = useRef(false);

  const queryUserInfo = useCallback((userId: number) => {
    api<UserInfo | null>(`/user/info/${userId}`)
      .then((data) => {
        if (!data) return;
        setInfo(data);
        try {
          window.sessionStorage.setItem("userInfo", JSON.stringify(data));
        } catch {
          // ignore
        }
      })
      .catch((e) => message.error(errText(e)));
  }, []);

  const queryBlogs = useCallback(() => {
    api<Blog[]>("/blog/of/me")
      .then((data) => setBlogs(data ?? []))
      .catch((e) => message.error(errText(e)));
  }, []);

  useEffect(() => {
    api<UserDTO>("/user/me")
      .then((me) => {
        if (!me) return;
        setUser(me);
        queryUserInfo(me.id);
        queryBlogs();
      })
      .catch(() => {
        // 与旧页一致：拿不到登录用户就跳登录页（401 时 api() 已经清 token 并延时跳转，这里兜底其它错误）
        window.location.href = "/login";
      });
  }, [queryBlogs, queryUserInfo]);

  const queryBlogsOfFollow = useCallback((clear: boolean) => {
    if (!clear && loadingRef.current) return;
    if (clear) cursorRef.current = { lastId: Date.now() + 1, offset: 0 };
    const { lastId, offset } = cursorRef.current;
    loadingRef.current = true;
    api<ScrollResult | undefined>("/blog/of/follow", { params: { offset, lastId: lastId || Date.now() + 1 } })
      .then((data) => {
        if (!data) return;
        const list = data.list ?? [];
        const rows = list.map((b) => ({ ...b, img: firstImage(b.images) }));
        setBlogs2((prev) => (clear ? rows : prev.concat(rows)));
        cursorRef.current = { lastId: data.minTime, offset: data.offset };
      })
      .catch((e) => message.error(errText(e)))
      .finally(() => {
        loadingRef.current = false;
      });
  }, []);

  const onScroll = (e: UIEvent<HTMLDivElement>) => {
    const el = e.currentTarget;
    if (el.scrollTop === 0) {
      // 到顶部了，重新查一次
      queryBlogsOfFollow(true);
    } else if (el.scrollTop + el.offsetHeight + 1 > el.scrollHeight && !reachBottomRef.current) {
      reachBottomRef.current = true;
      queryBlogsOfFollow(false);
    } else {
      reachBottomRef.current = false;
    }
  };

  const onTabClick = (name: string) => {
    setActiveName(name);
    if (name === "4") queryBlogsOfFollow(true);
  };

  const addLike = (b: FeedBlog) => {
    api(`/blog/like/${b.id}`, { method: "PUT" })
      .then(() => api<Blog>(`/blog/${b.id}`))
      .then((fresh) => {
        if (!fresh) return;
        setBlogs2((prev) =>
          prev.map((x) => (x.id === b.id ? { ...x, liked: fresh.liked, isLike: fresh.isLike } : x)),
        );
      })
      .catch((e) => message.error(errText(e)));
  };

  const logout = () => {
    api("/user/logout", { method: "POST" })
      .then(() => {
        setToken(null);
        router.push("/");
      })
      .catch((e) => message.error(errText(e)));
  };

  return (
    <div className="pg-info">
      <div className="header">
        <div className="header-back-btn" onClick={() => router.back()}>
          <i className="el-icon-arrow-left" />
        </div>
        <div className="header-title">个人主页&nbsp;&nbsp;&nbsp;</div>
      </div>

      <div className="basic">
        <div className="basic-icon">
          {/* eslint-disable-next-line @next/next/no-img-element */}
          <img src={user?.icon || "/imgs/icons/default-icon.png"} alt="" />
        </div>
        <div className="basic-info">
          <div className="name">{user?.nickName}</div>
          <span>杭州</span>
          <div className="edit-btn" onClick={() => router.push("/info-edit")}>
            编辑资料
          </div>
        </div>
        <div className="logout-btn" onClick={logout}>
          退出登录
        </div>
      </div>

      <div className="introduce">
        {info.introduce ? (
          <span>{info.introduce}</span>
        ) : (
          <span>
            添加个人简介，让大家更好的认识你 <i className="el-icon-edit" />
          </span>
        )}
      </div>

      <div className="content">
        <ElTabs active={activeName} onTabClick={onTabClick}>
          <ElTabPane name="1" label="笔记">
            {blogs.map((b) => (
              <div className="blog-item" key={b.id}>
                <div className="blog-img">
                  {/* eslint-disable-next-line @next/next/no-img-element */}
                  <img src={firstImage(b.images)} alt="" />
                </div>
                <div className="blog-info">
                  <div className="blog-title">{b.title}</div>
                  <div className="blog-liked">
                    {/* eslint-disable-next-line @next/next/no-img-element */}
                    <img src="/imgs/thumbup.png" alt="" /> {b.liked}
                  </div>
                  <div className="blog-comments">
                    <i className="el-icon-chat-dot-round" /> {b.comments}
                  </div>
                </div>
              </div>
            ))}
          </ElTabPane>
          <ElTabPane name="2" label="评价">
            评价
          </ElTabPane>
          <ElTabPane name="3" label="粉丝(0)">
            粉丝(0)
          </ElTabPane>
          <ElTabPane name="4" label="关注(0)">
            <div className="blog-list" onScroll={onScroll}>
              {blogs2.map((b) => (
                <div className="blog-box" key={b.id}>
                  <div className="blog-img2" onClick={() => router.push(`/blog/${b.id}`)}>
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
          </ElTabPane>
        </ElTabs>
      </div>

      <FootBar activeBtn={4} />
    </div>
  );
}
