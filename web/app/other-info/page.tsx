"use client";

import { Suspense, useCallback, useEffect, useState } from "react";
import { useRouter, useSearchParams } from "next/navigation";
import ElTabs, { ElTabPane } from "@/components/ElTabs";
import FootBar from "@/components/FootBar";
import { api, errText } from "@/lib/api";
import { firstImage } from "@/lib/format";
import { message } from "@/lib/message";
import type { Blog, UserDTO, UserInfo } from "@/lib/types";
import "@/styles/page-info.css";

/**
 * 他人主页（对应旧静态页 other-info.html?id=）：
 * 头像 / 昵称 / 关注按钮 → 简介 → 标签页：笔记（GET /blog/of/user?id=）、共同关注（GET /follow/common/{id}）。
 * 关注状态 GET /follow/or/not/{id}，关注 / 取消关注 PUT /follow/{id}/{bool}。
 */
function OtherInfoInner() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const id = searchParams.get("id") ?? "";

  const [user, setUser] = useState<UserDTO | null>(null);
  const [info, setInfo] = useState<UserInfo>({});
  const [blogs, setBlogs] = useState<Blog[]>([]);
  const [followed, setFollowed] = useState(false);
  const [commonFollows, setCommonFollows] = useState<UserDTO[]>([]);
  const [activeName, setActiveName] = useState("1");

  const queryCommonFollow = useCallback(
    (userId: string) => {
      api<UserDTO[]>(`/follow/common/${userId}`)
        .then((data) => {
          // 同一路由切换 ?id= 时，丢弃上一个用户的在途响应
          if (userId !== id) return;
          setCommonFollows(data ?? []);
        })
        .catch((e) => {
          if (userId === id) message.error(errText(e));
        });
    },
    [id],
  );

  useEffect(() => {
    if (!id) return;
    let alive = true;
    // 同一路由内切换 ?id= 时组件不会重建：先清掉上一个用户的状态（旧页是整页跳转）
    setUser(null);
    setInfo({});
    setBlogs([]);
    setFollowed(false);
    setActiveName("1");
    setCommonFollows([]);
    api<UserDTO>(`/user/${id}`)
      .then((data) => {
        if (!alive) return;
        setUser(data ?? null);
        api<UserInfo | null>(`/user/info/${id}`)
          .then((d) => {
            if (!alive || !d) return;
            setInfo(d);
            try {
              window.sessionStorage.setItem("userInfo", JSON.stringify(d));
            } catch {
              // ignore
            }
          })
          .catch((e) => message.error(errText(e)));
        api<Blog[]>("/blog/of/user", { params: { id, current: 1 } })
          .then((list) => {
            if (alive) setBlogs(list ?? []);
          })
          .catch((e) => message.error(errText(e)));
        api<boolean>(`/follow/or/not/${id}`)
          .then((f) => {
            if (alive) setFollowed(!!f);
          })
          .catch((e) => message.error(errText(e)));
      })
      .catch(() => {
        // 与旧页一致：查不到用户时不弹错（旧页 catch(console.log)）
      });
    // 登录用户（旧页 queryLoginUser 只保存到 loginUser，页面未使用；这里仍请求一次以与旧页接口调用一致）
    api<UserDTO>("/user/me").catch(() => {});
    return () => {
      alive = false;
    };
  }, [id]);

  const follow = () => {
    if (!id) return;
    api(`/follow/${id}/${!followed}`, { method: "PUT" })
      .then(() => {
        message.success(followed ? "已取消关注" : "已关注");
        setFollowed((f) => !f);
      })
      .catch((e) => message.error(errText(e)));
  };

  const onTabClick = (name: string) => {
    setActiveName(name);
    if (name === "2" && id) queryCommonFollow(id);
  };

  return (
    <div className="pg-info">
      <div className="header">
        <div className="header-back-btn" onClick={() => router.back()}>
          <i className="el-icon-arrow-left" />
        </div>
        <div className="header-title">&nbsp;&nbsp;&nbsp;</div>
      </div>

      <div className="basic">
        <div className="basic-icon">
          {/* eslint-disable-next-line @next/next/no-img-element */}
          <img src={user?.icon || "/imgs/icons/default-icon.png"} alt="" />
        </div>
        <div className="basic-info">
          <div className="name">{user?.nickName}</div>
          <span>杭州</span>
        </div>
        <div className="logout-btn" onClick={follow} style={{ textAlign: "center" }}>
          {followed ? "取消关注" : "关注"}
        </div>
      </div>

      <div className="introduce">{info.introduce ? <span>{info.introduce}</span> : <span>这个人很懒，什么都没有留下</span>}</div>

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
                  <div className="blog-title" dangerouslySetInnerHTML={{ __html: b.title }} />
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
          <ElTabPane name="2" label="共同关注">
            <div>你们都关注了：</div>
            {commonFollows.map((u) => (
              <div className="follow-info" key={u.id}>
                <div className="follow-info-icon" onClick={() => router.push(`/other-info?id=${u.id}`)}>
                  {/* eslint-disable-next-line @next/next/no-img-element */}
                  <img src={u.icon || "/imgs/icons/default-icon.png"} alt="" />
                </div>
                <div className="follow-info-name">
                  <div className="name">{u.nickName}</div>
                </div>
                <div className="follow-info-btn" onClick={() => router.push(`/other-info?id=${u.id}`)}>
                  去主页看看
                </div>
              </div>
            ))}
          </ElTabPane>
        </ElTabs>
      </div>

      <FootBar activeBtn={0} />
    </div>
  );
}

export default function OtherInfoPage() {
  return (
    <Suspense fallback={null}>
      <OtherInfoInner />
    </Suspense>
  );
}
