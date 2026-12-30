"use client";

import { useEffect, useState } from "react";
import { useRouter } from "next/navigation";
import FootBar from "@/components/FootBar";
import { api, errText } from "@/lib/api";
import { message } from "@/lib/message";
import type { UserDTO, UserInfo } from "@/lib/types";
import "@/styles/page-info.css";

/**
 * 资料编辑（对应旧静态页 info-edit.html）：
 * 头像 / 昵称 / 个人介绍 / 性别 / 城市 / 生日 / 我的积分 / 会员等级（旧页为展示页，无保存接口）；
 * 用户信息来自 GET /user/me，详情取自 sessionStorage 的 userInfo（在个人主页 / 他人主页写入）。
 */
export default function InfoEditPage() {
  const router = useRouter();
  const [user, setUser] = useState<UserDTO | null>(null);
  const [info, setInfo] = useState<UserInfo>({});

  useEffect(() => {
    api<UserDTO>("/user/me")
      .then((me) => {
        setUser(me ?? null);
        try {
          const raw = window.sessionStorage.getItem("userInfo");
          setInfo(raw ? (JSON.parse(raw) as UserInfo) : {});
        } catch {
          setInfo({});
        }
      })
      .catch((e) => {
        message.error(errText(e));
        window.setTimeout(() => {
          window.location.href = "/login";
        }, 1000);
      });
  }, []);

  return (
    <div className="pg-info">
      <div className="header">
        <div className="header-back-btn" onClick={() => router.back()}>
          <i className="el-icon-arrow-left" />
        </div>
        <div className="header-title">资料编辑&nbsp;&nbsp;&nbsp;</div>
      </div>

      <div className="edit-container">
        <div className="info-box">
          <div className="info-item">
            <div className="info-label">头像</div>
            <div className="info-btn">
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img width="35" src={user?.icon || "/imgs/icons/default-icon.png"} alt="" />
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
          <div className="divider" />
          <div className="info-item">
            <div className="info-label">昵称</div>
            <div className="info-btn">
              <div>{user?.nickName}</div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
          <div className="divider" />
          <div className="info-item">
            <div className="info-label">个人介绍</div>
            <div className="info-btn">
              <div style={{ overflow: "hidden", width: 150, textAlign: "right" }}>
                {info.introduce || "介绍一下自己"}
              </div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
        </div>

        <div className="info-box">
          <div className="info-item">
            <div className="info-label">性别</div>
            <div className="info-btn">
              <div>{info.gender || "选择"}</div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
          <div className="divider" />
          <div className="info-item">
            <div className="info-label">城市</div>
            <div className="info-btn">
              <div>{info.city || "选择"}</div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
          <div className="divider" />
          <div className="info-item">
            <div className="info-label">生日</div>
            <div className="info-btn">
              <div>{info.birthday || "添加"}</div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
        </div>

        <div className="info-box">
          <div className="info-item">
            <div className="info-label">我的积分</div>
            <div className="info-btn">
              <div>查看积分</div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
          <div className="divider" />
          <div className="info-item">
            <div className="info-label">会员等级</div>
            <div className="info-btn">
              <div>
                <a href="#" onClick={(e) => e.preventDefault()}>成为VIP尊享特权</a>
              </div>
              <div>
                <i className="el-icon-arrow-right" />
              </div>
            </div>
          </div>
        </div>
      </div>

      <FootBar activeBtn={4} />
    </div>
  );
}
