"use client";

import { useCallback, useEffect, useRef, useState, type ChangeEvent } from "react";
import { useRouter } from "next/navigation";
import { api, errText, getToken } from "@/lib/api";
import { message } from "@/lib/message";
import type { Shop, UserDTO } from "@/lib/types";
import "@/styles/page-blog-edit.css";

/** 复刻旧页 <transition name="el-zoom-in-bottom"> 的进入/离开 300ms 过渡（类定义在 element.css） */
function useZoomBottom(show: boolean): { mounted: boolean; cls: string } {
  const [mounted, setMounted] = useState(false);
  const [cls, setCls] = useState("");
  useEffect(() => {
    let raf = 0;
    let timer = 0;
    if (show) {
      setMounted(true);
      setCls("el-zoom-in-bottom-enter");
      // 两帧后再切到 -enter-active，确保浏览器先算出初始态（scaleY(0)/opacity:0）再起过渡
      raf = requestAnimationFrame(() => {
        raf = requestAnimationFrame(() => setCls("el-zoom-in-bottom-enter-active"));
      });
    } else if (mounted) {
      setCls("el-zoom-in-bottom-leave-active");
      timer = window.setTimeout(() => {
        setMounted(false);
        setCls("");
      }, 300);
    }
    return () => {
      cancelAnimationFrame(raf);
      window.clearTimeout(timer);
    };
  }, [show, mounted]);
  return { mounted, cls };
}

/**
 * 发笔记（对应旧静态页 blog-edit.html）：
 * 顶部 取消 / 发笔记 / 发布 → 上传照片（POST /upload/blog，删除 GET /upload/blog/delete）
 * → 标题、正文 → 关联商户（底部弹层里按名称搜索 GET /shop/of/name 选择）→ 发布 POST /blog → 回个人主页。
 */
export default function BlogEditPage() {
  const router = useRouter();
  const fileRef = useRef<HTMLInputElement | null>(null);

  const [fileList, setFileList] = useState<string[]>([]);
  const [title, setTitle] = useState("");
  const [content, setContent] = useState("");
  const [showDialog, setShowDialog] = useState(false);
  const dialog = useZoomBottom(showDialog);
  const [shops, setShops] = useState<Shop[]>([]);
  const [shopName, setShopName] = useState("");
  const [selectedShop, setSelectedShop] = useState<Shop | null>(null);

  const queryShops = useCallback((name: string) => {
    api<Shop[]>("/shop/of/name", { params: { name } })
      .then((data) => setShops(data ?? []))
      .catch((e) => message.error(errText(e)));
  }, []);

  // 进页面先校验登录（与旧页 checkLogin 一致），并预取商户列表
  useEffect(() => {
    if (!getToken()) {
      window.location.href = "/login";
      return;
    }
    api<UserDTO>("/user/me").catch((e) => {
      message.error(errText(e));
      window.setTimeout(() => {
        window.location.href = "/login";
      }, 200);
    });
    queryShops("");
  }, [queryShops]);

  const openFileDialog = () => fileRef.current?.click();

  const fileSelected = (e: ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    e.target.value = ""; // 允许再次选择同一个文件
    if (!file) return;
    const formData = new FormData();
    formData.append("file", file);
    api<string>("/upload/blog", { method: "POST", body: formData })
      .then((data) => {
        if (data) setFileList((prev) => prev.concat(`/imgs${data}`));
      })
      .catch((err) => message.error(errText(err)));
  };

  const deletePic = (i: number) => {
    const name = fileList[i].replace(/^\/imgs/, "");
    api("/upload/blog/delete", { params: { name } })
      .then(() => setFileList((prev) => prev.filter((_, idx) => idx !== i)))
      .catch((err) => message.error(errText(err)));
  };

  const submitBlog = () => {
    api<number>("/blog", {
      method: "POST",
      body: {
        title,
        content,
        images: fileList.join(","),
        shopId: selectedShop?.id,
      },
    })
      .then(() => router.push("/info"))
      .catch((err) => message.error(errText(err)));
  };

  const selectShop = (s: Shop) => {
    setSelectedShop(s);
    setShowDialog(false);
  };

  return (
    <div className="pg-blog-edit">
      <div className="header">
        <div className="header-cancel-btn" onClick={() => router.back()}>
          取消
        </div>
        <div className="header-title">
          &nbsp;&nbsp;发笔记
          <i className="el-icon-info" />
        </div>
        <div className="header-commit">
          <div className="header-commit-btn" onClick={submitBlog}>
            发布
          </div>
        </div>
      </div>

      <div className="upload-box">
        <input type="file" name="file" ref={fileRef} style={{ display: "none" }} onChange={fileSelected} />
        <div className="upload-btn" onClick={openFileDialog}>
          <i className="el-icon-camera" />
          <div style={{ fontSize: 12, lineHeight: "12px" }}>上传照片</div>
        </div>
        <div className="pic-list">
          {fileList.map((f, i) => (
            <div className="pic-box" key={`${f}-${i}`}>
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={f} alt="" />
              <i className="el-icon-close" onClick={() => deletePic(i)} />
            </div>
          ))}
        </div>
      </div>

      <div className="blog-title">
        <input
          value={title}
          onChange={(e) => setTitle(e.target.value)}
          type="text"
          placeholder="填写标题更容易上首页哦~"
        />
      </div>
      <div className="blog-content">
        <textarea
          value={content}
          onChange={(e) => setContent(e.target.value)}
          placeholder="最近打卡了什么地方，有什么新奇体验呢？"
        />
      </div>
      <div className="divider" />
      <div className="blog-shop" onClick={() => setShowDialog(true)}>
        <div className="shop-left">关联商户</div>
        {selectedShop ? (
          <div>{selectedShop.name}</div>
        ) : (
          <div>
            去选择&nbsp;
            <i className="el-icon-arrow-right" />
          </div>
        )}
      </div>

      {showDialog ? <div className="mask" onClick={() => setShowDialog(false)} /> : null}
      {dialog.mounted ? (
        <div className={`shop-dialog ${dialog.cls}`}>
          <div className="blog-shop">
            <div className="shop-left">关联商户</div>
          </div>
          <div className="search-bar">
            <div className="city-select">
              杭州 <i className="el-icon-arrow-down" />
            </div>
            <div className="search-input">
              <i className="el-icon-search" onClick={() => queryShops(shopName)} />
              <input
                value={shopName}
                onChange={(e) => setShopName(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") queryShops(shopName);
                }}
                type="text"
                placeholder="搜索商户名称"
              />
            </div>
          </div>
          <div className="shop-list">
            {shops.map((s) => (
              <div className="shop-item" key={s.id} onClick={() => selectShop(s)}>
                <div className="shop-name">{s.name}</div>
                <div>{s.area}</div>
              </div>
            ))}
          </div>
        </div>
      ) : null}
    </div>
  );
}
