"use client";

import { useEffect, useState } from "react";
import { useParams, useRouter } from "next/navigation";
import ElRate from "@/components/ElRate";
import SeckillPanel from "@/components/SeckillPanel";
import { api, parseLocalTime } from "@/lib/api";
import { formatPrice, splitImages } from "@/lib/format";
import { message } from "@/lib/message";
import type { Shop, Voucher } from "@/lib/types";
import "@/styles/page-shop-detail.css";

/** 已结束的券不展示（与旧静态页 v-if="!isEnd(v)" 一致；没有 endTime 的普通券不算结束） */
function isEnded(v: Voucher): boolean {
  if (!v.endTime) return false;
  // 后端 LocalTime 是不带时区的 UTC+8 墙上时间，统一按 UTC+8 解析（与 SeckillPanel 倒计时同一基准）
  const t = parseLocalTime(v.endTime);
  return t !== null && t < Date.now();
}

/**
 * 商铺详情（对应旧静态页 shop-detail.html?id=）：
 * 顶部返回栏 → 店铺信息（评分、图片、地址、营业时间）→ 代金券（秒杀券用 SeckillPanel）→ 网友评价（静态示例）→ copyright。
 */
export default function ShopDetailPage() {
  const params = useParams<{ id: string }>();
  const router = useRouter();
  const rawId = params?.id;
  const id = Array.isArray(rawId) ? rawId[0] : (rawId ?? "");

  const [shop, setShop] = useState<Shop | null>(null);
  const [vouchers, setVouchers] = useState<Voucher[]>([]);

  useEffect(() => {
    if (!id) return;
    let alive = true;
    api<Shop>(`/shop/${id}`)
      .then((data) => {
        if (alive) setShop(data ?? null);
      })
      .catch((e) => {
        if (alive) message.error(e instanceof Error ? e.message : e);
      });
    api<Voucher[]>(`/voucher/list/${id}`)
      .then((data) => {
        if (alive) setVouchers(data ?? []);
      })
      .catch((e) => {
        if (alive) message.error(e instanceof Error ? e.message : e);
      });
    return () => {
      alive = false;
    };
  }, [id]);

  const images = shop ? splitImages(shop.images) : [];
  const shownVouchers = vouchers.filter((v) => !isEnded(v));

  return (
    <div className="pg-shop-detail">
      <div className="header">
        <div className="header-back-btn" onClick={() => router.back()}>
          <i className="el-icon-arrow-left" />
        </div>
        <div className="header-title" />
        <div className="header-share">...</div>
      </div>
      <div className="top-bar" />

      <div className="shop-info-box">
        <div className="shop-title">{shop?.name}</div>
        <div className="shop-rate">
          <ElRate value={(shop?.score ?? 0) / 10} disabled showScore textColor="#F63" />
          <span>{shop?.comments ?? 0}条</span>
        </div>
        <div className="shop-rate-info">口味:4.9 环境:4.8 服务:4.7</div>
        <div className="shop-rank">
          {/* eslint-disable-next-line @next/next/no-img-element */}
          <img src="/imgs/bd.png" width="63" height="20" alt="" />
          <span>拱墅区好评榜第3名</span>
          <div>
            <i className="el-icon-arrow-right" />
          </div>
        </div>
        <div className="shop-images">
          {images.map((src, i) => (
            <div key={`${src}-${i}`}>
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={src} alt="" />
            </div>
          ))}
        </div>
        <div className="shop-address">
          <div>
            <i className="el-icon-map-location" />
          </div>
          <span>{shop?.address}</span>
          <div style={{ width: 10, flexGrow: 2, textAlign: "center", color: "#e1e2e3" }}>|</div>
          <div style={{ margin: "0 5px" }}>
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img
              src="https://p0.meituan.net/travelcube/bf684aa196c870810655e45b1e52ce843484.png@24w_16h_40q"
              alt=""
            />
          </div>
          <div>
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img
              src="https://p0.meituan.net/travelcube/9277ace32123e0c9f59dedf4407892221566.png@24w_24h_40q"
              alt=""
            />
          </div>
        </div>
      </div>
      <div className="shop-divider" />

      <div className="shop-open-time">
        <span>
          <i className="el-icon-watch" />
        </span>
        <div>营业时间</div>
        <div>{shop?.openHours}</div>
        <span className="line-right">
          查看详情 <i className="el-icon-arrow-right" />
        </span>
      </div>
      <div className="shop-divider" />

      <div className="shop-voucher">
        <div>
          <span className="voucher-icon">券</span>
          <span style={{ fontWeight: "bold" }}>代金券</span>
        </div>
        {shownVouchers.map((v) =>
          v.type ? (
            <SeckillPanel key={v.id} voucher={v} />
          ) : (
            <div className="voucher-box" key={v.id}>
              <div className="voucher-circle">
                <div className="voucher-b" />
                <div className="voucher-b" />
                <div className="voucher-b" />
              </div>
              <div className="voucher-left">
                <div className="voucher-title">{v.title}</div>
                <div className="voucher-subtitle">{v.subTitle}</div>
                <div className="voucher-price">
                  <div>￥ {formatPrice(v.payValue)}</div>{" "}
                  <span>{(v.payValue * 10) / v.actualValue}折</span>
                </div>
              </div>
              <div className="voucher-right">
                <div className="voucher-btn">抢购</div>
              </div>
            </div>
          ),
        )}
      </div>
      <div className="shop-divider" />

      <div className="shop-comments">
        <div className="comments-head">
          <div>
            网友评价 <span>（119）</span>
          </div>
          <div>
            <i className="el-icon-arrow-right" />
          </div>
        </div>
        <div className="comment-tags">
          <div className="tag">味道赞(19)</div>
          <div className="tag">牛肉赞(16)</div>
          <div className="tag">菜品不错(11)</div>
          <div className="tag">回头客(4)</div>
          <div className="tag">分量足(4)</div>
          <div className="tag">停车方便(3)</div>
          <div className="tag">海鲜棒(3)</div>
          <div className="tag">饮品赞(3)</div>
          <div className="tag">朋友聚餐(6)</div>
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
      <div className="shop-divider" />
      <div className="copyright">copyright ©2021 hmdp.com</div>
    </div>
  );
}
