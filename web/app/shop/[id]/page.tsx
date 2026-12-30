"use client";

import Link from "next/link";
import { useParams } from "next/navigation";
import { useEffect, useState } from "react";
import SeckillPanel from "@/components/SeckillPanel";
import { ApiError, api, formatLocalTime } from "@/lib/api";
import type { Shop, Voucher } from "@/lib/types";
import { firstImage, yuan } from "@/lib/types";

/** 店铺详情：GET /shop/{id} + GET /voucher/list/{shopId}；秒杀券（type=1）渲染 SeckillPanel */
export default function ShopPage() {
  const params = useParams<{ id: string }>();
  const raw = params?.id;
  const id = Array.isArray(raw) ? raw[0] : (raw ?? "");

  const [shop, setShop] = useState<Shop | null>(null);
  const [vouchers, setVouchers] = useState<Voucher[]>([]);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    if (!id) return;
    let alive = true;
    setLoading(true);
    setError("");
    Promise.all([api<Shop>(`/shop/${id}`), api<Voucher[]>(`/voucher/list/${id}`)])
      .then(([s, v]) => {
        if (!alive) return;
        if (!s.success || !s.data) {
          setError(s.errorMsg ?? "店铺不存在");
          setShop(null);
        } else {
          setShop(s.data);
        }
        if (v.success && v.data) setVouchers(v.data);
      })
      .catch((e) => {
        if (alive) setError(e instanceof ApiError ? e.message : "加载失败，请稍后重试");
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [id]);

  if (loading) return <div className="muted">加载中…</div>;
  if (error) return <div className="error">{error}</div>;
  if (!shop) return <div className="muted">店铺不存在</div>;

  const cover = firstImage(shop.images);
  return (
    <div>
      <div className="card">
        {cover ? (
          // eslint-disable-next-line @next/next/no-img-element
          <img className="cover" src={cover} alt={shop.name} />
        ) : null}
        <h2 style={{ margin: "12px 0 4px" }}>{shop.name}</h2>
        <div className="muted">
          {shop.area ? `${shop.area} · ` : ""}
          {shop.address}
        </div>
        <div className="muted small">
          评分 {shop.score} · 人均 ¥{yuan(shop.avgPrice)} · 已售 {shop.sold} · 评论 {shop.comments}
          {shop.openHours ? ` · 营业时间 ${shop.openHours}` : ""}
        </div>
        <div className="row gap">
          <Link href={`/blog/edit?shopId=${shop.id}`} className="btn">
            写探店笔记
          </Link>
        </div>
      </div>

      <h3>优惠券</h3>
      {vouchers.length === 0 ? <div className="muted">暂无优惠券</div> : null}
      {vouchers.map((v) =>
        v.type === 1 ? (
          <SeckillPanel key={v.id} voucher={v} />
        ) : (
          <div key={v.id} className="card voucher">
            <div className="row between">
              <div>
                <div className="voucher-title">{v.title}</div>
                {v.subTitle ? <div className="muted">{v.subTitle}</div> : null}
              </div>
              <div className="price">
                <span className="pay">¥{yuan(v.payValue)}</span>
                <span className="muted"> 抢 {yuan(v.actualValue)} 元代金券</span>
              </div>
            </div>
            {v.rules ? <div className="muted small">{v.rules}</div> : null}
            <div className="muted small">
              {v.beginTime ? <span>开始 {formatLocalTime(v.beginTime)}</span> : null}
              {v.endTime ? <span> · 结束 {formatLocalTime(v.endTime)}</span> : null}
              {v.stock !== undefined ? <span> · 剩余 {v.stock}</span> : null}
            </div>
          </div>
        ),
      )}
    </div>
  );
}
