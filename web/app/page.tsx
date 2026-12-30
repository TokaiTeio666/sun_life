"use client";

import Link from "next/link";
import { useCallback, useEffect, useState, type FormEvent } from "react";
import { ApiError, api } from "@/lib/api";
import type { Shop, ShopType } from "@/lib/types";
import { firstImage, yuan } from "@/lib/types";

function errMsg(e: unknown): string {
  return e instanceof ApiError ? e.message : "加载失败，请稍后重试";
}

/** 首页：商铺类型 + 按类型分页 / 按名称搜索（GET /shop-type/list、/shop/of/type、/shop/of/name） */
export default function HomePage() {
  const [types, setTypes] = useState<ShopType[]>([]);
  const [activeType, setActiveType] = useState<number | null>(null);
  const [keyword, setKeyword] = useState(""); // 已提交的搜索词
  const [input, setInput] = useState("");
  const [shops, setShops] = useState<Shop[]>([]);
  const [page, setPage] = useState(1);
  const [loading, setLoading] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [noMore, setNoMore] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    let alive = true;
    api<ShopType[]>("/shop-type/list")
      .then((res) => {
        if (!alive) return;
        if (res.success && res.data && res.data.length > 0) {
          setTypes(res.data);
          setActiveType((cur) => cur ?? res.data![0].id);
        } else if (!res.success) {
          setError(res.errorMsg ?? "加载商铺类型失败");
        }
      })
      .catch((e) => {
        if (alive) setError(errMsg(e));
      });
    return () => {
      alive = false;
    };
  }, []);

  // 搜索词优先：按名称分页；否则按当前类型分页
  const query = useCallback(
    (p: number) => {
      if (keyword !== "") return api<Shop[]>(`/shop/of/name?name=${encodeURIComponent(keyword)}&current=${p}`);
      if (activeType === null) return Promise.resolve(null);
      return api<Shop[]>(`/shop/of/type?typeId=${activeType}&current=${p}`);
    },
    [keyword, activeType],
  );

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setError("");
    query(1)
      .then((res) => {
        if (!alive || !res) return;
        if (!res.success) {
          setError(res.errorMsg ?? "加载失败");
          setShops([]);
          return;
        }
        setShops(res.data ?? []);
        setPage(1);
        setNoMore((res.data ?? []).length === 0);
      })
      .catch((e) => {
        if (alive) setError(errMsg(e));
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [query]);

  const loadMore = async () => {
    if (loadingMore) return;
    setLoadingMore(true);
    try {
      const res = await query(page + 1);
      if (!res) return;
      if (!res.success) {
        setError(res.errorMsg ?? "加载失败");
        return;
      }
      const more = res.data ?? [];
      setShops((prev) => [...prev, ...more]);
      setPage((p) => p + 1);
      if (more.length === 0) setNoMore(true);
    } catch (e) {
      setError(errMsg(e));
    } finally {
      setLoadingMore(false);
    }
  };

  const pickType = (id: number) => {
    setKeyword("");
    setInput("");
    setActiveType(id);
  };

  const search = (e: FormEvent) => {
    e.preventDefault();
    // keyword 变化会触发下面的 effect 重新加载第一页；清空搜索词则回到当前类型的列表
    setKeyword(input.trim());
  };

  return (
    <div>
      <form className="row gap" onSubmit={search} style={{ marginBottom: 12 }}>
        <input value={input} onChange={(e) => setInput(e.target.value)} placeholder="搜索店铺名称" />
        <button className="btn primary" type="submit">
          搜索
        </button>
        {keyword !== "" ? (
          <button
            className="btn"
            type="button"
            onClick={() => {
              setInput("");
              setKeyword("");
            }}
          >
            清除搜索
          </button>
        ) : null}
      </form>

      <div className="tabs">
        {types.map((t) => (
          <button
            key={t.id}
            className={`tab${keyword === "" && activeType === t.id ? " active" : ""}`}
            onClick={() => pickType(t.id)}
          >
            {t.name}
          </button>
        ))}
      </div>

      {error ? <div className="error">{error}</div> : null}
      {loading ? <div className="muted">加载中…</div> : null}
      {!loading && !error && shops.length === 0 ? <div className="muted">暂无店铺</div> : null}

      {shops.map((s) => {
        const img = firstImage(s.images);
        return (
          <Link key={s.id} href={`/shop/${s.id}`} className="card shop-card">
            {img ? (
              // 图片域名不固定，直接用原生 img 展示
              // eslint-disable-next-line @next/next/no-img-element
              <img className="thumb" src={img} alt={s.name} />
            ) : null}
            <div className="info">
              <div>
                <strong>{s.name}</strong> <span className="muted small">评分 {s.score}</span>
              </div>
              <div className="muted small">
                {s.area ? `${s.area} · ` : ""}
                {s.address}
              </div>
              <div className="muted small">
                人均 ¥{yuan(s.avgPrice)} · 已售 {s.sold}
                {s.distance !== undefined ? ` · 距你 ${Math.round(s.distance)} 米` : ""}
              </div>
            </div>
          </Link>
        );
      })}

      {shops.length > 0 && !noMore && !loading ? (
        <div style={{ textAlign: "center", margin: "12px 0" }}>
          <button className="btn" onClick={loadMore} disabled={loadingMore}>
            {loadingMore ? "加载中…" : "加载更多"}
          </button>
        </div>
      ) : null}
    </div>
  );
}
