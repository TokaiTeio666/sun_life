"use client";

import { Suspense, useCallback, useEffect, useRef, useState, type UIEvent } from "react";
import { useRouter, useSearchParams } from "next/navigation";
import ElDropdown from "@/components/ElDropdown";
import ElRate from "@/components/ElRate";
import { api } from "@/lib/api";
import { firstImage } from "@/lib/format";
import { message } from "@/lib/message";
import type { Shop, ShopType } from "@/lib/types";
import "@/styles/page-shop-list.css";

interface ShopRow extends Shop {
  /** 列表图：images 的第一张 */
  img: string;
}

/**
 * 商铺列表（对应旧静态页 shop-list.html?type=&name=）：
 * 顶部返回 / 类型名 / 搜索 → 排序栏（类型下拉、距离、人气、评分）→ 商铺卡片列表（/shop/of/type 分页，滚动到底加载下一页）。
 */
function ShopListInner() {
  const router = useRouter();
  const searchParams = useSearchParams();
  const type = searchParams.get("type") ?? "";
  const name = searchParams.get("name") ?? "";

  const [types, setTypes] = useState<ShopType[]>([]);
  const [shops, setShops] = useState<ShopRow[]>([]);
  const [typeName, setTypeName] = useState(name);

  const paramsRef = useRef({ current: 1, sortBy: "" });
  const loadingRef = useRef(false);
  const reachBottomRef = useRef(false);
  const noMoreRef = useRef(false);
  const seqRef = useRef(0); // 请求序号：切换类型 / 排序时丢弃旧请求的响应

  useEffect(() => {
    api<ShopType[]>("/shop-type/list")
      .then((data) => setTypes(data ?? []))
      .catch((e) => message.error(e instanceof Error ? e.message : e));
  }, []);

  const queryShops = useCallback(
    (append: boolean) => {
      if (append && (loadingRef.current || noMoreRef.current)) return;
      const seq = ++seqRef.current;
      loadingRef.current = true;
      const p = paramsRef.current;
      // 旧静态页带了 x/y（走 Redis GEO 附近查询）；Go 版的 shop:geo:* 默认没灌数据，带 x/y 会返回空列表，
      // 所以这里只按类型分页查库（不带 x/y 时后端走 tb_shop 分页，返回顺序按 id）
      api<Shop[]>("/shop/of/type", {
        params: { typeId: type, current: p.current, sortBy: p.sortBy },
      })
        .then((list) => {
          if (seq !== seqRef.current) return;
          const rows = (list ?? []).map((s) => ({ ...s, img: firstImage(s.images) }));
          if (rows.length === 0) noMoreRef.current = true;
          setShops((prev) => (append ? prev.concat(rows) : rows));
        })
        .catch((e) => {
          if (seq === seqRef.current) message.error(e instanceof Error ? e.message : e);
        })
        .finally(() => {
          if (seq === seqRef.current) loadingRef.current = false;
        });
    },
    [type],
  );

  // 切换类型（URL 参数变化）时重置分页并重新查第一页
  useEffect(() => {
    setTypeName(name);
    setShops([]); // 旧页切换类型是整页跳转（列表为空），这里先清空避免新标题下短暂显示旧类型商铺
    paramsRef.current = { current: 1, sortBy: "" };
    noMoreRef.current = false;
    reachBottomRef.current = false;
    queryShops(false);
  }, [name, queryShops]);

  const sortAndQuery = (sortBy: string) => {
    setShops([]);
    paramsRef.current = { current: 1, sortBy };
    noMoreRef.current = false;
    reachBottomRef.current = false;
    queryShops(false);
  };

  const onScroll = (e: UIEvent<HTMLDivElement>) => {
    const el = e.currentTarget;
    const atBottom = el.scrollTop + el.offsetHeight + 1 >= el.scrollHeight;
    if (atBottom && !reachBottomRef.current) {
      reachBottomRef.current = true;
      if (!loadingRef.current && !noMoreRef.current) {
        paramsRef.current.current += 1;
        queryShops(true);
      }
    } else if (!atBottom) {
      reachBottomRef.current = false;
    }
  };

  const selectType = (id: string | number) => {
    const t = types.find((x) => x.id === Number(id));
    if (!t) return;
    router.push(`/shop-list?type=${t.id}&name=${encodeURIComponent(t.name ?? "")}`);
  };

  return (
    <div className="pg-shop-list">
      <div className="header">
        <div className="header-back-btn" onClick={() => router.back()}>
          <i className="el-icon-arrow-left" />
        </div>
        <div className="header-title">{typeName}</div>
        <div className="header-search">
          <i className="el-icon-search" />
        </div>
      </div>

      <div className="sort-bar">
        <div className="sort-item">
          <ElDropdown
            label={
              <>
                {typeName}
                <i className="el-icon-arrow-down el-icon--right" />
              </>
            }
            items={types.map((t) => ({ key: t.id, label: t.name }))}
            onCommand={selectType}
            menuClassName="shop-list-dropdown"
          />
        </div>
        <div className="sort-item" onClick={() => sortAndQuery("")}>
          距离 <i className="el-icon-arrow-down el-icon--right" />
        </div>
        <div className="sort-item" onClick={() => sortAndQuery("comments")}>
          人气 <i className="el-icon-arrow-down el-icon--right" />
        </div>
        <div className="sort-item" onClick={() => sortAndQuery("score")}>
          评分 <i className="el-icon-arrow-down el-icon--right" />
        </div>
      </div>

      <div className="shop-list" onScroll={onScroll}>
        {shops.map((s) => (
          <div className="shop-box" key={s.id} onClick={() => router.push(`/shop/${s.id}`)}>
            <div className="shop-img">
              {/* eslint-disable-next-line @next/next/no-img-element */}
              <img src={s.img} alt="" />
            </div>
            <div className="shop-info">
              <div className="shop-title shop-item">{s.name}</div>
              <div className="shop-rate shop-item">
                <ElRate value={s.score / 10} disabled showScore textColor="#F63" />
                <span>{s.comments}条</span>
              </div>
              <div className="shop-area shop-item">
                <span>{s.area}</span>
                {s.distance ? (
                  <span>
                    {s.distance < 1000
                      ? `${s.distance.toFixed(1)}m`
                      : `${(s.distance / 1000).toFixed(1)}km`}
                  </span>
                ) : null}
              </div>
              <div className="shop-avg shop-item">￥{s.avgPrice}/人</div>
              <div className="shop-address shop-item">
                <i className="el-icon-map-location" />
                <span>{s.address}</span>
              </div>
            </div>
          </div>
        ))}
      </div>
    </div>
  );
}

export default function ShopListPage() {
  return (
    <Suspense fallback={null}>
      <ShopListInner />
    </Suspense>
  );
}
