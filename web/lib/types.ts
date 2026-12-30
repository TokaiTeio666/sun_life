// 与后端 common.Result 一致的响应体：{success, errorMsg?, data?, total?}
export interface Result<T> {
  success: boolean;
  errorMsg?: string;
  data?: T;
  total?: number;
}

export interface UserDTO {
  id: number;
  nickName: string;
  icon: string;
}

// 商铺类型 GET /shop-type/list
export interface ShopType {
  id: number;
  name: string;
  icon?: string;
  sort?: number;
}

// 商铺 GET /shop/{id}、/shop/of/type、/shop/of/name
export interface Shop {
  id: number;
  name: string;
  typeId: number;
  images: string;
  area?: string;
  address: string;
  x: number;
  y: number;
  /** 人均消费，单位分 */
  avgPrice?: number;
  sold: number;
  comments: number;
  score: number;
  openHours?: string;
  distance?: number;
}

// 优惠券 GET /voucher/list/{shopId}
export interface Voucher {
  id: number;
  shopId?: number;
  title: string;
  subTitle?: string;
  rules?: string;
  /** 支付金额 / 抵扣金额，单位分 */
  payValue: number;
  actualValue: number;
  /** 0 普通券，1 秒杀券 */
  type: number;
  status?: number;
  stock?: number;
  /** 后端 LocalTime："2026-12-30T12:00:00"（不带时区，按浏览器本地时区解析） */
  beginTime?: string;
  endTime?: string;
}

// 探店笔记 GET /blog/{id}、/blog/of/me、/blog/of/follow 等
export interface Blog {
  id: number;
  shopId: number;
  userId: number;
  icon?: string;
  name?: string;
  isLike?: boolean;
  title: string;
  /** 逗号分隔的图片 URL */
  images: string;
  content?: string;
  liked: number;
  comments?: number;
  createTime?: string;
  updateTime?: string;
}

// 关注 Feed 滚动分页 GET /blog/of/follow：{list, minTime, offset}
export interface ScrollResult {
  list: Blog[] | null;
  minTime: number;
  offset: number;
}

/** images 字段是逗号分隔的 URL，取第一张；没有则返回空串 */
export function firstImage(images?: string): string {
  if (!images) return "";
  return images.split(",").map((s) => s.trim()).find(Boolean) ?? "";
}

/** 分转元 */
export function yuan(cents?: number): string {
  return ((cents ?? 0) / 100).toFixed(2);
}
