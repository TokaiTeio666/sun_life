// 与后端 common.Result 一致的响应体：{success, errorMsg?, data?, total?}
export interface Result<T> {
  success: boolean;
  errorMsg?: string;
  data?: T;
  total?: number;
}

// 登录用户 / 作者 / 点赞用户 / 共同关注（GET /user/me、/blog/likes/{id} 等）
export interface UserDTO {
  id: number;
  nickName: string;
  icon: string;
}

// 用户详情（GET /user/info/{id}）：没有详情时后端返回空 data
export interface UserInfo {
  userId?: number;
  city?: string;
  introduce?: string;
  fans?: number;
  followee?: number;
  gender?: number;
  birthday?: string;
  credits?: number;
  level?: number;
}

// 商铺类型 GET /shop-type/list（icon 形如 "/types/ms.png"）
export interface ShopType {
  id: number;
  name?: string;
  icon?: string;
  sort?: number;
}

// 商铺 GET /shop/{id}、/shop/of/type、/shop/of/name
export interface Shop {
  id: number;
  name: string;
  typeId: number;
  /** 逗号分隔的图片 URL */
  images: string;
  area?: string;
  address: string;
  x: number;
  y: number;
  /** 人均消费（元） */
  avgPrice?: number;
  sold: number;
  comments: number;
  /** 评分，满分 50（页面按 score/10 展示成 5 星） */
  score: number;
  openHours?: string;
  distance?: number;
  createTime?: string;
  updateTime?: string;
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

// 探店笔记 GET /blog/{id}、/blog/hot、/blog/of/me、/blog/of/follow 等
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

// 关注流滚动分页 GET /blog/of/follow：{list, minTime, offset}
export interface ScrollResult {
  list: Blog[] | null;
  minTime: number;
  offset: number;
}
