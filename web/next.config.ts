import type { NextConfig } from "next";

// 生产环境：浏览器请求同源 /api/**，由入口 Nginx 反代到 Go API 网关（services/gateway），Next 只负责页面。
// 本地开发（没有 Nginx）：设置 API_ORIGIN=http://localhost:8081（或网关地址）后，/api/** 由 Next 重写去掉 /api
// 再转发给网关，行为与线上一致。
const apiOrigin = process.env.API_ORIGIN;

const nextConfig: NextConfig = {
  output: "standalone",
  reactStrictMode: true,
  poweredByHeader: false,
  async rewrites() {
    if (!apiOrigin) return [];
    return [{ source: "/api/:path*", destination: `${apiOrigin}/:path*` }];
  },
};

export default nextConfig;
