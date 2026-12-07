"""4 个 Go 微服务的端到端冒烟测试：全部经 nginx 网关调用，覆盖每个服务的主要链路与服务间调用。

用法（需要 docker compose 已启动全套服务）：
    python hmdp-go/scripts/smoke_test.py --base http://localhost:8081 \
        --redis-container hmdp-redis --pg-container hmdp-postgres

只依赖标准库。验证码从 Redis 读取（模拟短信），点赞回写 / 库存结果从 PostgreSQL 核对。
"""
import argparse
import datetime as dt
import json
import random
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

args = None
failures = []


def call(method, path, token=None, body=None, raw=None, headers=None):
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode()
        hdrs["Content-Type"] = "application/json"
    if raw is not None:
        data = raw
    if token:
        hdrs["authorization"] = token
    req = urllib.request.Request(args.base + path, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            text = resp.read().decode()
            return resp.status, (json.loads(text) if text else None)
    except urllib.error.HTTPError as e:
        text = e.read().decode()
        try:
            return e.code, json.loads(text) if text else None
        except ValueError:
            return e.code, text


def check(name, cond, detail=""):
    print(("  [OK]   " if cond else "  [FAIL] ") + name + ("" if cond else f"  -> {detail}"))
    if not cond:
        failures.append(name)


def sh(container, *cmd):
    return subprocess.run(["docker", "exec", container, *cmd], capture_output=True, text=True, check=True).stdout.strip()


def redis(*cmd):
    return sh(args.redis_container, "redis-cli", *cmd)


def sql(q):
    return sh(args.pg_container, "psql", "-U", "postgres", "-d", "hmdp", "-tAc", q)


def login(phone):
    redis("DEL", f"limit:code:phone:{phone}")
    status, r = call("POST", f"/user/code?phone={phone}")
    assert status == 200 and r["success"], r
    code = redis("GET", f"login:code:{phone}")
    status, r = call("POST", "/user/login", body={"phone": phone, "code": code})
    assert r["success"], r
    token = r["data"]
    _, me = call("GET", "/user/me", token)
    return token, me["data"]["id"]


def main():
    print("== 网关")
    status, _ = call("GET", "/internal/users?ids=1")
    check("/internal/** 不对外暴露（404）", status == 404, status)
    status, _ = call("GET", "/no-such-service/x")
    check("未知路径 404", status == 404, status)

    print("== shop-service")
    _, r = call("GET", "/shop-type/list")
    check("商铺类型列表", r["success"] and len(r["data"]) > 0, r)
    _, r1 = call("GET", "/shop/1")
    _, r2 = call("GET", "/shop/1")
    check("商铺详情（回源 + 缓存命中）", r1["success"] and r1["data"]["id"] == 1 and r1 == r2, r1)
    check("缓存已写入 Redis", redis("EXISTS", "cache:shop:1") == "1")
    _, r = call("GET", "/shop/987654321")
    check("不存在的商铺被布隆过滤器拦截", not r["success"] and r["errorMsg"] == "店铺不存在！", r)
    check("布隆拦截不写空值缓存", redis("EXISTS", "cache:shop:987654321") == "0")
    _, r = call("GET", "/shop/of/type?typeId=1&current=1")
    check("按类型分页", r["success"] and len(r["data"]) > 0, r)
    redis("GEOADD", "shop:geo:1", "120.149192", "30.316078", "1")
    _, r = call("GET", "/shop/of/type?typeId=1&current=1&x=120.149993&y=30.334229")
    check("附近商铺（GEO，带距离）", r["success"] and r["data"] and "distance" in r["data"][0], r)
    _, r = call("GET", "/shop/of/name?name=%E8%8C%B6&current=1")
    check("按名称搜索", r["success"], r)
    name = "冒烟测试店-" + uuid.uuid4().hex[:6]
    _, r = call("PUT", "/shop", body={"id": 1, "name": name})
    _, r = call("GET", "/shop/1")
    check("更新店铺后缓存失效（读到新值）", r["data"]["name"] == name, r)

    print("== user-service")
    phone1 = "138" + str(random.randint(10000000, 99999999))
    phone2 = "139" + str(random.randint(10000000, 99999999))
    status, _ = call("GET", "/user/me")
    check("未登录访问受保护接口 401", status == 401, status)
    _, r = call("POST", "/user/code?phone=123")
    check("手机号格式校验", not r["success"], r)
    t1, u1 = login(phone1)
    t2, u2 = login(phone2)
    check("验证码登录 + 登录态", u1 > 0 and u2 > 0 and u1 != u2)
    _, r = call("POST", "/user/sign", t1)
    _, r = call("GET", "/user/sign/count", t1)
    check("签到 + 连续签到天数", r["success"] and r["data"] >= 1, r)
    _, r = call("GET", f"/user/{u1}", t2)
    check("查询用户", r["data"]["id"] == u1, r)

    print("== blog-service（含调用 user-service）")
    _, r = call("PUT", f"/follow/{u1}/true", t2)
    check("关注", r["success"], r)
    _, r = call("GET", f"/follow/or/not/{u1}", t2)
    check("是否关注（GET，前端用法）", r["data"] is True, r)
    _, r = call("POST", "/blog", t1, body={"shopId": 1, "title": "冒烟测试", "images": "/imgs/blogs/blog1.jpg", "content": "正文"})
    check("发布笔记", r["success"], r)
    blog_id = r["data"]
    _, r = call("GET", f"/blog/{blog_id}", t2)
    check("笔记详情带作者（user-service 内部接口）", r["success"] and r["data"].get("name") and r["data"]["isLike"] is False, r)
    _, r = call("PUT", f"/blog/like/{blog_id}", t2)
    _, r = call("GET", f"/blog/{blog_id}", t2)
    check("点赞后 isLike=true", r["data"]["isLike"] is True, r)
    _, r = call("GET", f"/blog/likes/{blog_id}", t1)
    check("点赞用户 Top5", [u["id"] for u in r["data"]] == [u2], r)
    liked = ""
    for _ in range(20):
        liked = sql(f"SELECT liked FROM tb_blog WHERE id = {blog_id}")
        if liked == "1":
            break
        time.sleep(0.5)
    check("点赞数异步回写 DB", liked == "1", liked)
    items = []
    for _ in range(20):  # Kafka 异步分发
        _, r = call("GET", f"/blog/of/follow?lastId={int(time.time() * 1000) + 1000}", t2)
        items = (r.get("data") or {}).get("list") or []
        if any(b["id"] == blog_id for b in items):
            break
        time.sleep(0.5)
    check("关注 Feed 收到笔记（Kafka 分发）", any(b["id"] == blog_id for b in items), r)
    _, r = call("GET", "/blog/hot?current=1")
    check("热门笔记（匿名）", r["success"] and isinstance(r["data"], list), r)
    _, r = call("GET", f"/blog/uv/{blog_id}", t1)
    check("笔记 UV", r["data"] >= 1, r)
    _, r = call("GET", f"/follow/common/{u1}", t2)
    check("共同关注", r["success"] and isinstance(r["data"], list), r)
    boundary = "----smoke" + uuid.uuid4().hex
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.png\"\r\n"
            f"Content-Type: image/png\r\n\r\n").encode() + b"\x89PNG\r\n" + f"\r\n--{boundary}--\r\n".encode()
    _, r = call("POST", "/upload/blog", t1, raw=body, headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    check("上传图片", r["success"] and r["data"].startswith("/blogs/"), r)
    _, r2 = call("GET", f"/upload/blog/delete?name={r['data']}", t1)
    check("删除图片", r2["success"], r2)

    print("== seckill-service")
    # 活动时间用数据库时钟：服务与 PG 都按 TZ=Asia/Shanghai 解释不带时区的时间，
    # 用运行脚本机器的本地时间（CI 上是 UTC）会差 8 小时，导致券已结束、下单失败。
    now = dt.datetime.strptime(sql("SELECT to_char(LOCALTIMESTAMP, 'YYYY-MM-DD\"T\"HH24:MI:SS')"), "%Y-%m-%dT%H:%M:%S")
    _, r = call("POST", "/voucher/seckill", body={
        "shopId": 1, "title": "冒烟秒杀券", "payValue": 100, "actualValue": 200, "stock": 2,
        "beginTime": (now - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S"),
        "endTime": (now + dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S")})
    check("新增秒杀券", r["success"], r)
    vid = r["data"]
    _, r = call("GET", "/voucher/list/1")
    check("店铺优惠券列表含库存", any(v["id"] == vid and v["stock"] == 2 for v in r["data"]), r)
    _, a = call("POST", f"/voucher-order/seckill/{vid}", t1)
    _, b = call("POST", f"/voucher-order/seckill/{vid}", t1)
    check("秒杀下单成功", a["success"] and a["data"] > 0, a)
    check("一人一单", not b["success"] and b["errorMsg"] == "不能重复下单", b)
    _, c = call("POST", f"/voucher-order/seckill/{vid}", t2)
    t3, _ = login("137" + str(random.randint(10000000, 99999999)))
    _, d = call("POST", f"/voucher-order/seckill/{vid}", t3)
    check("库存售罄", c["success"] and not d["success"] and d["errorMsg"] == "库存不足", d)
    if not a.get("success"):
        print(f"秒杀下单失败，后续订单检查无法进行。失败 {len(failures)} 项: {failures}")
        sys.exit(1)
    order_id = a["data"]
    status = 0
    for _ in range(20):
        _, r = call("GET", f"/voucher-order/status/{order_id}", t1)
        status = r["data"]
        if status == 1:
            break
        time.sleep(0.5)
    check("Kafka 异步落库，订单状态=1（未支付）", status == 1, status)
    _, r = call("POST", f"/voucher-order/pay/{order_id}", t1)
    _, r = call("GET", f"/voucher-order/status/{order_id}", t1)
    check("支付后状态=2", r["data"] == 2, r)
    check("DB 库存扣到 0（不超卖）", sql(f"SELECT stock FROM tb_seckill_voucher WHERE voucher_id = {vid}") == "0")
    orders = sql(f"SELECT count(*) FROM tb_voucher_order WHERE voucher_id = {vid}")
    check("DB 订单数 = 2", orders == "2", orders)

    # 超时关单：把 user2 的订单创建时间改到 1 小时前，等定时任务关单并回补库存
    sql(f"UPDATE tb_voucher_order SET create_time = LOCALTIMESTAMP - interval '1 hour' WHERE voucher_id = {vid} AND status = 1")
    st = ""
    # 关单任务每 60s 扫一轮（ORDER_TIMEOUT_SCAN_MS），要等满一个周期加余量，否则任务刚跑完时会误报失败
    for _ in range(160):
        st = sql(f"SELECT status FROM tb_voucher_order WHERE voucher_id = {vid} AND user_id = {u2}")
        if st == "4":
            break
        time.sleep(0.5)
    check("超时关单（status=4）", st == "4", st)
    time.sleep(0.5)
    check("关单回补 DB 与 Redis 库存", sql(f"SELECT stock FROM tb_seckill_voucher WHERE voucher_id = {vid}") == "1"
          and redis("GET", f"seckill:stock:{vid}") == "1")
    _, r = call("POST", f"/voucher-order/seckill/{vid}", t3)
    check("回补后售罄标记已清除，可再次下单", r["success"], r)

    print("== 退出登录（广播让其他服务的本地登录态失效）")
    call("GET", f"/blog/of/me", t1)  # blog-service 缓存一次 t1 的登录态
    call("POST", "/user/logout", t1)
    time.sleep(0.3)
    status, _ = call("GET", "/blog/of/me", t1)
    check("退出后其他服务立即拒绝该 token（401）", status == 401, status)

    print()
    if failures:
        print(f"失败 {len(failures)} 项: {failures}")
        sys.exit(1)
    print("全部通过")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--base", default="http://localhost:8081")
    p.add_argument("--redis-container", default="hmdp-redis")
    p.add_argument("--pg-container", default="hmdp-postgres")
    args = p.parse_args()
    main()
