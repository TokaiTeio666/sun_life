"""可观测与服务治理演练（S2 验收）。

场景（--only 选择，默认全部）：
  logs      日志聚合：带自己生成的 traceparent 下一单，确认 Loki 中能按 traceId 找到「下单请求」与「异步落库那一批」
            两类日志，Jaeger 中能查到同一条链路，Grafana 已配置 Loki / Jaeger 数据源。
  alert     告警闭环：把一张演练券的 Redis 库存改大，制造超卖风险（P0 SeckillOversellRisk），
            确认告警在 3 分钟内经 Alertmanager 送达 im-webhook、消息带 runbook 链接；改回后收到恢复通知。
  degrade   服务治理：持续请求 /blog/likes/{id}（每次都调 user-service）与 /blog/hot，期间停掉 user-service：
            blog 接口错误率保持 0、P99 不超过平时 2 倍（排除熔断打开前的过渡请求单独统计）；
            恢复 user-service 后熔断在 30s 内自动关闭；最后验证手动强制降级开关。

前置：
    docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml \\
      -f deploy/docker-compose.tracing.yml -f deploy/docker-compose.logging.yml up -d --build

用法（项目根目录，只依赖标准库）：
    python deploy/drills/observability_drill.py
    python deploy/drills/observability_drill.py --only degrade
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import re
import secrets
import shlex
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zlib

args = None
failures = []


def dc(*cmd, check=True):
    full = ["docker", "compose", *shlex.split(args.compose), *cmd]
    p = subprocess.run(full, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(full)} 失败：{p.stderr.strip()}")
    return p.stdout.strip()


def redis(*cmd):
    return dc("exec", "-T", "redis", "redis-cli", *cmd)


def sql(q):
    return dc("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "hmdp", "-tAc", q)


def http(method, url, token=None, body=None, headers=None, timeout=5):
    data, hdrs = None, dict(headers or {})
    if body is not None:
        data = json.dumps(body).encode()
        hdrs["Content-Type"] = "application/json"
    if token:
        hdrs["authorization"] = token
    req = urllib.request.Request(url, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode()
            return resp.status, (json.loads(text) if text else None)
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception:  # noqa: BLE001
        return 0, None


def api(method, path, **kw):
    return http(method, args.base + path, **kw)


def check(name, cond, detail=""):
    print(("  [OK]   " if cond else "  [FAIL] ") + name + ("" if cond else f"  -> {detail}"))
    if not cond:
        failures.append(name)


def wait_until(desc, fn, timeout, interval=1.0):
    start = time.time()
    last = None
    while time.time() - start < timeout:
        try:
            last = fn()
            if last:
                return time.time() - start, last
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise TimeoutError(f"等待超时（{timeout}s）：{desc}（最后一次：{last}）")


def make_tokens(n, prefix="odrill"):
    have = int(sql(f"select count(*) from tb_user where nick_name like '{prefix}_%'"))
    if have < n:
        seg = 10 + zlib.crc32(prefix.encode()) % 90  # 每组用户一个号段，互不冲突
        sql(f"insert into tb_user (phone, nick_name) select '16{seg}' || lpad((g + {have})::text, 7, '0'), "
            f"'{prefix}_' || (g + {have}) from generate_series(1, {n - have}) g on conflict do nothing")
    ids = sql(f"select id from tb_user where nick_name like '{prefix}_%' order by id limit {n}").split()
    lines, tokens = [], []
    for uid in ids:
        token = f"{prefix}-" + uuid.uuid4().hex
        tokens.append((token, int(uid)))
        lines.append(f"HSET login:token:{token} id {uid} nickName {prefix}_{uid} icon ''")
        lines.append(f"EXPIRE login:token:{token} 7200")
    subprocess.run(["docker", "compose", *shlex.split(args.compose), "exec", "-T", "redis", "redis-cli"],
                   input="\n".join(lines) + "\n", capture_output=True, text=True, check=True)
    return tokens


def make_voucher(stock, title):
    now = dt.datetime.strptime(sql("select to_char(LOCALTIMESTAMP, 'YYYY-MM-DD HH24:MI:SS')"), "%Y-%m-%d %H:%M:%S")
    _, r = api("POST", "/voucher/seckill", body={
        "shopId": 1, "title": title, "payValue": 100, "actualValue": 200, "stock": stock,
        "beginTime": (now - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S"),
        "endTime": (now + dt.timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")})
    assert r and r["success"], r
    return r["data"]


def service_metric(name):
    out = dc("exec", "-T", "blog-service" if name.startswith(("hmdp_circuit", "hmdp_downstream", "hmdp_degrade"))
             else "seckill-service", "wget", "-qO-",
             "http://localhost:9093/actuator/prometheus" if name.startswith(("hmdp_circuit", "hmdp_downstream", "hmdp_degrade"))
             else "http://localhost:9094/actuator/prometheus")
    vals = {}
    for line in out.splitlines():
        if line.startswith(name):
            k, v = line.rsplit(" ", 1)
            vals[k] = float(v)
    return vals


# ---------------------------------------------------------------- 日志聚合


def drill_logs():
    print("== 场景 logs：按 traceId 串起「下单请求 → 异步落库」的日志与链路")
    (token, _), = make_tokens(1, "olog")
    vid = make_voucher(10, "可观测演练-logs")
    trace_id = secrets.token_hex(16)
    traceparent = f"00-{trace_id}-{secrets.token_hex(8)}-01"
    s, r = api("POST", f"/voucher-order/seckill/{vid}", token=token, headers={"traceparent": traceparent})
    check("带 traceparent 下单成功", s == 200 and r and r.get("success"), (s, r))
    order_id = r and r.get("data")
    wait_until("订单落库", lambda: sql(f"select count(*) from tb_voucher_order where id = {order_id}") == "1", 60)

    def loki_lines():
        q = urllib.parse.urlencode({"query": f'{{project=~".+"}} |= "{trace_id}"', "limit": 100,
                                    "start": str(int((time.time() - 600) * 1e9)), "end": str(int((time.time() + 60) * 1e9))})
        s, r = http("GET", f"{args.loki}/loki/api/v1/query_range?{q}")
        if s != 200:
            return None
        lines = []
        for stream in r["data"]["result"]:
            for _, line in stream["values"]:
                lines.append((stream["stream"].get("service"), line))
        return lines

    def both():
        lines = loki_lines() or []
        req = [l for svc, l in lines if svc == "seckill-service" and "/voucher-order/seckill/" in l]
        batch = [l for svc, l in lines if svc == "seckill-service" and ("批量落库" in l or "逐条落库" in l)]
        return (req, batch) if req and batch else None

    took, (req, batch) = wait_until("Loki 中出现两类日志", both, 90, 3)
    print(f"  Loki 查询 {{project=~\".+\"}} |= \"{trace_id}\"（{took:.0f}s 后可查）：")
    print("    请求日志：" + req[0][:160])
    print("    落库日志：" + batch[0][:160])
    check("访问日志带同一个 traceId（结构化字段）", f'"traceId":"{trace_id}"' in req[0], req[0])
    check("异步落库日志的 traceIds 包含下单请求的 traceId", trace_id in batch[0], batch[0])

    def jaeger_spans():
        s, r = http("GET", f"{args.jaeger}/api/traces/{trace_id}")
        if s != 200 or not r or not r.get("data"):
            return None
        procs = r["data"][0]["processes"]
        return sorted({p["serviceName"] for p in procs.values()})

    try:
        _, services = wait_until("Jaeger 中出现链路", jaeger_spans, 60, 3)
        check(f"Jaeger 能按同一个 traceId 查到链路（服务：{', '.join(services)}）", "seckill-service" in services, services)
    except TimeoutError as e:
        check("Jaeger 能按同一个 traceId 查到链路（需叠加 docker-compose.tracing.yml）", False, e)

    s, ds = http("GET", f"{args.grafana}/api/datasources",
                 headers={"Authorization": "Basic " + __import__("base64").b64encode(args.grafana_auth.encode()).decode()})
    names = {d["uid"]: d for d in (ds or [])}
    check("Grafana 已配置 Loki 数据源，traceId 链接到 Jaeger",
          "loki" in names and any(f.get("datasourceUid") == "jaeger" for f in names["loki"]["jsonData"].get("derivedFields", [])),
          list(names))
    check("Grafana 已配置 Jaeger 数据源，span 可跳回日志",
          "jaeger" in names and names["jaeger"]["jsonData"].get("tracesToLogsV2", {}).get("datasourceUid") == "loki", list(names))


# ---------------------------------------------------------------- 告警闭环


def webhook_messages():
    s, r = http("GET", f"{args.webhook}/messages")
    return r if s == 200 else []


def drill_alert():
    print("== 场景 alert：制造超卖风险，验证 P0 告警送达 IM 且带处理手册")
    vid = make_voucher(100, "可观测演练-alert")
    before = len(webhook_messages())
    t0 = time.time()
    redis("INCRBY", f"seckill:stock:{vid}", "7")
    print(f"  券 {vid}：Redis 库存 +7（gap = -7），等待 SeckillOversellRisk（for: 1m）…")

    def firing():
        for m in webhook_messages()[before:]:
            if m["alertname"] == "SeckillOversellRisk" and m["status"] == "firing" and f"券 {vid} " in m["text"]:
                return m
        return None

    try:
        took, msg = wait_until("告警送达 im-webhook", firing, 240, 5)
        print("  收到告警消息：\n    " + msg["text"].replace("\n", "\n    "))
        check(f"P0 告警 {took:.0f}s 内送达（规则 for 1m + 抓取 / 评估 / 分组等待）", took <= 180, f"{took:.0f}s")
        check("P0 走紧急通道（@所有人）", msg["urgent"] is True, msg)
        check("消息带 runbook 链接", "docs/runbook/seckill-stock-gap.md" in msg["text"], msg["text"])
    finally:
        redis("DECRBY", f"seckill:stock:{vid}", "7")
    print("  已改回 Redis 库存，等待恢复通知 …")

    def resolved():
        for m in webhook_messages()[before:]:
            if m["alertname"] == "SeckillOversellRisk" and m["status"] == "resolved" and f"券 {vid} " in m["text"]:
                return m
        return None

    try:
        took, _ = wait_until("恢复通知", resolved, 300, 5)
        check(f"故障消除后收到恢复通知（{took:.0f}s）", True)
    except TimeoutError as e:
        check("故障消除后收到恢复通知", False, e)
    s, r = http("GET", f"{args.alertmanager}/api/v2/status")
    check("Alertmanager 运行中、配置已加载", s == 200 and r and "config" in r, s)
    print(f"  告警演练总耗时 {time.time() - t0:.0f}s")


# ---------------------------------------------------------------- 服务治理


class Load:
    def __init__(self, paths, token, threads):
        self.paths, self.token, self.threads = paths, token, threads
        self.samples = []  # (t, path, ok, latency, degraded)
        self.stop = threading.Event()
        self.lock = threading.Lock()

    def worker(self, i):
        n = i
        while not self.stop.is_set():
            path = self.paths[n % len(self.paths)]
            n += 1
            t = time.time()
            s, r = api("GET", path, token=self.token, timeout=10)
            lat = time.time() - t
            ok = s == 200 and r is not None and r.get("success")
            degraded = ok and any(isinstance(u, dict) and str(u.get("nickName", "")).startswith("用户")
                                  for u in (r.get("data") or []) if isinstance(r.get("data"), list))
            with self.lock:
                self.samples.append((t, path, ok, lat, degraded))
            time.sleep(0.02)

    def start(self):
        self.ex = cf.ThreadPoolExecutor(self.threads)
        for i in range(self.threads):
            self.ex.submit(self.worker, i)

    def close(self):
        self.stop.set()
        self.ex.shutdown(wait=True)

    def window(self, a, b):
        with self.lock:
            xs = [x for x in self.samples if a <= x[0] < b]
        lats = sorted(x[3] for x in xs)
        p99 = lats[int(len(lats) * 0.99) - 1] if lats else 0
        return {"n": len(xs), "errors": sum(1 for x in xs if not x[2]), "p99": p99,
                "degraded": sum(1 for x in xs if x[4]), "slow": sum(1 for x in xs if x[3] > 0.25)}


def fmt(w):
    return (f"请求 {w['n']}，失败 {w['errors']}，P99 {w['p99'] * 1000:.1f}ms，"
            f"降级响应 {w['degraded']}，>250ms {w['slow']}")


def circuit_state():
    v = service_metric("hmdp_circuit_state")
    return next(iter(v.values()), None)


def drill_degrade():
    print("== 场景 degrade：停掉 user-service，blog 接口不受影响")
    tokens = make_tokens(20, "odeg")
    blog_id = 4
    for token, _ in tokens:  # 让笔记有点赞用户：/blog/likes/{id} 每次都会调 user-service
        if redis("GETBIT", f"blog:liked:bit:{blog_id}", str(_)) != "1":
            api("PUT", f"/blog/like/{blog_id}", token=token)
    load = Load([f"/blog/likes/{blog_id}", "/blog/hot?current=1"], tokens[0][0], args.threads)
    load.start()
    try:
        time.sleep(3)
        t_base = time.time()
        time.sleep(args.window)
        base = load.window(t_base, time.time())
        print(f"  平时：{fmt(base)}")

        def fallback_total():
            return sum(service_metric("hmdp_downstream_fallback_total").values())

        fb_before = fallback_total()
        t_stop = time.time()
        dc("stop", "user-service")
        print("  已停止 user-service")
        took, _ = wait_until("熔断打开", lambda: circuit_state() == 2, 60, 0.5)
        t_open = time.time()
        print(f"  熔断打开（停止后 {t_open - t_stop:.1f}s）")
        time.sleep(args.window)
        trans = load.window(t_stop, t_open)
        steady = load.window(t_open, time.time())
        print(f"  过渡期（停止 → 熔断打开）：{fmt(trans)}")
        print(f"  熔断打开后：{fmt(steady)}")
        down = load.window(t_stop, time.time())
        check("user-service 停止期间 blog 接口 0 错误", down["errors"] == 0, fmt(down))
        fb = {re.search(r'source="(\w+)"', k).group(1): v for k, v in service_metric("hmdp_downstream_fallback_total").items()}
        fb_delta = sum(fb.values()) - fb_before
        print(f"  降级返回的用户数累计：本地缓存 {fb.get('cache', 0):.0f}，占位 {fb.get('placeholder', 0):.0f}（本阶段 +{fb_delta:.0f}）")
        check("期间返回的是降级数据（hmdp_downstream_fallback_total 增长）", fb_delta > 0, fb)
        limit = max(2 * base["p99"], 0.02)
        check(f"熔断打开后 P99 ≤ 平时 2 倍（{steady['p99'] * 1000:.1f}ms ≤ {limit * 1000:.1f}ms）",
              steady["p99"] <= limit, fmt(steady))
        check("过渡期请求受 300ms 超时约束（无秒级长尾）", trans["p99"] < 1.0, fmt(trans))

        t_start = time.time()
        dc("start", "user-service")
        wait_until("user-service 健康", lambda: "healthy" in dc("ps", "--format", "{{.Status}}", "user-service"), 120, 1)
        healthy_at = time.time()
        took, _ = wait_until("熔断关闭", lambda: circuit_state() == 0, 90, 0.5)
        print(f"  user-service 恢复健康（{healthy_at - t_start:.1f}s），熔断在 {took:.1f}s 后关闭")
        check("恢复后 30s 内熔断自动关闭", took <= 30, f"{took:.1f}s")
        time.sleep(3)
        after = load.window(time.time() - 3, time.time())
        check("恢复后不再返回降级数据", after["degraded"] == 0 and after["errors"] == 0, fmt(after))
    finally:
        load.close()
        dc("start", "user-service", check=False)

    print("  手动强制降级开关")
    redis("SET", "config:degrade:blog-user", "1")
    redis("PUBLISH", "hmdp:local-cache:evict", "degrade|blog-user")
    try:
        wait_until("开关生效", lambda: next(iter(service_metric("hmdp_degrade_forced").values()), 0) == 1, 15, 0.5)
        s, r = api("GET", f"/blog/likes/{blog_id}", token=tokens[0][0])
        forced = service_metric("hmdp_downstream_requests_total")
        n_forced = sum(v for k, v in forced.items() if 'result="forced"' in k)
        check("打开开关后不再调用 user-service（result=forced 计数增长）", s == 200 and n_forced > 0, (s, n_forced))
    finally:
        redis("DEL", "config:degrade:blog-user")
        redis("PUBLISH", "hmdp:local-cache:evict", "degrade|blog-user")
    wait_until("开关关闭", lambda: next(iter(service_metric("hmdp_degrade_forced").values()), 1) == 0, 15, 0.5)
    check("关闭开关后恢复正常调用", True)


def main():
    global args
    ap = argparse.ArgumentParser(description="可观测与服务治理演练")
    ap.add_argument("--base", default="http://localhost:8081")
    ap.add_argument("--compose", default="-f deploy/docker-compose.yml -f deploy/docker-compose.monitoring.yml "
                                         "-f deploy/docker-compose.tracing.yml -f deploy/docker-compose.logging.yml")
    ap.add_argument("--loki", default="http://localhost:3100")
    ap.add_argument("--jaeger", default="http://localhost:16686")
    ap.add_argument("--grafana", default="http://localhost:3000")
    ap.add_argument("--grafana-auth", default="admin:" + os.environ.get("GRAFANA_ADMIN_PASSWORD", "admin"))
    ap.add_argument("--alertmanager", default="http://localhost:9093")
    ap.add_argument("--webhook", default="http://localhost:9097")
    ap.add_argument("--only", default="logs,alert,degrade")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--window", type=int, default=20, help="每个阶段的统计窗口（秒）")
    args = ap.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    steps = {"logs": drill_logs, "alert": drill_alert, "degrade": drill_degrade}
    for name in args.only.split(","):
        steps[name.strip()]()
    print("\n全部通过" if not failures else f"\n失败 {len(failures)} 项：{failures}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
