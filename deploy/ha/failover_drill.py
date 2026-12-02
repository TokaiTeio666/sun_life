"""存储层高可用故障演练：在持续流量下依次杀掉 Redis 主库、PostgreSQL 主库、一个 Kafka broker，
统计每类请求的中断时长，最后核对秒杀订单没有丢失、库存一致。

前置：HA 编排已启动
    docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.ha.yml up -d --build

用法（项目根目录执行，只依赖标准库）：
    python deploy/ha/failover_drill.py                       # 三项全做
    python deploy/ha/failover_drill.py --only redis,pg       # 只演练部分
    python deploy/ha/failover_drill.py --compose "-p hmdptest -f deploy/docker-compose.yml -f deploy/docker-compose.ha.yml"

故障用 docker kill（SIGKILL，模拟进程崩溃 / 宕机），不是优雅停机。
被杀的节点随后重新启动，脚本会确认它以从库 / follower 身份重新加入集群。
"""
import argparse
import datetime as dt
import json
import shlex
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

args = None
failures = []

# ---------------------------------------------------------------- 基础工具


def dc(*cmd, check=True):
    """docker compose <编排参数> <cmd>，返回 stdout。"""
    full = ["docker", "compose", *shlex.split(args.compose), *cmd]
    p = subprocess.run(full, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(full)} 失败：{p.stderr.strip()}")
    return p.stdout.strip()


def exec_in(service, *cmd, check=True):
    return dc("exec", "-T", service, *cmd, check=check)


def call(method, path, token=None, body=None, timeout=5):
    data, hdrs = None, {}
    if body is not None:
        data = json.dumps(body).encode()
        hdrs["Content-Type"] = "application/json"
    if token:
        hdrs["authorization"] = token
    req = urllib.request.Request(args.base + path, data=data, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            text = resp.read().decode()
            return resp.status, (json.loads(text) if text else None)
    except urllib.error.HTTPError as e:
        return e.code, None
    except Exception:  # 连接失败 / 超时
        return 0, None


def check(name, cond, detail=""):
    print(("  [OK]   " if cond else "  [FAIL] ") + name + ("" if cond else f"  -> {detail}"))
    if not cond:
        failures.append(name)


def wait_until(desc, fn, timeout):
    start = time.time()
    while time.time() - start < timeout:
        try:
            v = fn()
            if v:
                return time.time() - start, v
        except Exception:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"等待超时（{timeout}s）：{desc}")


# ---------------------------------------------------------------- 拓扑探测

PG_NODES = ["postgres", "postgres-replica"]
SENTINELS = ["redis-sentinel-1", "redis-sentinel-2", "redis-sentinel-3"]


_ip_to_service = {}


def service_of_ip(ip):
    """哨兵返回的是固定 IP，换算成 compose 服务名（从编排配置里读 ipv4_address）。"""
    if not _ip_to_service:
        cfg = json.loads(dc("config", "--format", "json"))
        for name, svc in cfg["services"].items():
            for net in (svc.get("networks") or {}).values():
                if net and net.get("ipv4_address"):
                    _ip_to_service[net["ipv4_address"]] = name
    return _ip_to_service.get(ip, ip)


def redis_master():
    for s in SENTINELS:
        out = exec_in(s, "redis-cli", "-p", "26379", "sentinel", "get-master-addr-by-name", "mymaster", check=False)
        if out:
            return service_of_ip(out.splitlines()[0].strip())
    raise RuntimeError("所有哨兵都不可达")


def redis(*cmd):
    return exec_in(redis_master(), "redis-cli", *cmd)


def pg_role(node):
    out = exec_in(node, "psql", "-U", "postgres", "-tAc", "select pg_is_in_recovery()", check=False)
    return {"f": "primary", "t": "standby"}.get(out, "down")


def pg_primary():
    for n in PG_NODES:
        if pg_role(n) == "primary":
            return n
    return None


def sql(q):
    return exec_in(pg_primary(), "psql", "-U", "postgres", "-d", "hmdp", "-tAc", q)


# ---------------------------------------------------------------- 持续流量


class Load:
    """后台持续请求，记录每类请求每次的成败，用于计算中断时长。"""

    KINDS = ["read", "redis_write", "pg_write", "seckill"]

    def __init__(self, tokens, voucher_id):
        self.tokens = tokens
        self.next_token = 0
        self.voucher_id = voucher_id
        self.events = []  # (time, kind, ok)
        self.orders = []  # 下单成功返回的订单号
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def record(self, kind, ok):
        with self.lock:
            self.events.append((time.time(), kind, ok))

    def run(self):
        sign_token = self.tokens[0][0]
        while not self.stop.is_set():
            s, r = call("GET", "/shop/1")
            self.record("read", s == 200 and r and r["success"])
            s, r = call("POST", "/user/sign", sign_token)  # SETBIT
            self.record("redis_write", s == 200 and r and r["success"])
            s, r = call("PUT", "/shop", body={"id": 1, "name": "演练-" + uuid.uuid4().hex[:6]})  # UPDATE + 删缓存
            self.record("pg_write", s == 200 and r and r["success"])
            if self.next_token < len(self.tokens):
                token = self.tokens[self.next_token][0]
                s, r = call("POST", f"/voucher-order/seckill/{self.voucher_id}", token)
                ok = s == 200 and r and r["success"]
                if ok:
                    self.next_token += 1  # 失败的用户下一轮重试（模拟用户重新点击）
                    with self.lock:
                        self.orders.append(r["data"])
                self.record("seckill", ok)
            time.sleep(0.1)

    def window(self, since):
        """返回 {kind: (请求数, 失败数, 最长连续失败秒数)}"""
        with self.lock:
            ev = [e for e in self.events if e[0] >= since]
        out = {}
        for k in self.KINDS:
            xs = [(t, ok) for t, kind, ok in ev if kind == k]
            longest, fail_start = 0.0, None
            for t, ok in xs:
                if not ok and fail_start is None:
                    fail_start = t
                elif ok and fail_start is not None:
                    longest = max(longest, t - fail_start)
                    fail_start = None
            if fail_start is not None:
                longest = max(longest, xs[-1][0] - fail_start)
            out[k] = (len(xs), sum(1 for _, ok in xs if not ok), longest)
        return out


def report(load, since, title):
    print(f"  {title} 期间各类请求：")
    for k, (n, bad, longest) in load.window(since).items():
        print(f"    {k:<12} 请求 {n:>4}  失败 {bad:>3}  最长中断 {longest:5.1f}s")


def settle(load, seconds):
    """故障恢复后再跑一会儿，并确认各类请求都已恢复成功。"""
    time.sleep(seconds)
    recent = load.window(time.time() - 3)
    for k, (n, bad, _) in recent.items():
        if n:
            check(f"{k} 已恢复（最近 3 秒无失败）", bad == 0, f"{bad}/{n} 失败")


# ---------------------------------------------------------------- 演练


def drill_redis(load):
    print("== Redis：杀掉当前主库")
    old = redis_master()
    print(f"  当前主库 {old}，docker kill")
    t0 = time.time()
    dc("kill", old)
    took, new = wait_until("哨兵选出新主", lambda: (m := redis_master()) != old and m, 60)
    print(f"  哨兵切换完成：新主库 {new}（{took:.1f}s）")
    settle(load, 8)
    report(load, t0, "Redis 切换")
    dc("start", old)
    wait_until(f"{old} 作为从库重新加入", lambda: "role:slave" in exec_in(old, "redis-cli", "info", "replication"), 60)
    check(f"旧主 {old} 已作为从库重新加入", True)


def drill_pg(load):
    print("== PostgreSQL：杀掉当前主库")
    old = pg_primary()
    other = [n for n in PG_NODES if n != old][0]
    print(f"  当前主库 {old}，docker kill")
    t0 = time.time()
    dc("kill", old)
    took, _ = wait_until(f"{other} 被提升为主库", lambda: pg_role(other) == "primary", 90)
    print(f"  pg-monitor 切换完成：新主库 {other}（{took:.1f}s）")
    settle(load, 8)
    report(load, t0, "PostgreSQL 切换")
    dc("start", old)
    took, _ = wait_until(f"{old} 作为从库重新加入", lambda: pg_role(old) == "standby", 180)
    check(f"旧主 {old} 已作为从库重新加入（{took:.1f}s）", True)
    rep = exec_in(other, "psql", "-U", "postgres", "-tAc", "select application_name || ':' || state from pg_stat_replication")
    check("新主库上能看到流复制连接", "streaming" in rep, rep)


def drill_kafka(load):
    print("== Kafka：杀掉一个 broker")
    victim = "kafka-2"
    t0 = time.time()
    dc("kill", victim)
    print(f"  docker kill {victim}，剩余 2 个 broker（min.insync.replicas=2，仍可写）")
    settle(load, 15)
    report(load, t0, "Kafka broker 宕机")
    dc("start", victim)

    def isr_full():
        out = exec_in("kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
                      "--describe", "--under-replicated-partitions")
        return out.strip() == ""

    took, _ = wait_until("所有分区副本重新同步（ISR 恢复）", isr_full, 120)
    check(f"{victim} 重新加入，无副本不足的分区（{took:.1f}s）", True)


# ---------------------------------------------------------------- 主流程


def setup():
    n = args.users
    have = int(sql("select count(*) from tb_user"))
    if have < n:
        sql(f"insert into tb_user (phone, nick_name) select '19' || lpad(g::text, 9, '0'), "
            f"'drill_' || g from generate_series(1, {n - have}) g on conflict do nothing")
    ids = sql(f"select id from tb_user order by id limit {n}").split()
    tokens = []
    master = redis_master()
    lines = []
    for uid in ids:
        token = "drill-" + uuid.uuid4().hex
        tokens.append((token, int(uid)))
        lines.append(f"HSET login:token:{token} id {uid} nickName drill_{uid} icon ''")
        lines.append(f"EXPIRE login:token:{token} 7200")
    subprocess.run(["docker", "compose", *shlex.split(args.compose), "exec", "-T", master, "redis-cli"],
                   input="\n".join(lines) + "\n", capture_output=True, text=True, check=True)
    now = dt.datetime.now()
    _, r = call("POST", "/voucher/seckill", body={
        "shopId": 1, "title": "故障演练券", "payValue": 100, "actualValue": 200, "stock": 100000,
        "beginTime": (now - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S"),
        "endTime": (now + dt.timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")})
    assert r and r["success"], r
    return tokens, r["data"]


def verify(load, vid):
    print("== 数据核对")
    expected = len(load.orders)

    def landed():
        return int(sql(f"select count(*) from tb_voucher_order where voucher_id = {vid}")) >= expected

    try:
        took, _ = wait_until("全部订单落库", landed, 120)
    except TimeoutError:
        pass
    db_orders = int(sql(f"select count(*) from tb_voucher_order where voucher_id = {vid}"))
    landed_ids = set(sql(f"select id from tb_voucher_order where voucher_id = {vid}").split())
    missing = [o for o in load.orders if str(o) not in landed_ids]
    # 没落库的订单：状态 -1 = 消息最终没发出去，库存已退回并明确告知用户失败（不算丢单）；0 = 用户一直看到排队中（丢单）
    token = load.tokens[0][0]
    statuses = [call("GET", f"/voucher-order/status/{o}", token)[1] for o in missing]
    failed = sum(1 for r in statuses if r and r.get("data") == -1)
    lost = len(missing) - failed
    print(f"  下单成功 {expected} 笔：落库 {db_orders} 笔，发送失败并已告知用户 {failed} 笔")
    check("无静默丢单（每笔订单要么落库，要么状态为下单失败）", lost == 0, f"{lost} 笔一直处于排队中")
    db_stock = int(sql(f"select stock from tb_seckill_voucher where voucher_id = {vid}"))
    check("DB 库存 = 初始库存 - 订单数（不超卖）", db_stock == 100000 - db_orders, db_stock)
    redis_stock = int(redis("GET", f"seckill:stock:{vid}"))
    diff = redis_stock - db_stock
    if diff == 0:
        check("Redis 库存 = DB 库存", True)
    else:
        # Redis 主从是异步复制：主库被 SIGKILL 时最后几条扣减可能没传到从库
        print(f"  [WARN] Redis 库存比 DB 多 {diff}（异步复制丢失了切换前最后 {diff} 次扣减），"
              f"这些库存会被再次卖出，DB 的 stock >= n 条件兜底不超卖；对账见 docs/high-availability.md")
    dlt = exec_in("kafka", "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092",
                  "--topic", "seckill.orders.DLT", check=False)
    total = sum(int(x.rsplit(":", 1)[1]) for x in dlt.split() if ":" in x)
    print(f"  死信主题累计消息数：{total}（演练前后对比，应不增加）")


def main():
    global args
    ap = argparse.ArgumentParser(description="存储层高可用故障演练")
    ap.add_argument("--base", default="http://localhost:8081")
    ap.add_argument("--compose", default="-f deploy/docker-compose.yml -f deploy/docker-compose.ha.yml")
    ap.add_argument("--only", default="redis,pg,kafka")
    ap.add_argument("--users", type=int, default=3000, help="预生成的下单用户数（一人一单）")
    args = ap.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    tokens, vid = setup()
    print(f"准备完成：{len(tokens)} 个用户 token，秒杀券 {vid}")
    load = Load(tokens, vid)
    load.thread.start()
    time.sleep(3)
    steps = {"redis": drill_redis, "pg": drill_pg, "kafka": drill_kafka}
    try:
        for name in args.only.split(","):
            steps[name.strip()](load)
    finally:
        load.stop.set()
        load.thread.join()
    verify(load, vid)
    print("\n全部通过" if not failures else f"\n失败 {len(failures)} 项：{failures}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
