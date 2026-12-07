"""秒杀一致性演练：验证 outbox（S1-1）与库存对账（S1-2）。

场景（--only 选择，默认全部）：
  crash       发送前崩溃：开启故障注入，seckill 在 Lua 扣减成功后、发 Kafka 前按概率 os.Exit(1)，
              持续下单期间进程被反复杀掉、由 compose 拉起。停流量后等 outbox 清空，核对：
                - 每个返回给客户端的订单号，要么是有效订单、要么已作废，无静默丢单；
                - Redis 初始库存 − Redis 当前库存 == 有效订单数 == DB 扣减数；
                - relay 确实重发过（hmdp_seckill_outbox_resent_total 增长）。
  kafka-down  Kafka 整体不可用超过放弃时间：停掉 broker 后下单，确认超时条目被作废、库存回补、
              用户可以重新抢购；恢复 Kafka 后作废订单不会被迟到消息「复活」。
  drift       Redis 库存漂移（模拟哨兵切换丢写 / 扣减后无订单）：直接改 Redis 库存，
              确认 hmdp_seckill_stock_gap 发现差异，开启自动修正后以 DB 为准修正、gap 归零。

前置：主编排已启动
    docker compose -f deploy/docker-compose.yml up -d --build

用法（项目根目录，只依赖标准库）：
    python deploy/drills/seckill_consistency_drill.py
    python deploy/drills/seckill_consistency_drill.py --only crash --crash-prob 0.02
    python deploy/drills/seckill_consistency_drill.py --only drift

演练会用不同的环境变量重建 seckill-service（故障注入、缩短放弃时间、打开自动修正），结束时恢复默认配置。
"""
import argparse
import concurrent.futures as cf
import datetime as dt
import json
import os
import re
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


def dc(*cmd, check=True, env=None):
    full = ["docker", "compose", *shlex.split(args.compose), *cmd]
    p = subprocess.run(full, capture_output=True, text=True, encoding="utf-8", errors="replace",
                       env={**os.environ, **(env or {})})
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(full)} 失败：{p.stderr.strip()}")
    return p.stdout.strip()


def redis(*cmd):
    return dc("exec", "-T", "redis", "redis-cli", *cmd)


def sql(q):
    return dc("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "hmdp", "-tAc", q)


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
    except Exception:
        return 0, None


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


def metrics():
    """所有 seckill 副本的指标求和：{名称{标签}: 值}。"""
    out = {}
    ids = dc("ps", "-q", "seckill-service").split()
    for cid in ids:
        p = subprocess.run(["docker", "exec", cid, "wget", "-qO-", "http://localhost:9094/actuator/prometheus"],
                           capture_output=True, text=True, encoding="utf-8", errors="replace")
        for line in p.stdout.splitlines():
            if line.startswith("hmdp_seckill"):
                k, v = line.rsplit(" ", 1)
                out[k] = out.get(k, 0) + float(v)
    return out


def metric(name, **labels):
    want = ",".join(f'{k}="{v}"' for k, v in labels.items())
    key = f"{name}{{{want}}}" if want else name
    m = metrics()
    if key in m:
        return m[key]
    # gauge 在多个副本上各有一份：取最大值
    return max((v for k, v in m.items() if k == key), default=None)


def gauge(name, **labels):
    """多副本 gauge 取任一副本（每个副本都独立计算同一个值）。"""
    want = ",".join(f'{k}="{v}"' for k, v in labels.items())
    key = f"{name}{{{want}}}" if want else name
    vals = []
    for cid in dc("ps", "-q", "seckill-service").split():
        p = subprocess.run(["docker", "exec", cid, "wget", "-qO-", "http://localhost:9094/actuator/prometheus"],
                           capture_output=True, text=True, encoding="utf-8", errors="replace")
        for line in p.stdout.splitlines():
            if line.startswith(key + " "):
                vals.append(float(line.rsplit(" ", 1)[1]))
    return vals[0] if vals else None


# ---------------------------------------------------------------- 环境准备

DEFAULT_ENV = {"HMDP_ENV": "", "SECKILL_FAULT_EXIT_BEFORE_SEND": "0", "SECKILL_OUTBOX_GIVEUP_SECONDS": "300",
               "SECKILL_OUTBOX_RESEND_AFTER_SECONDS": "20", "SECKILL_RECONCILE_FIX": "false"}


def recreate_seckill(**overrides):
    env = {**DEFAULT_ENV, **overrides}
    desc = ", ".join(f"{k}={v}" for k, v in overrides.items()) or "默认配置"
    print(f"  重建 seckill-service（{desc}）")
    dc("up", "-d", "--no-deps", "--force-recreate", "--wait", "seckill-service", env=env)
    # 容器重建后 IP 可能变化：网关重新解析上游
    dc("restart", "frontend")
    wait_until("网关恢复", lambda: call("GET", "/shop-type/list")[0] == 200, 60)


def make_users(n):
    have = int(sql("select count(*) from tb_user where nick_name like 'cdrill_%'"))
    if have < n:
        sql(f"insert into tb_user (phone, nick_name) select '17' || lpad((g + {have})::text, 9, '0'), "
            f"'cdrill_' || (g + {have}) from generate_series(1, {n - have}) g")
    ids = sql(f"select id from tb_user where nick_name like 'cdrill_%' order by id limit {n}").split()
    lines, tokens = [], []
    for uid in ids:
        token = "cdrill-" + uuid.uuid4().hex
        tokens.append((token, int(uid)))
        lines.append(f"HSET login:token:{token} id {uid} nickName cdrill_{uid} icon ''")
        lines.append(f"EXPIRE login:token:{token} 7200")
    subprocess.run(["docker", "compose", *shlex.split(args.compose), "exec", "-T", "redis", "redis-cli"],
                   input="\n".join(lines) + "\n", capture_output=True, text=True, check=True)
    return tokens


def make_voucher(stock, title):
    # 用数据库时钟算活动时间：宿主机时钟与容器可能有偏差
    now = dt.datetime.strptime(sql("select to_char(LOCALTIMESTAMP, 'YYYY-MM-DD HH24:MI:SS')"), "%Y-%m-%d %H:%M:%S")
    s, r = call("POST", "/voucher/seckill", body={
        "shopId": 1, "title": title, "payValue": 100, "actualValue": 200, "stock": stock,
        "beginTime": (now - dt.timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S"),
        "endTime": (now + dt.timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S")})
    assert r and r["success"], (s, r)
    return r["data"]


def outbox_size():
    return int(redis("ZCARD", "seckill:outbox") or 0)


def order_counts(vid):
    out = sql(f"select status, count(*) from tb_voucher_order where voucher_id = {vid} group by status")
    counts = {}
    for line in out.splitlines():
        st, n = line.split("|")
        counts[int(st)] = int(n)
    return counts


def consumer_lag():
    """seckill-order-group 的总积压；消费组正在 rebalance（崩溃进程留下的成员要等会话超时才被踢出）时返回 None。"""
    out = dc("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
             "--describe", "--group", "seckill-order-group", check=False)
    if "rebalancing" in out:
        return None
    lag = 0
    for line in out.splitlines():
        cols = line.split()
        if len(cols) >= 6 and cols[1] == "seckill.orders" and cols[5].isdigit():
            lag += int(cols[5])
    return lag


def settle_orders(vid, timeout=300):
    """等 outbox 清空、消费组积压归零、订单数连续 3 次不变。"""
    print("  等待 outbox 清空、消费积压归零 …")
    start = time.time()
    last, stable = None, 0

    def settled():
        nonlocal last, stable
        if outbox_size() != 0 or consumer_lag() != 0:
            stable = 0
            return False
        cur = order_counts(vid)
        stable = stable + 1 if cur == last else 0
        last = cur
        return stable >= 3

    wait_until("outbox 清空且订单全部落库", settled, timeout, 2)
    print(f"  已收敛（{time.time() - start:.0f}s），订单状态分布：{last}")
    return last


# ---------------------------------------------------------------- 场景：发送前崩溃


def drill_crash():
    print(f"== 场景 crash：Lua 成功后按 {args.crash_prob:.1%} 概率退出进程")
    stock = args.users
    tokens = make_users(args.users)
    vid = make_voucher(stock, "一致性演练-crash")
    resent_before = metric("hmdp_seckill_outbox_resent_total", result="ok") or 0
    recreate_seckill(HMDP_ENV="drill", SECKILL_FAULT_EXIT_BEFORE_SEND=str(args.crash_prob))

    lock = threading.Lock()
    returned = []      # 客户端拿到的订单号
    ambiguous = set()  # 请求中途连接断开的用户（可能已扣减）
    restarts_seen = set()
    pending = list(tokens)

    def worker():
        while True:
            with lock:
                if not pending:
                    return
                token, uid = pending.pop()
            for attempt in range(30):
                s, r = call("POST", f"/voucher-order/seckill/{vid}", token)
                if s == 200 and r is not None:
                    if r.get("success"):
                        with lock:
                            returned.append(int(r["data"]))
                    break  # 成功 / 重复下单 / 售罄都结束
                with lock:
                    ambiguous.add(uid)
                time.sleep(0.5)

    start = time.time()
    with cf.ThreadPoolExecutor(args.threads) as ex:
        futs = [ex.submit(worker) for _ in range(args.threads)]
        while not all(f.done() for f in futs):
            for line in dc("ps", "--format", "{{.Name}} {{.Status}}", "seckill-service").splitlines():
                restarts_seen.add(line)
            time.sleep(1)
    restarts = dc("ps", "-a", "--format", "{{.Name}}", "seckill-service").split()
    rc = sum(int(subprocess.run(["docker", "inspect", "-f", "{{.RestartCount}}", n], capture_output=True,
                                text=True).stdout.strip() or 0) for n in restarts)
    print(f"  下单完成：{time.time() - start:.0f}s，客户端拿到订单号 {len(returned)} 个，"
          f"中途断开的用户 {len(ambiguous)} 个，seckill 进程被故障注入杀掉并重启 {rc} 次")
    check("故障注入确实触发了进程崩溃", rc > 0, "调大 --crash-prob 或 --users")

    recreate_seckill()  # 关掉故障注入再等收敛，避免 relay 所在进程也被杀
    counts = settle_orders(vid)
    valid = sum(n for st, n in counts.items() if st != 4)
    voided = counts.get(4, 0)

    landed = {}
    for line in sql(f"select id, status from tb_voucher_order where voucher_id = {vid}").splitlines():
        i, st = line.split("|")
        landed[int(i)] = int(st)
    lost = [o for o in returned if o not in landed]
    check("无静默丢单：每个返回给客户端的订单号都已落库（有效或已作废）", not lost, f"{len(lost)} 个订单号不存在：{lost[:5]}")
    redis_stock = int(redis("GET", f"seckill:stock:{vid}"))
    db_stock = int(sql(f"select stock from tb_seckill_voucher where voucher_id = {vid}"))
    check(f"Redis 扣减数 == 有效订单数（初始 {stock} − Redis {redis_stock} = {stock - redis_stock}，有效订单 {valid}）",
          stock - redis_stock == valid, f"差 {stock - redis_stock - valid}")
    check(f"DB 扣减数 == 有效订单数（DB 库存 {db_stock}）", stock - db_stock == valid, f"差 {stock - db_stock - valid}")
    dup = sql(f"select count(*) from (select user_id from tb_voucher_order where voucher_id = {vid} and status <> 4 "
              f"group by user_id having count(*) > 1) t")
    check("一人一单：没有用户拥有两笔有效订单", dup == "0", dup)
    resent = (metric("hmdp_seckill_outbox_resent_total", result="ok") or 0)
    # 重建容器后计数器从 0 开始：用日志确认 relay 重发过
    logs = dc("logs", "--since", f"{int(time.time() - start) + 60}s", "seckill-service", check=False)
    relayed = len(re.findall(r"outbox relay：已重发", logs))
    print(f"  有效订单 {valid}，已作废 {voided}；relay 重发日志 {relayed} 条（计数器 {resent_before:.0f} → {resent:.0f}）")
    check("崩溃窗口里的订单由 relay 从 outbox 补发", relayed > 0 or resent > resent_before,
          "没有看到 relay 重发（崩溃都发生在没有订单的时刻？）")
    print(f"  中途断开的 {len(ambiguous)} 个用户：请求时进程被杀，客户端没拿到订单号，但扣减已写入 outbox，"
          f"订单由 relay 补发（用户在「我的订单」里能看到）")


# ---------------------------------------------------------------- 场景：Kafka 整体不可用


def drill_kafka_down():
    giveup = args.giveup
    print(f"== 场景 kafka-down：停掉 Kafka 超过放弃时间（{giveup}s）")
    tokens = make_users(args.users)[:20]
    stock = 50
    vid = make_voucher(stock, "一致性演练-kafka-down")
    recreate_seckill(SECKILL_OUTBOX_GIVEUP_SECONDS=str(giveup), SECKILL_OUTBOX_RESEND_AFTER_SECONDS="10")
    dc("stop", "kafka")
    print("  Kafka 已停止")
    try:
        orders = []
        for token, _ in tokens[:10]:
            s, r = call("POST", f"/voucher-order/seckill/{vid}", token)
            if s == 200 and r and r.get("success"):
                orders.append(int(r["data"]))
        check("Kafka 不可用时下单接口仍返回订单号（Lua 扣减 + 写 outbox）", len(orders) == 10, f"只成功 {len(orders)} 笔")
        check("扣减后 Redis 库存 = 初始 − 10", int(redis("GET", f"seckill:stock:{vid}")) == stock - 10)
        status = call("GET", f"/voucher-order/status/{orders[0]}", tokens[0][0])[1]
        check("放弃前订单状态为排队中（0）", status and status.get("data") == 0, status)
        took, _ = wait_until("outbox 条目被作废", lambda: outbox_size() == 0, giveup + 90, 3)
        print(f"  outbox 清空（{took:.0f}s）")
        st = [call("GET", f"/voucher-order/status/{o}", tokens[0][0])[1] for o in orders]
        check("作废后订单状态为下单失败（-1）", all(x and x.get("data") == -1 for x in st), st[:3])
        check("库存已回补到初始值", int(redis("GET", f"seckill:stock:{vid}")) == stock,
              redis("GET", f"seckill:stock:{vid}"))
        counts = order_counts(vid)
        check("DB 中是 10 条作废占位订单（status=4），没有扣 DB 库存",
              counts == {4: 10} and sql(f"select stock from tb_seckill_voucher where voucher_id = {vid}") == str(stock),
              counts)
    finally:
        dc("start", "kafka")
        wait_until("Kafka 恢复", lambda: "healthy" in dc("ps", "--format", "{{.Status}}", "kafka"), 120, 3)
        print("  Kafka 已恢复")
    # 用户可以重新抢购，且新订单正常落库
    token = tokens[0][0]
    s, r = call("POST", f"/voucher-order/seckill/{vid}", token)
    check("作废后同一用户可以重新抢购", s == 200 and r and r.get("success"), r)
    if r and r.get("success"):
        new_id = int(r["data"])
        wait_until("新订单落库", lambda: sql(f"select status from tb_voucher_order where id = {new_id}") == "1", 90, 2)
        check("恢复后新订单正常落库", True)
    time.sleep(10)
    counts = order_counts(vid)
    check("作废订单没有被迟到消息复活（仍是 10 条 status=4 + 1 条新订单）", counts == {4: 10, 1: 1}, counts)
    recreate_seckill()


# ---------------------------------------------------------------- 场景：库存漂移


def drill_drift():
    print("== 场景 drift：直接修改 Redis 库存，验证对账发现与修正")
    stock = 100
    vid = make_voucher(stock, "一致性演练-drift")
    recreate_seckill()  # 先只告警、不修正
    time.sleep(2)
    wait_until("gap 指标出现且为 0", lambda: gauge("hmdp_seckill_stock_gap", voucher=vid) == 0, 60, 2)
    check("新券的 hmdp_seckill_stock_gap = 0", True)

    print("  A：Redis 库存比 DB 多 5（模拟哨兵切换丢失扣减）")
    redis("INCRBY", f"seckill:stock:{vid}", "5")
    took, _ = wait_until("gap 变为 -5", lambda: gauge("hmdp_seckill_stock_gap", voucher=vid) == -5, 60, 2)
    check(f"对账发现超卖风险 gap=-5（{took:.0f}s）", True)
    time.sleep(50)
    check("默认只告警不修正（SECKILL_RECONCILE_FIX=false）", int(redis("GET", f"seckill:stock:{vid}")) == stock + 5)

    recreate_seckill(SECKILL_RECONCILE_FIX="true")
    took, _ = wait_until("自动修正到 DB 库存", lambda: int(redis("GET", f"seckill:stock:{vid}")) == stock, 120, 2)
    check(f"开启修正后 Redis 库存被改回 DB 值 {stock}（{took:.0f}s）", True)
    wait_until("gap 归零", lambda: gauge("hmdp_seckill_stock_gap", voucher=vid) == 0, 60, 2)
    check("gap 归零", True)

    print("  B：Redis 库存比 DB 少 3（模拟扣减后订单丢失）")
    redis("DECRBY", f"seckill:stock:{vid}", "3")
    took, _ = wait_until("gap 变为 +3", lambda: gauge("hmdp_seckill_stock_gap", voucher=vid) == 3, 60, 2)
    check(f"对账发现少卖 gap=+3（{took:.0f}s）", True)
    took, _ = wait_until("自动修正", lambda: int(redis("GET", f"seckill:stock:{vid}")) == stock, 120, 2)
    check(f"Redis 库存被调回 {stock}（{took:.0f}s）", True)
    up = metric("hmdp_seckill_reconcile_fixed_total", direction="up") or 0
    down = metric("hmdp_seckill_reconcile_fixed_total", direction="down") or 0
    check(f"修正计数 up={up:.0f} down={down:.0f}", up >= 1 and down >= 1)
    recreate_seckill()


# ---------------------------------------------------------------- 主流程


def main():
    global args
    ap = argparse.ArgumentParser(description="秒杀一致性演练（outbox / 库存对账）")
    ap.add_argument("--base", default="http://localhost:8081")
    ap.add_argument("--compose", default="-f deploy/docker-compose.yml")
    ap.add_argument("--only", default="crash,kafka-down,drift")
    ap.add_argument("--users", type=int, default=800, help="crash 场景的下单用户数（= 券库存）")
    ap.add_argument("--threads", type=int, default=16)
    ap.add_argument("--crash-prob", type=float, default=0.01, help="Lua 成功后退出进程的概率")
    ap.add_argument("--giveup", type=int, default=60, help="kafka-down 场景的 outbox 放弃时间（秒）")
    args = ap.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    steps = {"crash": drill_crash, "kafka-down": drill_kafka_down, "drift": drill_drift}
    try:
        for name in args.only.split(","):
            steps[name.strip()]()
    finally:
        try:
            if "healthy" not in dc("ps", "--format", "{{.Status}}", "kafka", check=False):
                dc("start", "kafka", check=False)
        except Exception:  # noqa: BLE001
            pass
    print("\n全部通过" if not failures else f"\n失败 {len(failures)} 项：{failures}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
