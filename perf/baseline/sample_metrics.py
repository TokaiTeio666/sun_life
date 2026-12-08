#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
压测期间按固定间隔抓 Prometheus 指标，落成 CSV，给《容量基线报告》的瓶颈归因用。

分机基线一般直接截 Grafana；本机基线（被测机 = 压测机）没有第二台机器看盘，
一边跑 JMeter 一边用这个脚本把关键指标记下来，跑完对着时间窗口看哪个先饱和。

用法（监控编排已启动）：
  python perf/baseline/sample_metrics.py --duration 600 --out perf/baseline/results/metrics.csv
  # 另一个终端跑 baseline.py knee / scale

列：时间、接口 QPS / P99 / 5xx、各容器 CPU、DB 并发闸（等连接）、PostgreSQL 活跃会话与锁等待、Redis 命令数。
只用标准库，需要 Python 3.8+。

> Go 版说明：容器名是 compose 默认的 sun_life-<service>-N；Go 服务没有 Hikari 连接池指标，
> 改用 hmdp_db_gate_active（回源 DB 并发闸内请求数）/ hmdp_overload_rejected_total（过载拒绝速率）。
"""
import argparse
import csv
import json
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime

# 列名 -> PromQL。容器名来自 compose 默认命名（4 个服务各副本是 sun_life-<service>-N），
# 中间件是 docker-compose 里固定的 container_name（hmdp-redis / hmdp-postgres / hmdp-kafka）。
QUERIES = {
    # 接口层：HTTP QPS / 全局 P99 / 5xx 速率
    "qps": "sum(rate(http_server_requests_seconds_count[30s]))",
    "p99_ms": "1000 * histogram_quantile(0.99, sum(rate(http_server_requests_seconds_bucket[30s])) by (le))",
    "err_5xx": 'sum(rate(http_server_requests_seconds_count{status=~"5.."}[30s]))',
    # 应用与共享组件的 CPU（单位：核）
    "app_cpu": 'sum(rate(container_cpu_usage_seconds_total{name=~"sun_life-(user|shop|blog|seckill)-service-.*"}[30s]))',
    "user_cpu": 'sum(rate(container_cpu_usage_seconds_total{name=~"sun_life-user-service-.*"}[30s]))',
    "shop_cpu": 'sum(rate(container_cpu_usage_seconds_total{name=~"sun_life-shop-service-.*"}[30s]))',
    "blog_cpu": 'sum(rate(container_cpu_usage_seconds_total{name=~"sun_life-blog-service-.*"}[30s]))',
    "seckill_cpu": 'sum(rate(container_cpu_usage_seconds_total{name=~"sun_life-seckill-service-.*"}[30s]))',
    # 网关：高 QPS 单接口压测时它往往比业务服务更早到顶
    "nginx_cpu": 'sum(rate(container_cpu_usage_seconds_total{name="hmdp-frontend"}[30s]))',
    "redis_cpu": 'sum(rate(container_cpu_usage_seconds_total{name="hmdp-redis"}[30s]))',
    "pg_cpu": 'sum(rate(container_cpu_usage_seconds_total{name="hmdp-postgres"}[30s]))',
    "kafka_cpu": 'sum(rate(container_cpu_usage_seconds_total{name="hmdp-kafka"}[30s]))',
    # 应用侧的排队信号：Go 版没有 Hikari，看回源 DB 并发闸（满了立即 503，不再排队等连接）
    "db_gate_active": "sum(hmdp_db_gate_active)",
    "db_gate_permits": "sum(hmdp_db_gate_permits)",
    "overload_rejected_s": "sum(rate(hmdp_overload_rejected_total[30s]))",
    # PostgreSQL（postgres-exporter）：活跃会话、正在等锁的会话数（热点行锁）、事务提交速率、死锁速率
    "pg_active_sessions": "sum(pg_activity_active_backends)",
    "pg_idle_in_tx": "sum(pg_activity_idle_in_transaction_backends)",
    "pg_lock_waiting": "sum(pg_lock_waiting_sessions)",
    "pg_commits_s": 'sum(rate(pg_stat_database_xact_commit{datname="hmdp"}[30s]))',
    "pg_deadlocks_s": 'sum(rate(pg_stat_database_deadlocks{datname="hmdp"}[30s]))',
    "pg_backends": 'sum(pg_stat_database_numbackends{datname="hmdp"})',
    # Redis：命令速率
    "redis_cmds_s": "rate(redis_commands_processed_total[30s])",
    # Kafka 消费 lag（没有消息时该序列不存在，记为 0）
    "kafka_lag": "sum(kafka_consumergroup_lag)",
}


def query(base, expr):
    url = f"{base}/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    with urllib.request.urlopen(url, timeout=10) as r:
        data = json.load(r)
    if data.get("status") != "success":
        raise RuntimeError(data)
    result = data["data"]["result"]
    if not result:
        return 0.0
    return float(result[0]["value"][1])


def main():
    ap = argparse.ArgumentParser(description="压测期间抓 Prometheus 指标到 CSV", formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    ap.add_argument("--prometheus", default=os.environ.get("PROMETHEUS_URL", "http://localhost:9090"))
    ap.add_argument("--interval", type=float, default=5.0, help="采样间隔秒数")
    ap.add_argument("--duration", type=int, default=0, help="采样总秒数，0 = 直到 Ctrl+C")
    ap.add_argument("--out", default="perf/baseline/results/metrics.csv")
    a = ap.parse_args()

    cols = ["time"] + list(QUERIES)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    started = time.time()
    with open(a.out, "w", newline="", encoding="utf-8") as f, \
         open(os.path.splitext(a.out)[0] + ".promql", "w", encoding="utf-8") as qf:
        qf.write("# 本文件由 sample_metrics.py 生成，记录每个 CSV 列的 PromQL\n")
        for k, v in QUERIES.items():
            qf.write(f"{k}\t{v}\n")
        qf.flush()   # 被 kill 时也保证 PromQL 清单落盘（CSV 每行都 flush）
        w = csv.writer(f)
        w.writerow(cols)
        f.flush()
        print(f"采样中：{a.out}（间隔 {a.interval:g}s，Ctrl+C 结束）", flush=True)
        try:
            while True:
                row = [datetime.now().strftime("%H:%M:%S")]
                for expr in QUERIES.values():
                    try:
                        row.append(f"{query(a.prometheus, expr):.3f}")
                    except Exception as e:  # 单个查询失败不影响整行
                        row.append("")
                        print(f"[WARN] {expr}: {e}", file=sys.stderr, flush=True)
                w.writerow(row)
                f.flush()
                if a.duration and time.time() - started >= a.duration:
                    break
                time.sleep(a.interval)
        except KeyboardInterrupt:
            pass
    print(f"完成：{a.out}", flush=True)


if __name__ == "__main__":
    main()
