#!/usr/bin/env python3
"""告警规则 / Grafana 面板 与应用实际导出指标的一致性检查。

背景：服务从 Spring Boot 重写为 Go 后，规则和面板里留下了 JVM / Hikari / Tomcat 指标和改过名的业务指标，
这些告警永远不会触发、面板永远是空的，而且不会报任何错。本脚本把「引用了但没有任何服务导出」的指标找出来。

用法（需要先 docker compose up 起应用）：
    python hmdp-go/scripts/check_rules.py
    python hmdp-go/scripts/check_rules.py --url http://127.0.0.1:9094/actuator/prometheus ...   # 直接给抓取地址

只检查应用（job=hmdp-app）的指标：hmdp_* / http_server_* / go_* / process_*，
以及 Java 版遗留前缀 jvm_* / hikaricp_* / tomcat_* / lettuce_* / cache_*（Go 版不会导出，出现即漂移）。
redis_* / pg_* / kafka_* 来自各 exporter，不在本检查范围内。

注意：带 label 的 Counter 在第一次 Inc 之前不会出现在输出里。新增指标时在 init() 里对已知 label 预热，
否则这里会误报（也说明看板上查不到 0 值）。
"""
import argparse
import json
import pathlib
import re
import subprocess
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[2]
RULES_DIR = ROOT / "deploy/monitoring/prometheus/rules"
DASHBOARDS_DIR = ROOT / "deploy/monitoring/grafana/dashboards"
COMPOSE_FILE = ROOT / "deploy/docker-compose.yml"

# compose 服务名 → 管理端口（与 deploy/docker-compose.yml 的 MGMT_ADDR 一致）
SERVICES = {"user-service": 9091, "shop-service": 9092, "blog-service": 9093, "seckill-service": 9094}

APP_METRIC = re.compile(r"\b((?:hmdp|http_server|go|process|jvm|hikaricp|tomcat|lettuce|cache)_[a-zA-Z0-9_]+)\b")

# 已规划、尚未实现的指标：只警告不失败。实现后从这里删掉。
PENDING = {
    "hmdp_seckill_stock_gap": "S1-2 库存对账（plan/production-readiness-plan.md）",
    "hmdp_seckill_stock": "S1-2 库存对账（plan/production-readiness-plan.md）",
}


def referenced_metrics():
    """返回 {指标名: [出处, ...]}。"""
    refs = {}

    def add(expr, where):
        for name in APP_METRIC.findall(expr):
            refs.setdefault(name, []).append(where)

    for f in sorted(RULES_DIR.glob("*.yml")):
        # 不依赖 PyYAML：只看 expr 行及其后的续行（块标量）
        lines = f.read_text(encoding="utf-8").splitlines()
        current = None  # (名称, 起始行号)
        in_expr = False
        expr_indent = 0
        for i, line in enumerate(lines, 1):
            m = re.match(r"\s*- (?:alert|record):\s*(\S+)", line)
            if m:
                current = m.group(1)
            stripped = line.lstrip()
            indent = len(line) - len(stripped)
            if stripped.startswith("expr:"):
                in_expr = True
                expr_indent = indent
                add(stripped[len("expr:"):], f"{f.name}:{i} {current}")
                continue
            if in_expr:
                if stripped and indent > expr_indent:
                    add(stripped, f"{f.name}:{i} {current}")
                    continue
                in_expr = False

    for f in sorted(DASHBOARDS_DIR.glob("*.json")):
        d = json.loads(f.read_text(encoding="utf-8"))
        for p in d.get("panels", []):
            for t in p.get("targets", []):
                add(t.get("expr", ""), f"{f.name} 面板「{p.get('title')}」")
        for v in d.get("templating", {}).get("list", []):
            q = v.get("query")
            if isinstance(q, dict):
                q = q.get("query", "")
            add(q or "", f"{f.name} 变量 ${v.get('name')}")
    return refs


def parse_exposition(text):
    names = set()
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        names.add(re.split(r"[{\s]", line, maxsplit=1)[0])
    return names


def fetch_via_compose():
    names = set()
    for svc, port in SERVICES.items():
        cmd = ["docker", "compose", "-f", str(COMPOSE_FILE), "exec", "-T", svc,
               "wget", "-qO-", f"http://localhost:{port}/actuator/prometheus"]
        r = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8")
        if r.returncode != 0:
            sys.exit(f"抓取 {svc} 指标失败（服务是否已启动？）：{r.stderr.strip()}")
        got = parse_exposition(r.stdout)
        print(f"  {svc}: {len(got)} 个序列名")
        names |= got
    return names


def fetch_urls(urls):
    names = set()
    for u in urls:
        with urllib.request.urlopen(u, timeout=10) as resp:
            got = parse_exposition(resp.read().decode("utf-8"))
        print(f"  {u}: {len(got)} 个序列名")
        names |= got
    return names


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", action="append", help="指标抓取地址，可重复；不给则通过 docker compose exec 抓取 4 个服务")
    args = ap.parse_args()

    refs = referenced_metrics()
    print(f"规则与面板共引用 {len(refs)} 个应用指标，抓取实际导出：")
    exported = fetch_urls(args.url) if args.url else fetch_via_compose()

    missing = {n: w for n, w in refs.items() if n not in exported and n not in PENDING}
    pending = {n: w for n, w in refs.items() if n not in exported and n in PENDING}

    for n, where in sorted(pending.items()):
        print(f"WARN  {n} 尚未实现（{PENDING[n]}），引用处：{len(where)} 处")
    if missing:
        print(f"\nFAIL  {len(missing)} 个指标被引用但没有任何服务导出：")
        for n, where in sorted(missing.items()):
            print(f"  {n}")
            for w in where:
                print(f"      ← {w}")
        sys.exit(1)
    print("OK    所有被引用的应用指标都有服务导出")


if __name__ == "__main__":
    main()
