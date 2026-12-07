"""PostgreSQL 时间点恢复（PITR）演练：误删 → 恢复到误删前 → 回灌，记录 RPO / RTO。

前置：备份编排已启动，且 pg-backup 至少完成过一次全量备份
    docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.backup.yml up -d --build

用法（项目根目录，只依赖标准库）：
    python deploy/backup/pitr_drill.py
    python deploy/backup/pitr_drill.py --fresh-backup     # 先做一次新的全量（缩短 WAL 回放量）
    python deploy/backup/pitr_drill.py --orders 20000

流程：
  1. 造一张已结束的演练券和 N 笔已支付订单（不影响线上秒杀、不会被超时关单）；
  2. 记录目标时间 T，等待 WAL 归档；
  3. 「误删」：DELETE 该券全部订单；
  4. 另起一个空实例：wal-g backup-fetch 最近的全量 + 回放 WAL 到 T，提升为主库；
  5. 在恢复实例上核对订单数，把这些行导出、回灌到生产库；
  6. 输出 RTO（从开始恢复到回灌完成）与 RPO（最后一次归档距误删的时间，即主库整机丢失时最多丢多少）。

误删一个券的订单而不是 DROP 整张表：演练全程线上服务不受影响，恢复路径（全量 + WAL 回放 + 按时间点停止）完全相同。
"""
import argparse
import json
import random
import shlex
import subprocess
import sys
import time

args = None
failures = []
RESTORE = "hmdp-pitr-restore"


def run(cmd, check=True, input=None):
    p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", input=input)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} 失败：{p.stderr.strip()[-2000:]}")
    return p.stdout.strip()


def dc(*cmd, check=True):
    return run(["docker", "compose", *shlex.split(args.compose), *cmd], check=check)


def sql(q, container="hmdp-postgres"):
    return run(["docker", "exec", container, "psql", "-U", "postgres", "-d", "hmdp", "-tAc", q])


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
                return time.time() - start
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise TimeoutError(f"等待超时（{timeout}s）：{desc}（最后一次：{last}）")


def switch_and_wait_archived():
    """切换 WAL 段并等它归档完成，返回耗时。"""
    seg = sql("SELECT pg_walfile_name(pg_switch_wal())")
    return wait_until(f"WAL {seg} 归档", lambda: sql("SELECT last_archived_wal FROM pg_stat_archiver") >= seg, 120, 0.5)


def main():
    global args
    ap = argparse.ArgumentParser(description="PostgreSQL PITR 演练")
    ap.add_argument("--compose", default="-f deploy/docker-compose.yml -f deploy/docker-compose.backup.yml")
    ap.add_argument("--orders", type=int, default=5000)
    ap.add_argument("--fresh-backup", action="store_true")
    ap.add_argument("--keep", action="store_true", help="演练结束后保留恢复实例（排查用）")
    args = ap.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    print("== 前置检查")
    check("主库已开启 WAL 归档", sql("SHOW archive_mode") == "on", "请叠加 deploy/docker-compose.backup.yml 启动")
    if failures:
        sys.exit(1)
    if args.fresh_backup:
        print("  执行一次全量备份 …")
        t0 = time.time()
        run(["docker", "exec", "hmdp-pg-backup", "bash", "-c", "wal-g backup-push $PGDATA"])
        print(f"  全量备份完成（{time.time() - t0:.1f}s）")
    backups = run(["docker", "exec", "hmdp-pg-backup", "wal-g", "backup-list", "--json"], check=False)
    backups = json.loads(backups) if backups.startswith("[") else []
    check("对象存储中至少有一份全量备份", len(backups) > 0, "等 pg-backup 完成首次备份，或加 --fresh-backup")
    if failures:
        sys.exit(1)
    latest = backups[-1]
    print(f"  最近的全量备份：{latest['backup_name']}（{latest['time']}），共 {len(backups)} 份")

    print(f"== 造数：演练券 + {args.orders} 笔已支付订单")
    vid = int(sql("INSERT INTO tb_voucher (shop_id, title, pay_value, actual_value, type, status) "
                  "VALUES (1, 'PITR 演练券', 100, 200, 1, 1) RETURNING id").splitlines()[0])
    sql(f"INSERT INTO tb_seckill_voucher (voucher_id, stock, begin_time, end_time) "
        f"VALUES ({vid}, 0, LOCALTIMESTAMP - interval '1 day', LOCALTIMESTAMP - interval '2 hours')")
    base = random.randint(1 << 40, 1 << 41)  # 与发号器生成的 id 区间不重叠
    sql(f"INSERT INTO tb_voucher_order (id, user_id, voucher_id, status, pay_time) "
        f"SELECT {base} + g, 1 + g % 1000, {vid}, 2, LOCALTIMESTAMP FROM generate_series(1, {args.orders}) g")
    target = sql("SELECT to_char(clock_timestamp(), 'YYYY-MM-DD HH24:MI:SS.US TZH')")
    print(f"  券 {vid}，订单 id {base + 1} … {base + args.orders}；目标恢复时间 T = {target}")
    time.sleep(2)

    print("== 误删")
    deleted_at = time.time()
    n = sql(f"WITH d AS (DELETE FROM tb_voucher_order WHERE voucher_id = {vid} RETURNING 1) SELECT count(*) FROM d")
    print(f"  DELETE 了 {n} 笔订单")
    archived_age = float(sql("SELECT COALESCE(EXTRACT(EPOCH FROM now() - last_archived_time), -1) FROM pg_stat_archiver"))
    took = switch_and_wait_archived()
    print(f"  误删时距上次归档 {archived_age:.1f}s（主库整机丢失时的数据丢失窗口，上限 archive_timeout）；"
          f"切换 WAL 段后 {took:.1f}s 归档完成")

    print("== 恢复：空实例 + 最近全量 + WAL 回放到 T")
    network = run(["docker", "inspect", "hmdp-postgres", "-f",
                   "{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}"]).split()[0]
    env = json.loads(run(["docker", "inspect", "hmdp-pg-backup", "-f", "{{json .Config.Env}}"]))
    env_args = []
    for e in env:
        if e.split("=", 1)[0].startswith(("AWS_", "WALG_", "TZ", "POSTGRES_PASSWORD")):
            env_args += ["-e", e]
    run(["docker", "rm", "-f", "-v", RESTORE], check=False)
    rto_start = time.time()
    run(["docker", "run", "-d", "--name", RESTORE, "--network", network, *env_args,
         "-e", "POSTGRES_PASSWORD=restore", "-e", f"RECOVERY_TARGET_TIME={target}",
         "-v", f"{dc_path('deploy/backup')}:/backup:ro",
         "--entrypoint", "bash", "hmdp-pg-walg:16.4", "/backup/pitr-restore.sh"])
    try:
        def promoted():
            return sql("SELECT NOT pg_is_in_recovery()", RESTORE) == "t"

        took = wait_until("恢复实例回放完成并提升为主库", promoted, 600, 1)
        print(f"  恢复实例就绪：{took:.1f}s")
        stop = [ln for ln in subprocess.run(["docker", "logs", RESTORE], capture_output=True, text=True,
                                            encoding="utf-8", errors="replace").stderr.splitlines()
                if "recovery stopping" in ln or "last completed transaction" in ln]
        for ln in stop:
            print("  " + ln.split("LOG:", 1)[-1].strip())
        restored = int(sql(f"SELECT count(*) FROM tb_voucher_order WHERE voucher_id = {vid}", RESTORE))
        check(f"恢复实例中订单完整（{restored}/{args.orders}）", restored == args.orders, restored)

        print("== 回灌到生产库")
        out = subprocess.run(["docker", "exec", RESTORE, "psql", "-U", "postgres", "-d", "hmdp", "-c",
                              f"\\copy (SELECT * FROM tb_voucher_order WHERE voucher_id = {vid}) TO STDOUT"],
                             capture_output=True, check=True)
        subprocess.run(["docker", "exec", "-i", "hmdp-postgres", "psql", "-U", "postgres", "-d", "hmdp", "-c",
                        "\\copy tb_voucher_order FROM STDIN"], input=out.stdout, capture_output=True, check=True)
        rto = time.time() - rto_start
        back = int(sql(f"SELECT count(*) FROM tb_voucher_order WHERE voucher_id = {vid}"))
        check(f"生产库订单已恢复（{back}/{args.orders}）", back == args.orders, back)
        same = sql(f"SELECT count(*) FROM tb_voucher_order WHERE voucher_id = {vid} AND status = 2 AND pay_time IS NOT NULL")
        check("回灌的行内容与误删前一致（状态、支付时间）", int(same) == args.orders, same)
        print(f"\n  RTO（开始恢复 → 回灌完成）：{rto:.1f}s；误删到开始恢复：{rto_start - deleted_at:.1f}s")
        print(f"  RPO：逻辑误删可精确恢复到 T（0 丢失）；主库整机丢失时最多丢 archive_timeout 内未归档的 WAL"
              f"（本次误删时距上次归档 {archived_age:.1f}s）")
    finally:
        if not args.keep:
            run(["docker", "rm", "-f", "-v", RESTORE], check=False)
        sql(f"DELETE FROM tb_voucher_order WHERE voucher_id = {vid}")
        sql(f"DELETE FROM tb_seckill_voucher WHERE voucher_id = {vid}")
        sql(f"DELETE FROM tb_voucher WHERE id = {vid}")
    print("\n全部通过" if not failures else f"\n失败 {len(failures)} 项：{failures}")
    sys.exit(1 if failures else 0)


def dc_path(rel):
    """bind mount 用的绝对路径（Windows 下 docker 也接受 D:/... 形式）。"""
    import pathlib
    return str((pathlib.Path(__file__).resolve().parents[2] / rel)).replace("\\", "/")


if __name__ == "__main__":
    main()
