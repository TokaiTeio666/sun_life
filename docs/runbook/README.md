# 值班手册（Runbook）

告警规则：`deploy/monitoring/prometheus/rules/hmdp-alerts.yml`、`hmdp-slo.yml`。
路由：`deploy/monitoring/alertmanager/alertmanager.yml`。每条 P0 / P1 告警的 `runbook_url` 都指向本目录。

## 分级与时效

| 级别 | 含义 | 通知 | 响应 | 升级 |
| --- | --- | --- | --- | --- |
| **P0** | 数据正确性受损或核心功能不可用（超卖风险、存储宕机、全部实例宕机） | IM 紧急群 @所有人，每 15 分钟重复 | 5 分钟内认领 | 10 分钟无人认领 → 电话值班负责人 |
| **P1** | 功能降级、错误预算快速消耗、数据可能延迟 | IM 告警群，每小时重复 | 30 分钟内认领 | 2 小时未缓解 → 升级到负责人 |
| **P2** | 需要关注的趋势（慢烧、容量、配置遗留） | 仅工作日 9:00–19:00 | 当天处理 | 建工单 |

## 通用流程

1. **认领**：在 IM 里回复「我来看」，避免多人重复操作；需要时在 Alertmanager（:9093）对派生告警加静默，**写明原因与时长**。
2. **止血优先**：先恢复服务（扩容、切流、降级开关、回滚），再查根因。
3. **看三样**：Grafana 总览面板（指标）→ Loki 按服务 / 级别 / traceId 搜日志 → Jaeger 看慢链路。
4. **记录**：处理过程中关键时间点、执行过的命令记在事件文档里。
5. **复盘**：P0 必须、P1 视情况，模板见文末。

## 手册目录

| 页面 | 覆盖的告警 |
| --- | --- |
| [app.md](app.md) | AppInstanceDown、HighErrorRate、HighP99Latency、DbGateSaturated、OverloadShedding |
| [slo.md](slo.md) | SloReadAvailability*、SloSeckillDeterminism*（燃烧率） |
| [seckill-stock-gap.md](seckill-stock-gap.md) | SeckillOversellRisk、SeckillStockGapNotConverging、SeckillDbStockShort、SeckillReconcileFailing |
| [seckill-outbox-stuck.md](seckill-outbox-stuck.md) | SeckillOutboxStuck、SeckillOrdersVoided |
| [seckill-consumer.md](seckill-consumer.md) | SeckillConsumerLagGrowing、SeckillDeadLetter |
| [blog-user-degraded.md](blog-user-degraded.md) | BlogUserCircuitOpen、BlogUserDegradeForced |
| [im.md](im.md) | ImRealtimePublishFailing、WebSocket 连不上 / 频繁重连；群聊 ImGroupSendFailing、ImGroupSendP99High、ImGroupPublishFailing、ImGroupSlowClients、ImGroupReadUpdateErrors、ImGroupReadCountSlow、ImGroupUnreadSlow、ImGroupMemberDrift |
| [storage.md](storage.md) | RedisDown、RedisCpuHigh、PostgresDown、PostgresConnectionsHigh |
| [backup.md](backup.md) | PostgresWalArchiveFailing、PostgresWalArchiveStale |

## 常用命令

```bash
C="docker compose -f deploy/docker-compose.yml"
$C ps                                                    # 各服务状态
$C logs --since 10m seckill-service | grep ERROR         # 没有 Loki 时看日志
$C exec seckill-service wget -qO- localhost:9094/actuator/prometheus | grep hmdp_seckill   # 直接看指标
$C exec redis redis-cli                                  # Redis
$C exec postgres psql -U postgres -d hmdp                # PostgreSQL
curl -X POST http://localhost:9090/-/reload              # 热加载告警规则
```

## 复盘模板

```
# 事件：<一句话>（P0/P1，<日期>）
影响：<多少用户 / 订单 / 多长时间>
时间线：发现 → 认领 → 止血 → 恢复（精确到分钟）
根因：<技术原因>；为什么没有更早发现：<监控 / 告警缺口>
做得好的 / 做得不好的
行动项：<改动> / 负责人 / 截止日期（每项可验证）
```
