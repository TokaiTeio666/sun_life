# 文档索引

按用途分三类：**怎么用**（当前版本的操作说明）、**测出了什么 / 修了什么**（实测与问题记录）、**为什么这么做 / 接下来做什么**（设计、评估与路线）。

> 后端已于 2026-12 用 Go 重写为 5 个微服务（2026-12-14 新增 im-service 私信服务）。标注「历史」的文档写于 Java（Spring Boot）时期，结论与数据仍有参考价值，
> 但其中的 Java 类名、`application.yaml` 等文件已删除；Go 版实现与差异见 [../hmdp-go/README.md](../hmdp-go/README.md)。

## 怎么用

| 文档 | 内容 |
| --- | --- |
| [../hmdp-go/README.md](../hmdp-go/README.md) | Go 微服务架构、目录、运行方式、环境变量、与 Java 版的差异 |
| [api/README.md](api/README.md) | 后端接口文档；Postman 集合 [api/hmdp.postman_collection.json](api/hmdp.postman_collection.json) |
| [monitoring.md](monitoring.md) | Prometheus + Grafana + exporter、Loki 日志、Alertmanager 告警路由的启动、指标与告警规则 |
| [runbook/](runbook/README.md) | 告警处理手册（P0 / P1 告警的 `runbook_url` 指向这里） |
| [backup-restore.md](backup-restore.md) | PostgreSQL PITR（WAL-G）与 Redis 备份、恢复步骤、RPO / RTO 实测 |
| [high-availability.md](high-availability.md) | Redis 哨兵 / PostgreSQL 主从 / Kafka 3 broker 的编排、故障演练与链路追踪（Jaeger） |
| [im.md](im.md) | 站内私信：WebSocket 协议、Redis Pub/Sub 跨副本投递、离线消息与未读、部署与验证 |
| [bench-deploy.md](bench-deploy.md) | 把 compose 拆到多台机器做分机压测 |
| [../perf/README.md](../perf/README.md) | 秒杀与缓存 A/B 压测复现 |
| [../perf/baseline/README.md](../perf/baseline/README.md) | 容量基线工具：造数、组件单测、拐点、容量模型 |

## 测出了什么 / 修了什么

| 文档 | 内容 |
| --- | --- |
| [solved-problems.md](solved-problems.md) | 已解决问题记录：现象、根因、修复、验证 |
| [capacity-baseline-go.md](capacity-baseline-go.md) | **当前版本**（Go 微服务 + PostgreSQL 16）的本机容量基线：组件单测、三组拐点、瓶颈归因 |
| [capacity-baseline-report.md](capacity-baseline-report.md) | 历史容量基线与瓶颈归因（Java + MySQL 时期测得） |
| [stability-drills.md](stability-drills.md) | 杀副本 / Redis 重启 / Kafka 停机 / 过载演练（历史：Java 时期）；第 6 节为 Go 版 S1 / S2 演练（一致性、PITR、可观测、降级） |
| [behavior-changes.md](behavior-changes.md) | 各阶段优化对外可见的行为变化、MySQL → PostgreSQL 迁移（历史：Java 时期）；第 8 节为 S1 / S2 生产化变更 |

## 为什么这么做 / 接下来做什么

| 文档 | 内容 |
| --- | --- |
| [scaling-roadmap.md](scaling-roadmap.md) | 按用户量逐级扩容的路线与当前所处阶段 |
| [production-gap.md](production-gap.md) | 与生产级的能力差距分级与补齐优先级 |
| [knowledge/](knowledge/README.md) | 原理笔记：连接池、拐点与安全容量 |
| [../plan/production-readiness-plan.md](../plan/production-readiness-plan.md) | 生产化技术方案（S0–S2 已完成，S3 起待做） |
| [../plan/im-group-plan.md](../plan/im-group-plan.md) | 500 人群聊与消息已读状态技术方案（待实现） |
| [../plan/phase3-architecture-plan.md](../plan/phase3-architecture-plan.md) | 阶段 3 架构演进方案（历史：3-1/3-2 基于 Java 版） |
| [../plan/scaling-optimization-plan.md](../plan/scaling-optimization-plan.md) | 阶段 0–2 优化计划（历史，已执行） |
