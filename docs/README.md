# 文档索引

按用途分三类：**怎么用**（当前版本的操作说明）、**测出了什么 / 修了什么**（实测与问题记录）、**为什么这么做 / 接下来做什么**（设计、评估与路线）。

> 后端已于 2026-12 用 Go 重写为 4 个微服务。标注「历史」的文档写于 Java（Spring Boot）时期，结论与数据仍有参考价值，
> 但其中的 Java 类名、`application.yaml` 等文件已删除；Go 版实现与差异见 [../hmdp-go/README.md](../hmdp-go/README.md)。

## 怎么用

| 文档 | 内容 |
| --- | --- |
| [../hmdp-go/README.md](../hmdp-go/README.md) | Go 微服务架构、目录、运行方式、环境变量、与 Java 版的差异 |
| [api/README.md](api/README.md) | 后端接口文档；Postman 集合 [api/hmdp.postman_collection.json](api/hmdp.postman_collection.json) |
| [monitoring.md](monitoring.md) | Prometheus + Grafana + exporter 的启动、指标与告警规则 |
| [high-availability.md](high-availability.md) | Redis 哨兵 / PostgreSQL 主从 / Kafka 3 broker 的编排、故障演练与链路追踪（Jaeger） |
| [bench-deploy.md](bench-deploy.md) | 把 compose 拆到多台机器做分机压测 |
| [../perf/README.md](../perf/README.md) | 秒杀与缓存 A/B 压测复现 |
| [../perf/baseline/README.md](../perf/baseline/README.md) | 容量基线工具：造数、组件单测、拐点、容量模型 |

## 测出了什么 / 修了什么

| 文档 | 内容 |
| --- | --- |
| [solved-problems.md](solved-problems.md) | 已解决问题记录：现象、根因、修复、验证 |
| [capacity-baseline-report.md](capacity-baseline-report.md) | 本机容量基线与瓶颈归因（历史：Java + MySQL 时期测得） |
| [stability-drills.md](stability-drills.md) | 杀副本 / Redis 重启 / Kafka 停机 / 过载演练（历史：Java 时期） |
| [behavior-changes.md](behavior-changes.md) | 各阶段优化对外可见的行为变化、MySQL → PostgreSQL 迁移（历史：Java 时期） |

## 为什么这么做 / 接下来做什么

| 文档 | 内容 |
| --- | --- |
| [scaling-roadmap.md](scaling-roadmap.md) | 按用户量逐级扩容的路线与当前所处阶段 |
| [production-gap.md](production-gap.md) | 与生产级的能力差距分级与补齐优先级 |
| [knowledge/](knowledge/README.md) | 原理笔记：连接池、拐点与安全容量 |
| [../plan/production-readiness-plan.md](../plan/production-readiness-plan.md) | 生产化技术方案（P0 / P1，进行中） |
| [../plan/phase3-architecture-plan.md](../plan/phase3-architecture-plan.md) | 阶段 3 架构演进方案（历史：3-1/3-2 基于 Java 版） |
| [../plan/scaling-optimization-plan.md](../plan/scaling-optimization-plan.md) | 阶段 0–2 优化计划（历史，已执行） |
