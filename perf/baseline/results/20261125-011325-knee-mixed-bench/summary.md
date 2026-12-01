# 单实例拐点：mixed-bench.jmx

- 时间：2026-11-25 01:17；每级 30s；目标 127.0.0.1:8081
- 判定：P99 ≤ 100ms 且错误率 ≤ 0.10%；另外 QPS 比上一级增长 < 5% 视为已饱和（并发增加只在排队）

| 并发 | QPS | 平均 RT ms | P95 ms | P99 ms | 错误率 | QPS 增幅 | 判定 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 50 | 14386 | 3.1 | 6 | 8 | 0.00% | — | ok |
| 100 | 16898 | 5.4 | 14 | 21 | 0.00% | +17% | ok |
| 200 | 17089 | 10.8 | 26 | 38 | 0.00% | +1% | 饱和（QPS 不再增长） |
| 400 | 17272 | 21.3 | 62 | 103 | 0.00% | +1% | P99 103ms > SLO 100ms |

**拐点**：并发 100，QPS **16898**（P99 21ms）。
**安全容量**（拐点 × 60–70%）：**10139 – 11828 QPS**。

拐点 QPS 填入 Grafana 变量 `single_qps`；安全容量填入容量模型 JSON 的 `capacity.app_safe_qps`。

按 Little 定律自检：QPS ≈ 并发 ÷ 平均 RT。实测 QPS 远低于该值说明压测机本身成了瓶颈。

## 分接口（每级）

**threads = 50**

| 接口 | QPS | P99 ms | 错误率 |
| --- | ---: | ---: | ---: |
| GET /shop/{id} | 10070 | 6 | 0.00% |
| GET /blog/hot | 2171 | 7 | 0.00% |
| GET /blog/of/follow | 1447 | 12 | 0.00% |
| POST /voucher-order/seckill/{id} | 725 | 7 | 0.00% |

**threads = 100**

| 接口 | QPS | P99 ms | 错误率 |
| --- | ---: | ---: | ---: |
| GET /shop/{id} | 11829 | 11 | 0.00% |
| GET /blog/hot | 2537 | 15 | 0.00% |
| GET /blog/of/follow | 1691 | 25 | 0.00% |
| POST /voucher-order/seckill/{id} | 846 | 14 | 0.00% |

**threads = 200**

| 接口 | QPS | P99 ms | 错误率 |
| --- | ---: | ---: | ---: |
| GET /shop/{id} | 11964 | 19 | 0.00% |
| GET /blog/hot | 2567 | 29 | 0.00% |
| GET /blog/of/follow | 1712 | 53 | 0.00% |
| POST /voucher-order/seckill/{id} | 855 | 30 | 0.00% |

**threads = 400**

| 接口 | QPS | P99 ms | 错误率 |
| --- | ---: | ---: | ---: |
| GET /shop/{id} | 12095 | 36 | 0.00% |
| GET /blog/hot | 2602 | 107 | 0.00% |
| GET /blog/of/follow | 1735 | 167 | 0.00% |
| POST /voucher-order/seckill/{id} | 867 | 53 | 0.00% |
