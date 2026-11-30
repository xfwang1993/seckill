# Phase 1 端到端验证与演练指南（quickstart.md）

**Feature**: `001-seckill`  
**Date**: 2026-11-29  
**Design References**: [plan.md](plan.md) | [data-model.md](data-model.md) | [contracts/http-api.yaml](contracts/http-api.yaml) | [contracts/grpc-outbound.proto](contracts/grpc-outbound.proto) | [contracts/async-events-and-reconciliation.md](contracts/async-events-and-reconciliation.md)

> 本文定义落地实现后的构建门禁、本地/集成验证、10 × 8C16G 压测与 GC 验证、故障演练及跨系统对账验收步骤，与 `spec.md` 中 `AC-1` ~ `AC-28` 一一对应。

---

## 1. 环境前置条件

- **JDK**: Eclipse Temurin JDK 21 LTS（仓库基准 `21.0.13.1+2`）
- **Maven**: Apache Maven `3.9.16`
- **容器运行时**（仅 `-Pintegrations` 集成测试与全链路演练需要）：Docker / Rancher Desktop（供 Testcontainers 拉起 MySQL 8.0 / Redis / RocketMQ）
- **压测集群**（NFR-1 / AC-16 / AC-18 验收）：10 × 8C16G Linux 虚拟机 + 配套 MySQL 8.0、Redis Cluster（≥ 3 主 3 从 AOF）、RocketMQ 5.x、Nacos 3.3.0 及可注入延迟/故障的 Mock Auth（50k QPS）/ Payment / Inventory gRPC 服务

---

## 2. 构建与自动化测试门禁（遵循 `docs/implementation-standards.md` §7）

### 2.1 默认构建（无外部中间件，Standalone 模式）
```sh
mvn clean verify
```
**预期结果**：
- `domain` 纯 Java 单元测试、`application` 端口替身用例测试、`api` 校验/错误码/鉴权测试及 `bootstrap` 冒烟测试全部通过；
- 校验模块依赖方向严格符合 `api → application → domain`、`infrastructure → application`、`bootstrap → api + infrastructure`。

### 2.2 全中间件集成构建（`-Pintegrations` Profile）
```sh
mvn -Pintegrations clean verify
```
**预期结果**：
- 编译 Protobuf gRPC 契约（见 [contracts/grpc-outbound.proto](contracts/grpc-outbound.proto)）与 Flyway DDL（见 [data-model.md](data-model.md)）；
- Testcontainers 自动化套件（覆盖 `AC-4` 全部 6 类并发与幂等场景，并发用例连续执行 20 次无失败）100% 通过：
  1. 1,000 并发抢最后 1 件库存 & 10,000 并发抢 100 件库存（`AC-1`）零超卖；
  2. 同一 SKU 在两场活动中并发抢购互不影响（`AC-20`）；
  3. 单用户并发 50 次重复下单 + 支付后/结束后重试仅 1 笔有效订单（`AC-2`）；
  4. 同一支付成功通知 10 并发 + 5 顺序重放仅 1 次状态变更与 1 次外部扣减任务（`AC-8`）；
  5. 超时取消重复调度仅回补 1 次（`AC-6`）；
  6. 支付成功通知与用户取消/超时取消 100 轮并发竞态，每轮结果均属于合法组合（`AC-12`）。

集成构建有两组不同用途的测试。并发回归在同一进程释放客户端虚拟线程，使用真实 MySQL 和 Redis，并通过可控队列安排消费和制造竞态。启动冒烟则从 HTTP 提交抢购，经过真实 Redis、RocketMQ 和 MySQL，调用本地 gRPC 支付测试服务，最后通过 HTTP 查询成功凭证及支付单号。部署环境的入口吞吐、全体凭证终态时延和集群故障恢复时长按第 4、5 节单独采集。

---

## 3. 服务启动与健康检查

### 3.1 本地 Standalone 启动
```sh
java -jar bootstrap/target/seckill-bootstrap-0.0.1-SNAPSHOT.jar
curl -sf http://localhost:8080/actuator/health
curl -sf http://localhost:8080/actuator/prometheus | grep seckill_
```

本地鉴权适配器接受 `Cookie: uid=demo`。运营请求携带 `Authorization: Bearer ops-local`。例如，启动后可执行：

```sh
curl -sf -H 'Cookie: uid=demo' http://localhost:8080/api/v1/campaigns
```

集成环境使用 `-Pintegrations` 产出的 JAR，启动时激活 Spring 的 `integrations` profile。设置以下参数：

| 配置 | 用途 |
| --- | --- |
| `SECKILL_NODE_ID` | 每个同时在线的实例使用独立的 0–1023 节点号，用于生成 TSID |
| `SECKILL_OPS_TOKEN` | 运营网关完成身份和权限校验后转发的 Bearer 凭据 |
| `SECKILL_TICKET_HMAC_SECRET` | 各节点共享的稳定凭证签名密钥，永久凭证依赖历史签名仍可验证 |
| `SECKILL_PAYMENT_CALLBACK_SECRET` | 与支付服务约定的回调签名密钥。对时间戳请求头的 UTF-8 字节、一个 ASCII 点号和原始请求体依次计算 HMAC-SHA256，将十六进制结果放入 `X-Payment-Signature`，原时间戳放入 `X-Payment-Timestamp` |
| `SECKILL_MYSQL_URL`、`SECKILL_MYSQL_USERNAME`、`SECKILL_MYSQL_PASSWORD` | 指向可执行 Flyway 迁移的目标库，使用 UTC 会话 |
| `SECKILL_REDIS_CLUSTER_NODES`、`SECKILL_ROCKETMQ_ENDPOINTS` | Redis Cluster 以逗号分隔的节点列表、RocketMQ 5.x Proxy 对客户端可达的地址 |
| `SECKILL_AUTH_GRPC_TARGET`、`SECKILL_INVENTORY_GRPC_TARGET`、`SECKILL_PAYMENT_GRPC_TARGET` | 各自的 gRPC 地址。使用 Nacos 发现时填 `nacos:///服务名`，以 `SECKILL_NACOS_ADDR` 和 `SECKILL_NACOS_NAMESPACE` 指定注册中心 |

RocketMQ 上创建普通主题 `seckill-order-create`、`seckill-audit-event`，延迟主题 `seckill-payment-create`、`seckill-channel-deduct`、`seckill-redis-sync`，以及以 `cg-` 加主题名命名的五个消费组。各组的重试与死信策略见异步契约。

### 3.2 生产 8C16G 节点启动（分代 ZGC + 虚拟线程 Pinning 检查）
```sh
java \
  -Xms10g -Xmx10g \
  -XX:+UseZGC -XX:+ZGenerational \
  -XX:SoftMaxHeapSize=8g \
  -XX:ConcGCThreads=2 -XX:ParallelGCThreads=4 \
  -XX:MetaspaceSize=256m -XX:MaxMetaspaceSize=512m \
  -XX:MaxDirectMemorySize=1536m \
  -XX:ReservedCodeCacheSize=256m \
  -XX:+AlwaysPreTouch \
  -XX:+UseStringDeduplication \
  -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/var/log/seckill/heapdump.hprof \
  -Djdk.tracePinnedThreads=short \
  -Xlog:gc*,gc+stats=info:file=/var/log/seckill/gc.log:time,uptime,level,tags:filecount=10,filesize=50m \
  -Dspring.profiles.active=integrations \
  -jar bootstrap/target/seckill-bootstrap-0.0.1-SNAPSHOT.jar
```
**JVM 验证预期**：
- 启动日志无 `VirtualThread pinned` 热点告警（如发现第三方驱动 Pinning，切换配置 `spring.threads.virtual.enabled=false` 回退至 `server.tomcat.threads.max=400` 对比）；
- 压测期间 `gc.log` 显示分代 ZGC STW 停顿 P99.9 < 1 ms，无 Allocation Stall，常驻 RSS ≤ 13.5 GB；
- 可选与 [plan.md](plan.md) 中的调优版 G1GC 参数进行 A/B 压测对比，以实测 50k QPS 下的 P99/P999 和 CPU 利用率最终拍板。

---

## 4. 端到端业务与边界验证场景（映射 `AC-1` ~ `AC-28`）

详细请求/响应结构参见 [contracts/http-api.yaml](contracts/http-api.yaml)。

| 场景组 | 对应 AC | 验证步骤摘要 | 预期验收结果 |
|---|---|---|---|
| **运营生命周期与锁定** | `AC-11`, `AC-14`, `AC-28`, `AC-25` | 1. 合法/非法参数创建活动（含开始时间 < +5m、库存 0/101、301 SKU、重复 SKU、不存在 SKU、非运营权限）；<br>2. T-20m 整量修改活动配置与库存；<br>3. T-3m、进行中、已结束尝试修改与取消；<br>4. 按活动（及可选 SKU）查运营库存并变更后核查延迟与守恒。 | 1. 非法返回 `INVALID_PARAMETER` 且不落库，非运营返回 `FORBIDDEN`，合法创建默认限购 1（不校验外部渠道额度）；<br>2. T-20m 整量替换生效；T-3m 起修改与取消均返 `INVALID_STATE`；<br>3. 库存变化 ≤ 1 s 可见，静默后严格满足 `sold + pending + remaining = total`。 |
| **活动浏览、时间窗与未登录拦截** | `AC-3`, `AC-13`, `AC-21`, `AC-26` | 1. 未带 Cookie / 无效 Cookie 调用全部 C 端需认证接口；<br>2. 浏览未开始/进行中活动及售罄回补；<br>3. 在 `T1-1ms`、`T1`、`T2-1ms`、`T2` 发起抢购；<br>4. 对不存在/已取消/未开始/已结束/非活动 SKU/售罄发起抢购并查询凭证。 | 1. 无效身份 100% 返回 `UNAUTHENTICATED`；<br>2. 用户端仅见 `IN_STOCK`/`SOLD_OUT` 无数值，回补后 ≤ 1 s 变 `IN_STOCK`；<br>3. 严格符合 `[T1, T2)` 左闭右开；<br>4. 全部返回 §7 对应业务错误码，系统错误 = 0。 |
| **高并发不超卖、重复幂等与限频** | `AC-1`, `AC-2`, `AC-17`, `AC-20`, `AC-23` | 1. 10,000 不同用户 1 秒内并发抢 100 件（重复 20 轮）；<br>2. 单用户 1 秒并发 20 次跨 SKU 校验 5 req/s 限频，正常用户 3 req/s 持续 10 秒；<br>3. 单用户并发 50 次 + 支付后 + 活动结束后重试同业务键；<br>4. 验证凭证归属隔离与活动结束后永久可查。 | 1. 20 轮有效订单均 = 100（无故障），剩余 = 0，终态 ≤ 10 s，系统错误 = 0；<br>2. 超限拦截率 ≥ 99%，正常误判 ≤ 0.1%；<br>3. 仅 1 笔有效订单，所有非限频响应返回同一 `ticketId` 及成功结果；<br>4. 他人查凭证返 `FORBIDDEN`，本人永久可查。 |
| **自动建支付单、超时反查、取消与退款** | `AC-6`, `AC-7`, `AC-8`, `AC-9`, `AC-10`, `AC-12`, `AC-15`, `AC-22`, `AC-24` | 1. 验证建支付单入参仅含用户/SKU/数量 1 且截止 = 建单成功 + 15m；故障补建重算截止 = 补建成功 + 15m；<br>2. 超时扫描验证三场景：确未付取消回补、反查已付转 `PAID`、查询失败暂缓取消；<br>3. 迟到支付通知（未取消转 `PAID` vs 已取消标 `REFUNDING` 调同步退款并展示终态）；<br>4. 支付失败通知直接取消回补；伪造签名/无此单告警；订单倒序分页 20 条验证。 | 1. 截止时间基准与入参 100% 匹配；<br>2. 超时 60 s 内完成反查与处理，零误取消已支付单，不调外部增库存；<br>3. 迟到退款每支付单仅 1 次，状态实时展示；<br>4. 分页稳定无重无漏，异常通知 1 分钟内告警。 |
| **离线外部库存扣减与三域对账** | `AC-27`, `NFR-12`, `NFR-14` | 1. 生成 10 笔待支付单，核查外部库存扣减调用 = 0；<br>2. 取消 3 笔（用户/超时/支付失败），核查外部增库存调用 = 0；<br>3. 外部库存正常支付 5 笔，再注入外部库存 5 分钟故障期间支付 2 笔，恢复后观察 RocketMQ 自产自销/稀疏扫表补偿与终态对账；<br>4. 模拟丢失 1 条已取消订单的支付回调（P2）和 1 条未取消支付回调（P1），触发增量/终态对账。 | 1. 下单/取消期外部调用均为 0；<br>2. 恢复后 ≤ 5 分钟异步补齐故障期 2 笔扣减，累计外部扣减 = 7 = 已支付数 ≤ 10；<br>3. 增量/终态对账自动补齐 P1 转 `PAID` + 扣外部库存、自动触发 P2 退款，结构化日志记录对账汇总，差异写入 `seckill_reconciliation_diff`；<br>4. 持续失败 > 60 s 与 P0 差异在 1 分钟内触发 Prometheus 告警。 |

---

## 5. 峰值压测、过载与混沌故障演练（`AC-5`, `AC-16`, `AC-18`, `AC-19`）

1. **峰值承载压测（`AC-18`）**：
   - 2 场活动并发 × 300 SKU × 100 库存，在 10 × 8C16G 集群施加 **50,000 QPS 混合流量持续 10 分钟**。
   - **通过标准**：系统错误 = 0，过载拒绝 ≤ 1%，受理 P99 ≤ 200 ms / P999 ≤ 500 ms，查结果 P99 ≤ 100 ms，浏览/订单 P99 ≤ 200 ms，运营查库存 P99 ≤ 500 ms，单节点峰值 CPU < 70%，所有 600 个 SKU 零超卖且四项守恒。
2. **2 倍过载保护压测（`AC-16`）**：
   - 将流量瞬间拉升至 **100,000 QPS 持续 5 分钟**，随后回落至 20,000 QPS。
   - **通过标准**：超出部分 P99 ≤ 100 ms 返回 `SYSTEM_BUSY` / `TOO_MANY_REQUESTS`，无请求 > 1 s，系统错误 = 0，外部认证服务入口 QPS 被牢牢钳位在 ≤ 52,000 QPS，已受理凭证均在 10 s 内达终态，回落后 30 s 内拒流率归零。
3. **抢购高峰全集群 `kill -9` 演练（`AC-5`）**：
   - 在进行中抢购峰值期间对全部 10 台应用实例执行 `kill -9` 并重启。
   - **通过标准**：重启耗时 ≤ 1 分钟（≪ 5 分钟 RTO）；重启前已返回成功订单 100% 存在（RPO = 0）；所有已受理凭证 100% 经 MQ / `ReservationRecoveryJob` 到达终态且无僵尸库存；重启前待支付订单到期 60 s 内完成反查与超时取消；全程零超卖。
4. **关键依赖故障注入演练（`AC-19`）**：
   - 在 20,000 QPS 负载下依次注入：MySQL/Redis 本地存储不可用 30 s、外部商品和库存系统不可用 60 s、外部支付系统不可用 60 s、外部认证服务不可用 30 s。
   - **通过标准**：全程超卖 = 0、系统错误 = 0；外部库存与支付故障期**零少卖**且恢复后 ≤ 5 分钟完成全部扣减/补建/退款/延迟核验收敛；本地存储与认证故障期快速返回 `SYSTEM_BUSY`、零僵尸库存，并在对账报告中 100% 标明本地故障少卖归因。

## 6. 本地验收记录（2026-11-29）

- 同一份源码通过两套完整构建。`mvn clean verify` 执行 89 项测试，`mvn -Pintegrations clean verify` 执行 136 项，两者均为 0 失败、0 错误、0 跳过。集成构建包含 AC-4 的全部六类场景，连续 20 轮通过。
- 使用 Temurin 21.0.13.1+2、Maven 3.9.16，以及 MySQL 8.0.44、Redis 7.4、RocketMQ 5.3.3 容器。认证和支付由本机 gRPC 测试服务提供，Redis 使用单节点。
- 打包后的 standalone JAR 开启 `-Djdk.tracePinnedThreads=short`，通过 HTTP 创建了库存为 2 的活动，核验开抢前的失败凭证，并等待真实开抢时间。随后重复抢购返回同一凭证，支付成功通知重放两次，第二位买家取消订单，运营库存最终为已售 1、待支付 0、可售 1。
- 停机回归覆盖定时任务停止接单、在途任务完成后释放依赖。集成测试另观察到 RocketMQ SDK 的订阅关闭可达到 20 秒等待上限，服务会记录 `mq_subscription_drain_timeout`。在集群重启演练中须核对关闭前后在途消息的重新投递和订单终态。
- 本机未配置第 5 节所需的 10 台 8C16G 节点及配套集群。50,000 / 100,000 QPS、入口 P99/P999、全节点强制重启与带载故障恢复仍待集群实测。GC 停顿及虚拟线程在峰值负载下的表现也需在该环境采集。
