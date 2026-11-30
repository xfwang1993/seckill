# Implementation Plan: 高并发限时秒杀系统（001-seckill）

**Branch**: `001-seckill` | **Date**: 2026-11-29 | **Spec**: [spec.md](spec.md)（源需求文件：[.specify/requirements.md](../../.specify/requirements.md) v1.5，未修改任何需求口径）

**Input**: Feature specification from `specs/001-seckill/spec.md` (verbatim mirror of `.specify/requirements.md` v1.5) and engineering standards from `docs/implementation-standards.md`.

---

## Summary

本技术方案面向社交电商高并发限时抢购场景，在 **10 台 8C16G 虚拟机**的既定硬件边界内（不增加额外应用节点），基于现有 **Java 21 LTS + Spring Boot 4.1.3** 五模块六边形/整洁架构（`api → application → domain`，`infrastructure → application`，`bootstrap` 装配），实现日常 20,000 QPS、峰值 50,000 QPS（持续 10 分钟，系统错误 = 0，过载拒流 ≤ 1%）及 100,000 QPS 过载防护（P99 ≤ 100 ms）的完整秒杀交易系统。

核心技术路径：
1. **无扩容高吞吐与低延迟 GC**：入口前置本地过载保护与静态拒绝响应（防击穿 50k 上限的外部认证服务）；Redis Cluster 按 `{userId}` 哈希标签单 RTT 合并滑动窗口限频（5 次/秒）与业务键去重，按 `{campaignId}:{skuId}` 原子 Lua 扣减库存并登记预占账本；99%+ 未中签/无效请求直接签发无状态 HMAC 签名失败凭证（0 写 DB/Redis/MQ），仅中签库存进入 RocketMQ 异步削峰落 `seckill_order`；采用 **JDK 21 分代 ZGC（`-XX:+UseZGC -XX:+ZGenerational`，10 GB 固定堆）+ 受控并发 Virtual Threads** 将 GC STW 压至亚毫秒级。
2. **C 端主链路零分布式锁 + 低频协调场景精准用锁**：热链路禁用 Redisson 分布式锁和 MySQL `SELECT FOR UPDATE`，通过 **Redis Lua 原子脚本 + MySQL 条件原子更新（CAS）+ 唯一索引（活跃业务键/回调/退款）** 保证绝对不超卖（NFR-4）与并发状态竞争零死锁（AC-12）；仅在两处低频场景使用分布式锁——10 实例定时任务协调采用 **ShedLock 分布式任务锁**，运营修改/取消单场未开始活动（及与 T-5m 预热互斥）采用 **Redisson 分布式锁 `RLock`**，且底层均保留 DB CAS / 版本号 / 唯一约束作为终极兜底。
3. **极简 6 表模型 + RocketMQ 自产自销封堵缺口 + 三域三层对账**：数据库收口为 **3 张核心表（`seckill_campaign` / `seckill_campaign_sku` / `seckill_order`，仅存成交与取消订单，无 `ticket` 表）+ 3 张轻量异常/审计表**；支付补建、外部库存离线扣减与取消回补 Redis 均采用“`seckill_order` 嵌入式状态字段 + RocketMQ 延迟自产自销 + 15s 稀疏扫表补偿（MQ 不可用时降级直驱）”四重封堵缺口；在此之上构建内部、支付、外部库存三域三层对账闭环，覆盖漏通知、迟到支付漏退款、重复支付、退款悬挂、漏扣/超扣等全部异常。
4. **关键依赖分级容错与零少卖最大化**：外部库存与支付建单异步化脱敏，故障期不阻断抢购（零少卖）；超时取消对支付查询采用 Fail-Safe 暂缓防误杀；认证/Redis/运营 SKU 校验采用 Fail-Closed 严守安全与不超卖底线；进程强杀（`kill -9`）依靠预占扫描器、RocketMQ 持久化与 DB 索引扫描实现 RPO = 0 与 ≤ 5 分钟 RTO。

---

## Technical Context

**Language/Version**: Java 21 LTS（Eclipse Temurin JDK 21.0.13.1+2），Maven 3.9.16  
**Primary Dependencies**:
- 核心框架：Spring Boot 4.1.3（`spring-boot-starter-webmvc`、`spring-boot-starter-validation`、`spring-boot-starter-actuator`）、Micrometer + Prometheus Registry、Caffeine（默认模块）
- 中间件集成（`infrastructure` 的 `-Pintegrations` Maven Profile）：MySQL 8.0（`mysql-connector-j`）、Druid 1.2.28、MyBatis-Plus 3.5.18（`mybatis-plus-spring-boot4-starter`）、Flyway、Spring Data Redis（Lettuce）、Redisson 4.8.0（仅用于运营单场活动修改/取消与预热互斥分布式锁，严禁用于 C 端热路径，详见 §锁治理）、gRPC（`grpc-netty-shaded`、`grpc-protobuf`、`grpc-stub`）+ Protobuf、Nacos Client 3.3.0、Resilience4j 2.4.0（`resilience4j-circuitbreaker`、`resilience4j-bulkhead` 等）、RocketMQ Client Java 5.2.2、ShedLock 7.10.1（`shedlock-spring`）

**Storage**:
- 权威持久层：MySQL 8.0（主备半同步高可用 + 只读从库，Flyway 管理 DDL）
- 热状态与原子预扣层：Redis Cluster（推荐 6 主 6 从或 ≥ 3 主 3 从，开启 AOF `everysec` + 副本高可用）
- 异步削峰与持久化队列：RocketMQ 5.x（同步刷盘 / DLedger 多副本）
- 进程内只读/加速缓存：Caffeine（有界容量，严格不存权威状态）

**Testing**: JUnit 5 + `spring-boot-starter-test`（`domain` 纯单测、`application` 端口替身测试）、Testcontainers（`testcontainers-junit-jupiter`、`testcontainers-mysql` 验证数据库/缓存/消息行为）；CI 双门禁 `mvn clean verify` 与 `mvn -Pintegrations clean verify`

**Target Platform**: Linux 服务器集群，**10 × 8 vCPU / 16 GB RAM 虚拟机**（应用服务层），外部依赖通过内网 gRPC + Nacos 通信  
**Project Type**: 分布式高并发后端 Web 服务（5 模块 Maven 多模块项目：`domain` / `application` / `api` / `infrastructure` / `bootstrap`）  
**Performance Goals**:
- 常态持续 20,000 QPS；2 场并发活动（600 SKU × 100 库存）峰值 **50,000 QPS 持续 10 分钟**（系统错误 = 0，过载拒绝 ≤ 1%）
- 响应时延：抢购受理 P99 ≤ 200 ms / P999 ≤ 500 ms；抢购结果查询 P99 ≤ 100 ms；活动浏览/订单查询 P99 ≤ 200 ms；运营库存查询 P99 ≤ 500 ms
- 结果与状态可见延迟：抢购受理到终态可查 P99 ≤ 3 s（最长 ≤ 10 s）；订单/退款/库存变化可见 ≤ 1 s；超时核验取消 ≤ 截止后 60 s
- 过载保护：100,000 QPS（2 倍能力）下超限响应 P99 ≤ 100 ms，最长 ≤ 1 s，系统错误 = 0，回落后 30 s 内恢复

**Constraints**:
- 硬件边界：固定 10 × 8C16G 应用 VM，尽量不增加额外资源
- 严禁超卖（允许违反 0 次），尽量减少系统原因少卖（NFR-4、NFR-5）
- 不修改现有需求（`.specify/requirements.md` v1.5）与既有 Maven 模块边界
- 强杀任意/全部实例 RPO = 0、RTO ≤ 5 分钟；依赖故障恢复后 ≤ 5 分钟完成全部异步补偿

**Scale/Scope**:
- 峰值基准：2 场活动并发 × 300 SKU/场 × 100 件/SKU = 600 热点 SKU、60,000 件活动库存（运行期不校验同时进行活动数，BR-5）
- 16 组功能需求（FR-1 ~ FR-16）、21 条业务规则（BR-1 ~ BR-21）、18 类业务错误语义、14 项量化 NFR、28 项验收标准（AC-1 ~ AC-28）

---

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

> **说明**：检查 `.specify/memory/constitution.md` 发现当前仍为 Spec Kit 初始占位符模板（未填入定制条款）。因此本阶段以仓库权威工程规范 [docs/implementation-standards.md](../../docs/implementation-standards.md) 及 [README.md](../../README.md) 中的架构边界作为实质治理门禁逐项核验。

| 门禁条款（源自 `docs/implementation-standards.md` & `README.md`） | Phase 0 前检查 | Phase 1 后复核 | 方案落实说明 |
|---|---|---|---|
| **G1. Maven 模块边界**（`api → application → domain`，`infrastructure → application`，`bootstrap → api + infrastructure`，`domain` 纯 Java） | PASS | PASS | 所有聚合、状态机、领域规则与仓储端口驻留 `domain`（零框架依赖）；`application` 定义全部用例、命令/结果、出站端口与指标端口（零 Spring/Micrometer 依赖）；`infrastructure` 实现适配；`bootstrap` 装配。 |
| **G2. 双构建 Profile 兼容**（`mvn clean verify` 无外部中间件可启可测；`mvn -Pintegrations clean verify` 含全量中间件） | PASS | PASS | `infrastructure` 区分默认 `standalone/inmemory` 适配与 `integrations` 生产适配（`@ConditionalOnClass` / `@ConditionalOnProperty`），不向默认 POM 泄漏外部中间件依赖。 |
| **G3. HTTP & gRPC 接口契约规范**（§1：资源路径、独立 DTO、Jakarta Validation、`202 Accepted` 异步受理、写接口幂等、`.proto` 契约） | PASS | PASS | 见 `contracts/http-api.yaml` 与 `contracts/grpc-outbound.proto`；抢购受理返回 `202 Accepted` + `ticketId`；重复请求返回原凭证；gRPC 严格使用 `.proto` 动作命名并定义幂等键与字段保留规则。 |
| **G4. RPC 调用治理规范**（§2：复用 channel、单次 deadline、单处重试、预算共享、事务外 RPC、显式失败恢复） | PASS | PASS | `bootstrap` 统一管理 gRPC Channel 生命周期；所有重试仅在 `infrastructure` 适配器层单处控制（关闭 gRPC/Resilience4j 重复叠加）；支付建单、支付反查、退款与外部库存扣减全部安排在 MySQL 事务边界之外，借助 `seckill_order` 嵌入式状态 + RocketMQ 延迟自产自销与稀疏扫表显式恢复。 |
| **G5. 日志与异常规范**（§3：SLF4J 结构化白名单字段、MDC trace 透传、禁止敏感信息落日志、高频业务拒绝用指标观察、统一异常映射） | PASS | PASS | Cookie/支付敏感报文严禁落日志；售罄/未开抢/重复/限频仅记 Micrometer Counter，热路径零 INFO 日志；`api` 层统一 `GlobalExceptionHandler` 映射 18 个业务错误码与 `traceId`，堆栈不透出客户端。 |
| **G6. Micrometer 指标规范**（§4：保留规范定义的 4 个核心指标名与有限集合标签、无高基数标签、采集隔离） | PASS | PASS | 完整落地 `seckill.purchase.requests`、`seckill.purchase.duration`、`seckill.purchase.finalized`、`seckill.rpc.client.duration` 及对账/积压扩展指标；所有标签严格限制为有限枚举集合（无 `userId`/`orderId`/`campaignId`/`skuId` 标签）。 |
| **G7. 需求零漂移核验**（不擅自更改 `.specify/requirements.md` 任何条款） | PASS | PASS | 全量对齐 v1.5 运营 6 项收口（无渠道额度校验、运营查库存必填活动 ID、无运营限购入参、无独立追加库存、整量覆盖更新、T-5m 彻底锁定）及 C-1 ~ C-19 全部口径。 |

**结论**：所有门禁均通过，无未豁免违规项。

---

## System Architecture & Core Flows

### 1. 整体部署与分层拓扑（10 × 8C16G 应用节点）

```mermaid
flowchart TB
    subgraph Clients["流量入口"]
        App["C 端 App / 网关<br/>常态 20k / 峰值 50k / 过载 100k QPS"]
        Ops["运营平台<br/>统一认证 < 50 QPS"]
        PayCB["支付系统异步回调<br/>可信签名验签"]
    end

    subgraph Cluster["秒杀服务集群（10 × 8C16G VM，无状态水平扩展）"]
        Ingress["api 模块（Tomcat + Virtual Threads）<br/>前置过载保护 + 静态拒绝 byte[] + 参数校验 + 统一异常"]
        AppLayer["application + domain 模块<br/>用例编排 / 状态机 / 领域规则 / 出站端口"]
        L1["L1 Caffeine 本地缓存（有界 < 20MB，无跨机同步）<br/>活动元数据 / SKU 详情 / 500ms 库存状态"]
        Workers["异步消费者 & ShedLock(Redis) 定时任务（独立线程池隔离）<br/>中签落单消费 / 超时反查 / 自产自销与稀疏补偿 / 三域对账"]
    end

    subgraph DataInfra["内部基础中间件"]
        Redis[("Redis Cluster ≥3主3从 AOF<br/>{userId} 限频+去重 Lua<br/>{campaign:sku} 库存+预占 Lua<br/>中签凭证热缓存 / Redisson 运营锁 & ShedLock")]
        MQ[("RocketMQ 5.x 同步刷盘<br/>order-create / audit-event<br/>channel-deduct / payment-create / redis-sync")]
        MySQL[("MySQL 8.0 主备 + 只读从库（6 表）<br/>活动/SKU/订单(仅成交与取消，含异步状态)<br/>退款/异步审计/对账差异")]
        Nacos["Nacos 3.3.0<br/>服务发现 & 动态配置快照"]
    end

    subgraph External["外部依赖系统（gRPC / HTTP）"]
        Auth["外部认证服务<br/>Cookie 校验（50k QPS 上限）"]
        Inv["外部商品和库存系统<br/>SKU 校验/查询 + 离线渠道扣减"]
        Pay["外部支付系统<br/>建支付单 / 查支付状态 / 同步退款 / 对账"]
    end

    App --> Ingress
    Ops --> Ingress
    PayCB --> Ingress
    Ingress --> AppLayer
    AppLayer <--> L1
    AppLayer -->|"gRPC 50ms"| Auth
    AppLayer -->|"Lua 1-2 RTT"| Redis
    AppLayer -->|"同步确认发消息"| MQ
    AppLayer -->|"运营写/订单读写/回调"| MySQL
    MQ --> Workers
    Workers --> MySQL
    Workers --> Redis
    Workers -->|"事务外 gRPC"| Pay
    Workers -->|"离线异步 gRPC"| Inv
    AppLayer -.->|"浏览降级/建活动校验"| Inv
    Cluster -.->|"本地缓存兜底"| Nacos
```

### 2. 核心链路一：抢购受理、异步落单与事务外自动建支付单（FR-5、FR-6、FR-7、FR-9）

```mermaid
sequenceDiagram
    participant U as C 端用户
    participant API as api (过载保护+校验)
    participant Auth as 外部认证 (gRPC)
    participant R as Redis Cluster
    participant MQ as RocketMQ
    participant W as 落单消费者
    participant DB as MySQL 主库
    participant P as 支付系统 (gRPC)

    U->>API: POST /api/v1/campaigns/{cid}/purchases (Cookie, skuId)
    Note over API: ① 本地校验 Cookie 非空 & 参数合法（常态 ≤50k 严格按 BR-21 顺序）<br/>② 2× 过载（100k）下前置本地令牌桶+并发信号量保护返回 SYSTEM_BUSY（防击穿 Auth 50k 上限，满足 C-11/FR-5.1/NFR-7）
    API->>Auth: verifyCookie(cookie) [deadline 50ms]
    Auth-->>API: userId (无效→UNAUTHENTICATED；故障→SYSTEM_BUSY)
    Note over API: ③ 依据本地活动元数据 + 服务端时钟 + L1 库存标识预判 holdFlag = canAttemptReserve<br/>（仅活动存在、未取消、startTime<=now<endTime、SKU 属于活动且未售罄时为 true，防预检失败误占 bk）
    API->>R: Lua-1 [{userId}分片]: 5/s 滑动窗口限频 + 检查 seckill:bk 重复请求（传入 holdFlag）
    alt 超限频
        R-->>API: TOO_MANY_REQUESTS
        API-->>U: 429 TOO_MANY_REQUESTS（无凭证，静态 byte[]）
    else 命中已有 QUEUED/PENDING_PAYMENT/PAID（优先级高于活动状态 BR-13）
        R-->>API: DUPLICATE + origTicketId
        API-->>U: 200/202 DUPLICATE_REQUEST + 原凭证与当前结果
    else holdFlag = false（活动不存在/取消/未开始/已结束/SKU无效/已售罄，未中签不入库）
        R-->>API: PASSED_NO_HOLD（绝不写 seckill:bk，消除开抢前试抢锁死 180s 风险）
        Note over API: 若活动已结束等极端冷态 Redis bk 已过期，低频回查 MySQL 兜底 AC-2；确认无有效单后直接签发无状态 HMAC 签名失败凭证 F1.*（0 写 DB/Redis/MQ）
        API-->>U: 202 Accepted (F1.ticketId；客户端轮询本地验签即得终态 FAILED)
    else holdFlag = true（Lua-1 已原子预占 bk=QUEUED:ticketId，返回 ACQUIRED）
        API->>R: Lua-2 [{cid}:{skuId}分片]: 校验 stock>=1 + DECR stock + HSET resv
        alt stock=0（并发售罄）
            API->>R: CAS 删除本次 bk=QUEUED:ticketId 占位（不写 DB/Redis 凭证，直接签发 F1.* 无状态失败凭证）
            API-->>U: 202 Accepted (F1.ticketId)
        else 预扣成功（≤ 60,000 笔中签）
            API->>R: SET seckill:ticket:{tid}=QUEUED (TTL 300s)
            API->>MQ: 同步发 seckill-order-create (Broker 确认)
            Note over API,R: 若 MQ 发送失败：立即 Lua 回滚 stock+1 / 删 resv / CAS 删 bk / 删 ticket → 返回 SYSTEM_BUSY
            API-->>U: 202 Accepted (ticketId, status=QUEUED)
        end
    end

    MQ->>W: 消费 OrderCreateEvent (ticketId, userId, cid, skuId)
    W->>DB: 【事务 1】复核处理时刻时间窗 + 条件扣库存(remaining>=1) + 建 seckill_order(ticket_id UNIQUE, 兜底+15m, payment_sync_state=PENDING)
    DB-->>W: 事务 1 提交成功（异步发 seckill-audit-event）
    Note over W,P: 【事务外 RPC】避免持 DB 事务调用外部接口
    W->>P: createPayment(idempotencyKey=orderId, userId, skuId, qty=1) [800ms]
    alt 建支付单成功
        P-->>W: paymentId, createdAt
        W->>DB: 【事务 2】回写 seckill_order(paymentId, pay_expire_time=createdAt+15m, payment_sync_state=CREATED)
        W->>R: 更新 seckill:ticket:{tid}=SUCCEEDED(orderId,paymentId)(TTL 10m) & bk=PENDING_PAYMENT + HDEL resv
    else 建支付单超时/失败 (FR-9.2 / AC-19)
        W->>DB: 保留 PENDING_PAYMENT 订单(payment_sync_state=PENDING, payment_rpc_ambiguous=1)
        W->>MQ: 发 seckill-payment-create 延迟消息自产自销（15s 稀疏扫表兜底封口）
        W->>R: 更新 seckill:ticket:{tid}=SUCCEEDED(orderId,paymentId=null) & bk + HDEL resv
    end
```

### 3. 核心链路二：支付回调、用户取消、超时反查竞争与离线扣减外部库存（FR-10 ~ FR-15）

```mermaid
sequenceDiagram
    participant P as 支付系统
    participant U as C 端用户
    participant T as 超时扫描任务(ShedLock)
    participant S as 秒杀订单服务
    participant DB as MySQL (CAS 状态机)
    participant R as Redis Cluster
    participant I as 外部库存系统 (gRPC)

    par 并发竞争路径（无分布式锁，DB 主键 CAS 原子裁决 BR-16 / AC-12）
        P->>S: 支付成功/失败回调（验签 + 订单 CAS / 退款唯一键幂等）
    and
        U->>S: POST /api/v1/orders/{orderId}/cancel
    and
        T->>P: 超时订单先反查 queryPaymentStatus(paymentId) [FR-11.2]
        P-->>T: PAID(转支付成功流) / UNPAID(转超时取消流) / 异常(暂缓取消!)
    end

    alt 支付成功先赢得 DB CAS (PENDING_PAYMENT → PAID)
        S->>DB: 同事务：更新订单 PAID + channel_deduct_status=PENDING + sold+1/pending-1
        S->>R: 更新 bk=PAID（afterCommit 发 seckill-channel-deduct 自产自销 + 审计消息）
        Note over S,I: 事务外异步扣减（MQ 5.x 延迟自产自销 + 15s 稀疏扫表封堵丢消息/死信）
        S->>I: deductChannelInventory(idempotencyKey=orderId, cid, skuId, qty=1)
        I-->>S: OK / ALREADY_DEDUCTED → CAS 置 channel_deduct_status=SUCCEEDED & external_deducted+1
    else 取消先赢得 DB CAS (PENDING_PAYMENT → CANCELED, active_key=order_id)
        S->>DB: 同事务：更新订单 CANCELED + redis_synced=0 + remaining+1/pending-1
        S->>R: afterCommit Lua 回补 stock+1 + 删 bk（成功置 redis_synced=1，失败发 seckill-redis-sync 自产自销；各节点 Caffeine 500ms 独立刷新 ≤1s）
        Note over S: 绝不调用外部库存增加接口 (FR-13.5)
        opt 后到支付成功通知到达已取消订单 (FR-10.3 / AC-9)
            S->>DB: 插入 seckill_refund_record(payment_id UNIQUE, status=REFUNDING)
            S->>P: 事务外调用 refund(paymentId) [同步返回，超时异步重试]
            P-->>S: REFUNDED / REFUND_FAILED → 回写退款状态供用户查询
        end
    end
```

---

## Capacity Planning & JVM/GC Tuning（10 × 8C16G 零扩容评估）

> 详细推算见 [research.md#R1](research.md#r1-10-台-8c16g-虚拟机容量评估与零扩容吞吐优化) 与 [research.md#R2](research.md#r2-jdk-21-jvm-内存划分gc-选型调优与线程模型)。

### 1. 集群容量评估结论

| 维度 | 需求指标（Spec） | 10 × 8C16G 承载能力 | 评估结论 |
|---|---|---|---|
| **平均持续 QPS** | 20,000 QPS | 单节点 2,000 QPS（CPU ~16%–22%） | **充裕满足** |
| **混合峰值 QPS（10 min）** | 50,000 QPS（错误 = 0，过载拒流 ≤ 1%） | 单节点 5,000 QPS（CPU ~32%–48%，含异步消费） | **满足，无需扩容** |
| **开场首秒纯抢购突发** | 50,000 QPS Submit | 单节点 5,000 QPS Submit（CPU ~56%–65%） | **满足** |
| **2 倍过载压测（5 min）** | 100,000 QPS（拒流 P99 ≤ 100 ms，Max ≤ 1 s） | 单节点 10,000 QPS（5k 放行 + 5k 本地静态拒流，CPU ~56%–63%，拒流 < 5 ms） | **满足** |
| **N-2 容灾（2 节点宕机）** | 8 节点扛 50,000 QPS | 单节点 6,250 QPS（混合 CPU ~41%–58%，突发 ≤ 78%） | **满足高可用冗余** |
| **单节点内存上限** | 16 GB 物理内存 | Heap 10 GB + Off-Heap 3.5 GB + OS 2.5 GB = 16 GB（活跃集 ~1.5 GB） | **安全无 OOM 风险** |

### 2. JVM GC 与运行时零成本调优配置（JDK 21 LTS）

- **首选 GC（Generational ZGC，保障 P99/P999 尾延迟 < 0.5 ms STW）**：
  ```bash
  JAVA_OPTS="
    -Xms10g -Xmx10g
    -XX:+UseZGC -XX:+ZGenerational
    -XX:SoftMaxHeapSize=8g
    -XX:ConcGCThreads=2 -XX:ParallelGCThreads=4
    -XX:MetaspaceSize=256m -XX:MaxMetaspaceSize=512m
    -XX:MaxDirectMemorySize=1536m
    -XX:ReservedCodeCacheSize=256m
    -XX:+AlwaysPreTouch
    -XX:+UseStringDeduplication
    -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/var/log/seckill/heapdump.hprof
    -Xlog:gc*,gc+stats=info:file=/var/log/seckill/gc.log:time,uptime,level,tags:filecount=10,filesize=50m
  "
  ```
- **备选 GC（若压测极限吞吐 CPU 吃紧，用于 A/B 压测对照）**：大新生代 G1GC（`-XX:+UseG1GC -XX:MaxGCPauseMillis=30 -XX:G1NewSizePercent=40 -XX:G1MaxNewSizePercent=60 -XX:InitiatingHeapOccupancyPercent=45 -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=8m -XX:+AlwaysPreTouch`）。
- **连接池、线程与吞吐参数（单节点规格）**：

| 组件 | 关键参数（单节点） | 10 节点总计 / 设计依据 |
|---|---|---|
| **Tomcat + 线程模型** | `spring.threads.virtual.enabled=true`、`maxConnections=10000`、`acceptCount=1000`、`keepAliveTimeout=60s`、`maxKeepAliveRequests=10000`；入口 Semaphore：抢购并发 ≤ 600，总并发 ≤ 1,500 | 避免 I/O 抖动导致传统 200 线程池打满排队；显式并发上限防虚拟线程内存膨胀；压测验证 `-Djdk.tracePinnedThreads=short`（若发现 Pinning 则回退 Tomcat 平台线程池 `maxThreads=400`）。 |
| **入口过载限流器** | 单节点令牌桶 QPS 上限默认 5,200（Nacos 动态可调），突发桶 1,000 | 集群保护外部认证服务 ≤ 52,000 QPS（匹配 C-11 的 50k 上限）；超限返回预序列化静态 JSON `byte[]`，绕过 Jackson 与业务链路。 |
| **Druid MySQL 连接池** | `initialSize=16`、`minIdle=16`、`maxActive=48`、`maxWait=1000ms`、`socketTimeout=3000ms`、`rewriteBatchedStatements=true` | 10 节点总最大连接 480（适配 MySQL 16C32G `max_connections=2000`）；`rewriteBatchedStatements=true` 让 1,000 行凭证批量归档提速 15×。 |
| **Lettuce Redis 客户端** | 共享 Netty Multiplex 连接（EventLoop = 4 线程），命令超时 80 ms，开启自适应集群拓扑刷新 | 消除连接池借还锁争抢；热路径仅 1–2 次 Lua RTT。 |
| **gRPC Channel** | Auth: 4 条复用 Channel（Deadline 50 ms）；Payment/Inventory: 各 2 条复用 Channel（Deadline 150–1,500 ms）；HTTP/2 KeepAlive 30 s | 复用单条/少量 HTTP/2 多路复用连接，避免高并发建连与单一连接流控瓶颈。 |
| **RocketMQ 消费者** | `order-create` 并发 16 线程/节点（集群 160 线程，约 3k–5k MySQL TPS 平滑消化 60k 中签订单）；`audit-event` 500 条批量写入 | 确保 60,000 笔中签订单在 P99 ≤ 3 秒内落单，且彻底消除失败凭证归档消费开销。 |
| **Caffeine L1 缓存** | 各节点独立回源、无跨节点同步：活动元数据 500 条（未进入 T-5m 锁定窗不写 Caffeine 直查 MySQL，零延迟强一致满足 FR-3.5/AC-14/AC-28；进入 T-5m 锁定窗后写入 Caffeine 缓存 30m，彻底锁定不可变）；SKU 详情 10,000 条（TTL 30m，回源外部库存服务）；库存标识 2,000 条（TTL 500 ms，回源 Redis） | 内存上限 < 20 MB，零 OOM 隐患；无需跨机 Pub/Sub，运营未锁定写零延迟强一致，开抢峰值期 50k 流量 0 穿透 DB 且库存标识 ≤ 1s 可见；抢购凭证直查 Redis + MySQL 不进本地缓存。 |
| **Logback 异步日志** | `AsyncAppender`（队列 8,192，INFO/WARN `neverBlock=true`，ERROR 不丢弃）；高频售罄/重复/限频禁打 INFO 日志 | 避免同步磁盘 I/O 拖慢 P99；合规落实 `docs/implementation-standards.md` §3。 |

---

## Concurrency Control & Lock Governance Policy（分布式锁与悲观锁审慎评估）

> 完整评估见 [research.md#R3](research.md#r3-分布式锁与悲观锁必要性及系统成本评估)。本系统确立如下锁使用红线：

1. **红线禁止项**：
   - **禁止**在热点库存扣减、单用户限购去重、订单支付/取消状态流转、支付回调与退款幂等路径上使用 **Redisson 分布式锁（`RLock`）**——其在高并发下引入 3–4× 网络 RTT（单 SKU 吞吐掉至 ~200 QPS）、Watchdog 续期线程开销与 GC 停顿锁过期脑裂风险。
   - **禁止**在任何 C 端高频写链路使用 MySQL 悲观锁（`SELECT ... FOR UPDATE`）——避免行锁跨网络等待导致 Druid 连接池雪崩与死锁。
2. **推荐无锁/轻量原子替代机制**：
   - **库存扣减**：Redis 单线程 Lua 原子预扣 + MySQL 条件更新 `UPDATE seckill_campaign_sku SET remaining_stock = remaining_stock - 1, pending_stock = pending_stock + 1, version = version + 1 WHERE campaign_id = ? AND sku_id = ? AND remaining_stock >= 1`（DB 层 `CHECK (remaining_stock >= 0)` 终极兜底）。
   - **一人一单活跃限购**：Redis `{userId}` Lua 占位 + MySQL 唯一索引 `uk_active_biz_key(user_id, campaign_id, sku_id, active_key)`（活跃态 `active_key = 0`，取消态 `active_key = order_id`）。
   - **支付 vs 用户取消 vs 超时取消三方竞态（AC-12）**：MySQL 主键条件原子更新（CAS）`WHERE order_id = ? AND status = 'PENDING_PAYMENT'`，严格仅一方成功，落败方根据最新终态进入退款/幂等跳过/拒绝逻辑。
   - **支付回调 & 退款幂等（AC-8）**：`seckill_order` 状态机 CAS + `seckill_refund_record` 唯一索引 `uk_refund_payment_id(payment_id)`（无需独立回调日志表或 Redis 回调键）。
3. **明确采用分布式锁的两类低频协调场景**：
   - **多实例定时任务协调（`ShedLock` Redis/Redisson 分布式任务锁）**：用于超时反查扫描、僵尸预占回收、异步补偿扫表、T-5m 预热与三域对账，消除 10 实例重复扫库与外呼放大，且省去 MySQL `shedlock` 表；默认基于 Redis Cluster 高可用（切主 ≤ 15 秒，不破坏 `FR-11.1` 的 ≤ 60 秒超时核验 SLA），同时预留配置开关以便需与长时间 Redis 故障完全解耦时，将纯 DB 调度任务（`seckill_timeout_verify`、`seckill_refund_retry`、`seckill_order_async_compensate`）切换为 ShedLock JDBC Provider；所有任务内部仍由 DB CAS + 唯一键保障幂等正确性（锁用于降重提效，不作为正确性唯一依赖）。
   - **运营修改/取消单场未开始活动及 T-5m 预热互斥（Redisson `RLock` 分布式锁）**：按活动 ID 加锁（`seckill:lock:ops:campaign:{campaignId}`，`tryLock(waitTime=3s, leaseTime=10s)`），将“T-5m 锁定窗校验 → 外部 SKU 校验 → MySQL 整量覆盖/取消”以及 `seckill_campaign_prewarm` 对同一活动的预热动作串行化，避免跨步骤并发覆盖与预热脏读；同时 MySQL 事务内仍保留 `version` 乐观锁与 `start_time > NOW(3) + INTERVAL 5 MINUTE` 时间护栏做纵深兜底（运营写 < 10 QPS，锁成本可忽略）。

---

## Cross-System Reconciliation Design（跨系统对账与 RocketMQ 自产自销封口设计）

> 详细差异分类与自产自销 4 类缺口封堵分析见 [research.md#R4](research.md#r4-抢购热链路无表凭证设计与崩溃恢复rpo--0--零僵尸库存) 与 [research.md#R5](research.md#r5-跨系统最终一致性对账机制内部--支付系统--外部库存系统)，6 表模型见 [data-model.md](data-model.md)。

```mermaid
flowchart LR
    subgraph L1["L1 实时自产自销、稀疏兜底与主动核验（秒级~60s）"]
        A1["Redis 预占回收<br/>每 2s 清理 >5s 僵尸 resv"]
        A2["超时取消前必查支付状态<br/>FR-11.2 截止后 ≤60s"]
        A3["订单内嵌状态 + RocketMQ 延迟自产自销<br/>+ 15s 稀疏扫表封堵 4 类缺口<br/>（支付补建 / 外部扣减 / Redis 补偿）"]
    end

    subgraph L2["L2 准实时增量对账（每 5 分钟，独立线程池 + ShedLock）"]
        B1["内部对账<br/>Redis stock+resv vs MySQL stock<br/>守恒等式与审计事件核对"]
        B2["支付增量对账（回看 30m）<br/>已取消有支付单反查漏退款<br/>REFUNDING 悬挂重试 / 建单漏补"]
        B3["库存增量巡检<br/>PAID 状态与扣减态核验<br/>滞留 >60s 1 分钟告警"]
    end

    subgraph L3["L3 终态 & T+1 全量双向对账（活动结束+30m & 每日 02:00）"]
        C1["支付全量账单双向比对<br/>自动自愈 P1/P2/P4/P5<br/>P0 人工挂起 P3/REFUND_FAILED<br/>仅记账 P7 实付金额"]
        C2["外部库存扣减流水逐单核对<br/>漏扣自动幂等重放 I1<br/>超扣/重扣 P0 告警人工介入 I2<br/>不调外部增库存"]
        C3["本地故障少卖归因报告<br/>汇总记日志与指标<br/>异常写入 seckill_reconciliation_diff"]
    end

    L1 --> L2 --> L3
```

### 核心对账不变量与收敛 SLA

1. **内部账不变量（NFR-4、NFR-12、FR-14.4）**：
   - 任何时刻：`remaining_stock >= 0`，`sold_stock + pending_stock <= total_stock`；
   - 流转静默与对账时刻：`total_stock == sold_stock + pending_stock + remaining_stock`，且 `sold_stock == COUNT(order.PAID)`、`pending_stock == COUNT(order.PENDING_PAYMENT)`，并与 `seckill_audit_event` 交叉核验；
   - Redis 漂移自动收敛：Redis > MySQL 时通过 Lua CAS 立即下修并 P1 告警；Redis < MySQL 且无在途预占时通过 `seckill_order.redis_synced=0` 补偿与对账补回。
2. **支付系统对账闭环**：
   - 自动自愈：漏通知单边已支付（P1）自动转 `PAID` 并同行置 `channel_deduct_status='PENDING'` 触发外部库存扣减；取消后已支付漏退款（P2）和同单多笔重复支付（P4）自动落 `seckill_refund_record` 并幂等调用 `refund(paymentId)`；`REFUNDING` 悬挂（P5）持续重试直至明确同步结果。
   - 严禁盲目自动回滚：本侧 `PAID` 但支付侧未付（P3）及支付接口返回 `REFUND_FAILED` 均在 **1 分钟内 P0/P1 告警**并写入 `seckill_reconciliation_diff` 待人工核销。
   - 实付金额（P7）：遵守 C-14 / FR-10.7，仅记对账日志与报表展示，不做阻断校验。
3. **外部库存系统对账闭环**：
   - `PAID` 状态变更与 `channel_deduct_status='PENDING'` 同处单条 `seckill_order` SQL 更新，天然保证“不漏扣、不误扣未支付订单”；
   - 外部扣减接口采用 `idempotencyKey = orderId` 实现每笔已支付订单精确扣减 1 件，本地以 CAS 确认首次转 `SUCCEEDED` 后累加 `external_deducted_stock < total_stock` 守卫防止超出活动总库存；
   - 终态/T+1 双向核对外部扣减流水，实现 `外部累计扣减件数 == 已支付订单数 <= 活动总库存`（NFR-4、AC-27）。

---

## Critical Dependency Fault Tolerance & Degradation Matrix（关键依赖容错设计）

| 关键依赖 | 探测与隔离机制（Resilience4j / 超时） | 不可用时的系统行为与对外表现 | 不超卖 / 少卖影响 | 恢复与自动补偿（目标 ≤ 5 分钟） |
|---|---|---|---|---|
| **1. 外部认证服务**（gRPC） | Deadline 50 ms；Bulkhead 限总并发防穿透 50k；CircuitBreaker（失败率 ≥ 50% 开路 5s） | **Fail-Closed**：C 端抢购返回 `SYSTEM_BUSY`（“活动太火爆”，FR-5.1），不发凭证、不占库存；C 端查结果/订单/取消/支付返回 `SYSTEM_BUSY`；**活动浏览、支付回调、运营接口不受影响**。 | 超卖 = 0；拒绝率上升（有指标与日志可归因） | 半开探测 5–10s 自动闭合恢复；无需数据补偿。 |
| **2. 外部商品和库存系统**（gRPC） | 拆分为独立熔断器：`skuQuery` 150 ms；`deductInventory` 1,000 ms（仅异步消费） | **抢购/支付/取消完全不受影响（零少卖）**；活动浏览读 Caffeine 本地 SKU 缓存，未命中则降级只展示 SKU ID 与活动价/库存标识（FR-4.6）；已支付订单正常落 `PAID`（`channel_deduct_status='PENDING'`），离线扣减靠 RocketMQ 延迟自产自销 + 15s 稀疏扫表重试；**运营创建/修改活动 Fail-Closed 返回 `DEPENDENCY_UNAVAILABLE`**（FR-1.9）。 | **超卖 = 0，零系统少卖**（AC-19 #2 / AC-27） | 恢复后 RocketMQ 延迟重试与 `seckill_order_async_compensate`（15s 周期）在 **≤ 5 分钟**内幂等补齐全部积压扣减；持续失败 > 60s 触发 1 分钟告警。 |
| **3. 外部支付系统**（gRPC + 回调） | 拆分 3 个独立熔断器：`createPayment` 800 ms、`queryPaymentStatus` 1,000 ms、`refund` 1,500 ms | **抢购下单不受影响（零少卖）**：保留 `PENDING_PAYMENT` 订单（兜底截止 = 下单+15m，`payment_sync_state='PENDING'`）由 MQ 延迟自产自销 + 稀疏扫表补建；用户获取已有支付单不受影响，获取未建出支付单返回 `PAYMENT_UNAVAILABLE`（FR-9.2）；**超时扫描反查失败时暂缓取消**（FR-11.2 / AC-6 C）；退款保持 `REFUNDING` 异步重试；支付通知由支付侧重发。 | **超卖 = 0，零系统少卖，零误取消已支付单**（AC-19 #3） | 恢复后 **≤ 5 分钟**内自动补建全部待建支付单（并重置 `pay_expire_time = 补建成功 + 15m`，AC-22）、放行延迟超时核验、补齐退款重试与回调重投。 |
| **4. Redis Cluster**（主从 + AOF） | 命令超时 80 ms；Lettuce 拓扑自动刷新；熔断器保护 | **抢购提交 Fail-Closed 返回 `SYSTEM_BUSY`**（严禁穿透 MySQL）；运营修改/取消活动因无法获取 Redisson 分布式锁 Fail-Closed 返回 `DEPENDENCY_UNAVAILABLE`；活动浏览读 L1 宽限缓存；凭证查询通过受限 Bulkhead 回查 MySQL（超限返回 `SYSTEM_BUSY`）；支付回调与订单取消正常写 MySQL（取消行置 `redis_synced=0`）；默认 Redis ShedLock 定时任务在主备切换期（≤ 15s）短暂暂停抢锁，且保留配置开关可将纯 DB 调度任务切至 JDBC Provider 以隔离长时间 Redis 故障。 | 超卖 = 0；无僵尸库存；故障窗口记录少卖归因 | 集群切主约 5–15s 自动恢复（满足超时取消 ≤ 60s SLA），ShedLock 与 `redis_synced=0` 补偿立即追赶；若发生冷失数据，恢复前先由 MySQL 权威重算预热 `stock`/`bk` 后再放开入口。 |
| **5. MySQL 主库**（半同步 HA + 只读从库） | Druid `maxWait=1000ms` / `socketTimeout=3000ms`；熔断器 + MQ 消费积压联动护栏 | 短暂切主（< 5s）：RocketMQ 缓冲已中签消息，消费者短暂退避后自动落单（仍在 10s 终态 SLA 内）；持续故障（> 5s）：联动触发抢购入口 `SYSTEM_BUSY` 停止新受理；支付回调返回 **HTTP 503**（不回复“已处理”，FR-10.8）；用户取消与运营写返回 `SYSTEM_BUSY`/`DEPENDENCY_UNAVAILABLE`；读接口可按开关降级只读从库。 | 超卖 = 0；无“返回成功但订单不存在”（AC-19 #1） | 主备切换 ≤ 30s；恢复后 MQ 消费续跑 + `ReservationRecoveryJob` 清理/重投未完成预占 + 支付重发回调幂等收敛。 |
| **6. RocketMQ 5.x**（同步刷盘集群） | 发送超时 300 ms，跨 Broker 重试 1 次 | 中签路径发送失败立即同步 Lua 回滚 Redis（`stock+1` / 删 `resv` / 删 `bk` / 删 `ticket`）并返回 `SYSTEM_BUSY`（不发凭证、零僵尸库存）；未中签快速失败不依赖 MQ；**外部库存扣减、支付补建与取消回补不受 MQ 阻断**（`seckill_order_async_compensate` 扫 `seckill_order` 稀疏状态字段并降级直驱下游）。 | 超卖 = 0；零僵尸库存 | Broker 恢复后自动续发续消费；在途状态字段零丢失。 |
| **7. Nacos 3.3.0** | 本地磁盘缓存快照（naming & config cache） | 下游 gRPC 地址与限流/熔断配置继续使用本地最后有效快照，**在线交易完全不受影响**；仅动态配置推送与新增下游实例发现延迟。 | 无影响 | Nacos 恢复后自动长轮询同步最新配置与节点列表。 |
| **8. 应用节点强杀 / 全集群重启**（NFR-8、AC-5） | 优雅停机（`SIGTERM` 20s 排空）+ 全无状态内存架构 | 单实例挂掉：LB 秒级摘除，剩余 9/8 节点无缝承接 50k QPS；全集群 `kill -9`：重启约 15–30s（≪ 5 分钟 RTO），已返回成功订单 100% 保留（RPO = 0），已受理凭证经 MQ + `ReservationRecoveryJob` 100% 达终态，到期订单经 MySQL 索引扫描补齐核验。 | 超卖 = 0，RPO = 0 | 重启完成后自动续跑消费与 ShedLock 任务，≤ 5 分钟全面恢复。 |

---

## Observability, Logging & Alerting（可观测性设计）

严格落实 `docs/implementation-standards.md` §3–§4 与 `NFR-14`：

1. **核心 Micrometer 指标（零高基数标签）**：
   - `seckill.purchase.requests`（Counter，标签 `result={accepted,rejected,duplicate,error}`, `reason={OK,UNAUTHENTICATED,INVALID_PARAMETER,TOO_MANY_REQUESTS,SYSTEM_BUSY,DUPLICATE_REQUEST,ACTIVITY_NOT_FOUND,ACTIVITY_CANCELED,ACTIVITY_NOT_STARTED,ACTIVITY_ENDED,SKU_NOT_IN_ACTIVITY,OUT_OF_STOCK,PURCHASE_LIMIT_EXCEEDED,INTERNAL_ERROR}`）
   - `seckill.purchase.duration`（Timer，标签 `result`，配置直方图桶 `10ms,25ms,50ms,100ms,200ms,500ms,1000ms`）
   - `seckill.purchase.finalized`（Counter，标签 `result={succeeded,failed}`，仅在首次落终态时打点）
   - `seckill.rpc.client.duration`（Timer，标签 `service={auth,inventory,payment}`, `method`, `status={ok,business_error,timeout,unavailable,circuit_open}`）
   - 业务与对账积压 Gauge/Counter（低基数，延迟 ≤ 10 秒可查）：`seckill.backlog.tasks{queue="timeout_verify|payment_create|channel_deduct|refund|redis_sync|reservation_stale"}`、`seckill.reconciliation.diff{domain,diff_type,severity}`、`seckill.invariant.violation{type}`
2. **1 分钟告警规则（NFR-14）**：
   - `seckill.invariant.violation > 0`（任何超卖/负库存/账不平）→ **P0 秒级告警**
   - `seckill.reconciliation.diff{severity="P0"} > 0`（支付反向单边 P3、外部库存超扣 I2）→ **P0 1 分钟内告警**
   - 离线库存扣减持续失败 > 60 秒 或 `seckill.backlog.tasks{queue="channel_deduct"}` 持续增长 → **P1 1 分钟内告警**
   - 退款调用持续失败 > 60 秒 或 出现 `REFUND_FAILED` 终态 → **P1 1 分钟内告警**
   - 支付回调伪造签名或订单不存在异常（FR-10.6 / AC-24）→ **P1 1 分钟内告警**
   - 系统 5xx 错误率 > 0.01%（压测期 > 0）或 GC 停顿 P99 > 50 ms / 过载拒流率 > 1%（50k 内）→ **P1 告警**
3. **结构化日志与链路追踪**：
   - SLF4J 白名单字段：`event`、`operation`、`result`、`errorCode`、`durationMs`、`traceId`、`spanId`（异步消费与定时任务显式传播与清理 MDC）。
   - 禁止输出 Cookie 原文、支付敏感报文或个人敏感信息；高频售罄/未开抢/限频/重复请求不记 INFO 日志。

---

## Project Structure

### Documentation (this feature)

```text
specs/001-seckill/
├── spec.md                                 # 需求规格说明副本（逐字同 .specify/requirements.md v1.5）
├── plan.md                                 # 本技术方案文档 (/speckit-plan)
├── research.md                             # Phase 0 技术调研与决策记录 (/speckit-plan)
├── data-model.md                           # Phase 1 领域模型、MySQL 表结构与 Redis 结构 (/speckit-plan)
├── quickstart.md                           # Phase 1 端到端验证与压测演练指南 (/speckit-plan)
├── contracts/                              # Phase 1 外部与异步接口契约 (/speckit-plan)
│   ├── http-api.yaml                       # OpenAPI 3.1（C 端 + 运营端 + 支付回调 + 18 类错误码）
│   ├── grpc-outbound.proto                 # 外部 Auth / Inventory / Payment gRPC Protobuf 契约
│   └── async-events-and-reconciliation.md  # RocketMQ 消息、本地缓存、ShedLock 与对账/指标契约
└── tasks.md                                # Phase 2 任务清单（由 /speckit-tasks 生成，本阶段不创建）
```

### Source Code (repository root)

严格沿用仓库既有 5 模块结构（`domain`、`application`、`api`、`infrastructure`、`bootstrap`），**本规划阶段仅设计目录与职责映射，不直接修改任何源码文件**：

```text
domain/
└── src/
    ├── main/java/com/xfwang1993/seckill/domain/
    │   ├── campaign/                       # Campaign, CampaignSku, CampaignStatus, TimeWindow, CampaignRepository
    │   ├── purchase/                       # PurchaseTicketView, TicketStatus, BusinessKey, PurchaseErrorCode, SignedTicketCodec(HMAC)
    │   ├── order/                          # SeckillOrder(含 ticket_id 与异步状态字段), OrderStatus, CancelReason, RefundStatus, RefundRecord, SeckillOrderRepository
    │   ├── audit/                          # AuditEvent, AuditEventType, AuditEventRepository
    │   ├── reconciliation/                 # ReconciliationDiff, DiffType, DiffSeverity, ReconciliationRepository
    │   └── shared/                         # DomainException, Money(活动价), Clock/时间窗口规则
    └── test/java/com/xfwang1993/seckill/domain/  # 纯 Java JUnit 5 领域状态机、时间窗、守恒不变式测试

application/
└── src/
    ├── main/java/com/xfwang1993/seckill/application/
    │   ├── campaign/                       # CreateCampaign, UpdateCampaign, CancelCampaign, QueryCampaignList, QueryCampaignDetail, QueryCampaignInventory
    │   ├── purchase/                       # SubmitPurchase, ProcessOrderCreation, QueryPurchaseResult, RecoverStaleReservation
    │   ├── order/                          # QueryUserOrders, QueryOrderDetail, CancelOrder, GetOrCreatePayment, HandlePaymentNotification, VerifyTimeoutOrders, ExecuteRefund, DeductChannelInventory
    │   ├── reconciliation/                 # ReconcileInternalInventory, ReconcilePayment, ReconcileExternalInventory
    │   └── port/                           # AuthPort, InventorySystemPort, PaymentGatewayPort, QuotaReservationPort, UserRateLimitPort, PurchaseQueuePort, OrderAsyncEventPort, TicketCachePort, CampaignCachePort, DistributedLockPort, PurchaseMetricsPort, TransactionTemplatePort
    └── test/java/com/xfwang1993/seckill/application/  # 基于端口替身的用例编排、并发竞态与错误优先级测试

api/
└── src/
    ├── main/java/com/xfwang1993/seckill/api/
    │   ├── campaign/                       # CampaignController (C 端浏览), OpsCampaignController (运营建/改/取消/查库存), DTOs
    │   ├── purchase/                       # PurchaseController (POST /purchases, GET /tickets/{ticketId}), DTOs
    │   ├── order/                          # OrderController (列表/详情/取消/获取支付单), PaymentCallbackController (异步通知), DTOs
    │   └── common/                         # GlobalExceptionHandler (18 错误码映射), IngressOverloadFilter (本地限流+静态 byte[]), AuthInterceptor, OpsAuthInterceptor, ApiErrorResponse
    └── test/java/com/xfwang1993/seckill/api/  # MockMvc 参数校验、状态码、认证/鉴权拦截测试

infrastructure/
└── src/
    ├── main/
    │   ├── java/com/xfwang1993/seckill/infrastructure/
    │   │   ├── standalone/                 # 默认构建无中间件的内存/Caffeine 端口实现（保证 mvn clean verify 可启可测）
    │   │   ├── persistence/                # [integrations] MyBatis-Plus Mapper/PO（6 表模型，无 ticket 表）、CAS 更新、稀疏异步状态扫描
    │   │   ├── cache/                      # Caffeine L1（独立回源）+ [integrations] Redis Lua 脚本执行器、Redisson 运营锁、ShedLock Redis Provider
    │   │   ├── mq/                         # [integrations] RocketMQ 5.x Producer/Consumer（中签落单 + 延迟自产自销 + 批量审计）
    │   │   ├── rpc/                        # [integrations] Auth/Inventory/Payment gRPC 适配器 + Resilience4j 熔断/舱壁 + RPC Timer
    │   │   ├── scheduler/                  # [integrations] ShedLock 定时调度（超时反查/预占回收/统一异步补偿扫表/退款重试/T-5m 预热/三域对账）
    │   │   └── observability/              # Micrometer PurchaseMetricsPort 实现、MDC 异步传播器
    │   ├── proto/                          # [integrations] auth.proto, inventory.proto, payment.proto
    │   └── resources/
    │       ├── db/migration/               # [integrations] Flyway SQL 迁移脚本（表结构详见 data-model.md）
    │       └── lua/                        # user_ratelimit_and_dedup.lua, stock_reserve.lua, stock_rollback.lua, stock_restore.lua, stock_warmup.lua
    └── test/java/com/xfwang1993/seckill/infrastructure/  # Testcontainers (MySQL/Redis) 并发扣减、CAS 竞态、幂等与对账集成测试

bootstrap/
└── src/
    ├── main/
    │   ├── java/com/xfwang1993/seckill/    # SeckillApplication + Bean 装配 + gRPC Channel 生命周期 + 优雅停机 + Nacos 配置绑定
    │   └── resources/                      # application.yml, application-integrations.yml, logback-spring.xml (AsyncAppender)
    └── test/java/com/xfwang1993/seckill/   # 应用上下文启动与 /actuator/health + /actuator/prometheus 冒烟测试
```

**Structure Decision**: 严格保持项目已有的 5 模块 Maven 架构（`domain` / `application` / `api` / `infrastructure` / `bootstrap`），按业务聚合在各层内部分包（`campaign` / `purchase` / `order` / `audit` / `reconciliation`），并在 `infrastructure` 内以 `standalone` 与 `integrations` 隔离无外部依赖构建与全中间件生产构建，完全满足 `README.md` 与 `docs/implementation-standards.md` §6–§7。

---

## Complexity Tracking

> 核验 Constitution / `docs/implementation-standards.md` 所有门禁均通过，无架构规范违规项；以下记录两项为达成 50,000 QPS 零扩容目标与零少卖要求所引入的必要技术复杂度及其取舍依据。

| Architectural Complexity | Why Needed | Simpler Alternative Rejected Because |
|---|---|---|
| **无状态 HMAC 签名失败凭证 + 仅中签凭证走 Redis/`seckill_order`** | 未中签请求（99.3%，约 900 万次）无需落 MySQL 且同时满足 FR-7.3 防越权、FR-7.4 永久可查与 AC-1/AC-3/AC-23 | 若建独立 `seckill_purchase_ticket` 表批量归档，需额外维护 1 张大表与 1 条 MQ 归档链路；若仅放 Redis 短期缓存则违背 C-17 永久可查要求。 |
| **Redis 预占账本 (`seckill:resv`) + 订单内嵌异步状态 + RocketMQ 延迟自产自销 + 三域三层对账** | NFR-5（尽量减少系统原因少卖）、NFR-8（`kill -9` RPO=0 且无僵尸库存）、NFR-9（外部依赖恢复 5 分钟内全量收敛）与 NFR-12（100% 可对账）要求 | 若无 `seckill:resv` 则进程强杀永久丢失预扣库存；若仅靠 MQ 普通自产自销无业务表稀疏状态扫表与双向对账，则无法应对发前崩溃、MQ 宕机、死信黑洞与支付回调彻底丢失。 |
