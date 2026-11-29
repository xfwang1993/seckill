---

description: "Actionable, dependency-ordered implementation task list for 001-seckill"
---

# Tasks: 高并发限时秒杀系统（001-seckill）

**Input**: Design documents from `specs/001-seckill/` (`plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/`, `quickstart.md`)  
**Prerequisites**: `plan.md` (6 表极简模型、无状态 HMAC 失败凭证、Redis 5 键 + 2 锁、Lua 预扣、RocketMQ 异步落单与自产自销 4 缺口封堵、JDK 21 分代 ZGC + 10×8C16G 容量方案)、`docs/implementation-standards.md`

**Tests**: 根据 `spec.md`（`AC-4` 自动化并发扣减与幂等测试要求）及 `docs/implementation-standards.md` §7（`domain` JUnit、`application` 端口替身、`infrastructure` Testcontainers 及双构建门禁 `mvn clean verify` / `mvn -Pintegrations clean verify`），各用户故事阶段均包含对应自动化测试任务。

**Organization**: 任务严格按 `spec.md` §3 的 15 个用户故事（`US1` ~ `US15`）按优先级组织，每个阶段均可独立实现与验收。

## Format: `[ID] [P?] [Story] Description`

- **[P]**: 可并行执行（涉及不同文件，无未完成前置依赖）
- **[Story]**: 对应 `spec.md` §3 用户故事编号（`US1` ~ `US15`，仅用于用户故事阶段）
- 所有任务均附精确仓库相对文件路径，受约束字段显式引用 `specs/001-seckill/data-model.md` 中的 `Entity.field` 定义

## Path Conventions

沿用仓库现有五模块 Maven 结构（依赖方向：`api → application → domain`，`infrastructure → application`，`bootstrap → api + infrastructure`）：
- `domain/src/main/java/com/xfwang1993/seckill/domain/` & `domain/src/test/java/com/xfwang1993/seckill/domain/`
- `application/src/main/java/com/xfwang1993/seckill/application/` & `application/src/test/java/com/xfwang1993/seckill/application/`
- `api/src/main/java/com/xfwang1993/seckill/api/` & `api/src/test/java/com/xfwang1993/seckill/api/`
- `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/` & `infrastructure/src/main/resources/` & `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/`
- `bootstrap/src/main/java/com/xfwang1993/seckill/` & `bootstrap/src/main/resources/` & `bootstrap/src/test/java/com/xfwang1993/seckill/`

---

## Phase 1: Setup（工程基线、6 表 DDL、契约代码生成与运行配置）

**Purpose**: 补齐构建插件、6 张权威 MySQL 表 Flyway 迁移脚本、gRPC `.proto` 源文件与双 Profile 配置，确保 `mvn clean verify` 与 `mvn -Pintegrations clean verify` 均可正常编译。

- [X] T001 Configure Protobuf/gRPC code generation plugin, `io.github.resilience4j:resilience4j-bulkhead:2.4.0`, and ShedLock Redis/Redisson provider dependency under the `integrations` profile in `infrastructure/pom.xml`
- [X] T002 [P] Copy and align outbound gRPC Protobuf contracts from `specs/001-seckill/contracts/grpc-outbound.proto` into `infrastructure/src/main/proto/seckill_outbound_v1.proto`
- [X] T003 [P] Create Flyway DDL migration for the 6 MySQL tables (`seckill_campaign`, `seckill_campaign_sku` with `PRIMARY KEY (campaign_id, sku_id)` and zero secondary indexes to ensure record-lock-only `X,REC_NOT_GAP`, `seckill_order` with `uk_active_biz_key` and 3 sparse async indexes, `seckill_refund_record`, `seckill_audit_event`, `seckill_reconciliation_diff`) in `infrastructure/src/main/resources/db/migration/V1__init_seckill_schema.sql` citing `data-model.md` §3
- [X] T004 [P] Create base Spring Boot configuration (Tomcat virtual threads toggle, Actuator Prometheus exposure, graceful shutdown, Caffeine bounds, HMAC ticket secret binding) in `bootstrap/src/main/resources/application.yml`
- [X] T005 [P] Create `integrations` profile configuration (Druid pool `maxActive=48` / `rewriteBatchedStatements=true` / `READ COMMITTED` session init, Redis Cluster Lettuce 80ms timeout, Redisson, RocketMQ 5.x, Nacos, Resilience4j per-RPC circuit breakers & bulkheads) in `bootstrap/src/main/resources/application-integrations.yml`
- [X] T006 [P] Configure structured SLF4J `AsyncAppender` logging with MDC `traceId`/`spanId` and sensitive-field whitelist (forbidding Cookie/payment payloads) in `bootstrap/src/main/resources/logback-spring.xml`
- [X] T007 [P] Add Maven Enforcer / ArchUnit module-boundary check enforcing `api → application → domain`, `infrastructure → application`, and pure-Java `domain` in `bootstrap/src/test/java/com/xfwang1993/seckill/ArchitectureBoundaryTest.java`

---

## Phase 2: Foundational（跨故事阻塞基础设施）

**Purpose**: 建立领域公共异常与 18 类业务错误码、时间有序 TSID 生成器、全部出站端口接口、统一入站鉴权/异常处理、`standalone` 默认内存适配器、gRPC/Resilience4j/Redis/ShedLock/Micrometer 生产基础设施。

**⚠️ CRITICAL**: 所有用户故事均依赖本阶段完成后方可开展。

- [X] T008 Define unified 18 business error codes (`UNAUTHENTICATED`..`DEPENDENCY_UNAVAILABLE` per `spec.md` §7), retryable flags, and `DomainException` in `domain/src/main/java/com/xfwang1993/seckill/domain/shared/BusinessErrorCode.java` and `domain/src/main/java/com/xfwang1993/seckill/domain/shared/DomainException.java`
- [X] T009 [P] Define pure-Java `Money` (scale ≤ 2, `> 0`), `BusinessKey` (`userId × campaignId × skuId`), and `IdGenerator` (TSID) contracts in `domain/src/main/java/com/xfwang1993/seckill/domain/shared/Money.java` and `domain/src/main/java/com/xfwang1993/seckill/domain/shared/BusinessKey.java`
- [X] T010 [P] Declare outbound application ports (`AuthPort`, `InventorySystemPort`, `PaymentGatewayPort`, `QuotaReservationPort`, `UserRateLimitPort`, `PurchaseQueuePort`, `OrderAsyncEventPort`, `TicketCachePort`, `CampaignCachePort`, `DistributedLockPort`, `PurchaseMetricsPort`, `TransactionTemplatePort`) in `application/src/main/java/com/xfwang1993/seckill/application/port/`
- [X] T011 [P] Implement `ApiErrorResponse`, `GlobalExceptionHandler` (mapping all 18 `BusinessErrorCode` values plus Spring `MethodArgumentTypeMismatchException` / `HttpMessageNotReadableException` / `ConstraintViolationException` → `400 INVALID_PARAMETER` covering `FR-8.2` non-integer `page` per `contracts/http-api.yaml` without leaking stacks/SQL), and MDC trace filter in `api/src/main/java/com/xfwang1993/seckill/api/common/GlobalExceptionHandler.java`
- [X] T012 [P] Implement C-end `AuthInterceptor` (missing Cookie → `UNAUTHENTICATED`; Auth RPC invalid → `UNAUTHENTICATED`; Auth RPC timeout/unavailable → Fail-Closed `SYSTEM_BUSY`) and Ops `OpsAuthInterceptor` (missing/invalid platform ops auth → `FORBIDDEN`) in `api/src/main/java/com/xfwang1993/seckill/api/common/AuthInterceptor.java` and `api/src/main/java/com/xfwang1993/seckill/api/common/OpsAuthInterceptor.java`
- [X] T013 [P] Implement Micrometer `PurchaseMetricsPort` (`seckill.purchase.requests`, `seckill.purchase.duration`, `seckill.purchase.finalized`, `seckill.rpc.client.duration`, `seckill.backlog.tasks`, `seckill.invariant.violation`, `seckill.reconciliation.diff`, `seckill.security.callback_rejected` with strictly finite-cardinality tags) and MDC async propagator in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/observability/MicrometerPurchaseMetricsAdapter.java`
- [X] T014 [P] Implement `standalone` default in-memory/Caffeine adapters (`StandaloneAuthAdapter`, `StandaloneInventoryAdapter`, `StandalonePaymentAdapter`, `StandaloneLockAdapter`, `StandaloneTransactionAdapter`) active when `integrations` middleware is absent so `mvn clean verify` starts and passes locally in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/standalone/`
- [X] T015 [P] Implement gRPC channel lifecycle management and Resilience4j (`CircuitBreaker` + `Bulkhead`) protected outbound adapters (`GrpcAuthAdapter` invoking `AuthService.VerifyCookie` with 50ms deadline & Bulkhead, `GrpcInventoryAdapter` 150ms/1000ms/3000ms deadlines, `GrpcPaymentAdapter` 800ms/1000ms/1500ms/3000ms deadlines, single-place retry within remaining budget) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/rpc/` and `bootstrap/src/main/java/com/xfwang1993/seckill/GrpcChannelConfiguration.java`
- [X] T016 [P] Configure Redisson `RLock` (`DistributedLockPort`) and ShedLock Redis/Redisson `LockProvider` (`seckill:shedlock:{taskName}`, with optional configuration toggle to switch pure-DB schedulers to JDBC `LockProvider` for extended Redis-outage isolation) plus Spring `TransactionTemplatePort` in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/cache/RedisLockConfiguration.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/persistence/SpringTransactionAdapter.java`
- [X] T017 Configure Spring bean wiring, UTC server `Clock` bean, TSID generator, and graceful shutdown wiring in `bootstrap/src/main/java/com/xfwang1993/seckill/SeckillWiringConfiguration.java`

**Checkpoint**: 基础设施就绪，`mvn clean verify` 可通过骨架与边界检查，各用户故事可并行进入实现。

---

## Phase 3: User Story 1 - 运营创建活动（Priority: P1）🎯 MVP

**Goal**: 运营可通过平台统一认证创建限时抢购活动（名称、时间窗、1..300 不重复 SKU、活动价、1..100 库存，默认限购 1 且不校验外部渠道额度），完整校验参数并原子持久化。

**Independent Test**: 满足 `AC-11`、`AC-13`——非法参数（时间窗 < +5m、库存 0/101、301 SKU、重复 SKU、不存在 SKU、活动价 ≤ 0、非运营权限、外部库存不可用）均原子拒绝且不落库；合法请求返回活动 ID，状态由服务端时间动态判定为 `NOT_STARTED` 且默认 `perUserLimit = 1`。

### Implementation for User Story 1

- [X] T018 [P] [US1] Implement `Campaign`, `CampaignSku`, `CampaignStatus` (derived from server time `[startTime, endTime)` and `canceled`), and `CampaignRepository` port enforcing `data-model.md` §2.1 (`Campaign.campaignId`, `Campaign.name`, `Campaign.startTime`, `Campaign.endTime`, `Campaign.canceled`, `Campaign.canceledAt`, `Campaign.version`, `Campaign.createdAt`, `Campaign.updatedAt`) and `data-model.md` §2.2 (`CampaignSku.campaignId`, `CampaignSku.skuId`, `CampaignSku.activityPrice`, `CampaignSku.perUserLimit`, `CampaignSku.totalStock`, `CampaignSku.remainingStock`, `CampaignSku.pendingStock`, `CampaignSku.soldStock`, `CampaignSku.externalDeductedStock`, `CampaignSku.version`) in `domain/src/main/java/com/xfwang1993/seckill/domain/campaign/Campaign.java` and `domain/src/main/java/com/xfwang1993/seckill/domain/campaign/CampaignSku.java`
- [X] T019 [US1] Implement `CreateCampaignUseCase` validating all rules, calling `InventorySystemPort.batchGetSkuInfo` for SKU existence only (Fail-Closed `DEPENDENCY_UNAVAILABLE` on RPC error, skipping external quota check), and persisting atomically in `application/src/main/java/com/xfwang1993/seckill/application/campaign/CreateCampaignUseCase.java`
- [X] T020 [P] [US1] Implement `StandaloneCampaignRepository` (for default build) and MyBatis-Plus `MybatisCampaignRepository` (persisting `seckill_campaign` and `seckill_campaign_sku` with `PK(campaign_id, sku_id)`) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/standalone/StandaloneCampaignRepository.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/persistence/MybatisCampaignRepository.java`
- [X] T021 [US1] Implement `POST /api/v1/ops/campaigns` controller and Jakarta-validated DTOs (`OpsCampaignUpsertRequest`, `OpsCampaignResponse` per `contracts/http-api.yaml`) in `api/src/main/java/com/xfwang1993/seckill/api/campaign/OpsCampaignController.java`

### Tests for User Story 1

- [X] T022 [P] [US1] Add JUnit 5 domain & use-case tests covering `AC-11`, `AC-13`, time-window boundaries `[T1, T2)`, and SKU existence / dependency failure in `domain/src/test/java/com/xfwang1993/seckill/domain/campaign/CampaignTest.java` and `application/src/test/java/com/xfwang1993/seckill/application/campaign/CreateCampaignUseCaseTest.java`
- [X] T023 [P] [US1] Add MockMvc API tests for `POST /api/v1/ops/campaigns` parameter validation and ops RBAC (`FORBIDDEN`) in `api/src/test/java/com/xfwang1993/seckill/api/campaign/OpsCampaignControllerTest.java`

**Checkpoint**: 运营建活动链路独立可测并通过 `AC-11` / `AC-13`。

---

## Phase 4: User Story 4 - 用户浏览活动与库存标识（Priority: P1）

**Goal**: C 端用户无需登录即可查看“未开始”和“进行中”活动列表及活动详情，展示 SKU 信息（外部故障降级）、活动价、每人限购 1 与 `IN_STOCK`/`SOLD_OUT` 标识（绝不暴露具体库存数），依托纯本地 Caffeine 无跨机同步独立回源保障 ≤ 1 秒可见。

**Independent Test**: 满足 `AC-21`、`FR-4`——列表中不含已结束/已取消活动，详情不透出数字库存，外部库存服务故障时降级展示 `skuId`，库存归零与回补在 ≤ 1 秒内（Caffeine 500 ms TTL）刷新。

### Implementation for User Story 4

- [X] T024 [P] [US4] Implement local Caffeine caches with independent source refresh (no cross-node Pub/Sub): campaign metadata cache bypassing Caffeine to query MySQL directly before T-5m lock (zero-delay 10-node consistency per `FR-3.5`/`AC-14`/`AC-28`) and caching 30 min in Caffeine once T-5m locked, SKU display info cache (10,000 entries, 30 min TTL, backed by `InventorySystemPort`), and stock indicator cache (2,000 entries, 500 ms TTL, backed by Redis `seckill:stock`) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/cache/CaffeineLocalCacheAdapter.java`
- [X] T025 [US4] Implement `QueryCampaignListUseCase` (filtering `NOT_STARTED`/`IN_PROGRESS`) and `QueryCampaignDetailUseCase` (handling `ACTIVITY_NOT_FOUND`, `ACTIVITY_CANCELED`, `FR-4.6` graceful SKU info degradation, and `IN_STOCK`/`SOLD_OUT` mapping) in `application/src/main/java/com/xfwang1993/seckill/application/campaign/QueryCampaignUseCase.java`
- [X] T026 [US4] Implement `GET /api/v1/campaigns` and `GET /api/v1/campaigns/{campaignId}` in `api/src/main/java/com/xfwang1993/seckill/api/campaign/CampaignController.java`

### Tests for User Story 4

- [X] T027 [P] [US4] Add unit & MockMvc tests covering `AC-21`, `FR-4.5` (`ACTIVITY_NOT_FOUND`/`ACTIVITY_CANCELED`), `FR-4.6` SKU degradation, and ≤ 1s stock flip visibility via 500ms TTL in `application/src/test/java/com/xfwang1993/seckill/application/campaign/QueryCampaignUseCaseTest.java` and `api/src/test/java/com/xfwang1993/seckill/api/campaign/CampaignControllerTest.java`

**Checkpoint**: 用户活动浏览独立可测并满足 `AC-21` 与 `FR-4.6`。

---

## Phase 5: User Story 5 - 抢购受理、Lua 预扣与 RocketMQ 异步落单（Priority: P1）🎯 MVP

**Goal**: 实现高并发抢购主链路——严格按 `BR-21` 校验顺序，未中签直接签发无状态 HMAC 签名失败凭证（0 写 DB/Redis/MQ），中签请求通过 Redis Lua 原子预扣 + `seckill:resv` 预占账本 + RocketMQ `seckill-order-create` 异步削峰，消费者在纯本地 MySQL 事务内条件扣库存（纯记录锁 `X,REC_NOT_GAP`）并落 `seckill_order`。

**Independent Test**: 满足 `AC-1`（10,000 并发抢 100 件零超卖、终态 ≤ 10 s、系统错误 = 0）、`AC-3`（各类业务失败原因准确）、`AC-20`（同 SKU 两场活动独立）、`AC-26`（未登录 100% 拦截）。

### Implementation for User Story 5

- [X] T028 [P] [US5] Implement `SeckillOrder`, `OrderStatus`, `CancelReason`, `RefundStatus`, `PaymentSyncState`, `ChannelDeductStatus`, and `SeckillOrderRepository` port enforcing `data-model.md` §2.4 (`SeckillOrder.orderId`, `SeckillOrder.ticketId`, `SeckillOrder.userId`, `SeckillOrder.campaignId`, `SeckillOrder.skuId`, `SeckillOrder.quantity`, `SeckillOrder.activityPrice`, `SeckillOrder.status`, `SeckillOrder.activeKey`, `SeckillOrder.paymentId`, `SeckillOrder.paymentCreatedAt`, `SeckillOrder.payExpireTime`, `SeckillOrder.paidAt`, `SeckillOrder.paidAmount`, `SeckillOrder.cancelReason`, `SeckillOrder.canceledAt`, `SeckillOrder.refundStatus`, `SeckillOrder.paymentSyncState`, `SeckillOrder.paymentRpcAmbiguous`, `SeckillOrder.channelDeductStatus`, `SeckillOrder.redisSynced`, `SeckillOrder.version`, `SeckillOrder.createdAt`, `SeckillOrder.updatedAt`) in `domain/src/main/java/com/xfwang1993/seckill/domain/order/SeckillOrder.java`
- [X] T029 [P] [US5] Implement `PurchaseTicketView`, `TicketStatus`, and `SignedTicketCodec` (HMAC-SHA256 stateless `F1.<base64url>.<hmac>` encoder/verifier alongside pure 64-bit positive numeric TSID winning tickets aligned 1:1 with `seckill_order.ticket_id BIGINT`) enforcing `data-model.md` §2.3 (`PurchaseTicket.ticketId`, `PurchaseTicket.userId`, `PurchaseTicket.campaignId`, `PurchaseTicket.skuId`, `PurchaseTicket.status`, `PurchaseTicket.orderId`, `PurchaseTicket.paymentId`, `PurchaseTicket.failCode`, `PurchaseTicket.failMessage`, `PurchaseTicket.createdAt`, `PurchaseTicket.finalizedAt`) in `domain/src/main/java/com/xfwang1993/seckill/domain/purchase/PurchaseTicketView.java` and `domain/src/main/java/com/xfwang1993/seckill/domain/purchase/SignedTicketCodec.java`
- [X] T030 [P] [US5] Implement `AuditEvent`, `AuditEventType` (including `POST_QUEUE_FAILED`), and `AuditEventRepository` port enforcing `data-model.md` §2.5 (`AuditEvent.eventId`, `AuditEvent.campaignId`, `AuditEvent.skuId`, `AuditEvent.orderId`, `AuditEvent.userId`, `AuditEvent.eventType`, `AuditEvent.stockDelta`, `AuditEvent.bizRefId`, `AuditEvent.detail`, `AuditEvent.source`, `AuditEvent.occurredAt`) in `domain/src/main/java/com/xfwang1993/seckill/domain/audit/AuditEvent.java`
- [X] T031 [P] [US5] Author the 5 atomic Redis Lua scripts (`user_ratelimit_and_dedup.lua` accepting `holdFlag` and returning `PASSED_NO_HOLD` without locking `seckill:bk` when `holdFlag=0`, `stock_reserve.lua` on `{stockKey, resvKey}`, `stock_rollback.lua`, `stock_restore.lua`, `stock_warmup.lua`) per `data-model.md` §4 in `infrastructure/src/main/resources/lua/`
- [X] T032 [P] [US5] Implement Redis Lua executor (`RedisQuotaReservationAdapter`, setting `seckill:bk` `PAID` TTL to `max(7d, campaign.endTime - now + 24h)` and CAS-deleting `bk=QUEUED:{ticketId}` on concurrent sell-out/rollback), Redis winning-ticket cache (`RedisTicketCacheAdapter` with `QUEUED` 300s / terminal 10m TTL, no Caffeine L1), and T-5m pre-warm scheduler (`CampaignPrewarmJob` with ShedLock job name `seckill_campaign_prewarm` sharing `seckill:lock:ops:campaign:{campaignId}`) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/cache/RedisQuotaReservationAdapter.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/scheduler/CampaignPrewarmJob.java`
- [X] T033 [P] [US5] Implement `StandaloneOrderAndQuotaAdapter` (for default build) and MyBatis-Plus `MybatisSeckillOrderRepository` (atomic record-lock `UPDATE seckill_campaign_sku ... WHERE campaign_id=? AND sku_id=? AND remaining_stock>=1` + `INSERT seckill_order` catching `uk_active_biz_key`) + `MybatisAuditEventRepository` in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/persistence/MybatisSeckillOrderRepository.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/standalone/StandaloneOrderAndQuotaAdapter.java`
- [X] T034 [US5] Implement `SubmitPurchaseUseCase` (strict `BR-21` priority, pre-evaluating `holdFlag = canAttemptReserve` from campaign metadata + server clock + L1 stock indicator before `user_ratelimit_and_dedup.lua` so fast-fail paths return `PASSED_NO_HOLD` without locking `seckill:bk`, stateless `F1.*` signing for non-winning requests with 0 DB/Redis/MQ writes, winning Lua pre-deduct + CAS `bk` release on concurrent `OUT_OF_STOCK` + Redis `QUEUED` + sync-confirm MQ publish with immediate `stock_rollback.lua` on MQ failure, Micrometer request/duration counters) in `application/src/main/java/com/xfwang1993/seckill/application/purchase/SubmitPurchaseUseCase.java`
- [X] T035 [US5] Implement `ProcessOrderCreationUseCase` (re-checking server time window `[startTime, endTime)` per `FR-6.9`, local DB Tx 1 deducting stock & inserting `seckill_order`, handling `POST_QUEUE_FAILED` boundary via Redis + `AuditEvent`, firing async `seckill-audit-event`, and invoking `PaymentGatewayPort` hook outside DB Tx) in `application/src/main/java/com/xfwang1993/seckill/application/purchase/ProcessOrderCreationUseCase.java`
- [X] T036 [US5] Implement RocketMQ 5.x sync producer (`RocketMqPurchaseQueueAdapter`) and concurrent consumer (`OrderCreateConsumer` 16 threads/node + `AuditEventBatchConsumer` 500-row `INSERT IGNORE`) per `contracts/async-events-and-reconciliation.md` in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/mq/OrderCreateConsumer.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/mq/AuditEventBatchConsumer.java`
- [X] T037 [US5] Implement `POST /api/v1/campaigns/{campaignId}/purchases` returning `202 Accepted` (default quantity 1, no quantity parameter) in `api/src/main/java/com/xfwang1993/seckill/api/purchase/PurchaseController.java`

### Tests for User Story 5

- [X] T038 [P] [US5] Add unit & port-fake tests verifying `BR-21` error priority, `AC-3` failure codes/messages, `AC-20` multi-campaign SKU isolation, `FR-6.9` end-time boundary, and MQ-failure Redis rollback in `application/src/test/java/com/xfwang1993/seckill/application/purchase/SubmitPurchaseUseCaseTest.java` and `application/src/test/java/com/xfwang1993/seckill/application/purchase/ProcessOrderCreationUseCaseTest.java`
- [X] T039 [P] [US5] Add Testcontainers (MySQL + Redis) concurrency test verifying `AC-1` (10,000 concurrent users vs 100 stock + 1,000 concurrent vs 1 stock) and `performance_schema.data_locks` record-lock-only (`X,REC_NOT_GAP`) verification in `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/purchase/ConcurrentStockDeductionIT.java`

**Checkpoint**: 抢购提交与异步落单 MVP 闭环就绪，零超卖且无 `ticket` 表。

---

## Phase 6: User Story 6 - 凭抢购凭证查询最终结果（Priority: P1）

**Goal**: 用户凭 `ticketId` 查询抢购结果：无状态 `F1.*` 失败凭证纯本地验签解码（0 I/O）；中签凭证直查 Redis（不进 Caffeine，> 3s `QUEUED` 自动读穿 MySQL 自愈），过 TTL 回源 `seckill_order(ticket_id UNIQUE)` / `seckill_audit_event(POST_QUEUE_FAILED)` 永久可查；`SUCCEEDED` 联查订单实时 `orderStatus` 与最新 `paymentId`；严格校验本人归属。

**Independent Test**: 满足 `AC-23`、`FR-7`——本人查到正确 `QUEUED`/`SUCCEEDED`/`FAILED` 及订单最新状态，他人查返回 `FORBIDDEN`，伪造/不存在凭证返回 `TICKET_NOT_FOUND`，活动结束后永久可查。

### Implementation for User Story 6

- [X] T040 [US6] Implement `QueryPurchaseResultUseCase` routing by `ticketId` format (`F1.` → local HMAC verification & ownership check; pure 64-bit positive numeric TSID `^[0-9]{1,20}$` → Redis direct lookup with >3s `QUEUED` DB read-through healing & MySQL `seckill_order(ticket_id)` / `seckill_audit_event(POST_QUEUE_FAILED)` permanent fallback; invalid format → `TICKET_NOT_FOUND`), deriving `PurchaseTicket.createdAt` & `PurchaseTicket.finalizedAt` (`data-model.md` §2.3), and enriching live `orderStatus`/`paymentId` in `application/src/main/java/com/xfwang1993/seckill/application/purchase/QueryPurchaseResultUseCase.java`
- [X] T041 [US6] Implement `GET /api/v1/purchase-tickets/{ticketId}` (`pattern: '^[A-Za-z0-9._-]{1,256}$'` per `contracts/http-api.yaml`) in `api/src/main/java/com/xfwang1993/seckill/api/purchase/PurchaseController.java`

### Tests for User Story 6

- [X] T042 [P] [US6] Add unit & MockMvc tests covering `AC-23` (ownership `FORBIDDEN`, forged/missing `TICKET_NOT_FOUND`, post-end permanent query for both `F1.*` failed tickets and `seckill_order` succeeded tickets, and >3s `QUEUED` healing) in `application/src/test/java/com/xfwang1993/seckill/application/purchase/QueryPurchaseResultUseCaseTest.java`

**Checkpoint**: 抢购凭证查询与归属隔离独立可测并满足 `AC-23`。

---

## Phase 7: User Story 7 - 重复请求幂等返回原凭证与结果（Priority: P1）

**Goal**: 同一 `userId × campaignId × skuId` 在已有排队中请求或有效订单（待支付/已支付）时，不扣库存、不新建单，优先于活动状态校验直接返回第一次的 `ticketId` 和对应订单信息；此前失败或已取消则允许重新抢购。

**Independent Test**: 满足 `AC-2`——用户并发 50 次 + 顺序 10 次 + 支付后重试 + 活动结束后重试，仅产生 1 笔有效订单，所有非限频响应返回同一个 `ticketId`、同一个 `orderId` 与 `paymentId`。

### Implementation for User Story 7

- [X] T043 [US7] Wire `BR-13` duplicate-before-campaign-status check inside `SubmitPurchaseUseCase` (reading `seckill:bk:{userId}:{campaignId}:{skuId}` from `user_ratelimit_and_dedup.lua` with post-end MySQL active-order fallback when Redis TTL expired, returning HTTP `200`/`202` `DUPLICATE_REQUEST` with original ticket/order/payment info) in `application/src/main/java/com/xfwang1993/seckill/application/purchase/SubmitPurchaseUseCase.java`
- [X] T044 [US7] Add DB duplicate-key (`uk_active_biz_key`) defensive fallback in `ProcessOrderCreationUseCase` (rolling back Redis stock via `stock_rollback.lua` and reusing existing active order if extreme Redis miss occurs) in `application/src/main/java/com/xfwang1993/seckill/application/purchase/ProcessOrderCreationUseCase.java`

### Tests for User Story 7

- [X] T045 [P] [US7] Add Testcontainers concurrency test covering `AC-2` (50 concurrent submits, 10 sequential retries, retry after `PAID`, retry after `ENDED`, and re-purchase allowed after `CANCELED`) in `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/purchase/DuplicatePurchaseIdempotencyIT.java`

**Checkpoint**: 重复请求幂等与一人一单活跃限购闭环通过 `AC-2`。

---

## Phase 8: User Story 9 - 自动创建支付单、补建与 +15 分钟支付截止基准（Priority: P1）

**Goal**: 落单后在 DB 事务外自动调用支付系统创建支付单（仅传 `idempotency_key=orderId`、`user_id`、`sku_id`、`quantity=1`，不计算应付金额），成功后以 `建单成功时刻 + 15 分钟` 确立 `pay_expire_time`；瞬时失败时保留待支付订单，通过 RocketMQ `seckill-payment-create` 延迟自产自销 + 15s 稀疏扫表 + 用户主动获取补建支付单并重算 `补建成功时刻 + 15 分钟`。

**Independent Test**: 满足 `AC-22`、`FR-9`——自动建单入参合规、重复获取幂等返同支付单、故障补建后截止时间重置为 `T3 + 15 分钟`、超时后新发起获取返 `INVALID_STATE`、他人操作返 `FORBIDDEN`。

### Implementation for User Story 9

- [X] T046 [US9] Integrate out-of-transaction `PaymentGatewayPort.createPayment` inside `ProcessOrderCreationUseCase` (DB Tx 2 updating `SeckillOrder.paymentId`, `SeckillOrder.paymentCreatedAt`, `SeckillOrder.payExpireTime`, `SeckillOrder.paymentSyncState` / `SeckillOrder.paymentRpcAmbiguous`, refreshing Redis winning ticket & `bk`, and publishing `seckill-payment-create` delayed event on transient failure) in `application/src/main/java/com/xfwang1993/seckill/application/purchase/ProcessOrderCreationUseCase.java`
- [X] T047 [US9] Implement `GetOrCreatePaymentUseCase` (validating ownership, `PENDING_PAYMENT`, and `now < payExpireTime`; returning existing `paymentId` or calling idempotent `CreatePayment` and resetting `payExpireTime = createdAt + 15m`; mapping RPC failure to `PAYMENT_UNAVAILABLE`) in `application/src/main/java/com/xfwang1993/seckill/application/order/GetOrCreatePaymentUseCase.java`
- [X] T048 [P] [US9] Implement RocketMQ delayed self-consume consumer `PaymentCreateConsumer` (`seckill-payment-create`, pruning canceled/expired orders to `ABANDONED`, delayed requeue 5s→60s on failure) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/mq/PaymentCreateConsumer.java`
- [X] T049 [US9] Implement `POST /api/v1/orders/{orderId}/payment` in `api/src/main/java/com/xfwang1993/seckill/api/order/OrderController.java`

### Tests for User Story 9

- [X] T050 [P] [US9] Add unit & integration tests covering `AC-22` (exact RPC parameters without amount, idempotent get, fault-injected compensation resetting `pay_expire_time = T3 + 15m`, and expired order `INVALID_STATE`) in `application/src/test/java/com/xfwang1993/seckill/application/order/GetOrCreatePaymentUseCaseTest.java`

**Checkpoint**: 支付单自动创建、异步补建与截止基准验证通过 `AC-22`（MVP 核心购买闭环完整成型）。

---

## Phase 9: User Story 8 - 用户订单列表与订单详情查询（Priority: P2）

**Goal**: 用户可查看自己的订单列表（按 `created_at DESC, order_id DESC` 稳定倒序分页，固定每页 20 条，页码超范围返回空列表）与订单详情（含活动价、支付单 ID、状态、截止时间、支付/取消信息及退款状态），严格隔离本人归属。

**Independent Test**: 满足 `AC-15`、`AC-26`、`FR-8`——45 笔订单分 3 页（20/20/5）第 4 页为空，页码 0 返 `INVALID_PARAMETER`，查他人单返 `FORBIDDEN`，不存在返 `ORDER_NOT_FOUND`，未登录返 `UNAUTHENTICATED`。

### Implementation for User Story 8

- [X] T051 [US8] Implement `QueryUserOrdersUseCase` (stable `(created_at DESC, order_id DESC)` 20-item pagination via `idx_user_list`, page validation `>= 1`) and `QueryOrderDetailUseCase` (ownership guard & refund status display) in `application/src/main/java/com/xfwang1993/seckill/application/order/QueryOrderUseCase.java`
- [X] T052 [US8] Implement `GET /api/v1/orders` and `GET /api/v1/orders/{orderId}` with DTOs (`OrderPageResponse`, `OrderDetail` per `contracts/http-api.yaml`) in `api/src/main/java/com/xfwang1993/seckill/api/order/OrderController.java`

### Tests for User Story 8

- [X] T053 [P] [US8] Add tests covering `AC-15` (45-order 4-page stability, invalid page 0, cross-user `FORBIDDEN`, missing `ORDER_NOT_FOUND`, cancel reason & refund status fields) in `api/src/test/java/com/xfwang1993/seckill/api/order/OrderControllerTest.java`

**Checkpoint**: 用户订单查询独立可测并通过 `AC-15`。

---

## Phase 10: User Story 10 - 用户主动取消待支付订单与本地库存回补（Priority: P2）

**Goal**: 用户取消自己的 `PENDING_PAYMENT` 订单，通过 MySQL 主键 CAS 原子置 `CANCELED(USER_CANCEL)`、释放 `active_key = order_id`、同行回补 `remaining_stock + 1` 并置 `redis_synced = 0`，`afterCommit` 调用 `stock_restore.lua`（`SADD` 防重）回补 Redis 库存与释放 `seckill:bk`（绝不调外部增库存），失败发 `seckill-redis-sync` 自产自销。

**Independent Test**: 满足 `AC-10`、`FR-12`、`FR-13`——待支付取消后库存回补 1 且限购立即释放可重抢；重复取消或取消已支付单返 `INVALID_STATE` 且绝不二次回补；他人取消返 `FORBIDDEN`。

### Implementation for User Story 10

- [X] T054 [US10] Implement shared `CancelOrderTransactionService` and `CancelOrderUseCase` executing MySQL CAS (`WHERE order_id=? AND status='PENDING_PAYMENT'`), `remaining_stock + 1`, `active_key = order_id`, `redis_synced = 0`, `afterCommit` `stock_restore.lua` + `DEL seckill:bk` (updating `redis_synced = 1`), and fallback `seckill-redis-sync` publish in `application/src/main/java/com/xfwang1993/seckill/application/order/CancelOrderUseCase.java`
- [X] T055 [P] [US10] Implement RocketMQ `RedisSyncConsumer` (`seckill-redis-sync`, verifying `status='CANCELED' AND redis_synced=0` before calling idempotent `stock_restore.lua` + `DEL seckill:bk`) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/mq/RedisSyncConsumer.java`
- [X] T056 [US10] Implement `POST /api/v1/orders/{orderId}/cancel` in `api/src/main/java/com/xfwang1993/seckill/api/order/OrderController.java`

### Tests for User Story 10

- [X] T057 [P] [US10] Add unit & integration tests covering `AC-10` (cancel + re-purchase, repeat cancel `INVALID_STATE` zero double-restore, paid cancel `INVALID_STATE`, cross-user `FORBIDDEN`, and zero external inventory increase call) in `application/src/test/java/com/xfwang1993/seckill/application/order/CancelOrderUseCaseTest.java`

**Checkpoint**: 用户主动取消与本地回补闭环通过 `AC-10`。

---

## Phase 11: User Story 12 - 支付异步通知、退款处理与离线扣减外部库存（Priority: P2）

**Goal**: 接收验签后的支付异步通知，通过 MySQL 状态机 CAS + `seckill_refund_record(payment_id UNIQUE)` 处理全部 6 类冲突场景（`BR-15`：含超 15m 未取消照常转 `PAID`、支付失败直接取消回补、已取消迟到支付/不同支付单重复支付自动触发唯一退款并回写退款状态、依赖不可用返 503），并在订单转 `PAID` 同行置 `channel_deduct_status = 'PENDING'`，由 RocketMQ `seckill-channel-deduct` 自产自销离线扣减外部渠道库存。

**Independent Test**: 满足 `AC-8`（10 并发 + 5 顺序回调只生效一次）、`AC-9`（迟到未取消转 `PAID` vs 迟到已取消退款且展示状态）、`AC-12`（支付与取消 100 轮并发竞态）、`AC-24`（支付失败取消 + 伪造/无单告警）、`AC-27`（仅支付后离线扣外部库存、故障期零少卖、恢复 ≤ 5 分钟补齐且外部累计实扣 = 已支付数 ≤ 总库存）。

### Implementation for User Story 12

- [X] T058 [P] [US12] Implement `RefundRecord`, `RefundReason`, and `RefundRecordRepository` port enforcing `data-model.md` §2.5 (`RefundRecord.refundId`, `RefundRecord.orderId`, `RefundRecord.paymentId`, `RefundRecord.reason`, `RefundRecord.status`, `RefundRecord.externalRefundId`, `RefundRecord.failReason`, `RefundRecord.retryCount`, `RefundRecord.nextRetryAt`, `RefundRecord.createdAt`, `RefundRecord.updatedAt`) plus `MybatisRefundRecordRepository` & `StandaloneRefundRecordRepository` in `domain/src/main/java/com/xfwang1993/seckill/domain/order/RefundRecord.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/persistence/MybatisRefundRecordRepository.java`
- [X] T059 [US12] Implement `ExecuteRefundUseCase` (inserting `seckill_refund_record(payment_id UNIQUE, REFUNDING)` idempotently, calling `PaymentGatewayPort.refund(paymentId)` outside DB Tx, updating `REFUNDED`/`REFUND_FAILED` and syncing `SeckillOrder.refundStatus`, alerting within 1 min on `REFUND_FAILED`) and `RefundRetryJob` (`seckill_refund_retry` every 10s via ShedLock) in `application/src/main/java/com/xfwang1993/seckill/application/order/ExecuteRefundUseCase.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/scheduler/RefundRetryJob.java`
- [X] T060 [US12] Implement `HandlePaymentNotificationUseCase` covering all 6 `BR-15` cases (recording `paidAmount` without amount rejection per `FR-10.7`, CAS `PENDING_PAYMENT → PAID` with `channel_deduct_status='PENDING'`, `FAILED → CANCELED(PAYMENT_FAILED)`, late/duplicate payment → `ExecuteRefundUseCase`, `ORDER_NOT_FOUND` alert, DB failure → 503 non-ACK) in `application/src/main/java/com/xfwang1993/seckill/application/order/HandlePaymentNotificationUseCase.java`
- [X] T061 [US12] Implement `DeductChannelInventoryUseCase` and RocketMQ consumer `ChannelDeductConsumer` (`seckill-channel-deduct`, verifying `status='PAID' AND channel_deduct_status='PENDING'`, calling `InventorySystemPort.deductChannelInventory(idempotencyKey=orderId)`, CAS `PENDING → SUCCEEDED` guarding `external_deducted_stock < total_stock`, delayed self-requeue 2s→60s on failure without rolling back paid order) in `application/src/main/java/com/xfwang1993/seckill/application/order/DeductChannelInventoryUseCase.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/mq/ChannelDeductConsumer.java`
- [X] T062 [US12] Implement `POST /api/v1/internal/callbacks/payment` with HMAC signature verification (`403` + `seckill.security.callback_rejected` alert on invalid signature, `404` on missing order, `503` on transient DB unavailability) in `api/src/main/java/com/xfwang1993/seckill/api/order/PaymentCallbackController.java`

### Tests for User Story 12

- [X] T063 [P] [US12] Add Testcontainers integration tests covering `AC-8` (10 concurrent + 5 sequential callbacks), `AC-9` (late payment before/after cancel + refund retry & status), `AC-12` (100 rounds payment vs user-cancel race), `AC-24` (payment failed cancel + forged/missing callback alerts), and `AC-27` (offline channel deduction with 5m external fault injection) in `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/order/PaymentAndChannelDeductIT.java`

**Checkpoint**: 支付通知、退款、竞态裁决与离线渠道库存扣减全部通过 `AC-8`/`AC-9`/`AC-12`/`AC-24`/`AC-27`。

---

## Phase 12: User Story 11 - 超时核验（强制反查支付状态）与自动取消回补（Priority: P2）

**Goal**: 定时任务在支付截止后 ≤ 60 秒内扫描到期 `PENDING_PAYMENT` 订单：已建支付单必须先调 `PaymentService.QueryPaymentStatus`——已支付直接转 `PAID` 触发离线扣减、接口异常暂缓取消防误杀、确认未付则 CAS 取消（`TIMEOUT`）并回补本地库存与释放限购（活动结束后只平账不开放售卖）。

**Independent Test**: 满足 `AC-6`（三场景：确未付取消回补、反查已付转 `PAID`、查询故障暂缓取消恢复后再处理）、`AC-7`（活动结束后超时取消只平账不可再买）、`AC-12` 组 2（支付成功通知 vs 超时取消 100 轮并发竞态）。

### Implementation for User Story 11

- [X] T064 [US11] Implement `VerifyTimeoutOrdersUseCase` (querying `idx_timeout_scan(status, pay_expire_time)` in batches of 200; calling `PaymentGatewayPort.queryPaymentStatus` before cancel; promoting `PAID` orders; deferring on RPC failure; checking `paymentRpcAmbiguous` for null-payment orders before 15m fallback cancel; executing `TIMEOUT` cancel CAS + local restore without external increase) in `application/src/main/java/com/xfwang1993/seckill/application/order/VerifyTimeoutOrdersUseCase.java`
- [X] T065 [US11] Implement ShedLock (Redis Provider) scheduled job `TimeoutOrderVerifyJob` (`seckill_timeout_verify`, every 5s, `lockAtMostFor=PT45S`) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/scheduler/TimeoutOrderVerifyJob.java`

### Tests for User Story 11

- [X] T066 [P] [US11] Add Testcontainers integration tests covering `AC-6` (scenarios A/B/C), `AC-7` (post-end cancel reconcile-only), duplicate timeout-task execution idempotency (`AC-4` #5), and `AC-12` group 2 (100 rounds payment vs timeout-cancel race) in `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/order/TimeoutVerifyCancelIT.java`

**Checkpoint**: 超时反查与自动回补闭环通过 `AC-6` / `AC-7` / `AC-12`。

---

## Phase 13: User Story 13 - 过载保护与按用户 ID 全局 5 次/秒限频（Priority: P2）

**Goal**: 实现入口本地令牌桶 + 并发信号量过载护栏（2 倍流量 100k QPS 下 P99 ≤ 100 ms 返回静态 `byte[]` 的 `SYSTEM_BUSY`，系统错误 = 0，保护 50k 外部认证服务不被击穿，流量回落 30s 内恢复）以及 Redis 滑动窗口按 `userId` 全局 5 次/秒限频（拦截率 ≥ 99%，误判 ≤ 0.1%）。

**Independent Test**: 满足 `AC-16`（100k QPS 过载 P99 ≤ 100 ms、Max ≤ 1s、回落 30s 恢复）、`AC-17`（单用户 20 req/s 跨 SKU 拦截 ≥ 99%，正常 3 req/s 误判 ≤ 0.1%）。

### Implementation for User Story 13

- [X] T067 [US13] Implement `IngressOverloadFilter` (preserving local Cookie presence & parameter checks per `BR-21` under normal ≤50k load, while running pre-Auth token bucket defaulting to 5,200 QPS/node dynamically tunable via Nacos + in-flight Semaphore capping submit concurrency ≤ 600 & total ≤ 1,500 under 2× 100k overload to protect the 50k Auth ceiling per `C-11`/`FR-5.1`/`NFR-7` + pre-serialized static UTF-8 `byte[]` responses for `SYSTEM_BUSY` / `TOO_MANY_REQUESTS` / `UNAUTHENTICATED` + MySQL/MQ backpressure circuit hook) in `api/src/main/java/com/xfwang1993/seckill/api/common/IngressOverloadFilter.java`
- [X] T068 [US13] Implement `RedisUserRateLimitAdapter` (precision 1,000 ms ZSET sliding window `seckill:rl:{userId}` inside `user_ratelimit_and_dedup.lua` + standalone sliding-window adapter) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/cache/RedisUserRateLimitAdapter.java`

### Tests for User Story 13

- [X] T069 [P] [US13] Add unit & Testcontainers tests verifying `AC-17` (20 req/s cross-SKU ≥ 99% blocked, 3 req/s ≤ 0.1% false positive) and `IngressOverloadFilter` fast-fail static-byte rejection (`AC-16` behavior & Auth protection) in `api/src/test/java/com/xfwang1993/seckill/api/common/IngressOverloadFilterTest.java` and `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/cache/SlidingWindowRateLimitIT.java`

**Checkpoint**: 过载快拒与单用户全局限频验证通过 `AC-17` 与 `AC-16` 行为基线。

---

## Phase 14: User Story 15 - 运营整量修改活动配置与 T-5 分钟彻底锁定（Priority: P3）

**Goal**: 运营在活动开始前 5 分钟之前整量覆盖更新未开始活动配置（含开场前调整库存），采用 Redisson 活动级分布式锁 `seckill:lock:ops:campaign:{campaignId}` 串行化并发编辑与 T-5m 预热任务，同时在 MySQL 事务内用乐观版本号与时间护栏做纵深防御；进入 T-5m 锁定窗后一律拒绝返回 `INVALID_STATE`。

**Independent Test**: 满足 `AC-28`、`FR-16`、`BR-3`——T-20m 合法整量替换生效，非法配置拒绝且原配置不变，T-3m/进行中/已结束修改均返 `INVALID_STATE`，非运营返 `FORBIDDEN`，Redis 锁不可用 Fail-Closed 返 `DEPENDENCY_UNAVAILABLE`。

### Implementation for User Story 15

- [X] T070 [US15] Implement `UpdateCampaignUseCase` acquiring `DistributedLockPort` (`seckill:lock:ops:campaign:{campaignId}`, `waitTime=3s, leaseTime=10s`), checking T-5m lock window, verifying all SKUs via `InventorySystemPort`, executing full atomic replacement in MySQL guarded by `Campaign.version` & `startTime > NOW + 5m`, and defensively clearing any local Caffeine entry (pre-T-5m metadata reads bypass Caffeine per `FR-3.5`) in `application/src/main/java/com/xfwang1993/seckill/application/campaign/UpdateCampaignUseCase.java`
- [X] T071 [US15] Implement `PUT /api/v1/ops/campaigns/{campaignId}` in `api/src/main/java/com/xfwang1993/seckill/api/campaign/OpsCampaignController.java`

### Tests for User Story 15

- [X] T072 [P] [US15] Add unit, MockMvc & distributed-lock contention tests covering `AC-28` (T-20m full replace, invalid params rollback, T-3m/in-progress/ended `INVALID_STATE`, non-ops `FORBIDDEN`, concurrent edit vs prewarm serialization) in `application/src/test/java/com/xfwang1993/seckill/application/campaign/UpdateCampaignUseCaseTest.java`

**Checkpoint**: 运营整量修改与 T-5m 锁定通过 `AC-28`。

---

## Phase 15: User Story 2 - 运营取消未开始活动（Priority: P3）

**Goal**: 运营在活动开始前 5 分钟之前取消未开始活动，与修改及 T-5m 预热共享 Redisson 活动级分布式锁 `seckill:lock:ops:campaign:{campaignId}`，取消后活动永久处于 `CANCELED` 不再接受抢购。

**Independent Test**: 满足 `AC-14`、`FR-2`——T-10m 取消成功且后续抢购返 `ACTIVITY_CANCELED`，T-3m/进行中/已结束取消均返 `INVALID_STATE` 且原活动不受影响。

### Implementation for User Story 2

- [X] T073 [US2] Implement `CancelCampaignUseCase` acquiring `seckill:lock:ops:campaign:{campaignId}`, enforcing `serverNow < startTime - 5m` and `!canceled`, updating `Campaign.canceled`, `Campaign.canceledAt`, and `Campaign.version` in MySQL, and defensively clearing any local Caffeine entry (pre-T-5m metadata reads bypass Caffeine per `FR-3.5`) in `application/src/main/java/com/xfwang1993/seckill/application/campaign/CancelCampaignUseCase.java`
- [X] T074 [US2] Implement `POST /api/v1/ops/campaigns/{campaignId}/cancel` in `api/src/main/java/com/xfwang1993/seckill/api/campaign/OpsCampaignController.java`

### Tests for User Story 2

- [X] T075 [P] [US2] Add tests covering `AC-14` (T-10m cancel → `ACTIVITY_CANCELED` on purchase; T-3m/in-progress/ended `INVALID_STATE`; non-ops `FORBIDDEN`) in `application/src/test/java/com/xfwang1993/seckill/application/campaign/CancelCampaignUseCaseTest.java`

**Checkpoint**: 运营取消活动通过 `AC-14`。

---

## Phase 16: User Story 3 - 运营按活动查询剩余库存（Priority: P3）

**Goal**: 运营按必填 `campaignId`（可选 `skuId` 过滤，不支持跨活动反查）直查 MySQL `seckill_campaign_sku`（主键范围扫描 ≤ 300 行 < 3ms，无缓存延迟），返回每 SKU 与活动汇总的四项指标（`totalStock` / `soldStock` / `pendingStock` / `remainingStock`），变更 ≤ 1 秒可见。

**Independent Test**: 满足 `AC-25`、`AC-20`、`FR-14`——全量与单 SKU 过滤准确，下单/支付/取消后 ≤ 1 秒反映变化，静默后四项严格守恒，非运营返 `FORBIDDEN`。

### Implementation for User Story 3

- [X] T076 [US3] Implement `QueryCampaignInventoryUseCase` (direct MySQL PK scan on `seckill_campaign_sku` by `campaignId` + optional `skuId` filter, returning `ACTIVITY_NOT_FOUND` / `SKU_NOT_IN_ACTIVITY` and aggregated campaign summary) in `application/src/main/java/com/xfwang1993/seckill/application/campaign/QueryCampaignInventoryUseCase.java`
- [X] T077 [US3] Implement `GET /api/v1/ops/campaigns/{campaignId}/inventory` in `api/src/main/java/com/xfwang1993/seckill/api/campaign/OpsCampaignController.java`

### Tests for User Story 3

- [X] T078 [P] [US3] Add tests covering `AC-25` (full & SKU-filtered query, ≤ 1s reflection after purchase/pay/cancel, conservation equality, non-ops `FORBIDDEN`) in `application/src/test/java/com/xfwang1993/seckill/application/campaign/QueryCampaignInventoryUseCaseTest.java`

**Checkpoint**: 运营库存查询通过 `AC-25`。

---

## Phase 17: User Story 14 - 崩溃恢复、自产自销封口与三域三层对账（Priority: P3）

**Goal**: 实现强杀恢复（`seckill_reservation_recovery`）、统一稀疏异步补偿扫表（`seckill_order_async_compensate` 封堵 RocketMQ 自产自销 4 类缺口并在 MQ 宕机时降级直驱）、以及内部 / 支付 / 外部库存三域三层对账闭环与 1 分钟告警（NFR-4/5/8/9/12/14）。

**Independent Test**: 满足 `AC-5`（全集群 `kill -9` RPO=0、凭证 100% 终态、零僵尸库存、RTO ≤ 5m）、`AC-19`（四类依赖故障演练零超卖且外部故障零少卖，5 分钟内收敛）、`NFR-12`/`NFR-14`（三域对账自动自愈 P1/P2/P4/P5/I1，P0 挂起 P3/I2 并 1 分钟内告警）。

### Implementation for User Story 14

- [X] T079 [P] [US14] Implement `ReconciliationDiff`, `DiffType`, `DiffSeverity`, `ResolutionStatus`, and `ReconciliationRepository` port enforcing `data-model.md` §2.5 (`ReconciliationDiff.diffId`, `ReconciliationDiff.batchKey`, `ReconciliationDiff.domain`, `ReconciliationDiff.diffType`, `ReconciliationDiff.severity`, `ReconciliationDiff.campaignId`, `ReconciliationDiff.skuId`, `ReconciliationDiff.orderId`, `ReconciliationDiff.paymentId`, `ReconciliationDiff.expectedDetail`, `ReconciliationDiff.actualDetail`, `ReconciliationDiff.resolutionStatus`, `ReconciliationDiff.resolvedAt`, `ReconciliationDiff.createdAt`) plus `MybatisReconciliationRepository` in `domain/src/main/java/com/xfwang1993/seckill/domain/reconciliation/ReconciliationDiff.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/persistence/MybatisReconciliationRepository.java`
- [X] T080 [P] [US14] Implement `RecoverStaleReservationUseCase` and ShedLock job `ReservationRecoveryJob` (`seckill_reservation_recovery`, every 2s, scanning `seckill:resv` > 5s: healing Redis ticket if `seckill_order` exists, re-enqueuing if in-progress, or rolling back via `stock_rollback.lua` + recording `POST_QUEUE_FAILED` if ended) in `application/src/main/java/com/xfwang1993/seckill/application/purchase/RecoverStaleReservationUseCase.java` and `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/scheduler/ReservationRecoveryJob.java`
- [X] T081 [US14] Implement `OrderAsyncCompensateJob` (`seckill_order_async_compensate`, ShedLock every 15s, scanning `seckill_order` sparse indexes with 10s `updated_at` cooldown for `payment_sync_state='PENDING'`, `channel_deduct_status='PENDING'`, and `status='CANCELED' AND redis_synced=0`, re-publishing MQ or directly invoking Payment/Inventory/Redis when MQ is down, emitting `seckill.backlog.tasks` and evaluating >60s `NFR-14` sustained-failure alerts against immutable timestamps `paid_at` / `created_at` / `canceled_at` rather than `updated_at`) in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/scheduler/OrderAsyncCompensateJob.java`
- [X] T082 [P] [US14] Implement `ReconcileInternalInventoryUseCase` (verifying 4-term conservation, `Redis stock + |resv| == MySQL remaining_stock` drift correction, rebuilding missing async `seckill_audit_event` rows, attributing local-fault `SYSTEM_BUSY` undersell, and emitting `seckill.invariant.violation` P0 alert) in `application/src/main/java/com/xfwang1993/seckill/application/reconciliation/ReconcileInternalInventoryUseCase.java`
- [X] T083 [P] [US14] Implement `ReconcilePaymentUseCase` (L2 30m lookback checking canceled orders with `payment_id` for lost callbacks + L3 bidirectional diff via `QueryPaymentReconciliationRecords`: auto-healing P1/P2/P4/P5, P0-escalating P3 & `REFUND_FAILED` without auto-rollback, audit-logging P7 paid amount) in `application/src/main/java/com/xfwang1993/seckill/application/reconciliation/ReconcilePaymentUseCase.java`
- [X] T084 [P] [US14] Implement `ReconcileExternalInventoryUseCase` (L2 verifying `PAID` vs `channel_deduct_status` + L3 bidirectional diff via `QueryChannelDeductionLedger`: auto-replaying missing deductions I1 by `orderId`, P0-escalating I2 over/duplicate deductions without calling external increase) in `application/src/main/java/com/xfwang1993/seckill/application/reconciliation/ReconcileExternalInventoryUseCase.java`
- [X] T085 [US14] Wire isolated low-priority reconciliation thread pool and ShedLock schedulers (`seckill_reconcile_incremental` every 5m, `seckill_reconcile_campaign_final` end+30m, `seckill_reconcile_daily_t1` daily 02:00) emitting structured batch summary logs & `seckill.reconciliation.diff` metrics in `infrastructure/src/main/java/com/xfwang1993/seckill/infrastructure/scheduler/ReconciliationScheduler.java`

### Tests for User Story 14

- [X] T086 [P] [US14] Add Testcontainers integration tests covering `ReservationRecoveryJob` (`kill -9` mid-flight simulation for `AC-5`), `OrderAsyncCompensateJob` (MQ-down direct fallback & DLQ resurrection), and all 3 reconciliation domains (P1/P2/P3/P4/P5/P7, I1/I2, internal Redis drift & diff deduplication) in `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/reconciliation/ReconciliationAndRecoveryIT.java`

**Checkpoint**: 崩溃恢复、自产自销封口与三域三层对账全部独立可测。

---

## Phase 18: Polish & Cross-Cutting Verification（AC-4 全量并发套件、GC/压测演练与双 CI 门禁）

**Purpose**: 完成跨故事的 `AC-4` 20 轮并发稳定性回归、10 × 8C16G 分代 ZGC / 虚拟线程 Pinning 与压测脚本准备、告警规则配置及全量 CI 门禁校验。

- [X] T087 [P] Add consolidated `AC-4` 6-category concurrency & idempotency regression suite (configured for 20 consecutive zero-failure executions) in `infrastructure/src/test/java/com/xfwang1993/seckill/infrastructure/Ac4ConcurrencyRegressionSuiteIT.java`
- [X] T088 [P] Add Prometheus alert rules (`seckill.invariant.violation > 0`, P0/P1 reconciliation diffs, >60s channel deduction / refund failure, forged callbacks, 5xx & overload rates per `NFR-14`) and production JVM Generational ZGC / G1GC A/B launch scripts in `bootstrap/src/main/resources/ops/prometheus-alerts.yml` and `bootstrap/src/main/resources/ops/start-8c16g.sh`
- [X] T089 [P] Add Spring Boot Actuator `/actuator/health` & `/actuator/prometheus` startup smoke tests for both default and `integrations` profiles in `bootstrap/src/test/java/com/xfwang1993/seckill/SeckillApplicationSmokeTest.java`
- [ ] T090 Run full dual CI gates (`mvn clean verify` and `mvn -Pintegrations clean verify`) plus `quickstart.md` validation checklist (including `-Djdk.tracePinnedThreads=short`, `AC-5`, `AC-16`, `AC-18`, `AC-19` load/chaos verification) and fix any deviations across `specs/001-seckill/quickstart.md`
  - 2026-11-29 本机双构建及 20 轮 AC-4 已通过。剩余验收依赖 10 × 8C16G 集群，包含 AC-5、AC-16、AC-18、AC-19 及峰值 GC 指标。详见 [本地验收记录](quickstart.md#6-本地验收记录2026-11-29)。

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Setup)** → 无前置依赖，立即可开始。
- **Phase 2 (Foundational)** → 依赖 Phase 1 完成，**阻塞所有用户故事**。
- **Phase 3–8 (P1 MVP 核心流：US1 → US4 → US5 → US6 → US7 → US9)** → 按业务主链顺序推进（US1 建活动、US4 浏览、US5 抢购落单、US6 查凭证、US7 重复幂等、US9 支付单建单/补建）。
- **Phase 9–13 (P2 交易闭环与高可用防护：US8 / US10 / US12 / US11 / US13)** → 依赖 US5 & US9 的 `SeckillOrder` 模型完成后，**US8、US10、US12、US13 可高度并行**；US11 复用 US10 取消事务与 US12 支付转已售逻辑。
- **Phase 14–17 (P3 运营完善与对账恢复：US15 / US2 / US3 / US14)** → US15、US2、US3 仅依赖 US1（可与 P2 并行）；US14 聚合 US5/US9/US10/US11/US12 全部数据流。
- **Phase 18 (Polish)** → 依赖全部用户故事完成。

```mermaid
flowchart TD
    P1["Phase 1: Setup"] --> P2["Phase 2: Foundational"]
    P2 --> US1["Phase 3: US1 创建活动 (P1)"]
    US1 --> US4["Phase 4: US4 浏览活动 (P1)"]
    US1 --> US5["Phase 5: US5 抢购与异步落单 (P1)"]
    US1 --> US15["Phase 14: US15 整量修改 (P3)"]
    US1 --> US2["Phase 15: US2 取消活动 (P3)"]
    US1 --> US3["Phase 16: US3 运营查库存 (P3)"]
    US5 --> US6["Phase 6: US6 查抢购凭证 (P1)"]
    US5 --> US7["Phase 7: US7 重复请求幂等 (P1)"]
    US5 --> US9["Phase 8: US9 自动/补建支付单 (P1)"]
    US5 --> US13["Phase 13: US13 过载与限频 (P2)"]
    US9 --> US8["Phase 9: US8 订单查询 (P2)"]
    US9 --> US10["Phase 10: US10 用户取消回补 (P2)"]
    US9 --> US12["Phase 11: US12 支付回调/退款/离线扣减 (P2)"]
    US10 --> US11["Phase 12: US11 超时反查取消 (P2)"]
    US12 --> US11
    US11 --> US14["Phase 17: US14 崩溃恢复与三域对账 (P3)"]
    US13 --> P18["Phase 18: Polish & 双 CI 门禁"]
    US14 --> P18
    US15 --> P18
    US2 --> P18
    US3 --> P18
    US4 --> P18
    US6 --> P18
    US7 --> P18
    US8 --> P18
```

### Parallel Opportunities（每阶段典型并行示例）

**Foundational（Phase 2）并行组**：
```text
T009 (Money & BusinessKey)
T010 (Application Outbound Ports)
T011 (GlobalExceptionHandler)
T012 (AuthInterceptor & OpsAuthInterceptor)
T013 (MicrometerPurchaseMetricsAdapter)
T014 (Standalone In-Memory Adapters)
T015 (gRPC + Resilience4j Adapters)
T016 (Redisson & ShedLock Redis Config)
```

**US5 核心抢购链路（Phase 5）并行组**：
```text
T028 (SeckillOrder domain)
T029 (PurchaseTicketView & SignedTicketCodec)
T030 (AuditEvent domain)
T031 (5 Redis Lua scripts)
T032 (RedisQuotaReservationAdapter & PrewarmJob)
T033 (MybatisSeckillOrderRepository & Standalone adapter)
```

**US14 三域对账（Phase 17）并行组**：
```text
T079 (ReconciliationDiff domain & repo)
T080 (RecoverStaleReservationUseCase & ReservationRecoveryJob)
T082 (ReconcileInternalInventoryUseCase)
T083 (ReconcilePaymentUseCase)
T084 (ReconcileExternalInventoryUseCase)
```

---

## Implementation Strategy

### 1. MVP First（Phase 1 → Phase 8：核心抢购与建支付单闭环）
1. 完成 Phase 1（6 表 DDL + Protobuf + 配置）与 Phase 2（18 错误码 + 端口 + Standalone/Integrations 基座）；
2. 按序交付 **US1（建活动）→ US4（浏览）→ US5（抢购与异步落单）→ US6（查凭证）→ US7（重复请求幂等）→ US9（自动/补建支付单）**；
3. **MVP 验收节点**：运行 `mvn clean verify` 与 `mvn -Pintegrations clean verify`，验证 `AC-1`、`AC-2`、`AC-3`、`AC-11`、`AC-13`、`AC-20`、`AC-21`、`AC-22`、`AC-23`、`AC-26` 全部通过。

### 2. 完整交易闭环（Phase 9 → Phase 13：P2 订单/回调/取消/超时/防护）
- 交付 **US8（订单查）**、**US10（用户取消）**、**US12（支付回调/退款/外部离线扣减）**、**US11（超时反查）**、**US13（100k 过载 + 5/s 限频）**，验证 `AC-6`、`AC-7`、`AC-8`、`AC-9`、`AC-10`、`AC-12`、`AC-15`、`AC-16`、`AC-17`、`AC-24`、`AC-27`。

### 3. 运营收口与生产级韧性（Phase 14 → Phase 18：P3 + Polish）
- 交付 **US15（整量修改）**、**US2（取消活动）**、**US3（运营查库存）**、**US14（崩溃恢复 + 自产自销 4 缺口封堵 + 三域对账）** 与 **Phase 18（AC-4 20 轮并发回归 + 10×8C16G 分代 ZGC 压测验证）**，全量达成 `AC-1` ~ `AC-28` 与 `NFR-1` ~ `NFR-14`。
