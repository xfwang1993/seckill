# 异步消息、本地缓存策略、定时任务与可观测性契约

**Feature**: `001-seckill`  
**Date**: 2026-11-29  
**Reference**: [plan.md](../plan.md) | [data-model.md](../data-model.md) | [docs/implementation-standards.md](../../../docs/implementation-standards.md)

---

## 1. RocketMQ 5.x Topic 与消息契约

所有消息均在 Message Property 中携带 `traceId`、`spanId`、`schemaVersion=1`（消费端写入 MDC 并在 finally 清理）。所有消费者**必须幂等**，允许消息重投与乱序到达。

| Topic | Producer | Consumer Group | 发送模式 | 分区/排序键 | 消费并发与退避策略 |
|---|---|---|---|---|---|
| `seckill-order-create` | `api` 抢购受理（仅中签） | `cg-seckill-order-create` | **同步确认**（Timeout 300 ms，1 次跨 Broker 重试；失败立即 Redis 回滚） | `messageKey = ticketId`（普通并发消息，高吞吐） | 16 线程/节点（10 节点 160 线程），失败指数退避（1s, 2s, 5s, 10s），最大重试 16 次后入 DLQ 触发 P1 告警 |
| `seckill-channel-deduct` | 订单转 `PAID` `afterCommit` | `cg-seckill-channel-deduct` | 事务提交后发消息自产自销（**由 `seckill_order.channel_deduct_status` + 稀疏扫表封堵丢消息/死信缺口**） | `messageKey = orderId` | 8 线程/节点，调用 `InventoryService.DeductChannelInventory(idempotencyKey=orderId)`；失败用 RocketMQ 5.x `setDeliveryTimestamp` 延迟重投（2s→5s→15s→30s→60s） |
| `seckill-payment-create` | 落单自动建支付单失败时 | `cg-seckill-payment-create` | 延迟消息自产自销（**由 `seckill_order.payment_sync_state` + 稀疏扫表封堵缺口**） | `messageKey = orderId` | 8 线程/节点，先复核订单仍为未超时 `PENDING_PAYMENT` 再调 `PaymentService.CreatePayment(idempotencyKey=orderId)`，失败延迟重投（5s→15s→30s→60s） |
| `seckill-redis-sync` | 订单取消回补 Redis 失败时 | `cg-seckill-redis-sync` | 延迟消息自产自销（**由 `seckill_order.redis_synced` + 稀疏扫表封堵缺口**） | `messageKey = orderId` | 4 线程/节点，校验 `status=CANCELED && redis_synced=0` 后执行 `stock_restore.lua` + 删 `bk` 并置 `redis_synced=1` |
| `seckill-audit-event` | 订单/库存/退款关键状态变更（含极罕见入队后超时失败） | `cg-seckill-audit-event` | 异步低延迟发送（L2/L3 对账可由订单/退款表兜底重建） | `messageKey = orderId` | 批量消费（500 条或 500 ms 攒批），`INSERT IGNORE` 写入 `seckill_audit_event` |

### 1.1 `OrderCreateEvent`（`seckill-order-create`）
```json
{
  "schemaVersion": 1,
  "ticketId": "738291046192837120",
  "userId": "u_10086",
  "campaignId": "738290001234567890",
  "skuId": "SKU-001",
  "acceptedAtEpochMs": 1795843200123,
  "traceId": "4bf92f3577b34da6a3ce929d0e0e4736"
}
```
- **消费幂等键**：`seckill_order.ticket_id (UNIQUE)` + `seckill_order.uk_active_biz_key(user_id, campaign_id, sku_id, active_key)`。
- **处理时刻窗复核（FR-6.9 / BR-1）**：消费时若服务端时间 `>= campaign.endTime` 且尚未落单，不创建订单，调用 `stock_rollback.lua` 回补 Redis，写 Redis `seckill:ticket:{ticketId} = FAILED(ACTIVITY_ENDED)`（TTL 10m）并记 1 条 `seckill_audit_event(POST_QUEUE_FAILED)` 供过期回源。

### 1.2 `ChannelDeductTriggerEvent`（`seckill-channel-deduct`）
```json
{
  "schemaVersion": 1,
  "orderId": "738291046192838888",
  "campaignId": "738290001234567890",
  "skuId": "SKU-001",
  "quantity": 1,
  "paidAtEpochMs": 1795843260000
}
```

---

## 2. 本地 Caffeine 缓存独立回源策略（无跨节点同步）

各应用节点本地缓存独立维护，不引入 Redis Pub/Sub 跨节点失效通道，到期按对应数据源自动回源：

| 缓存域 | 数据源 | 容量上限 | TTL 策略 | 一致性 SLA 保障 |
|---|---|---|---|---|
| 活动元数据（`Campaign` + SKU 配置） | MySQL | 500 条 | 未进入 T-5m 锁定窗**不写 Caffeine 直查 MySQL**；进入 T-5m 锁定窗后缓存 **30 分钟**（不可变） | 运营修改/取消后 10 节点零延迟强一致立即生效（满足 FR-3.5/AC-14/AC-28），开抢峰值 0 穿透 DB |
| C 端库存标识（`IN_STOCK` / `SOLD_OUT`） | Redis `seckill:stock` | 2,000 条 | 固定 **500 ms** | 到期独立回源 Redis，确保售罄与取消回补 ≤ 1 秒反映到用户端（FR-13.4、AC-21） |
| 外部 SKU 展示详情 | 外部 `BatchGetSkuInfo` gRPC | 10,000 条 | 固定 **30 分钟** | 外部不可用且未命中时按 `FR-4.6` 降级仅展示 `skuId` |

> 注：未中签快速失败凭证采用无状态 HMAC 签名串本地验签解码（0 查 Redis/MySQL）；仅中签凭证（≤ 60,000 条）走 Redis `seckill:ticket:{ticketId}`，过期后直接回源 `seckill_order(ticket_id UNIQUE)`，不放入本地 Caffeine 缓存。

---

## 3. ShedLock 定时调度任务契约（默认 Redis Provider 分布式任务锁，HA 切主 ≤ 15s 保障 60s SLA；预留配置开关可将纯 DB 任务切至 JDBC Provider；10 实例防重，独立低优先级线程池）

| 任务名（`shedlock.name`） | 调度周期 | `lockAtMostFor` | `lockAtLeastFor` | 核心职责与幂等保障 |
|---|---|---|---|---|
| `seckill_campaign_prewarm` | 每 30 秒 | `PT25S` | `PT5S` | 扫描距开始 `<= 6 分钟` 且未取消的活动，按活动获取 `seckill:lock:ops:campaign:{campaignId}`（与运营改/取消互斥）后幂等执行 `stock_warmup.lua` 预热 Redis 实时库存（活动元数据与 SKU 详情由各节点本地 Caffeine 缓存与按需预热） |
| `seckill_reservation_recovery` | 每 2 秒 | `PT15S` | `PT1S` | 扫描 `seckill:resv` 滞留 `> 5s` 的预占记录；未落单且活动进行中则重投 `seckill-order-create`，已结束则 Lua 回滚并置凭证 `FAILED(ACTIVITY_ENDED)`（零僵尸库存、NFR-8） |
| `seckill_timeout_verify` | 每 5 秒 | `PT45S` | `PT2S` | 按 `idx_timeout_scan(status, pay_expire_time)` 批量扫描到期 `PENDING_PAYMENT` 订单（每批 200 条）；有 `paymentId` 必先调 `QueryPaymentStatus`（FR-11.2）：`PAID` 转已支付、接口异常暂缓取消、确认未付则 CAS 取消并回补；保障截止后 ≤ 60s 完成（FR-11.1） |
| `seckill_order_async_compensate` | 每 15 秒 | `PT45S` | `PT3S` | **统一封堵 RocketMQ 自产自销缺口**：仅扫描 `updated_at < NOW() - 10s`（10s 冷却防抢跑）的 `seckill_order` 稀疏状态行——① `payment_sync_state='PENDING'`（未超时补建）、② `channel_deduct_status='PENDING'`（离线扣减）、③ `status='CANCELED' AND redis_synced=0`（Redis 取消回补）；优先重投 MQ，**若 MQ 不可用则降级直驱外部 RPC/Redis**；**NFR-14 的 >60s 持续失败告警严格以不可变事件时间 `paid_at` / `created_at` / `canceled_at` 为基准**（严禁用会被重试刷新的 `updated_at` 判定） |
| `seckill_refund_retry` | 每 10 秒 | `PT45S` | `PT2S` | 扫描 `seckill_refund_record(REFUNDING, next_retry_at <= NOW)` 重试 `PaymentService.Refund(paymentId)` 直至 `REFUNDED` / `REFUND_FAILED`（FR-15.2） |
| `seckill_reconcile_incremental` | 每 5 分钟 | `PT4M` | `PT30S` | L2 准实时三域增量对账：内部 Redis↔MySQL 守恒校验、支付 30 分钟窗已取消单反查漏退款 & 悬挂重试、外部库存状态一致性与积压核查 |
| `seckill_reconcile_campaign_final` | 每 10 分钟扫描待终态对账活动 | `PT8M` | `PT1M` | 对结束满 30 分钟且未终态对账的活动执行 L3 全量三域双向对账（支付全量账单 + 外部库存扣减流水 + 本地故障少卖归因报告） |
| `seckill_reconcile_daily_t1` | 每日 `02:00` | `PT30M` | `PT5M` | T+1 全量跨系统财务与库存对账，汇总记结构化日志与指标，异常差异落 `seckill_reconciliation_diff` |

---

## 4. Micrometer 指标与告警契约（对齐 `docs/implementation-standards.md` §4 & NFR-14）

| 指标名 | 类型 | 标签（全部为有限集合，严禁 userId/orderId/campaignId/skuId） | 用途与告警阈值 |
|---|---|---|---|
| `seckill.purchase.requests` | Counter | `result` (`accepted`/`rejected`/`duplicate`/`error`), `reason` (18 业务码 + `OK`/`INTERNAL_ERROR`) | 统计受理率、限频拦截率、过载拒流率（50k 内 > 1% P1 告警；系统 `error` > 0.01% P1 告警） |
| `seckill.purchase.duration` | Timer | `result`；桶：`10ms,25ms,50ms,100ms,200ms,500ms,1000ms` | 监控受理 P99 ≤ 200 ms / P999 ≤ 500 ms |
| `seckill.purchase.finalized` | Counter | `result` (`succeeded`/`failed`) | 仅凭证首次落终态时打点，观察真实最终成功率 |
| `seckill.rpc.client.duration` | Timer | `service` (`auth`/`inventory`/`payment`), `method`, `status` (`ok`/`business_error`/`timeout`/`unavailable`/`circuit_open`) | 观察外部依赖耗时与熔断状态 |
| `seckill.backlog.tasks` | Gauge | `queue` (`timeout_verify`/`payment_create`/`channel_deduct`/`refund`/`redis_sync`/`reservation_stale`) | 实时积压观测（延迟 ≤ 10s，NFR-14） |
| `seckill.invariant.violation` | Counter | `type` (`negative_stock`/`oversell`/`ledger_mismatch`/`external_over_deduct`) | **任意 > 0 触发 P0 1 分钟内告警** |
| `seckill.reconciliation.diff` | Counter | `domain` (`internal`/`payment`/`external_inventory`), `diff_type`, `severity` (`INFO`/`WARN`/`P2`/`P1`/`P0`) | P0/P1 差异 1 分钟内告警（含 `REFUND_FAILED`、离线扣减持续失败 > 60s） |
| `seckill.security.callback_rejected` | Counter | `reason` (`invalid_signature`/`order_not_found`) | 伪造支付回调或异常订单通知 1 分钟内告警（FR-10.6、AC-24） |
