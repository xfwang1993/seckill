# Phase 1 数据模型与状态设计（data-model.md）

**Feature**: `001-seckill`  
**Date**: 2026-11-29  
**Spec Reference**: [spec.md](spec.md)  
**Plan Reference**: [plan.md](plan.md)

> 本文定义领域聚合与实体、受约束字段及校验规则、状态机流转、MySQL 权威表结构蓝图与 Redis 热数据模型（含 Lua 脚本原子语义）。仅作技术设计契约，不包含可执行代码或迁移脚本实现。

---

## 1. 领域实体与关系总览（6 张权威表极简模型）

```mermaid
erDiagram
    Campaign ||--|{ CampaignSku : "contains (1..300)"
    CampaignSku ||--o{ SeckillOrder : "allocates (ticket_id UNIQUE)"
    SeckillOrder ||--o{ RefundRecord : "may trigger (0..N)"
    SeckillOrder ||--o{ AuditEvent : "async batch audit"
    SeckillOrder ||--o{ ReconciliationDiff : "anomaly tracking"
```

> **模型精简决策（6 表模型 + 无状态失败凭证）**：全库仅保留 **3 张核心业务表**（`seckill_campaign`、`seckill_campaign_sku`、`seckill_order`）+ **3 张轻量异常/审计表**（`seckill_refund_record`、`seckill_audit_event`、`seckill_reconciliation_diff`）。
> - **未中签/失败请求不落 MySQL、不占 Redis**：直接签发无状态 HMAC-SHA256 签名失败凭证（`F1.<payload>.<hmac>`），查询时本地验签解码并校验 `userId` 归属（0 写 DB/Redis/MQ，且 100% 满足 `FR-7.3`/`FR-7.4`/`C-17`/`AC-1`/`AC-3`/`AC-23` 永久可查）；
> - **中签请求（含后续取消的订单）**：由 `seckill_order.ticket_id (UNIQUE)` 永久承载终态凭证查询，彻底省去 `seckill_purchase_ticket` 表与 `seckill-ticket-archive` 归档链路；
> - 原 3 张 Outbox 表收口为 `seckill_order` 嵌入式异步状态字段 + RocketMQ 自产自销与稀疏扫表；支付回调幂等由 `seckill_order CAS + seckill_refund_record 唯一键` 兜底；`ShedLock` 使用 Redis/Redisson Provider。

---

## 2. 领域实体、受约束字段与校验规则

### 2.1 `Campaign`（活动聚合根）

对应需求：`FR-1`、`FR-2`、`FR-3`、`FR-4`、`FR-16`、`BR-1`、`BR-2`、`BR-3`、`BR-5`、`C-2`、`C-10`、`C-12`。

| 字段（`Entity.field`） | 逻辑类型 | 约束与校验规则 | 来源规则 |
|---|---|---|---|
| `Campaign.campaignId` | `long` / `BIGINT`（TSID/Snowflake） | 全局唯一、不可变、非空 | FR-1.1 |
| `Campaign.name` | `String` / `VARCHAR(64)` | 必填，非空白，长度 `1..64` 字符 | FR-1.2 |
| `Campaign.startTime` | `Instant` / `DATETIME(3)`（UTC） | 创建/修改时须满足 `startTime >= serverNow + 5 minutes` 且 `startTime < endTime`；时间窗左闭 `[startTime, endTime)` | FR-1.3、FR-16.1、BR-1、C-10、C-12 |
| `Campaign.endTime` | `Instant` / `DATETIME(3)`（UTC） | 必填，须严格大于 `startTime`；时间窗右开 | FR-1.3、BR-1 |
| `Campaign.canceled` | `boolean` / `TINYINT(1)` | 默认 `false`；仅允许在 `serverNow < startTime - 5 minutes` 且未取消时置为 `true`；一旦取消不可逆 | FR-2.1、FR-2.2、BR-2、BR-3 |
| `Campaign.canceledAt` | `Instant` / `DATETIME(3)` | 取消时间，未取消时为 `NULL` | FR-2.1 |
| `Campaign.version` | `long` / `BIGINT` | 乐观锁版本号（初始 0，每次整量修改或取消 +1），用于并发运营写保护与 Redis 预热版本幂等 | FR-16.1、BR-3 |
| `Campaign.createdAt` / `updatedAt` | `Instant` / `DATETIME(3)` | 服务端统一时钟写入 | C-12 |

**派生状态 `CampaignStatus`（非手工流转，由服务端时间与 `canceled` 动态计算，BR-2）**：
- `CANCELED`：`canceled == true`（最高优先级，不再受时间影响）
- `NOT_STARTED`：`canceled == false && serverNow < startTime`
- `IN_PROGRESS`：`canceled == false && startTime <= serverNow && serverNow < endTime`
- `ENDED`：`canceled == false && serverNow >= endTime`

**运营写操作锁定条件（BR-3）**：`!canceled && serverNow < startTime.minus(Duration.ofMinutes(5))`。不满足一律返回 `INVALID_STATE`。

---

### 2.2 `CampaignSku`（活动 SKU 与库存账实体）

对应需求：`FR-1.4 ~ FR-1.7`、`FR-4.2 ~ FR-4.3`、`FR-6.7`、`FR-13`、`FR-14`、`FR-16.1`、`BR-4 ~ BR-7`、`BR-10`、`C-1`。

| 字段（`Entity.field`） | 逻辑类型 | 约束与校验规则 | 来源规则 |
|---|---|---|---|
| `CampaignSku.campaignId` | `long` / `BIGINT` | 关联 `Campaign.campaignId`；单活动 SKU 数量 `1..300` | FR-1.4、BR-5 |
| `CampaignSku.skuId` | `String` / `VARCHAR(64)` | 必填，单活动内不可重复（`(campaign_id, sku_id)` 唯一）；创建/整量修改时须在外部商品和库存系统存在（不校验外部渠道额度） | FR-1.4、FR-1.7、BR-4、BR-6 |
| `CampaignSku.activityPrice` | `BigDecimal` / `DECIMAL(12,2)` | 必填，严格 `> 0.00`，小数位最多 2 位（精度 ≤ 0.01 元）；不做与日常售价比价限制 | FR-1.6、C-10 |
| `CampaignSku.perUserLimit` | `int` / `INT` | **本期固定默认值 `1`**，运营创建/修改接口无需传入 | FR-1.1、FR-16.1、C-1、BR-7 |
| `CampaignSku.totalStock` | `int` / `INT` | 必填整数，严格满足 `1 <= totalStock <= 100`；同一 SKU 在不同活动独立计算；开始前 5 分钟起彻底锁定不可变动 | FR-1.5、BR-3、BR-5、BR-6 |
| `CampaignSku.remainingStock` | `int` / `INT` | 初始等于 `totalStock`；数据库强约束 `>= 0` 且 `<= totalStock`；C 端仅映射为 `IN_STOCK (>0)` / `SOLD_OUT (=0)`，禁止暴露数值 | FR-4.3、BR-10、BR-17、NFR-4 |
| `CampaignSku.pendingStock` | `int` / `INT` | 待支付占用件数，初始 0，约束 `>= 0` | FR-14.1、BR-10 |
| `CampaignSku.soldStock` | `int` / `INT` | 已支付件数，初始 0，约束 `>= 0` 且 `<= totalStock` | FR-14.1、BR-10 |
| `CampaignSku.externalDeductedStock` | `int` / `INT` | 已向外部商品和库存系统成功离线扣减的累计件数，初始 0，硬约束 `>= 0 && <= soldStock && <= totalStock` | FR-10.9、BR-4、BR-10、NFR-4 |
| `CampaignSku.version` | `long` / `BIGINT` | 每次库存变更自增（用于审计与缓存刷新顺序） | FR-14 |

**硬守恒不变量（DB CHECK + 原子 SQL + 对账校验）**：
- `remainingStock >= 0`、`pendingStock >= 0`、`soldStock >= 0`、`externalDeductedStock >= 0`
- `soldStock + pendingStock + remainingStock == totalStock`（每次 MySQL 原子 UPDATE 同步维护增减，始终守恒！）
- `externalDeductedStock <= totalStock`

---

### 2.3 `PurchaseTicket`（抢购凭证领域视图——无独立数据库表）

对应需求：`FR-5.5 ~ FR-5.8`、`FR-6`、`FR-7`、`BR-13`、`BR-20`、`BR-21`、`C-5`、`C-17`。

本模型不单独建 `seckill_purchase_ticket` 物理表，而是将抢购凭证按中签与否分为两种承载形态：

1. **中签凭证（纯 64 位正整型数字 TSID，如 `738291046192837120`，与 `seckill_order.ticket_id BIGINT` 1:1 对齐，严禁带 `T-` 等字母前缀；仅针对 Redis 预扣成功的 ≤ 60,000 笔请求）**：
   - 排队与热轮询期驻留 Redis `seckill:ticket:{ticketId}`（`QUEUED` 300s → `SUCCEEDED` 10m）；
   - 落单后由 **`seckill_order.ticket_id (UNIQUE)`** 永久承载（Redis 过期直接回源 `seckill_order` 永久可查；订单后续取消不改变凭证 `SUCCEEDED` 终态，查询时同步返回订单当前 `orderStatus` 与 `paymentId`，见 §6.2）；
   - 极罕见边界（受理时在售中签、异步消费时恰逢到达 `endTime` 失败，`FR-6.9`）：写入 Redis `FAILED`（10m）并同步记录 1 条 `seckill_audit_event(POST_QUEUE_FAILED, biz_ref_id=ticketId)` 供过期回源永久可查。
2. **未中签快速失败凭证（`F1.<base64url(payload)>.<hmac>`，无状态 HMAC-SHA256 签名凭证）**：
   - 未中签/售罄/未开始/已结束/已取消/非活动 SKU 请求**不写 MySQL、不写 Redis、不进归档队列**；
   - 载荷包含归属用户标识、活动 ID、SKU、失败码、失败参数和创建时间，附服务端 HMAC-SHA256 签名。长标识使用紧凑编码，以带密钥的用户标识摘要校验归属，使新签发凭证保持在 256 个字符以内；
   - 查询时服务端纯本地验签解码：验签失败返回 `TICKET_NOT_FOUND`（`AC-23`），归属校验不匹配时返回 `FORBIDDEN`（`FR-7.3`），通过则永久返回 `FAILED` 及规范提示文案（`FR-7.4`、`AC-1`、`AC-3`）。
3. **查询路由规则**：`GET /api/v1/purchase-tickets/{ticketId}` 按前缀严格分流——以 `F1.` 开头走本地 HMAC 验签解码；匹配纯正整型数字 `^[0-9]{1,20}$` 且可解析为 64 位正 `long` 时，查 Redis `seckill:ticket:{ticketId}` 并按需回源 `seckill_order(ticket_id BIGINT)` / `seckill_audit_event(POST_QUEUE_FAILED)`；其余任意非法格式直接返回 `TICKET_NOT_FOUND`。

| 逻辑字段（`PurchaseTicket.field`） | 逻辑类型 | 约束与校验规则 | 来源规则 |
|---|---|---|---|
| `PurchaseTicket.ticketId` | `String`（1..256 字符，`[A-Za-z0-9._-]`） | 全局唯一；中签凭证为纯 64 位正整型数字 TSID（无前缀，与 `seckill_order.ticket_id BIGINT` 一致），快速失败凭证为 `F1.<base64url>.<hmac>` | FR-5.5 |
| `PurchaseTicket.userId` | `String` | 必填，查询时强校验归属，非本人返回 `FORBIDDEN` | FR-5.1、FR-7.3、BR-20 |
| `PurchaseTicket.campaignId` / `skuId` | `long` / `String` | 必填 | FR-5.2 |
| `PurchaseTicket.status` | `TicketStatus` | 枚举：`QUEUED` / `SUCCEEDED` / `FAILED`；终态不可逆且永久可查 | FR-7.1、FR-7.4、C-17 |
| `PurchaseTicket.orderId` / `paymentId` | `Long` / `String` | `SUCCEEDED` 时由 `seckill_order` 提供（补建支付单后即时同步） | FR-6.7、FR-7.1、FR-9.2 |
| `PurchaseTicket.failCode` / `failMessage` | `String` | `FAILED` 时必填，取值来自 §7 业务错误标识与提示文案 | FR-6.1 ~ FR-6.10、§7、AC-3 |
| `PurchaseTicket.createdAt` | `Instant` | 必填，凭证受理/创建时间；中签单取 Redis `QUEUED` 写入时刻或 `seckill_order.createdAt`（入队后边界失败取 `seckill_audit_event.occurredAt`）；`F1.*` 失败凭证取签名载荷内 `createdAt` | FR-5.5、FR-7.1 |
| `PurchaseTicket.finalizedAt` | `Instant`（可空） | `QUEUED` 时为 `NULL`；中签 `SUCCEEDED` 取 `seckill_order.paymentCreatedAt ?? seckill_order.createdAt`；入队后边界 `FAILED` 取 `seckill_audit_event.occurredAt`；`F1.*` 失败凭证等于载荷内 `createdAt` | FR-7.1、FR-7.4 |

---

### 2.4 `SeckillOrder`（秒杀订单聚合根）

对应需求：`FR-6.7`、`FR-8`、`FR-9`、`FR-10`、`FR-11`、`FR-12`、`FR-15`、`BR-7 ~ BR-16`、`C-1`、`C-6 ~ C-8`、`C-14 ~ C-15`。

| 字段（`Entity.field`） | 逻辑类型 | 约束与校验规则 | 来源规则 |
|---|---|---|---|
| `SeckillOrder.orderId` | `long` / `BIGINT`（TSID） | 全局唯一、单调趋势递增，用于分页稳定排序 `(created_at DESC, order_id DESC)` | FR-8.1 |
| `SeckillOrder.ticketId` | `long` / `BIGINT` | 唯一外键（`UNIQUE`），与中签凭证 1:1 绑定 | FR-6.7、BR-13 |
| `SeckillOrder.userId` | `String` / `VARCHAR(64)` | 必填，仅本人可查询/取消/获取支付单，否则返回 `FORBIDDEN` | FR-8.5、FR-9.5、FR-12.3、BR-20 |
| `SeckillOrder.campaignId` | `long` / `BIGINT` | 必填 | FR-6.7 |
| `SeckillOrder.skuId` | `String` / `VARCHAR(64)` | 必填；一笔订单固定 1 个 SKU | BR-9、NG-7 |
| `SeckillOrder.quantity` | `int` / `INT` | **固定为 `1`**（CHECK `quantity = 1`） | FR-5.2、C-1、BR-9 |
| `SeckillOrder.activityPrice` | `BigDecimal` / `DECIMAL(12,2)` | 下单时刻快照的活动价（`> 0.00`）；本系统不计算实付金额 | FR-6.7、BR-9、C-14 |
| `SeckillOrder.status` | `OrderStatus` / `VARCHAR(24)` | 枚举：`PENDING_PAYMENT` / `PAID` / `CANCELED` | §6.3 |
| `SeckillOrder.activeKey` | `long` / `BIGINT` | **防并发重单核心设计**：有效订单（`PENDING_PAYMENT`/`PAID`）固定为 `0`；取消时原子改为 `orderId`；配合唯一索引 `uk_active_biz_key(user_id, campaign_id, sku_id, active_key)` 保证任意时刻同业务键至多 1 笔有效订单，且取消后可重新下单 | BR-7、BR-8、BR-10、NFR-6 |
| `SeckillOrder.paymentId` | `String` / `VARCHAR(64)` | 支付单 ID；建单成功回写，未建出时为 `NULL` | FR-9.1、FR-9.2 |
| `SeckillOrder.paymentCreatedAt` | `Instant` / `DATETIME(3)` | 支付单成功创建时刻（含补建成功时刻） | FR-9.1、FR-9.2、AC-22 |
| `SeckillOrder.payExpireTime` | `Instant` / `DATETIME(3)` | 建单成功时 = `paymentCreatedAt + 15 minutes`；尚未建出支付单时兜底 = `createdAt + 15 minutes`；补建成功时刷新为 `补建成功时刻 + 15 minutes` | FR-9.1、FR-9.2、BR-11、AC-22 |
| `SeckillOrder.paidAt` | `Instant` / `DATETIME(3)` | 首次确认支付成功时间（通知或反查），幂等重复通知不覆盖 | FR-10.1、AC-8 |
| `SeckillOrder.paidAmount` | `BigDecimal` / `DECIMAL(12,2)` | 支付通知携带的实付金额，**仅记录展示与对账，不做校验拦截** | FR-10.7、C-14 |
| `SeckillOrder.cancelReason` | `CancelReason` / `VARCHAR(24)` | 取消时必填：`TIMEOUT` / `USER_CANCEL` / `PAYMENT_FAILED` | FR-8.3、FR-10.5、FR-11.3、FR-12.1 |
| `SeckillOrder.canceledAt` | `Instant` / `DATETIME(3)` | 取消时间 | FR-8.3 |
| `SeckillOrder.refundStatus` | `RefundStatus` / `VARCHAR(24)` | 冗余展示附属状态：`NONE`（默认）/ `REFUNDING` / `REFUNDED` / `REFUND_FAILED`（主记录见 `RefundRecord`），不影响库存与限购 | FR-8.3、FR-15、§6.3、C-15 |
| `SeckillOrder.paymentSyncState` | `PaymentSyncState` / `VARCHAR(16)` | 嵌入式异步状态：`PENDING`（落单初始待建支付单）/ `CREATED`（已建出）/ `ABANDONED`（未建出已取消或超时放弃）；配合 RocketMQ `seckill-payment-create` 自产自销与稀疏扫表封堵建单缺口 | FR-9.2、AC-19、AC-22 |
| `SeckillOrder.paymentRpcAmbiguous` | `boolean` / `TINYINT(1)` | 发起建支付单 RPC 前持久化调用意图。如果进程在远端成功、本地回写前退出，超时核验会以原 `orderId` 找回支付单并查询支付状态。V3 迁移将历史待支付且缺少支付单号的订单纳入相同核验流程。 | FR-9.2、FR-11.2 |
| `SeckillOrder.channelDeductStatus` | `ChannelDeductStatus` / `VARCHAR(16)` | 嵌入式异步状态：`NONE`（未支付）/ `PENDING`（转 `PAID` 同行置待扣）/ `SUCCEEDED`（外部渠道已扣减）；配合 RocketMQ `seckill-channel-deduct` 自产自销与稀疏扫表保证每笔已支付单精确扣 1 件 | FR-10.9、AC-27 |
| `SeckillOrder.redisSynced` | `boolean` / `TINYINT(1)` | 嵌入式异步状态：默认 `1`；取消订单同行置 `0`，Redis 回补成功置 `1`；配合 RocketMQ `seckill-redis-sync` 自产自销与稀疏扫表防取消漏回补 | FR-13.1、NFR-5 |
| `SeckillOrder.version` | `long` / `BIGINT` | 状态机 CAS 版本号 | BR-16、AC-12 |
| `SeckillOrder.createdAt` / `updatedAt` | `Instant` / `DATETIME(3)` | 创建与更新时间（`updatedAt` 仅作为异步补偿扫表的 10s 冷却保护期基准，每次重试刷新；**严禁**用于 >60s 持续失败告警判定——NFR-14 持续失败时长必须锚定不可变事件时间戳：外部扣减锚定 `paidAt`、支付补建锚定 `createdAt`、Redis 取消回补锚定 `canceledAt`） | FR-8.1、NFR-14 |

**订单状态转移与并发竞争真值表（BR-15、BR-16、§6.3）**：

超时任务固定本轮扫描截止时刻，按 `(pay_expire_time, order_id)` 游标每批读取 200 笔，最多并行核验 64 笔。单笔远端查询失败会留到下一轮，后续页照常处理。超时取消同时校验已读取的订单版本；找回既有支付单后，使用远端原始创建时刻计算支付截止时间。

| 当前状态 | 触发事件 | 数据库原子动作 | 目标状态 | 附属动作 |
|---|---|---|---|---|
| `[*]` | 落单消费成功 | `INSERT (status=PENDING_PAYMENT, active_key=0, payment_sync_state='PENDING', channel_deduct_status='NONE', redis_synced=1)` | `PENDING_PAYMENT` | 扣本系统库存 +1 占用；事务外调 `CreatePayment`（失败发 `seckill-payment-create` 延迟自产自销） |
| `PENDING_PAYMENT` | 可信支付成功通知（**含超 15 分钟但尚未取消**）或 超时反查得 `PAID` | `UPDATE SET status='PAID', paid_at=?, channel_deduct_status='PENDING', version=version+1 WHERE order_id=? AND status='PENDING_PAYMENT'` | `PAID` | `sold+1, pending-1`；`afterCommit` 发 `seckill-channel-deduct` 自产自销 + `seckill-audit-event` |
| `PENDING_PAYMENT` | 用户取消 / 超时反查确认未支付 / 支付失败通知 | `UPDATE SET status='CANCELED', cancel_reason=?, active_key=order_id, redis_synced=0, payment_sync_state=IF(payment_id IS NULL,'ABANDONED',payment_sync_state), version=version+1 WHERE order_id=? AND status='PENDING_PAYMENT'` | `CANCELED` | `remaining+1, pending-1`；`afterCommit` 调 Redis 回补（成功置 `redis_synced=1`，失败发 `seckill-redis-sync` 自产自销，绝不调外部增库存） |
| `PAID` | 同 `paymentId` 支付成功通知 | 校验 `order.payment_id == notify.payment_id`（DB 状态机 CAS 幂等） | `PAID` | 回应“已处理”，不重复扣外部库存 |
| `PAID` | **不同** `paymentId` 支付成功通知（重复支付） | 保持 `PAID` | `PAID` | 插入 `seckill_refund_record(duplicatePaymentId UNIQUE, REFUNDING)` 并调退款接口（BR-15 ③） |
| `CANCELED` | 迟到支付成功通知（FR-10.3） | 保持 `CANCELED`，更新 `refund_status='REFUNDING'` | `CANCELED` | 插入 `seckill_refund_record(paymentId UNIQUE, REFUNDING)` 并调退款接口；**不扣库存、不恢复限购** |
| `PAID` / `CANCELED` | 用户取消 / 超时取消 / 支付失败通知 | CAS `affectedRows == 0` | 不变 | 用户取消返回 `INVALID_STATE`；超时任务与失败通知幂等跳过，绝不重复回补 |

---

### 2.5 轻量异常与审计辅助实体（仅 3 张辅助表）

1. **`RefundRecord`（退款记录与状态，满足 FR-10.3 / FR-10.4 / FR-15 / AC-9）**：
   - 字段：`refundId (BIGINT PK)`, `orderId`, `paymentId (UNIQUE)`, `reason (LATE_PAYMENT_AFTER_CANCEL / DUPLICATE_PAYMENT / RECONCILE_COMPENSATION)`, `status (REFUNDING / REFUNDED / REFUND_FAILED)`, `externalRefundId`, `failReason`, `retryCount`, `nextRetryAt`, `createdAt`, `updatedAt`。
   - 唯一索引：`uk_refund_payment_id(payment_id)` 确保同一支付单全生命周期只发起一次有效退款，同时完整支持 `BR-15 ③` 同一订单多笔重复支付（1:N 退款）。
2. **`AuditEvent`（统一不可变审计流水，满足 NFR-12 / AC-8 / AC-12，异步批量落库）**：
   - 字段：`eventId (BIGINT PK)`, `campaignId`, `skuId`, `orderId (可空，POST_QUEUE_FAILED 时为 0)`, `userId`, `eventType (STOCK_DEDUCT / ORDER_PAID / ORDER_CANCELED_TIMEOUT / ORDER_CANCELED_USER / ORDER_CANCELED_PAY_FAILED / STOCK_RESTORE / EXTERNAL_DEDUCT / REFUND_INITIATED / REFUND_FINALIZED / DUPLICATE_TICKET / LOCAL_FAULT_REJECTION / POST_QUEUE_FAILED)`, `stockDelta (-1 / +1 / 0)`, `bizRefId (paymentId / refundId / ticketId)`, `detail (失败码/原因摘要，可空)`, `source`, `occurredAt`。
   - 唯一防重索引：`uk_audit_dedup(order_id, event_type, biz_ref_id)`；查询索引：`idx_audit_biz_ref(biz_ref_id, event_type)`（用于兜底回查极罕见中签入队后恰逢结束失败的凭证）。
   - **写入方式**：防重复扣减/回补已由 `seckill_order` CAS 保障，本表通过 RocketMQ `seckill-audit-event` 异步批量 `INSERT IGNORE` 写入（零同步事务写放大）；若极端丢失某条订单审计消息，L2/L3 对账可直接由 `seckill_order` 与 `seckill_refund_record` 重建补齐。
3. **`ReconciliationDiff`（异常差异台账，满足 NFR-12 / NFR-14，正常 0 行）**：
   - 字段：`diffId (BIGINT PK)`, `batchKey (VARCHAR(64)，关联结构化对账日志批次号)`, `domain (INTERNAL / PAYMENT / EXTERNAL_INVENTORY)`, `diffType (INTERNAL_STOCK_DRIFT / LOCAL_FAULT_UNDERSELL / P1_MISSING_PAID_NOTIFY / P2_CANCELED_PAID_NO_REFUND / P3_PAID_LOCAL_UNPAID_REMOTE / P4_DUPLICATE_PAYMENT / P5_REFUND_STUCK_OR_FAILED / P6_PAYMENT_CREATE_AMBIGUOUS / P7_AMOUNT_AUDIT_DIFF / I1_MISSING_EXTERNAL_DEDUCT / I2_EXTERNAL_OVER_OR_DUP_DEDUCT)`, `severity (INFO / WARN / P2 / P1 / P0)`, `campaignId`, `skuId`, `orderId`, `paymentId`, `expectedDetail`, `actualDetail`, `resolutionStatus (OPEN / AUTO_HEALED / MANUAL_RESOLVED / IGNORED)`, `resolvedAt`, `createdAt`。
   - 唯一防重索引：`uk_diff_dedup(domain, diff_type, order_id, payment_id, scope_campaign, scope_sku)`（防止 5 分钟巡检对同一未决差异反复刷屏告警）。对账批次总计/耗时等汇总统计直接输出结构化日志与 Micrometer 指标，不单独建批次表。

---

## 3. MySQL 8.0 物理表与核心索引蓝图（共 6 张表）

| 表名 | 核心主键与唯一索引 | 核心查询索引 | 关键约束与容量估算 |
|---|---|---|---|
| `seckill_campaign` | `PK(campaign_id)` | `idx_status_time(canceled, start_time, end_time)` | 支撑 `GET /campaigns` 仅查未开始/进行中活动与 T-5m 预热扫描 |
| `seckill_campaign_sku` | `PK(campaign_id, sku_id)` | —（单活动 ≤ 300 行，按主键前缀扫描 < 3 ms） | `CHECK (total_stock BETWEEN 1 AND 100 AND remaining_stock >= 0 AND pending_stock >= 0 AND sold_stock >= 0 AND sold_stock + pending_stock + remaining_stock = total_stock AND external_deducted_stock <= total_stock)` |
| `seckill_order` | `PK(order_id)`、`UK(ticket_id)`、`UK uk_active_biz_key(user_id, campaign_id, sku_id, active_key)` | `idx_user_list(user_id, created_at DESC, order_id DESC)`、`idx_timeout_scan(status, pay_expire_time)`、`idx_campaign_sku_status(campaign_id, sku_id, status)`、`idx_payment_id(payment_id)`、`idx_order_pay_sync(payment_sync_state, updated_at)`、`idx_order_channel_deduct(channel_deduct_status, updated_at)`、`idx_order_redis_sync(redis_synced, updated_at)` | 仅存成功下单及下单后取消订单；`UK(ticket_id)` 永久支撑中签凭证查询；后 3 个为稀疏异步补偿索引（稳态 0 行，< 1 ms） |
| `seckill_refund_record` | `PK(refund_id)`、`UK uk_refund_payment_id(payment_id)` | `idx_refund_retry(status, next_retry_at)`、`idx_refund_order(order_id)` | 异常冷表；保证同一支付单全局最多一次退款（AC-9）且支持一单多退（BR-15 ③） |
| `seckill_audit_event` | `PK(event_id)`、`UK uk_audit_dedup(order_id, event_type, biz_ref_id)` | `idx_audit_campaign_sku(campaign_id, sku_id, occurred_at)`、`idx_audit_biz_ref(biz_ref_id, event_type)` | RocketMQ 异步批量写入，不可变追溯流水（NFR-12）兼兜底极罕见入队后边界失败 |
| `seckill_reconciliation_diff` | `PK(diff_id)`、`UK uk_diff_dedup(domain, diff_type, order_id, payment_id, scope_campaign, scope_sku)` | `idx_diff_open(resolution_status, severity)`、`idx_diff_campaign(campaign_id)` | 异常冷表（正常 0 行），差异追踪、自动自愈与 P0/P1 人工核销闭环 |

Flyway V2 使业务标识在 MySQL 中区分大小写与重音，与 Redis 和 Java 的匹配行为一致。订单级差异的两个 scope 字段取常量，无订单的库存与故障差异使用活动 ID 和 SKU，保证不同活动的差异可分别记录。审计表中的 `DUPLICATE_TICKET` 保留 Redis 缓存过期后的重复凭证映射，`LOCAL_FAULT_REJECTION` 为活动结束时的少卖分析保留对应 SKU 和故障时间。

---

## 4. Redis Cluster 键空间设计与原子 Lua 契约

所有 Redis 键遵循**哈希标签（Hash Tag `{...}`）同分片原则**，保证多键 Lua 脚本在 Redis Cluster 下安全原子执行：

| Key 模板 | 哈希标签 | 数据结构 | 值语义 | TTL / 清理策略 |
|---|---|---|---|---|
| `seckill:rl:{userId}` | `{userId}` | ZSET（或定长时间戳列表） | 全局单用户近 1000 ms 请求时间戳（上限 5，NFR-13 滑动窗口） | `PEXPIRE 2000` |
| `seckill:bk:{userId}:{campaignId}:{skuId}` | `{userId}` | STRING | `QUEUED:{ticketId}` \| `PENDING_PAYMENT:{ticketId}:{orderId}:{paymentId}` \| `PAID:{ticketId}:{orderId}:{paymentId}` | `QUEUED` 设安全 TTL 180s；`PENDING_PAYMENT` 30 分钟；`PAID` 取 `max(7 天, campaign.endTime - now + 24 小时)`（覆盖任意长周期活动结束后的重复请求直命 Redis；极端驱逐/过期后低频回查 MySQL 兜底 AC-2） |
| `seckill:stock:{campaignId}:{skuId}` | `{campaignId}:{skuId}` | STRING (Integer) | 活动 SKU 实时可抢剩余库存（`>= 0`） | T-5m 预热写入，活动结束后保留 24 小时用于对账 |
| `seckill:resv:{campaignId}:{skuId}` | `{campaignId}:{skuId}` | HASH | `field = ticketId`，`value = "{userId}:{epochMs}"`（在途已扣库存待落单预占账本，防 `kill -9` 僵尸库存） | 落单成功或失败后 `HDEL`；超过 5 秒未消由 `ReservationRecoveryJob` 接管 |
| `seckill:ticket:{ticketId}` | `{ticketId}` | HASH | **仅存中签凭证（≤ 60,000 条）**：`userId`, `campaignId`, `skuId`, `status`, `orderId`, `paymentId`, `failCode`, `failMessage`（不进 Caffeine；未中签失败凭证为无状态 HMAC 串，不写 Redis） | `QUEUED` 300s；终态 `SUCCEEDED` / 极罕见入队后 `FAILED` 10 分钟（过期回源 `seckill_order` / `seckill_audit_event` 永久可查） |
| `seckill:lock:ops:campaign:{campaignId}` | `{campaignId}` | Redisson `RLock`（HASH） | 运营整量修改/取消单场未开始活动，以及 `seckill_campaign_prewarm` 预热同活动时的跨实例互斥锁（`waitTime=3s, leaseTime=10s`） | 正常释放；异常自动 10 秒租约到期 |
| `seckill:shedlock:{taskName}` | `{taskName}` | STRING（ShedLock Redis Provider） | 10 实例定时任务分布式互斥锁（无 MySQL `shedlock` 表） | `lockAtMostFor` 自动过期 |

> **本地缓存分工（Caffeine L1，无 Redis 副本，无跨节点同步，各节点按 TTL 独立回源）**：
> - **活动元数据（`Campaign` + SKU 列表/活动价/时间窗/取消标记）**：容量 500 条，回源 MySQL；**未进入 T-5m 锁定窗不写 Caffeine 直查 MySQL**（未开抢活动流量极低，跨 10 节点零延迟强一致感知运营整量修改与取消，严格满足 `FR-3.5` / `AC-14` / `AC-28` 且无需跨节点 Pub/Sub）；**进入 T-5m 锁定窗后写入 Caffeine 缓存 30 分钟**（此时已彻底锁定不可变，确保 50k 峰值期 0 穿透 MySQL）。
> - **外部 SKU 展示详情（`skuName` / `imageUrl`）**：纯 Caffeine L1 缓存（容量 10,000 条，TTL 30 分钟，各节点独立回源外部 `BatchGetSkuInfo`；外部不可用且未命中时按 `FR-4.6` 降级仅展示 `skuId`）。
> - **C 端库存标识（`IN_STOCK` / `SOLD_OUT`）**：Caffeine L1 短缓存（容量 2,000 条，**TTL = 500 ms**），到期由各节点独立向 Redis 刷新（10 节点合计约 ~40 QPS 轻读 Redis），无需跨节点推送即可稳定满足 `FR-13.4` / `AC-21` 的 **≤ 1 秒可见**要求。

### 五个核心 Lua 脚本原子契约

1. **`user_ratelimit_and_dedup.lua`**（`{userId}` 分片，KEYS: `rlKey`, `bkKey`；ARGV: `nowMs`, `reqSeq`, `ticketId`, `holdFlag`）：
   - 调用前由应用层先依据本地活动元数据 + 服务端时钟 + L1 库存标识计算 `holdFlag`（仅活动存在、未取消、`startTime <= now < endTime`、SKU 属于活动且未售罄时 `holdFlag = 1`，否则 `holdFlag = 0`）。
   - 移除 `rlKey` 中 `< nowMs - 1000` 的成员；若 `ZCARD >= 5` 返回 `RATE_LIMITED`。
   - 写入 `ZADD rlKey nowMs "{nowMs}:{reqSeq}"` 并 `PEXPIRE rlKey 2000`。
   - 检查 `bkKey`：若存在直接返回 `DUPLICATE` + 原值（不改写，满足 BR-13 优先于活动状态！）；
   - 若 `holdFlag == 1`（可进入库存预扣流程），原子写入 `SET bkKey "QUEUED:{ticketId}" EX 180` 并返回 `ACQUIRED`；若 `holdFlag == 0`（已预判为活动不存在/取消/未开始/已结束/非活动 SKU/售罄），**绝不写入 `bkKey`** 并直接返回 `PASSED_NO_HOLD`（消除未开抢试抢锁死 180s 风险，随后直接签发无状态 `F1.*` 失败凭证）。
2. **`stock_reserve.lua`**（`{campaignId}:{skuId}` 分片，KEYS: `stockKey`, `resvKey`）：
   - 前置由应用层 Caffeine 活动元数据与服务端时钟核验“活动存在、未取消、`startTime <= now < endTime`、SKU 属于活动”（T-5m 起锁定不可变，且下游消费落单时再次复核处理时刻时间窗，FR-6.9）。
   - 校验 `stockKey` 存在且 `tonumber(GET stockKey) >= 1`（否则返回 `OUT_OF_STOCK`）。
   - 原子执行 `DECR stockKey` + `HSET resvKey ticketId "{userId}:{nowMs}"`，返回 `{OK, remainingAfter}`（各节点 Caffeine 库存标识通过 500 ms TTL 独立刷新至 `SOLD_OUT`）。
3. **`stock_rollback.lua`**（`{campaignId}:{skuId}` 分片，MQ 发送失败或预占回收专用）：
   - `if HDEL(resvKey, ticketId) == 1 then return INCR(stockKey) else return -1 end`（仅当预占记录确实存在时才 +1，绝对防重复回补导致超放！）。
4. **`stock_restore.lua`**（`{campaignId}:{skuId}` 分片，订单取消回补专用）：
   - 使用去重集合/幂等标记 `SADD seckill:restored:{campaignId}:{skuId} orderId`：仅当首次添加返回 `1` 时执行 `INCR stockKey`（上限封顶不超过 `totalStock`），返回 `{RESTORED, newStock}`（各节点 Caffeine 库存标识通过 500 ms TTL 独立回源 Redis 刷新至 `IN_STOCK`，确保 ≤ 1s 可见！）。
5. **`stock_warmup.lua`**（`{campaignId}:{skuId}` 分片，T-5m 预热与冷恢复专用）：
   - T-5m 锁定后首次预热采用幂等 `SET stockKey totalStock NX EX {ttl}`（不覆盖已开抢的实时扣减库存）；若显式带 `FORCE_RECONCILE_FLOOR` 标志，仅当 `currentStock > mysqlRemaining` 时下调纠偏（只减不增防超放）。
