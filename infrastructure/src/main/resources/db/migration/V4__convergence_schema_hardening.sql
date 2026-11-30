-- =============================================================================
-- Flyway V4: Convergence Schema Hardening (strictly preserving the 6-table model)
-- Additive columns and indexes for:
--   - T099: seckill_refund_record.lease_version (CAS guard on claimed refund leases)
--   - T100: seckill_order.paid_event_time, seckill_refund_record.paid_amount / paid_event_time
--   - T107 / T131: keyset pagination indexes on seckill_order(status, canceled_at, order_id)
--                  and seckill_order(status, paid_at, order_id)
--   - T108: seckill_reconciliation_diff.updated_at for lifecycle updates (OPEN -> AUTO_HEALED / escalation)
--   - T121: seckill_campaign.idempotency_key / idempotency_hash for idempotent campaign creation
-- Note: seckill_campaign_sku intentionally remains PRIMARY KEY ONLY (zero secondary indexes).
-- =============================================================================

ALTER TABLE seckill_campaign
    ADD COLUMN idempotency_key VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin NULL AFTER name,
    ADD COLUMN idempotency_hash CHAR(64) NULL AFTER idempotency_key,
    ADD UNIQUE KEY uk_campaign_idempotency (idempotency_key);

ALTER TABLE seckill_order
    ADD COLUMN paid_event_time DATETIME(3) NULL AFTER paid_at,
    ADD KEY idx_canceled_payment (status, canceled_at, order_id),
    ADD KEY idx_paid_time (status, paid_at, order_id);

ALTER TABLE seckill_refund_record
    ADD COLUMN paid_amount DECIMAL(12,2) NULL AFTER reason,
    ADD COLUMN paid_event_time DATETIME(3) NULL AFTER paid_amount,
    ADD COLUMN lease_version BIGINT NOT NULL DEFAULT 0 AFTER retry_count;

ALTER TABLE seckill_reconciliation_diff
    ADD COLUMN updated_at DATETIME(3) NULL AFTER created_at;
