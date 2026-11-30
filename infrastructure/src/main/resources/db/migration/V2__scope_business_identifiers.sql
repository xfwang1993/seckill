-- External identifiers are opaque. Redis, Java and MySQL must agree on case and accents.
ALTER TABLE seckill_campaign_sku CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
ALTER TABLE seckill_order CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
ALTER TABLE seckill_refund_record CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
ALTER TABLE seckill_audit_event CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
ALTER TABLE seckill_reconciliation_diff CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;

-- Orderless inventory differences have order_id=0 and payment_id=''.
-- Include campaign/SKU for those rows so a finding on one SKU cannot suppress another.
ALTER TABLE seckill_reconciliation_diff
    DROP INDEX uk_diff_dedup,
    ADD COLUMN scope_campaign BIGINT GENERATED ALWAYS AS
        (IF(order_id = 0, COALESCE(campaign_id, 0), 0)) VIRTUAL,
    ADD COLUMN scope_sku VARCHAR(64) GENERATED ALWAYS AS
        (IF(order_id = 0, COALESCE(sku_id, ''), '')) VIRTUAL,
    ADD UNIQUE INDEX uk_diff_dedup (domain, diff_type, order_id, payment_id, scope_campaign, scope_sku);
