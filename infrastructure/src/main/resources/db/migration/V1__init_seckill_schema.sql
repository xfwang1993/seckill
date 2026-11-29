-- =============================================================================
-- Flyway V1: 6-Table Minimal Seckill Schema (aligned with specs/001-seckill/data-model.md §3)
-- 3 core business tables + 3 lightweight exception/audit tables (zero ticket/outbox/shedlock tables)
-- =============================================================================

CREATE TABLE IF NOT EXISTS seckill_campaign (
    campaign_id BIGINT NOT NULL,
    name        VARCHAR(64) NOT NULL,
    start_time  DATETIME(3) NOT NULL,
    end_time    DATETIME(3) NOT NULL,
    canceled    TINYINT(1) NOT NULL DEFAULT 0,
    canceled_at DATETIME(3) NULL,
    version     BIGINT NOT NULL DEFAULT 0,
    created_at  DATETIME(3) NOT NULL,
    updated_at  DATETIME(3) NOT NULL,
    PRIMARY KEY (campaign_id),
    KEY idx_status_time (canceled, start_time, end_time),
    CONSTRAINT chk_campaign_time CHECK (start_time < end_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Only PRIMARY KEY (campaign_id, sku_id), ZERO secondary indexes:
-- guarantees pure record lock (X,REC_NOT_GAP) under READ COMMITTED and eliminates gap-lock deadlocks.
CREATE TABLE IF NOT EXISTS seckill_campaign_sku (
    campaign_id             BIGINT NOT NULL,
    sku_id                  VARCHAR(64) NOT NULL,
    activity_price          DECIMAL(12,2) NOT NULL,
    per_user_limit          INT NOT NULL DEFAULT 1,
    total_stock             INT NOT NULL,
    remaining_stock         INT NOT NULL,
    pending_stock           INT NOT NULL DEFAULT 0,
    sold_stock              INT NOT NULL DEFAULT 0,
    external_deducted_stock INT NOT NULL DEFAULT 0,
    version                 BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (campaign_id, sku_id),
    CONSTRAINT chk_sku_price CHECK (activity_price > 0.00),
    CONSTRAINT chk_sku_limit CHECK (per_user_limit = 1),
    CONSTRAINT chk_sku_total CHECK (total_stock BETWEEN 1 AND 100),
    CONSTRAINT chk_sku_remaining CHECK (remaining_stock >= 0 AND remaining_stock <= total_stock),
    CONSTRAINT chk_sku_pending CHECK (pending_stock >= 0),
    CONSTRAINT chk_sku_sold CHECK (sold_stock >= 0 AND sold_stock <= total_stock),
    CONSTRAINT chk_sku_conservation CHECK (sold_stock + pending_stock + remaining_stock = total_stock),
    CONSTRAINT chk_sku_external_deduct CHECK (external_deducted_stock >= 0 AND external_deducted_stock <= sold_stock AND external_deducted_stock <= total_stock)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

-- Persists ONLY won orders (active & post-order canceled); non-winning requests use stateless HMAC tickets.
CREATE TABLE IF NOT EXISTS seckill_order (
    order_id              BIGINT NOT NULL,
    ticket_id             BIGINT NOT NULL,
    user_id               VARCHAR(64) NOT NULL,
    campaign_id           BIGINT NOT NULL,
    sku_id                VARCHAR(64) NOT NULL,
    quantity              INT NOT NULL DEFAULT 1,
    activity_price        DECIMAL(12,2) NOT NULL,
    status                VARCHAR(24) NOT NULL,
    active_key            BIGINT NOT NULL DEFAULT 0,
    payment_id            VARCHAR(64) NULL,
    payment_created_at    DATETIME(3) NULL,
    pay_expire_time       DATETIME(3) NOT NULL,
    paid_at               DATETIME(3) NULL,
    paid_amount           DECIMAL(12,2) NULL,
    cancel_reason         VARCHAR(24) NULL,
    canceled_at           DATETIME(3) NULL,
    refund_status         VARCHAR(24) NOT NULL DEFAULT 'NONE',
    payment_sync_state    VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    payment_rpc_ambiguous TINYINT(1) NOT NULL DEFAULT 0,
    channel_deduct_status VARCHAR(16) NOT NULL DEFAULT 'NONE',
    redis_synced          TINYINT(1) NOT NULL DEFAULT 1,
    version               BIGINT NOT NULL DEFAULT 0,
    created_at            DATETIME(3) NOT NULL,
    updated_at            DATETIME(3) NOT NULL,
    PRIMARY KEY (order_id),
    UNIQUE KEY uk_order_ticket_id (ticket_id),
    UNIQUE KEY uk_active_biz_key (user_id, campaign_id, sku_id, active_key),
    KEY idx_user_list (user_id, created_at DESC, order_id DESC),
    KEY idx_timeout_scan (status, pay_expire_time),
    KEY idx_campaign_sku_status (campaign_id, sku_id, status),
    KEY idx_payment_id (payment_id),
    KEY idx_order_pay_sync (payment_sync_state, updated_at),
    KEY idx_order_channel_deduct (channel_deduct_status, updated_at),
    KEY idx_order_redis_sync (redis_synced, updated_at),
    CONSTRAINT chk_order_qty CHECK (quantity = 1),
    CONSTRAINT chk_order_price CHECK (activity_price > 0.00)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS seckill_refund_record (
    refund_id          BIGINT NOT NULL,
    order_id           BIGINT NOT NULL,
    payment_id         VARCHAR(64) NOT NULL,
    reason             VARCHAR(32) NOT NULL,
    status             VARCHAR(24) NOT NULL,
    external_refund_id VARCHAR(64) NULL,
    fail_reason        VARCHAR(255) NULL,
    retry_count        INT NOT NULL DEFAULT 0,
    next_retry_at      DATETIME(3) NOT NULL,
    created_at         DATETIME(3) NOT NULL,
    updated_at         DATETIME(3) NOT NULL,
    PRIMARY KEY (refund_id),
    UNIQUE KEY uk_refund_payment_id (payment_id),
    KEY idx_refund_retry (status, next_retry_at),
    KEY idx_refund_order (order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS seckill_audit_event (
    event_id    BIGINT NOT NULL,
    campaign_id BIGINT NOT NULL,
    sku_id      VARCHAR(64) NOT NULL,
    order_id    BIGINT NOT NULL DEFAULT 0,
    user_id     VARCHAR(64) NOT NULL,
    event_type  VARCHAR(32) NOT NULL,
    stock_delta INT NOT NULL DEFAULT 0,
    biz_ref_id  VARCHAR(64) NOT NULL,
    detail      VARCHAR(255) NULL,
    source      VARCHAR(32) NOT NULL,
    occurred_at DATETIME(3) NOT NULL,
    PRIMARY KEY (event_id),
    UNIQUE KEY uk_audit_dedup (order_id, event_type, biz_ref_id),
    KEY idx_audit_campaign_sku (campaign_id, sku_id, occurred_at),
    KEY idx_audit_biz_ref (biz_ref_id, event_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS seckill_reconciliation_diff (
    diff_id           BIGINT NOT NULL,
    batch_key         VARCHAR(64) NOT NULL,
    domain            VARCHAR(32) NOT NULL,
    diff_type         VARCHAR(48) NOT NULL,
    severity          VARCHAR(16) NOT NULL,
    campaign_id       BIGINT NULL,
    sku_id            VARCHAR(64) NULL,
    order_id          BIGINT NOT NULL DEFAULT 0,
    payment_id        VARCHAR(64) NOT NULL DEFAULT '',
    expected_detail   VARCHAR(512) NULL,
    actual_detail     VARCHAR(512) NULL,
    resolution_status VARCHAR(24) NOT NULL DEFAULT 'OPEN',
    resolved_at       DATETIME(3) NULL,
    created_at        DATETIME(3) NOT NULL,
    PRIMARY KEY (diff_id),
    UNIQUE KEY uk_diff_dedup (domain, diff_type, order_id, payment_id),
    KEY idx_diff_open (resolution_status, severity),
    KEY idx_diff_campaign (campaign_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
