-- External DBA provisioning script for optional JDBC ShedLock mode (T135).
-- Run this with a privileged migration account BEFORE setting seckill.scheduler.shedlock-provider=jdbc.
-- The runtime application datasource NEVER executes DDL on startup.

CREATE TABLE IF NOT EXISTS shedlock (
    name       VARCHAR(64)  NOT NULL,
    lock_until TIMESTAMP(3) NOT NULL,
    locked_at  TIMESTAMP(3) NOT NULL,
    locked_by  VARCHAR(255) NOT NULL,
    PRIMARY KEY (name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
