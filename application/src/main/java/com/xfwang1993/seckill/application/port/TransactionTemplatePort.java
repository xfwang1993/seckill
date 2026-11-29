package com.xfwang1993.seckill.application.port;

import java.util.function.Supplier;

/**
 * Transaction boundary port allowing {@code application} use cases to separate local ACID commits
 * from out-of-transaction RPCs and register post-commit hooks without importing Spring.
 */
public interface TransactionTemplatePort {

    <T> T executeInTransaction(Supplier<T> action);

    void executeInTransactionWithoutResult(Runnable action);

    void registerAfterCommit(Runnable callback);
}
