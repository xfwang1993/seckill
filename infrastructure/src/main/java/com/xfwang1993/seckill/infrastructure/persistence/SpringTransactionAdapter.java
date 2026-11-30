package com.xfwang1993.seckill.infrastructure.persistence;

import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Spring {@link TransactionTemplate} adapter implementing {@link TransactionTemplatePort}
 * with {@code afterCommit} hook propagation (T016).
 */
public final class SpringTransactionAdapter implements TransactionTemplatePort {

    private final TransactionTemplate transactionTemplate;

    private final TransactionTemplate outsideCommittedTransaction;
    private final ThreadLocal<List<Runnable>> afterCleanup = new ThreadLocal<>();

    public SpringTransactionAdapter(TransactionTemplate transactionTemplate) {
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate);
        this.outsideCommittedTransaction = new TransactionTemplate(transactionTemplate.getTransactionManager());
        this.outsideCommittedTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_NOT_SUPPORTED);
    }

    @Override
    public <T> T executeInTransaction(Supplier<T> action) {
        if (afterCleanup.get() != null || TransactionSynchronizationManager.isActualTransactionActive()) {
            return transactionTemplate.execute(status -> action.get());
        }
        List<Runnable> committed = new ArrayList<>();
        afterCleanup.set(committed);
        T result;
        try {
            result = transactionTemplate.execute(status -> action.get());
        } finally {
            afterCleanup.remove();
        }
        // Connections have returned to the pool before post-commit RPCs and follow-up DB writes.
        committed.forEach(Runnable::run);
        return result;
    }

    @Override
    public void executeInTransactionWithoutResult(Runnable action) {
        executeInTransaction(() -> {
            action.run();
            return null;
        });
    }

    @Override
    public void registerAfterCommit(Runnable callback) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            List<Runnable> committed = afterCleanup.get();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    if (committed != null) {
                        committed.add(callback);
                    } else {
                        outsideCommittedTransaction.executeWithoutResult(ignored -> callback.run());
                    }
                }
            });
        } else {
            callback.run();
        }
    }
}
