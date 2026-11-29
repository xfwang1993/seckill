package com.xfwang1993.seckill.infrastructure.standalone;

import com.xfwang1993.seckill.application.port.TransactionTemplatePort;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/** Local relational transactions serialize access to in-memory repositories and undo only touched keys. */
public final class StandaloneTransactionAdapter implements TransactionTemplatePort {
    // The standalone service runs one logical database in-process. Remote/Redis simulations do not use this lock.
    private static final ReentrantLock DATABASE = new ReentrantLock();
    private static final ThreadLocal<Transaction> CURRENT = new ThreadLocal<>();

    private static final class Transaction {
        final ArrayDeque<Runnable> undo = new ArrayDeque<>();
        final List<Runnable> afterCommit = new ArrayList<>();
        boolean rollbackOnly;
    }

    static <T> T locked(Supplier<T> work) {
        DATABASE.lock();
        try {
            return work.get();
        } finally {
            DATABASE.unlock();
        }
    }

    static void locked(Runnable work) {
        locked(() -> {
            work.run();
            return null;
        });
    }

    /** Called under the database lock. Relational tables contain immutable values and never store null. */
    static <K, V> void put(Map<K, V> table, K key, V value) {
        V previous = table.put(key, value);
        Transaction tx = CURRENT.get();
        if (tx != null) {
            tx.undo.push(() -> {
                if (previous == null) {
                    table.remove(key);
                } else {
                    table.put(key, previous);
                }
            });
        }
    }

    static <K, V> boolean insert(Map<K, V> table, K key, V value) {
        if (table.containsKey(key)) {
            return false;
        }
        put(table, key, value);
        return true;
    }

    static <K, V> void remove(Map<K, V> table, K key, V expected) {
        if (table.remove(key, expected)) {
            Transaction tx = CURRENT.get();
            if (tx != null) {
                tx.undo.push(() -> table.put(key, expected));
            }
        }
    }

    @Override
    public <T> T executeInTransaction(Supplier<T> action) {
        Transaction existing = CURRENT.get();
        if (existing != null) {
            try {
                return action.get();
            } catch (RuntimeException | Error failure) {
                existing.rollbackOnly = true;
                throw failure;
            }
        }

        Transaction transaction = new Transaction();
        T result = locked(() -> {
            CURRENT.set(transaction);
            try {
                T value = action.get();
                if (transaction.rollbackOnly) {
                    throw new IllegalStateException("Standalone transaction marked rollback-only");
                }
                return value;
            } catch (RuntimeException | Error failure) {
                transaction.undo.forEach(Runnable::run);
                throw failure;
            } finally {
                CURRENT.remove();
            }
        });
        // Publish outside the lock, after commit, so a callback can start an independent transaction.
        transaction.afterCommit.forEach(Runnable::run);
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
        Transaction tx = CURRENT.get();
        if (tx == null) {
            callback.run();
        } else {
            tx.afterCommit.add(callback);
        }
    }
}
