package com.xfwang1993.seckill.application.support;

import com.xfwang1993.seckill.application.port.TransactionTemplatePort;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.shared.BusinessErrorCode;
import com.xfwang1993.seckill.domain.shared.DomainException;
import com.xfwang1993.seckill.domain.shared.Money;
import org.junit.jupiter.api.function.Executable;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

public final class Fixtures {
    public static final Instant NOW = Instant.parse("2026-11-29T03:00:00Z");
    public static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    public static final Campaign.SkuSpec SKU = new Campaign.SkuSpec("book", "9.80", 2);

    public static Campaign campaign(long id, Instant start, Instant end) {
        return Campaign.createNew(id, "books", start, end, List.of(SKU), start.minusSeconds(1200));
    }

    public static SeckillOrder pending() {
        return SeckillOrder.createPending(33L, 44L, "buyer", 7L, "book", Money.parse("9.80", "price"), NOW);
    }

    public static DomainException assertError(BusinessErrorCode code, Executable action) {
        DomainException error = assertThrows(DomainException.class, action);
        assertEquals(code, error.errorCode());
        return error;
    }

    public static final class Transactions implements TransactionTemplatePort {
        private final List<Runnable> afterCommit = new ArrayList<>();
        public boolean active;

        @Override public <T> T executeInTransaction(Supplier<T> action) {
            active = true;
            T value;
            try {
                value = action.get();
            } catch (RuntimeException | Error ex) {
                afterCommit.clear();
                throw ex;
            } finally {
                active = false;
            }
            var callbacks = List.copyOf(afterCommit);
            afterCommit.clear();
            callbacks.forEach(Runnable::run);
            return value;
        }

        @Override public void executeInTransactionWithoutResult(Runnable action) {
            executeInTransaction(() -> {
                action.run();
                return null;
            });
        }

        @Override public void registerAfterCommit(Runnable action) {
            if (!active) throw new IllegalStateException("no active transaction");
            afterCommit.add(action);
        }
    }

    private Fixtures() {}
}
