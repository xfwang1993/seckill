package com.xfwang1993.seckill.infrastructure;

import com.alibaba.druid.pool.DruidDataSource;
import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.spring.MybatisSqlSessionFactoryBean;
import com.xfwang1993.seckill.application.campaign.QueryCampaignInventoryUseCase;
import com.xfwang1993.seckill.application.order.CancelOrderUseCase;
import com.xfwang1993.seckill.application.order.DeductChannelInventoryUseCase;
import com.xfwang1993.seckill.application.order.ExecuteRefundUseCase;
import com.xfwang1993.seckill.application.order.GetOrCreatePaymentUseCase;
import com.xfwang1993.seckill.application.order.HandlePaymentNotificationUseCase;
import com.xfwang1993.seckill.application.order.VerifyTimeoutOrdersUseCase;
import com.xfwang1993.seckill.application.port.PurchaseQueuePort;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.application.purchase.QueryPurchaseResultUseCase;
import com.xfwang1993.seckill.application.purchase.SubmitPurchaseUseCase;
import com.xfwang1993.seckill.application.reconciliation.CompensateOrderAsyncUseCase;
import com.xfwang1993.seckill.domain.campaign.Campaign;
import com.xfwang1993.seckill.domain.order.SeckillOrder;
import com.xfwang1993.seckill.domain.purchase.SignedTicketCodec;
import com.xfwang1993.seckill.domain.shared.TsidGenerator;
import com.xfwang1993.seckill.infrastructure.cache.CaffeineLocalCacheAdapter;
import com.xfwang1993.seckill.infrastructure.cache.RedisQuotaReservationAdapter;
import com.xfwang1993.seckill.infrastructure.cache.RedisTicketCacheAdapter;
import com.xfwang1993.seckill.infrastructure.cache.RedisUserRateLimitAdapter;
import com.xfwang1993.seckill.infrastructure.observability.MicrometerPurchaseMetricsAdapter;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisAuditEventRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisCampaignRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisReconciliationRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisRefundRecordRepository;
import com.xfwang1993.seckill.infrastructure.persistence.MybatisSeckillOrderRepository;
import com.xfwang1993.seckill.infrastructure.persistence.SpringTransactionAdapter;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.AuxiliaryTableMapper;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.CampaignMapper;
import com.xfwang1993.seckill.infrastructure.persistence.mapper.SeckillOrderMapper;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneInventoryAdapter;
import com.xfwang1993.seckill.infrastructure.standalone.StandaloneOrderAndQuotaAdapter;
import com.xfwang1993.seckill.infrastructure.standalone.StandalonePaymentAdapter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.mysql.MySQLContainer;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;

import static org.junit.jupiter.api.Assertions.*;

/** Real mapper, transaction manager and Lua adapters. External RPCs and broker delivery are controllable. */
public abstract class MiddlewareFixtureIT {
    protected static final String SKU = "shared-sku";
    protected static final int RACE_ROUNDS = 100;
    protected final TestClock clock = new TestClock();
    protected final TsidGenerator ids = new TsidGenerator(1, clock);
    protected final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    protected final StandalonePaymentAdapter payment = new StandalonePaymentAdapter(clock);
    protected final StandaloneInventoryAdapter inventory = new StandaloneInventoryAdapter();
    protected final BlockingQueue<PurchaseQueuePort.OrderCreateMessage> messages = new LinkedBlockingQueue<>();
    protected final Queue<Long> deductions = new ConcurrentLinkedQueue<>();
    protected final SignedTicketCodec ticketCodec = new SignedTicketCodec("integration-test-secret");
    protected final MybatisCampaignRepository campaigns = new MybatisCampaignRepository(Store.sql.getMapper(CampaignMapper.class), clock);
    protected final MybatisSeckillOrderRepository orders = new MybatisSeckillOrderRepository(Store.sql.getMapper(SeckillOrderMapper.class));
    protected final MybatisAuditEventRepository audits = new MybatisAuditEventRepository(Store.sql.getMapper(AuxiliaryTableMapper.class));
    protected final MicrometerPurchaseMetricsAdapter metrics = new MicrometerPurchaseMetricsAdapter(registry, audits, ids);
    protected final MybatisRefundRecordRepository refunds = new MybatisRefundRecordRepository(Store.sql.getMapper(AuxiliaryTableMapper.class));
    protected final MybatisReconciliationRepository diffs = new MybatisReconciliationRepository(Store.sql.getMapper(AuxiliaryTableMapper.class));
    protected final StringRedisTemplate redis = Store.redis;
    protected final RedisQuotaReservationAdapter quota = new RedisQuotaReservationAdapter(redis);
    protected final RedisTicketCacheAdapter tickets = new RedisTicketCacheAdapter(redis);
    protected final RedisUserRateLimitAdapter limiter = new RedisUserRateLimitAdapter(redis);
    protected final JdbcTemplate jdbc = new JdbcTemplate(Store.data);
    protected final TransactionTemplate transactions = new TransactionTemplate(new DataSourceTransactionManager(Store.data));
    protected final SpringTransactionAdapter tx = new SpringTransactionAdapter(transactions);
    protected final CaffeineLocalCacheAdapter cache = new CaffeineLocalCacheAdapter();
    protected final StandaloneOrderAndQuotaAdapter events = new StandaloneOrderAndQuotaAdapter(clock, audits);
    protected final ProcessOrderCreationUseCase create = new ProcessOrderCreationUseCase(campaigns, orders, audits,
            payment, quota, limiter, tickets, events, tx, metrics, ids, clock);
    protected final SubmitPurchaseUseCase submit = new SubmitPurchaseUseCase(campaigns, orders, audits, cache, limiter, quota,
            tickets, messages::add, tx, metrics, ticketCodec, ids, clock);
    protected final QueryPurchaseResultUseCase queryTicket = new QueryPurchaseResultUseCase(ticketCodec, tickets, orders, audits, clock);
    protected final QueryCampaignInventoryUseCase queryInventory = new QueryCampaignInventoryUseCase(campaigns);
    protected final CancelOrderUseCase cancel = new CancelOrderUseCase(orders, campaigns, audits, quota, limiter,
            cache, events, tx, ids, clock);
    protected final ExecuteRefundUseCase refund = new ExecuteRefundUseCase(refunds, orders, audits, payment, events, tx, metrics, ids, clock);
    protected final HandlePaymentNotificationUseCase callback = new HandlePaymentNotificationUseCase(orders, campaigns, audits,
            cancel, refund, limiter, tickets, events, tx, metrics, ids, clock);
    protected final DeductChannelInventoryUseCase deduct = new DeductChannelInventoryUseCase(orders, campaigns, audits, inventory,
            events, tx, metrics, ids, clock);
    protected final VerifyTimeoutOrdersUseCase timeout = new VerifyTimeoutOrdersUseCase(orders, payment, callback, cancel, metrics, clock);
    protected final GetOrCreatePaymentUseCase getPayment = new GetOrCreatePaymentUseCase(orders, payment, tickets, limiter, tx, clock);
    protected final CompensateOrderAsyncUseCase compensate = new CompensateOrderAsyncUseCase(orders, events, getPayment, deduct, cancel, metrics, clock);

    @BeforeEach
    protected void resetStore() {
        for (String table : List.of("seckill_order", "seckill_campaign", "seckill_campaign_sku", "seckill_refund_record",
                "seckill_reconciliation_diff", "seckill_audit_event")) {
            jdbc.execute("TRUNCATE TABLE " + table);
        }
        try (var connection = redis.getConnectionFactory().getConnection()) {
            connection.serverCommands().flushDb();
        }
        events.setChannelDeductHandler(deductions::add);
    }

    protected long campaign(int stock) {
        long id = ids.nextId();
        Instant now = clock.instant();
        Campaign campaign = Campaign.createNew(id, "Concurrent sale", now.minusSeconds(1), now.plusSeconds(3600),
                List.of(new Campaign.SkuSpec(SKU, "10.00", stock)), now.minusSeconds(600));
        tx.executeInTransactionWithoutResult(() -> campaigns.saveNew(campaign));
        quota.warmupStock(id, SKU, stock, Duration.ofDays(2));
        return id;
    }

    protected SubmitPurchaseUseCase.Result purchase(long campaignId, String user) {
        return submit.execute(new SubmitPurchaseUseCase.Command(user, campaignId, SKU, "test-trace"));
    }

    protected SeckillOrder place(long campaignId, String user) {
        var result = purchase(campaignId, user);
        assertFalse(result.duplicate());
        return create.execute(messages.remove()).orElseThrow();
    }

    protected void paid(SeckillOrder order) {
        callback.execute(new HandlePaymentNotificationUseCase.Command(order.paymentId(), order.orderId(),
                HandlePaymentNotificationUseCase.EventType.PAID, BigDecimal.TEN, clock.instant()));
    }

    protected static void concurrent(int count, IntConsumer work) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(count);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                int index = i;
                futures.add(executor.submit(() -> { start.await(); work.accept(index); return null; }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get(3, TimeUnit.MINUTES);
            }
        }
    }

    protected static final class TestClock extends Clock {
        private volatile Instant now = Instant.parse("2026-11-29T12:00:00Z");
        public void advance(Duration duration) { now = now.plus(duration); }
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
        public Instant instant() { return now; }
    }

    // Shared only within this test JVM. Ryuk removes both private containers when the suite exits.
    private static final class Store {
        static final MySQLContainer mysql = new MySQLContainer("mysql:8.0.44")
                .withUsername("root").withCommand("--transaction-isolation=READ-COMMITTED", "--performance-schema=ON");
        static final GenericContainer<?> cacheServer = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379);
        static final DruidDataSource data = new DruidDataSource();
        static final SqlSessionTemplate sql;
        static final StringRedisTemplate redis;
        static {
            try {
                CompletableFuture.allOf(CompletableFuture.runAsync(mysql::start),
                        CompletableFuture.runAsync(cacheServer::start)).join();
                data.setUrl(mysql.getJdbcUrl());
                data.setUsername(mysql.getUsername());
                data.setPassword(mysql.getPassword());
                data.setMaxActive(24);
                Flyway.configure().dataSource(data).load().migrate();
                MybatisConfiguration configuration = new MybatisConfiguration();
                configuration.addMapper(CampaignMapper.class);
                configuration.addMapper(SeckillOrderMapper.class);
                configuration.addMapper(AuxiliaryTableMapper.class);
                MybatisSqlSessionFactoryBean factory = new MybatisSqlSessionFactoryBean();
                factory.setDataSource(data);
                factory.setConfiguration(configuration);
                sql = new SqlSessionTemplate(Objects.requireNonNull(factory.getObject()));
                var connections = new LettuceConnectionFactory(cacheServer.getHost(), cacheServer.getMappedPort(6379));
                connections.afterPropertiesSet();
                redis = new StringRedisTemplate(connections);
            } catch (Exception ex) {
                throw new ExceptionInInitializerError(ex);
            }
        }
    }
}
