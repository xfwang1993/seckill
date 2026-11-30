package com.xfwang1993.seckill.integrations;

import com.xfwang1993.seckill.application.port.PurchaseMetricsPort;
import com.xfwang1993.seckill.application.purchase.ProcessOrderCreationUseCase;
import com.xfwang1993.seckill.domain.audit.AuditEventRepository;
import com.xfwang1993.seckill.infrastructure.mq.AuditEventBatchConsumer;
import com.xfwang1993.seckill.infrastructure.mq.ChannelDeductConsumer;
import com.xfwang1993.seckill.infrastructure.mq.OrderCreateConsumer;
import com.xfwang1993.seckill.infrastructure.mq.PaymentCreateConsumer;
import com.xfwang1993.seckill.infrastructure.mq.RedisSyncConsumer;
import com.xfwang1993.seckill.infrastructure.mq.RocketMqPurchaseQueueAdapter;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.MessageListener;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.apache.rocketmq.client.apis.consumer.SimpleConsumer;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.concurrent.ExecutorConfigurationSupport;

import java.io.Closeable;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Configuration(proxyBeanMethods = false)
@Profile("integrations")
@EnableConfigurationProperties(RocketMqConfiguration.Settings.class)
@Import({AuditEventBatchConsumer.class, ChannelDeductConsumer.class,
        PaymentCreateConsumer.class, RedisSyncConsumer.class})
class RocketMqConfiguration {
    @ConfigurationProperties("seckill.rocketmq")
    record Settings(String endpoints, int sendTimeoutMillis, int maxAttempts, boolean tls, String orderCreateTopic,
                    String paymentCreateTopic, String channelDeductTopic, String redisSyncTopic, String auditEventTopic) {}

    private final Settings settings;
    private final ClientConfiguration client;
    private final ClientServiceProvider provider = ClientServiceProvider.loadService();

    RocketMqConfiguration(Settings settings) {
        this.settings = settings;
        this.client = ClientConfiguration.newBuilder().setEndpoints(settings.endpoints())
                .enableSsl(settings.tls()).setRequestTimeout(Duration.ofMillis(settings.sendTimeoutMillis())).build();
    }

    @Bean(destroyMethod = "close")
    Producer rocketProducer() throws ClientException {
        return provider.newProducerBuilder().setClientConfiguration(client).setMaxAttempts(settings.maxAttempts())
                .setTopics(settings.orderCreateTopic(), settings.paymentCreateTopic(), settings.channelDeductTopic(),
                        settings.redisSyncTopic(), settings.auditEventTopic()).build();
    }

    @Bean
    OrderCreateConsumer orderCreateConsumer(ProcessOrderCreationUseCase useCase, PurchaseMetricsPort metricsPort) {
        return new OrderCreateConsumer(useCase, metricsPort);
    }

    @Bean
    RocketMqPurchaseQueueAdapter purchaseQueue(Producer producer, Clock clock, AuditEventRepository audit) {
        return new RocketMqPurchaseQueueAdapter(provider, producer, clock, settings.orderCreateTopic(),
                settings.paymentCreateTopic(), settings.channelDeductTopic(), settings.redisSyncTopic(), settings.auditEventTopic(), audit);
    }

    @Bean(destroyMethod = "close")
    Subscriptions subscriptions(OrderCreateConsumer order, ChannelDeductConsumer deduct, PaymentCreateConsumer payment,
                                RedisSyncConsumer sync, AuditEventBatchConsumer audit, PurchaseBackpressure pressure,
                                @Value("${spring.lifecycle.timeout-per-shutdown-phase}") Duration drainTimeout) {
        return new Subscriptions(drainTimeout, clients -> {
            clients.add(subscribe(settings.orderCreateTopic(), message -> {
                pressure.observeOrderDelivery(message.getBornTimestamp());
                return order.consume(message);
            }, 16));
            clients.add(subscribe(settings.paymentCreateTopic(), payment, 8));
            clients.add(subscribe(settings.channelDeductTopic(), deduct, 8));
            clients.add(subscribe(settings.redisSyncTopic(), sync, 4));
            // T119: Use RocketMQ 5.x SimpleConsumer for true 500-row batch persistence with ack-after-commit.
            clients.add(openAuditBatchPoller(settings.auditEventTopic(), audit));
        });
    }

    @FunctionalInterface
    private interface OpenSubscriptions {
        void open(List<Closeable> clients) throws ClientException;
    }

    /** Drain after the scheduler phase and before phase-zero Redis and database destruction. */
    static final class Subscriptions implements SmartLifecycle, AutoCloseable {
        private static final Logger log = LoggerFactory.getLogger(Subscriptions.class);
        private final List<Closeable> clients = new ArrayList<>();
        private final Duration timeout;
        private final OpenSubscriptions opener;
        private volatile boolean running;

        Subscriptions(Duration timeout, OpenSubscriptions opener) {
            this.timeout = timeout;
            this.opener = opener;
        }

        @Override
        public int getPhase() {
            return ExecutorConfigurationSupport.DEFAULT_PHASE - 1;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public synchronized void start() {
            if (running) {
                return;
            }
            try {
                opener.open(clients);
                running = true;
            } catch (ClientException | RuntimeException ex) {
                close();
                throw new IllegalStateException("Failed to open RocketMQ subscriptions", ex);
            }
        }

        @Override
        public void stop() {
            close();
        }

        @Override
        public synchronized void close() {
            if (clients.isEmpty()) {
                return;
            }
            running = false;
            CountDownLatch drained = new CountDownLatch(clients.size());
            for (Closeable client : clients) {
                Thread.ofVirtual().name("seckill-mq-drain").start(() -> {
                    try {
                        client.close();
                    } catch (IOException | RuntimeException ex) {
                        log.warn("event=mq_subscription_close_failed", ex);
                    } finally {
                        drained.countDown();
                    }
                });
            }
            clients.clear();
            try {
                if (!drained.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    log.warn("event=mq_subscription_drain_timeout pending={}", drained.getCount());
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private PushConsumer subscribe(String topic, MessageListener listener, int threads) throws ClientException {
        return provider.newPushConsumerBuilder().setClientConfiguration(client).setConsumerGroup("cg-" + topic)
                .setSubscriptionExpressions(Map.of(topic, FilterExpression.SUB_ALL)).setConsumptionThreadCount(threads)
                .setMessageListener(listener).build();
    }

    private Closeable openAuditBatchPoller(String topic, AuditEventBatchConsumer consumerLogic) throws ClientException {
        SimpleConsumer simpleConsumer = provider.newSimpleConsumerBuilder()
                .setClientConfiguration(client)
                .setConsumerGroup("cg-" + topic)
                .setAwaitDuration(Duration.ofMillis(200))
                .setSubscriptionExpressions(Map.of(topic, FilterExpression.SUB_ALL))
                .build();
        AtomicBoolean active = new AtomicBoolean(true);
        Logger log = LoggerFactory.getLogger(AuditEventBatchConsumer.class);
        Thread worker = Thread.ofPlatform().daemon().name("seckill-audit-batch-consumer").start(() -> {
            while (active.get() && !Thread.currentThread().isInterrupted()) {
                try {
                    consumerLogic.pollAndPersistBatch(simpleConsumer);
                } catch (ClientException | RuntimeException ex) {
                    if (active.get()) {
                        log.warn("event=audit_batch_poll_failed", ex);
                        try {
                            Thread.sleep(200);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                }
            }
        });
        return () -> {
            active.set(false);
            worker.interrupt();
            try {
                worker.join(3000L);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            simpleConsumer.close();
        };
    }
}
