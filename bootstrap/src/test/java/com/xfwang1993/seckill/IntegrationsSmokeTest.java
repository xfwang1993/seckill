package com.xfwang1993.seckill;

import com.alibaba.druid.pool.DruidDataSource;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.AuthServiceGrpc;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.CreatePaymentRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.CreatePaymentResponse;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.PaymentServiceGrpc;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.VerifyCookieRequest;
import com.xfwang1993.seckill.infrastructure.rpc.proto.v1.VerifyCookieResponse;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.test.annotation.DirtiesContext;
import tools.jackson.databind.json.JsonMapper;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.utility.MountableFile;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "seckill.node-id=9", "seckill.ops.auth-token=ops-smoke", "seckill.nacos.enabled=false",
        "seckill.ticket.hmac-secret=smoke-ticket-signing-secret-of-at-least-32-bytes",
        "seckill.payment-callback.hmac-secret=smoke-payment-signing-secret-of-at-least-32-bytes",
        "seckill.rocketmq.send-timeout-millis=3000", "spring.datasource.druid.initial-size=1",
        "spring.datasource.druid.min-idle=1", "management.server.port=0"
})
@ActiveProfiles({"integrations", "single-redis"})
class IntegrationsSmokeTest {
    @Container
    static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.0.44")
            .withUrlParam("connectionTimeZone", "UTC").withUrlParam("forceConnectionTimeZoneToSession", "true");
    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379);
    @Container
    static final GenericContainer<?> BROKER = new GenericContainer<>("apache/rocketmq:5.3.3")
            .withExposedPorts(8081)
            .withCopyFileToContainer(MountableFile.forClasspathResource("rocketmq-smoke.sh"), "/tmp/smoke.sh")
            .withCommand("bash", "/tmp/smoke.sh")
            .waitingFor(new WaitAllStrategy()
                    .withStrategy(Wait.forLogMessage(".*Seckill smoke topics and gRPC proxy ready.*", 1))
                    .withStrategy(Wait.forListeningPorts(8081)))
            .withStartupTimeout(Duration.ofMinutes(3));

    // The broker, Redis, MySQL and application adapters are real; only the external platform RPCs are fixtures.
    static final Server OUTBOUND = startPlatformStubs();

    private static Server startPlatformStubs() {
        try {
            return ServerBuilder.forPort(0).addService(new AuthServiceGrpc.AuthServiceImplBase() {
                @Override
                public void verifyCookie(VerifyCookieRequest request, StreamObserver<VerifyCookieResponse> observer) {
                    observer.onNext(VerifyCookieResponse.newBuilder().setValid(request.getCookieHeader().equals("uid=buyer"))
                            .setUserId("buyer").build());
                    observer.onCompleted();
                }
            }).addService(new PaymentServiceGrpc.PaymentServiceImplBase() {
                @Override
                public void createPayment(CreatePaymentRequest request, StreamObserver<CreatePaymentResponse> observer) {
                    observer.onNext(CreatePaymentResponse.newBuilder().setPaymentId("smoke-" + request.getIdempotencyKey())
                            .setCreatedAtEpochMs(System.currentTimeMillis()).build());
                    observer.onCompleted();
                }
            }).build().start();
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    @AfterAll
    static void stopPlatformStubs() {
        OUTBOUND.shutdownNow();
    }

    @DynamicPropertySource
    static void middlewareEndpoints(DynamicPropertyRegistry properties) {
        properties.add("seckill.grpc.auth.target", () -> "127.0.0.1:" + OUTBOUND.getPort());
        properties.add("seckill.grpc.auth.deadline-millis", () -> 2000);
        properties.add("seckill.grpc.payment.target", () -> "127.0.0.1:" + OUTBOUND.getPort());
        properties.add("spring.datasource.url", MYSQL::getJdbcUrl);
        properties.add("spring.datasource.username", MYSQL::getUsername);
        properties.add("spring.datasource.password", MYSQL::getPassword);
        properties.add("spring.data.redis.host", REDIS::getHost);
        properties.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        properties.add("seckill.rocketmq.endpoints", IntegrationsSmokeTest::brokerEndpoint);
    }

    private static String brokerEndpoint() {
        // Local Docker port forwarding listens on IPv4 on macOS. Keep remote Docker hosts usable.
        String host = BROKER.getHost();
        if ("localhost".equalsIgnoreCase(host)) {
            host = "127.0.0.1";
        }
        if (host.contains(":") && !host.startsWith("[")) {
            host = "[" + host + "]";
        }
        return host + ":" + BROKER.getMappedPort(8081);
    }

    @LocalServerPort
    int port;

    @LocalManagementPort
    int managementPort;

    @Test
    void productionAdaptersStartAndExposeHealthAndMetrics(@Autowired DruidDataSource pool, @Autowired JdbcTemplate jdbc,
                                                           @Autowired ThreadPoolTaskScheduler scheduler) throws Exception {
        assertThat(managementPort).isNotEqualTo(port);
        SeckillApplicationSmokeTest.assertHealthy(managementPort);
        assertThat(pool.getMaxActive()).isEqualTo(48);
        assertThat(scheduler.getScheduledThreadPoolExecutor().getCorePoolSize()).isEqualTo(10);
        assertThat(jdbc.queryForObject("SELECT @@transaction_isolation", String.class)).isEqualTo("READ-COMMITTED");
    }

    @Test
    void shutdownStopsSchedulingAndDrainsWorkBeforeStoppingPhaseZeroDependencies() throws Exception {
        var dependencyRunning = new AtomicBoolean();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean("taskScheduler", ThreadPoolTaskScheduler.class,
                    () -> new IntegrationsWiringConfiguration.ScheduledJobs().taskScheduler());
            context.registerBean("dependency", SmartLifecycle.class, () -> new SmartLifecycle() {
                public int getPhase() { return 0; }
                public void start() { dependencyRunning.set(true); }
                public void stop() { dependencyRunning.set(false); }
                public boolean isRunning() { return dependencyRunning.get(); }
            });
            context.refresh();
            var scheduler = context.getBean(ThreadPoolTaskScheduler.class);
            var inFlight = scheduler.submit(() -> {
                started.countDown();
                release.await();
                return dependencyRunning.get();
            });
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            var closing = CompletableFuture.runAsync(context::close);
            try {
                await().atMost(Duration.ofSeconds(5)).until(() -> scheduler.getScheduledThreadPoolExecutor().isShutdown());
                assertThat(dependencyRunning.get()).isTrue();
            } finally {
                release.countDown();
            }
            assertThat(inFlight.get(5, TimeUnit.SECONDS)).isTrue();
            closing.get(5, TimeUnit.SECONDS);
            assertThat(dependencyRunning.get()).isFalse();
        }
    }

    @Test
    void purchaseCrossesHttpRedisBrokerMysqlAndPayment(@Autowired JdbcTemplate jdbc, @Autowired JsonMapper json)
            throws Exception {
        jdbc.update("""
                INSERT INTO seckill_campaign (campaign_id,name,start_time,end_time,created_at,updated_at)
                VALUES (41,'smoke',UTC_TIMESTAMP() - INTERVAL 1 MINUTE,UTC_TIMESTAMP() + INTERVAL 1 HOUR,
                        UTC_TIMESTAMP(),UTC_TIMESTAMP())
                """);
        jdbc.update("""
                INSERT INTO seckill_campaign_sku (campaign_id,sku_id,activity_price,total_stock,remaining_stock)
                VALUES (41,'sku',8.50,1,1)
                """);
        String url = "http://127.0.0.1:" + port + "/api/v1";
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest submit = HttpRequest.newBuilder(URI.create(url + "/campaigns/41/purchases"))
                    .header("Content-Type", "application/json").header("Cookie", "uid=buyer")
                    .POST(HttpRequest.BodyPublishers.ofString("{\"skuId\":\"sku\"}")).build();
            var receipt = client.send(submit, HttpResponse.BodyHandlers.ofString());
            assertThat(receipt.statusCode()).as(receipt.body()).isEqualTo(202);
            String ticket = json.readTree(receipt.body()).get("ticketId").asString();
            HttpRequest query = HttpRequest.newBuilder(URI.create(url + "/purchase-tickets/" + ticket))
                    .header("Cookie", "uid=buyer").GET().build();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                var result = client.send(query, HttpResponse.BodyHandlers.ofString());
                assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
                var body = json.readTree(result.body());
                assertThat(body.path("status").asString()).as(result.body()).isEqualTo("SUCCEEDED");
                assertThat(body.path("paymentId").asString()).startsWith("smoke-");
            });
            assertThat(jdbc.queryForObject("SELECT remaining_stock FROM seckill_campaign_sku WHERE campaign_id=41",
                    Integer.class)).isZero();
        }
    }
}
