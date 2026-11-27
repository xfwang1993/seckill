# seckill

基于 Java 21 LTS、Spring Boot 4.1.3 和 Maven 的秒杀项目。

## 开发环境

- Eclipse Temurin JDK 21.0.13.1+2
- Apache Maven 3.9.16

```sh
mvn clean verify
mvn spring-boot:run
```

默认监听 8080 端口，使用 `/actuator/health` 检查应用状态。也可以运行打包后的 JAR。

```sh
java -jar target/seckill-0.0.1-SNAPSHOT.jar
```

## 中间件依赖

默认构建可以在没有外部服务的环境中启动。使用 `mvn -Pintegrations clean verify` 验证包含中间件依赖的构建。该 Maven profile 引入 MySQL、Druid、MyBatis-Plus、Flyway、Redis、Redisson、gRPC、Protobuf、Nacos、Resilience4j、RocketMQ 和 ShedLock。使用这些依赖运行服务时，需要按实际环境配置数据源和对应的客户端连接。

Spring Boot BOM 管理 Spring Framework、Spring MVC、Spring Scheduler、Spring Data Redis、Jakarta Validation 及清单中版本一致的依赖。各中间件客户端的接入和配置随具体用例落地。
