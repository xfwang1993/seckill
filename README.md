# seckill

基于 Java 21 LTS、Spring Boot 4.1.3 和 Maven 的秒杀项目。

## 开发环境

- Eclipse Temurin JDK 21.0.13.1+2
- Apache Maven 3.9.16

```sh
mvn clean verify
java -jar bootstrap/target/seckill-bootstrap-0.0.1-SNAPSHOT.jar
```

默认监听 8080 端口，使用 `/actuator/health` 检查应用状态。

## Maven 模块

| 模块 | 职责 |
| --- | --- |
| `api` | HTTP 入站适配、请求校验、请求和响应转换 |
| `application` | 用例编排、用例输入和输出、用例所需的出站接口 |
| `domain` | 聚合、值对象和业务规则，使用普通 Java |
| `infrastructure` | 实现出站接口，接入数据库、缓存和消息系统 |
| `bootstrap` | Spring Boot 入口、依赖注入与可执行 JAR 打包 |

直接 Maven 依赖方向如下。

```text
bootstrap ──→ api ──────────────→ application ──→ domain
          └─→ infrastructure ──→ application
```

例如，抢购用例在 `application` 中声明配额预占接口，`infrastructure` 提供实现，`bootstrap` 注入实现。聚合专属的仓储接口可放在 `domain`。活动和抢购在各层内部按业务分包。

## 中间件依赖

默认构建可以在没有外部服务的环境中启动。使用 `mvn -Pintegrations clean verify` 验证包含中间件依赖的构建。`infrastructure` 的该 Maven profile 引入 MySQL、Druid、MyBatis-Plus、Flyway、Redis、Redisson、gRPC、Protobuf、Nacos、Resilience4j、RocketMQ 和 ShedLock。使用这些依赖运行服务时，需要按实际环境配置数据源和对应的客户端连接。

Spring Boot BOM 管理 Spring Framework、Spring MVC、Spring Scheduler、Spring Data Redis、Jakarta Validation 及清单中版本一致的依赖。各中间件客户端的接入和配置随具体用例落地。

## 开发规范

[代码实现规范](docs/implementation-standards.md)覆盖接口设计、RPC、日志、异常和业务指标。
