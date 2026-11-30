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

默认构建使用进程内适配器，重启会清空活动、库存和订单。在有 Docker 的环境运行 `mvn -Pintegrations clean verify`，可执行 MySQL、Redis 和 RocketMQ 集成测试及 20 轮并发回归。连接外部中间件运行服务时，使用该构建产出的 JAR，设置连接参数并激活 Spring 的 `integrations` profile。完整配置和验收步骤见[启动与验证指南](specs/001-seckill/quickstart.md)。

## 开发规范

[代码实现规范](docs/implementation-standards.md)覆盖接口设计、RPC、日志、异常和业务指标。
