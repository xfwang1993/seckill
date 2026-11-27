# 代码实现规范

适用于 seckill 的 HTTP 接口、Java 用例与端口、gRPC 调用及可观测性。以抢购请求为例，HTTP 适配器调用应用用例，用例执行领域规则并通过出站端口调用依赖，基础设施适配器负责协议转换。

## 1. 定义接口

- HTTP 入口在 `api`，用资源路径和 HTTP 方法表达语义，例如 `POST /api/v1/campaigns/{campaignId}/purchases`。使用独立的请求和响应 DTO，入口用 Jakarta Validation 校验必填、长度和范围，领域规则由 `domain` 校验。异步受理且尚未完成时使用 `202 Accepted`，并提供查询结果所需的标识。
- 每个用例以动作命名，例如 `SubmitPurchase`。用显式的命令和结果表达输入输出。新建 Java 接口用于跨层契约或可替换实现，模块内的单一实现可以直接使用具体类。出站端口按用途命名，例如 `QuotaReservationPort`，签名使用应用或领域类型。
- 写接口定义幂等范围、有效期和重复请求行为。相同身份、幂等键及业务参数应得到同一业务结果。同一键对应不同参数时返回稳定的冲突码。调用方重试须沿用原键。
- gRPC 用 `.proto` 定义契约，方法名使用业务动作，明确字段语义、错误与幂等行为。新增可选字段保持兼容，删除字段时把编号和名称标记为 `reserved`。适配器负责将生成类型转换为应用类型。

## 2. 调用其他服务的 RPC

1. `application` 定义出站端口，`infrastructure` 封装 gRPC stub 和状态映射，`bootstrap` 管理 channel 生命周期和配置。由适配器复用 channel，按调用设置 deadline。
2. 单次调用和重试共用调用方剩余时间预算。重试只用于契约明确允许的幂等操作与暂时性失败，例如 `UNAVAILABLE`。限制次数，使用带抖动的退避，并确保 gRPC、Resilience4j 和上层只由一处负责重试。
3. 写操作超时可能已经生效。优先按幂等键查结果，或在下游明确保证幂等时沿用原键重试。熔断和降级应保留“暂不可用”或“结果待确认”的语义。
4. 通过拦截器传递已配置的追踪上下文，并按调用记录耗时和终态。远程调用尽量安排在数据库事务边界之外，跨服务写入失败的恢复交给用例显式处理。

## 3. 日志与异常堆栈

| 级别 | 使用场景 |
| --- | --- |
| `DEBUG` | 开发诊断和细节，线上按需启用 |
| `INFO` | 启动、关键状态变化和必要的成功摘要 |
| `WARN` | 触发降级、熔断或需要关注的可恢复故障，热点场景限频 |
| `ERROR` | 请求或任务最终失败，且属于需要排查的系统异常 |

- 使用 SLF4J 参数化或结构化日志。常用字段为 `event`、`operation`、`result`、`errorCode` 和 `durationMs`。有追踪上下文时，通过 MDC 附加 `traceId` 和 `spanId`，异步任务显式传播并在执行后清理上下文。
- 日志字段按白名单记录。令牌、密码、支付数据、完整报文和个人敏感信息禁止写入日志。高频的售罄、未开抢和重复请求优先用指标观察。
- 可预期的业务拒绝用显式结果或稳定业务错误码表达。适配器将 SDK 或协议异常转换为内部异常，包装时保留原始 `cause`。继续向外抛出的异常由最终处理边界统一记录一次堆栈。将异常对象传给 SLF4J，例如 `log.error("Purchase failed, errorCode={}", errorCode, exception)`。
- HTTP 错误由统一异常处理器映射为状态码和错误体，gRPC 错误映射为对应状态。对外返回稳定错误码、可公开的消息和可用的追踪标识。堆栈、SQL 和内部异常消息留在服务端。

## 4. 业务指标与上报

使用 Micrometer 注册指标，通过 Actuator 和 Prometheus Registry 暴露。环境配置负责开放采集端点及限制访问。抢购链路的业务结果在应用用例边界采集，RPC 指标在基础设施适配器采集。耗时使用 Timer，事件数量使用 Counter。

| Micrometer 指标 | 类型 | 打点时机与标签 |
| --- | --- | --- |
| `seckill.purchase.requests` | Counter | 应用用例每次返回或失败时加一，含重复请求。使用 `result`，例如 `accepted`、`rejected`、`duplicate`、`error`，以及枚举型 `reason` |
| `seckill.purchase.duration` | Timer | 记录同一次用例的耗时，标签使用 `result` |
| `seckill.purchase.finalized` | Counter | 抢购记录首次提交到终态后加一，标签使用 `result`，例如 `succeeded`、`failed`。消息重投和幂等重放沿用同一次状态转换 |
| `seckill.rpc.client.duration` | Timer | 一次逻辑 RPC 调用结束时记录总耗时，含重试。使用有限集合的 `service`、`method`、`status` |

- 标签值必须来自有限集合。用户 ID、请求 ID、活动 ID、SKU、异常文本和原始 URL 放在合适的日志或追踪上下文中，避免成为时序标签。需要查看百分位时为关键 Timer 配置有限的直方图桶。
- 看板分别观察请求量、业务拒绝、系统错误、抢购终态和 P95/P99 延迟。请求受理率按用例请求统计，最终成功率按终态统计。阈值结合流量基线和服务目标设定。
- 监控计数用于趋势与告警。需要精确统计成交、库存或按活动维度分析时，以持久业务记录或分析事件为准。采集和上报故障应与业务请求隔离。

## 5. Java 代码风格与命名

- Java 源文件使用 UTF-8、4 个空格缩进和显式导入。新代码遵循项目统一格式，格式检查纳入 CI。
- 类、接口和枚举使用 `UpperCamelCase`，方法和变量使用 `lowerCamelCase`，常量使用 `UPPER_SNAKE_CASE`。类型名体现职责，方法名用动词。数值表示时间或容量时，优先使用 `Duration`、`DataSize` 等类型，或在名称中标明单位，例如 `timeoutMillis`。
- 公共接口和跨模块契约使用 Javadoc 说明输入、返回值及失败语义。注释优先解释约束和设计原因。

## 6. 模块边界与 Maven 依赖

- 直接模块依赖遵循 `api → application → domain` 和 `infrastructure → application`。`bootstrap` 依赖 `api` 和 `infrastructure`，负责装配与启动。新增依赖时检查方向和循环依赖，并将模块边界检查纳入 CI。
- `domain` 保持纯 Java，领域规则和聚合专属仓储契约可在此定义。`application` 声明用例所需的出站接口，`infrastructure` 实现并负责第三方类型和内部类型之间的转换。
- 模块在自身 POM 中声明直接使用的依赖，并按实际用途设置作用域。依赖版本优先沿用 Spring Boot BOM。覆盖 BOM 版本时，在 POM 中写明原因并检查兼容性。

## 7. 测试与 CI 门禁

- `domain` 用 JUnit 验证领域行为。`application` 使用端口替身验证用例输出和关键交互。`infrastructure` 在需要验证数据库、缓存或消息系统行为时使用 Testcontainers。
- 测试应独立可重复，覆盖成功路径、边界输入和失败路径。修复缺陷时补充可复现问题的回归测试。
- PR 的最低门禁是在仓库根目录用 JDK 21 执行 `mvn clean verify`。涉及 `integrations` profile 或其中依赖的变更，还应执行 `mvn -Pintegrations clean verify`。CI 检查通过后再合并。
