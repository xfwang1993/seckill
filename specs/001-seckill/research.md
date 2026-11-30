# Phase 0 技术调研与架构决策记录（research.md）

**Feature**: `001-seckill`（社交电商高并发限时抢购系统）  
**Date**: 2026-11-29  
**Spec Reference**: [spec.md](spec.md)（v1.5，同 `.specify/requirements.md`）  
**Code Standards Reference**: [docs/implementation-standards.md](../../docs/implementation-standards.md)

> 本文汇总 Phase 0 全部技术选型与架构权衡，重点回应部署容量（10 × 8C16G）与吞吐/GC 调优、跨系统对账（支付/库存）、分布式锁与悲观锁成本评估、以及关键依赖不可用容错策略四大核心约束。

---

## R1. 10 台 8C16G 虚拟机容量评估与零扩容吞吐优化

### Decision
**结论：10 台 8C16G 虚拟机（总计 80 vCPU / 160 GB RAM）满足需求规格中的日常 20,000 QPS、峰值 50,000 QPS（持续 10 分钟，NFR-1）及 100,000 QPS 过载防护（NFR-7）目标，无需增加额外应用服务器资源**，但必须满足以下架构前提与零成本吞吐优化：

1. **读写彻底隔离与 MySQL 零直连主入口**：50,000 QPS HTTP 入口链路禁止同步访问 MySQL，全部通过 `L1 Caffeine + Redis Lua + RocketMQ` 削峰异步落库。
2. **分流后仅“中签库存”进入存储写链路**：2 场活动 × 300 SKU × 100 件 = 60,000 总库存，意味着峰值 10 分钟内约 750 万–900 万次抢购提交中，99.3% 为未中签/售罄/非进行中失败请求——直接签发**无状态 HMAC-SHA256 签名失败凭证**（0 写 MySQL、0 写 Redis、0 写 MQ！），仅 60,000 笔真正中签请求进入 RocketMQ 异步削峰落 `seckill_order`。
3. **单 RTT 合并 Lua 脚本**：通过 Redis Cluster 哈希标签 `{userId}` 将“全局 5 req/s 限频”与“业务键重复请求/排队占位校验”合并为 1 次原子 Lua 调用。
4. **入口前置过载保护**：在调用外部认证服务之前执行本地令牌桶 + 并发信号量保护，避免 100,000 QPS 过载压测击穿仅支持 50,000 QPS 的外部认证服务（C-11），且预序列化高频拒绝响应的静态 UTF-8 `byte[]` 绕过 Jackson 序列化。
5. **利用 T-5 分钟彻底锁定特性（BR-3）最大化本地缓存（无跨节点同步开销）**：活动元数据在未进入 T-5m 锁定窗前不写 Caffeine、直查 MySQL（跨 10 节点零延迟强一致满足 FR-3.5/AC-14/AC-28）；进入 T-5m 锁定窗后彻底锁定不可变，写入 Caffeine 缓存 30 分钟（50k 峰值 0 穿透 DB）；SKU 详情缓存 30 分钟；库存标识（`IN_STOCK`/`SOLD_OUT`）采用 500 ms 短 TTL 独立回源 Redis，兼顾 ≤ 1 秒可见（FR-13.4）与 >99% 本地命中。

### 定量容量核算（单节点 8C16G，峰值基准 5,000 QPS/节点）

| 场景 / 流量分项 | 集群 QPS | 单节点 QPS | 单请求估算 CPU | 单节点消耗核数 | 节点 CPU 利用率（8C） |
|---|---:|---:|---:|---:|---:|
| **混合峰值（NFR-1 / AC-18，10 分钟）** | **50,000** | **5,000** | — | **2.6 ~ 3.8 C** | **32% ~ 48%** |
| ├ 活动浏览（L1 Caffeine 命中 >99%） | 20,000 | 2,000 | ~0.12 ms | 0.24 C | 3.0% |
| ├ 抢购凭证查询（失败凭证本地验签 0 I/O；中签直查 Redis / 过 TTL 回源 `seckill_order`） | 12,500 | 1,250 | ~0.18 ms | 0.23 C | 2.9% |
| ├ 抢购提交（Auth gRPC + Redis Lua + 仅中签发 MQ） | 15,000 | 1,500 | ~0.45 ms | 0.68 C | 8.5% |
| ├ 订单查询/取消/支付信息 | 2,500 | 250 | ~0.40 ms | 0.10 C | 1.3% |
| ├ 异步消费者（仅中签落单 + 支付回调 + 批量审计） | 峰值突发 | 峰值突发 | — | 0.40 ~ 1.40 C | 5.0% ~ 17.5% |
| └ Netty I/O + GC + 监控采集（~15%） | — | — | — | 0.55 C | 6.9% |
| **开场首秒极限纯抢购突发（100% Submit）** | **50,000** | **5,000** | ~0.50 ms + 消费 | **4.5 ~ 5.2 C** | **56% ~ 65%** |
| **2 倍过载压测（NFR-7 / AC-16）** | **100,000** | **10,000** | 放行 5k + 拒流 5k（0.08 ms） | **4.5 ~ 5.0 C** | **56% ~ 63%** |
| **N-2 容灾（2 节点宕机/重启，8 节点扛峰值）** | **50,000** | **6,250** | 混合峰值 / 纯突发 | **3.3 ~ 6.2 C** | **41% ~ 78%** |

**配套中间件容量前提（非应用 VM 扩容，但需在部署验收时确认达标）**：
- **外部认证服务**：需求已确认可承压 50,000 QPS（C-11）；本服务通过单节点 5,200 QPS 软限流（集群 ~52,000 QPS 含余量）与 Bulkhead 保护，确保过载期不打爆认证服务。
- **Redis Cluster**：建议至少 3 主 3 从（推荐 6 主 6 从，每主 4C8G，开启 AOF `everysec`）。50,000 QPS 产生约 60,000–80,000 Redis ops/s，均摊至每分片仅 10,000–25,000 ops/s（单分片上限约 60,000–80,000 ops/s）；且售罄后本地 500 ms `SOLD_OUT` 缓存拦截 >95% 库存 Lua 调用。
- **RocketMQ 5.x**：2 主 2 从同步刷盘/DLedger，峰值产生 ≤ 20,000 msg/s，远低于集群 100,000+ TPS 承载力。
- **MySQL 8.0**：1 主 1 备（半同步高可用）+ 1 只读从库（建议 16C32G NVMe SSD）。仅承担 **≤ 60,000 笔中签订单**（通过 RocketMQ 消费并发度控制在 3,000–5,000 TPS 平滑消化，2–4 秒内完成，满足 NFR-3 P99 ≤ 3 秒 / 最长 ≤ 10 秒），完全无失败凭证写入负担！

### Rationale
通过将同步链路压缩到“本地校验 → Auth gRPC → Redis Lua → RocketMQ 确认”且消除同步 DB 访问，CPU 和尾延迟完全受控；在 N-2 容灾和 2 倍过载下仍保持 < 78% CPU 负载，无需额外购置应用节点。

### Alternatives Considered
- **同步写 MySQL 下单**：10 台应用节点虽能发请求，但 MySQL 无法承受 15,000–50,000 QPS 并发事务竞争，且锁等待会导致 P99 远超 200 ms。已否决。
- **引入独立网关层做限流与售罄拦截**：会增加额外服务器资源成本，违背“尽量不增加额外资源”原则；本方案直接在 10 台应用节点内完成入口限流与 L1 缓存。已否决。

---

## R2. JDK 21 JVM 内存划分、GC 选型调优与线程模型

### Decision
1. **16 GB VM 内存划分**：
   - **JVM Heap**：`-Xms10g -Xmx10g`（固定堆大小消除动态扩缩容停顿），配合 `-XX:+AlwaysPreTouch` 启动时预分配物理页，消除开场首秒缺页中断抖动。
   - **Off-Heap / Native**：~3.5 GB（Metaspace 上限 512 MB、Netty DirectMemory 上限 1,536 MB 供 gRPC/Lettuce/RocketMQ 复用、CodeCache 256 MB、线程栈与 GC 元数据 ~1.2 GB）。
   - **OS & Page Cache 预留**：~2.5 GB，杜绝 Swap 与 Linux OOM Killer。
2. **GC 首选方案：JDK 21 分代 ZGC（Generational ZGC，JEP 439）**：
   - 对象分配速率估算：单节点 5,000 QPS × ~20 KB 短生命周期请求对象 ≈ 100 MB/s（10,000 QPS 过载期经静态拒绝响应优化后 ≈ 140–180 MB/s）；活跃对象集（Spring 上下文 + 上限 ~300 MB 的 Caffeine 缓存 + 在途请求）约 1.0–1.5 GB，在 10 GB 堆内拥有 ~8.5 GB 充裕分配空间。
   - 分代 ZGC 专门优化了高分配速率短命对象场景：STW 停顿稳定 **< 0.5 ms（P99.9）**，直接保障 NFR-2（凭证查询 P99 ≤ 100 ms、受理 P999 ≤ 500 ms）与 NFR-7（过载拒流 P99 ≤ 100 ms、最大 ≤ 1 s）；并发 GC 线程限制为 `-XX:ConcGCThreads=2`，避免在 8C 机器上与业务线程争抢 CPU。
   - 推荐启动参数：
     ```text
     -Xms10g -Xmx10g
     -XX:+UseZGC -XX:+ZGenerational
     -XX:SoftMaxHeapSize=8g
     -XX:ConcGCThreads=2 -XX:ParallelGCThreads=4
     -XX:MetaspaceSize=256m -XX:MaxMetaspaceSize=512m
     -XX:MaxDirectMemorySize=1536m
     -XX:ReservedCodeCacheSize=256m
     -XX:+AlwaysPreTouch
     -XX:+UseStringDeduplication
     -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/var/log/seckill/heapdump.hprof
     -Xlog:gc*,gc+stats=info:file=/var/log/seckill/gc.log:time,uptime,level,tags:filecount=10,filesize=50m
     ```
3. **GC 备选/压测对比方案：调优版 G1GC**：
   - 若 AC-18 全链路压测表明纯吞吐优先于亚毫秒停顿（例如极限 CPU 逼近 75% 时希望省去 ZGC 约 3%–5% 读写屏障开销），可切换至大新生代 G1GC（新生代 40%–60% = 4–6 GB，可容纳 30–50 秒短命请求对象，避免过早晋升老年代触发 Mixed/Full GC）：
     ```text
     -Xms10g -Xmx10g -XX:+UseG1GC
     -XX:MaxGCPauseMillis=30
     -XX:G1NewSizePercent=40 -XX:G1MaxNewSizePercent=60
     -XX:InitiatingHeapOccupancyPercent=45
     -XX:G1ReservePercent=15 -XX:G1HeapRegionSize=8m
     -XX:ConcGCThreads=2 -XX:ParallelGCThreads=8
     -XX:+AlwaysPreTouch -XX:+ParallelRefProcEnabled
     ```
4. **线程模型：JDK 21 Virtual Threads（受控并发上限）+ 压测验证无 Pinning**：
   - Spring Boot 4.1.3 原生支持 `spring.threads.virtual.enabled=true`。单次抢购受理包含 ~5–10 ms 阻塞 I/O（Auth gRPC + Redis Lua + MQ），依据 Little 定律，在 5,000 QPS 下遇 50 ms 下游抖动时并发度达 250，在 10,000 QPS 过载期达 1,000。虚拟线程可避免 Tomcat 传统 200 线程池被打满排队，同时省去 1,000 平台线程约 1 GB 栈内存与内核上下文切换。
   - **防失控护栏**：必须在入口显式配置 `Semaphore` / Resilience4j Bulkhead 限制单节点最大并发在途请求数（如抢购提交 ≤ 600、总并发 ≤ 1,500），防止虚拟线程无限创建导致堆内存溢出；压测阶段开启 `-Djdk.tracePinnedThreads=short` 验证 gRPC/Lettuce/RocketMQ/Druid/MySQL 9.x 无载体线程 Pinning；若压测发现第三方库存在 Pinning，则无缝回退至 Tomcat 调优平台线程池（`maxThreads=400`, `acceptCount=1000`）。
5. **配套零成本运行时优化**：
   - 高频拒绝响应（`SYSTEM_BUSY`、`TOO_MANY_REQUESTS`、`UNAUTHENTICATED`）使用预序列化静态 `byte[]` 直接写出；
   - 异步 Logback（`AsyncAppender`，`neverBlock=true` 对 INFO/WARN，热路径售罄/重复/限频仅记 Micrometer Counter 不打 INFO 日志，符合 `docs/implementation-standards.md` §3）；
   - Linux 内核调优：`net.core.somaxconn=8192`、`net.ipv4.tcp_max_syn_backlog=8192`、`net.ipv4.tcp_tw_reuse=1`、`ulimit -n 65535`。

### Rationale
JDK 21 分代 ZGC 完美契合“高分配率短命对象 + 严格 P99/P999 尾延迟 + 充裕堆余量（1.5G live / 10G heap）”特征；虚拟线程配合有界信号量可在 8 核上以最小上下文切换成本吸收下游 I/O 抖动。

### Alternatives Considered
- **非分代 ZGC**：JDK 21 前的旧版 ZGC 对 150 MB/s 高分配率需要更频繁全堆扫描，CPU 开销高于分代 ZGC。已否决。
- **ParallelGC**：吞吐最高但 Full GC 停顿可达 500 ms–2 s，必然违反 NFR-2 与 NFR-7 的 ≤ 1 s 上限。已否决。
- **切换 WebFlux (Reactive)**：现有 `api/pom.xml` 已固化 `spring-boot-starter-webmvc`，且 MyBatis-Plus/Druid 为阻塞 JDBC 栈；JDK 21 Virtual Threads 无需重写编程模型即可获得同等 I/O 并发能力。已否决。

---

## R3. 分布式锁与悲观锁必要性及系统成本评估

### Decision
**核心原则：C 端交易与抢购热链路“零分布式锁、零长持有数据库悲观锁”，以单线程原子脚本（Redis Lua）、数据库原子条件更新（CAS）和唯一约束作为正确性基石；在低频场景——① 多实例定时任务协调（`ShedLock` 分布式任务锁）与 ② 运营修改/取消单场未开始活动（Redisson `RLock` 分布式锁，并与 T-5m 预热共享活动级互斥锁）——采用分布式锁，同时保留 DB CAS / 版本号 / 唯一约束作为终极正确性兜底。**

| 并发冲突场景 | 并发强度 | 评估结果 | 采用方案 | 系统成本与风险分析 |
|---|---|---|---|---|
| **1. 热点库存扣减**（FR-6.7、AC-1） | 极高（单 SKU 10,000+ 并发） | **禁止**分布式锁与 `SELECT FOR UPDATE` | **Redis 单线程原子 Lua 预扣** + **MySQL 条件原子 `UPDATE ... WHERE remaining_stock >= 1`** | 若对 `campaignId:skuId` 加 Redisson `RLock`：每次加锁+读+写+解锁需 3–4 次网络 RTT（4–8 ms），单 SKU 吞吐骤降至 **125–250 QPS**，10,000 并发需耗时 40–80 秒（严重违反 NFR-3），且存在 GC 停顿导致租约过期引发并发超卖的脑裂风险；若用 MySQL `SELECT FOR UPDATE`，行锁横跨整个事务与网络往返，会瞬间打满 Druid 连接池并引发锁等待超时。Redis Lua 在单线程内存执行仅需 ~0.02 ms（>50,000 ops/s），零死锁；MySQL 条件更新仅在微秒级持有隐式行锁且已被前置过滤至 ≤ 100 单/SKU。 |
| **2. 单用户限购与重复请求判定**（BR-7、BR-13、AC-2） | 中（单用户 50 并发） | **禁止**分布式锁 | **Redis Lua 原子校验占位**（`seckill:bk:{userId}:{campaignId}:{skuId}`，与限频合并 1 RTT）+ **MySQL 活跃业务键唯一索引** `uk_active_biz_key(user_id, campaign_id, sku_id, active_key)` | 活跃订单 `active_key = 0`，已取消订单置为 `active_key = order_id`，数据库层面无需任何显式锁即可永久保证同一业务键至多 1 笔有效订单（且允许取消后无限次重新下单，符合 BR-8），消除分布式锁超时释放导致的重单风险。 |
| **3. 订单并发状态竞争**（支付成功通知 vs 用户取消 vs 超时取消，BR-16、AC-12） | 低（单订单 2–3 并发） | **禁止**分布式锁与 `SELECT FOR UPDATE` | **MySQL 状态机原子条件更新（CAS）**：`UPDATE seckill_order SET status=..., version=version+1 WHERE order_id=? AND status='PENDING_PAYMENT'` | InnoDB 主键更新保证原子性，多路并发中严格仅有一路返回 `affectedRows == 1`；落败方回查当前终态：若支付落败给取消则直接走 `NEED_REFUND` 退款流（FR-10.3），若取消落败给支付则拒绝/跳过（FR-11.4、FR-12.2）。零锁租约问题、零死锁、AC-12 100% 稳定通过。 |
| **4. 支付回调与退款幂等**（BR-14、FR-15.2、AC-8） | 低（单支付单 10 并发回调，整体峰值几百 QPS） | **禁止**分布式锁 | **`seckill_order` 状态机 CAS + `seckill_refund_record(payment_id UNIQUE)`** | 正常回调靠 `seckill_order` CAS 天然互斥；迟到支付与重复支付靠 `seckill_refund_record` 唯一键永久防重；回调 QPS 极低，无需额外 Redis 回调键或独立回调表。 |
| **5. 运营修改/取消单场未开始活动与 T-5m 预热互斥**（FR-2、FR-16、BR-3） | 极低（运营端 < 10 QPS） | **采用分布式锁**（Redisson `RLock` + DB 版本/时间护栏兜底） | **Redisson `RLock`（`seckill:lock:ops:campaign:{campaignId}`，`tryLock(waitTime=3s, leaseTime=10s)`）** + MySQL 事务内 `WHERE canceled=0 AND start_time > NOW(3) + INTERVAL 5 MINUTE AND version=?` | 运营修改横跨外部 SKU gRPC 校验与 MySQL 多表整量覆盖，并与 `seckill_campaign_prewarm` 预热任务存在跨进程并发窗口。在 < 10 QPS 低频运营路径引入按活动 ID 粒度的 Redisson 分布式锁，CPU/网络成本可忽略不计（~2 ms），还能顺带串行化运营写与 T-5m 预热，杜绝预热读到修改前脏库存；DB 乐观版本与时间护栏作为纵深防御，确保即使极端锁续期异常也不越界。 |
| **6. 10 实例定时任务协调**（超时扫描、预占恢复、异步补偿、对账、T-5m 预热） | 极低（每 2s–5m 触发 1 次） | **采用分布式锁**（`ShedLock`，`shedlock-spring:7.10.1`） | **ShedLock Redis/Redisson LockProvider**（无 MySQL `shedlock` 表，配置 `lockAtMostFor`/`lockAtLeastFor`） | 10 实例无分布式任务锁会导致 10 倍重复扫库与 10 倍重复外呼支付反查。切至 Redis Provider 省掉 DB 锁表且卸载高频抢锁写压，同时**所有底层业务动作仍受 DB CAS 与唯一索引保护**——即使某节点长时间停顿导致锁到期重入，也不会破坏数据正确性。 |

### Rationale
`infrastructure/pom.xml` 在 `integrations` profile 中已内置 `redisson:4.8.0` 与 `shedlock-spring:7.10.1`。本方案将分布式锁精准收敛到**低频、跨步骤/跨实例协调场景**（定时任务防重 + 运营单场活动修改/取消与预热互斥），同时在 **C 端高并发主链路严格禁用 Redisson 分布式锁与 DB 悲观锁**，兼顾了跨步骤串行化清晰度与 10 台 8C16G 节点的极限吞吐。

### Alternatives Considered
- **全面采用 Redisson `RLock` 串行化 SKU 扣减与订单状态变更**：吞吐无法达标且引入 AP 锁失效脑裂风险。已否决。
- **MySQL 悲观锁 `SELECT ... FOR UPDATE` 扣减库存**：高并发下连接池耗尽、死锁和锁等待雪崩。已否决。

---

## R4. 抢购热链路、无表凭证设计与崩溃恢复（RPO = 0 & 零僵尸库存）

### Decision
1. **严格遵守 BR-21 校验优先级与 BR-13 重复请求优先**：
   - 本地校验 Cookie 非空 → 参数校验（`campaignId`/`skuId`）→ 入口过载保护（保护 Auth 50k 上限）→ Auth gRPC → **Redis `{userId}` 分片 Lua（全局 5/s 滑动窗口限频 + 业务键重复检查）**。
   - **重复请求不扣库存、直接返回订单信息（BR-13、AC-2）**：若相同 `用户 × 活动 × SKU` 已有排队中请求或有效订单（待支付/已支付），直接命中 `seckill:bk:{userId}:{campaignId}:{skuId}`（活动结束后若 Redis 过期则低频回查 MySQL `seckill_order` 活跃订单），返回原 `ticketId` 及订单信息；若无有效订单（含此前失败或已取消），继续按当时的实时活动状态与库存处理。
2. **两级受理分流（无 `seckill_purchase_ticket` 表，未中签请求零入库）**：
   - **路径 A（未中签/快速失败：活动不存在/未开始/已结束/已取消/SKU 不在活动内/已售罄）**：
     - **不写 MySQL、不写 Redis、不发 MQ**！按当时实际情况生成 **无状态 HMAC-SHA256 签名失败凭证**（`F1.<base64url(payload)>.<hmac>`，载荷含 `userId`, `campaignId`, `skuId`, `failCode`, `failArgs`, `createdAt`）并返回 `202 Accepted`；客户端轮询查询时本地验签解码并校验 `userId` 归属，0 I/O 即可永久返回准确失败原因（完全满足 FR-5.5、FR-6.1–6.6、FR-7.3、FR-7.4、AC-1、AC-3、AC-23）。
     - **注意**：调用 `{userId}` Lua-1 前先依据本地活动元数据 + 服务端时钟 + L1 库存标识预判 `holdFlag = canAttemptReserve`；路径 A 传入 `holdFlag = 0`，Lua-1 在完成限频与重复检查后直接返回 `PASSED_NO_HOLD` 绝不写 `seckill:bk`（FR-6.11、C-5，消除开抢前试抢锁死 180s 风险）；仅路径 B 传入 `holdFlag = 1` 占位，且若在库存 Lua-2 并发判定 `OUT_OF_STOCK`，立即 CAS 删除本次 `QUEUED:{ticketId}` 占位。
   - **路径 B（在售有库存中签路径，≤ 60,000 笔）**：
     - `{userId}` Lua 原子设置 `seckill:bk:{userId}:{campaignId}:{skuId} = QUEUED:{ticketId}`（防单用户并发绕过限购，BR-7）。
     - `{campaignId}:{skuId}` Lua（应用层先经 Caffeine 活动元数据与服务端时钟核验时间窗）原子扣减 `seckill:stock` 减 1，并在**同一 Lua 脚本**内写入在途预占记录 `HSET seckill:resv:{campaignId}:{skuId} {ticketId} "{userId}:{epochMillis}"`。
     - 写入 Redis `seckill:ticket:{ticketId} = QUEUED`（TTL 300s）并**同步确认**发送至 RocketMQ `seckill-order-create`；若 RocketMQ 发送失败，立即同步执行 Redis 回滚 Lua（删除 `resv`、库存 +1、比对 `ticketId` 删除 `bk`、删 `ticket`），返回 `SYSTEM_BUSY`（不发凭证，零僵尸库存）。
     - 发送成功后返回 `202 Accepted`（`ticketId`, `status=QUEUED`）。
3. **异步落单与事务外自动建支付单（路径 2B：RocketMQ 削峰落 `seckill_order`，遵循 `docs/implementation-standards.md` §2.4）**：
   - `seckill-order-create` 消费者执行：
     - **DB 事务 1（纯本地 ACID，仅写 2 张核心表，无任何 RPC）**：复核活动时间窗（处理时刻 `startTime <= now < endTime`，FR-6.9；若已结束则不建单、`stock_rollback.lua` 回补、写 Redis `FAILED(ACTIVITY_ENDED)` 与 1 条 `seckill_audit_event(POST_QUEUE_FAILED)` 兜底）→ MySQL 条件原子扣库存（`remaining_stock - 1`, `pending_stock + 1`）→ 插入 `seckill_order(ticket_id UNIQUE, PENDING_PAYMENT, active_key=0, pay_expire_time=createdAt+15m 兜底, payment_sync_state='PENDING', channel_deduct_status='NONE', redis_synced=1)`。（审计事件 `seckill-audit-event` 于事务外异步批量落 `seckill_audit_event`。）
     - **事务外 RPC**：立即调用 `PaymentGatewayPort.createPayment(idempotencyKey=orderId, userId, skuId, qty=1)`（Deadline 800 ms，不传应付金额，C-14）：
       - **成功**：DB 事务 2 回写 `seckill_order` 的 `payment_id`、`payment_created_at`、重置 `pay_expire_time = payment_created_at + 15 min`（FR-9.1）并置 `payment_sync_state='CREATED'`；`afterCommit` 单向刷新 Redis `seckill:ticket:{ticketId}` 为 `SUCCEEDED(orderId, paymentId)`（TTL 10m）与 `seckill:bk`，最后 `HDEL seckill:resv`。
       - **失败/超时（FR-9.2、AC-19 #3）**：保留 `PENDING_PAYMENT` 订单（`payment_sync_state='PENDING'`，超时记 `payment_rpc_ambiguous=1`），刷新 Redis 凭证为 `SUCCEEDED(orderId, paymentId=null)` 并 `HDEL seckill:resv`——确保用户绝不丢单且在 P99 ≤ 3 秒内看到结果；随即发送 RocketMQ `seckill-payment-create` 延迟消息自产自销补建（由 `seckill_order_async_compensate` 稀疏扫表封堵缺口），并支持用户查询时实时补建重算 `pay_expire_time = 补建成功 + 15 分钟`（AC-22）。
     - **中签凭证永久可查**：Redis 10 分钟过期后，查询自动回源 `seckill_order`（唯一索引 `ticket_id`）永久返回 `SUCCEEDED`、实时 `orderStatus` 及最新 `paymentId`，无需独立 `seckill_purchase_ticket` 表。
4. **崩溃恢复（`kill -9`，NFR-8、AC-5）**：
   - `ReservationRecoveryJob`（ShedLock，每 2 秒扫描 `seckill:resv` 中滞留超过 5 秒的 `ticketId`）：若 `seckill_order` 已有该 `ticket_id` 则补刷 Redis 凭证后删 `resv`；若无单且活动进行中则幂等重投 `seckill-order-create`；若活动已结束，原子回补 Redis 库存、释放 `bk` 并标记凭证 `FAILED(ACTIVITY_ENDED)`（写 `seckill_audit_event`）。彻底消灭半途崩溃导致的僵尸占用库存（NFR-5）与丢凭证（FR-5.7）。
5. **RocketMQ 自产自销 4 类缺口封堵机制（零独立 Outbox 表，6 表极简模型）**：
   - **缺口 1（DB 提交后、发 MQ 前 `kill -9` 或 MQ 全集群不可用导致漏发）**：状态字段（`payment_sync_state`、`channel_deduct_status`、`redis_synced`）与订单变更同处单条 MySQL 行原子提交；`TransactionSynchronization.afterCommit()` 发 MQ；`seckill_order_async_compensate`（每 15s）扫描稀疏状态索引中 `updated_at < NOW() - 10s` 的滞留行（正常 0 行，< 1 ms），优先重投 MQ，**MQ 不可用时降级直驱外部 RPC/Redis**（比强绑 MQ 事务消息更具容灾弹性，MQ 宕机绝不阻塞主交易提交）。
   - **缺口 2（下游宕机导致重试耗尽进死信队列 DLQ）**：消费失败采用 RocketMQ 5.x `setDeliveryTimestamp` 精确延迟重投（2s→5s→15s→30s→60s）；即使最终入 DLQ，订单行状态仍停留在 `PENDING`/`0`，兜底扫表周期性复活驱动直至 5 分钟内收敛，且滞留 > 60s 触发 1 分钟告警（NFR-14）。
   - **缺口 3（自产自销与兜底扫表重叠导致并发重复执行）**：10s 冷却保护期错峰 + 下游强幂等键（`orderId` / `paymentId` / Redis `SADD restored`）+ 本地 CAS 回写守卫（`WHERE channel_deduct_status='PENDING'`，`affectedRows==1` 才累加 `external_deducted_stock`）。
   - **缺口 4（延迟消息乱序到达，如订单已取消后才收到旧补建消息）**：消费前必先复核 `seckill_order` 实时状态并执行终态剪枝（非未超时 `PENDING_PAYMENT` 立即丢弃补建并标 `ABANDONED`；非 `PAID` 禁止扣外部库存；非 `CANCELED` 禁止回补 Redis）。

### Rationale
通过 **无状态 HMAC 签名失败凭证（未中签零落库）+ RocketMQ 异步落 `seckill_order`（单 MySQL 主库稳扛首秒 50k 突发）+ 6 表极简模型 + 自产自销 4 类缺口封堵**，既彻底消除 99.3% 失败请求的存储与归档成本，又零折扣满足所有功能、性能与永久可查要求。

### Alternatives Considered
- **在 HTTP 抢购入口同步写 MySQL 建 `seckill_order`**：开场首 1~2 秒 600 SKU 齐抢时，30,000–50,000 笔中签突发会超过单 MySQL 主库 ~5k–8k TPS 同步写入极限，导致连接池排队突破 NFR-2（P99 ≤ 200 ms）与 NFR-1（拒流 ≤ 1%）。已否决（选用路径 2B 异步削峰）。
- **维护独立 `seckill_purchase_ticket` 表批量归档千万级失败请求**：业务只需持久化成交与取消订单，无状态签名凭证即可零成本满足失败凭证永久可查与防越权。已精简替代。
- **维护 3 张独立 Outbox 表 + 回调日志表 + 对账批次表 + MySQL ShedLock 表（13 表方案）**：存在冗余写放大与维护复杂度，已无损压缩至 6 张表。已精简替代。
- **不维护 `seckill:resv` 预占账本**：进程在 Redis 扣减后、MQ 发送前被 `kill -9` 时会永久泄露库存，违反 NFR-5 与 AC-5。已否决。

---

## R5. 跨系统最终一致性对账机制（内部 + 支付系统 + 外部库存系统）

### Decision
构建**三域、三层（实时状态自驱/主动反查 → 准实时增量对账 → 活动终态/T+1 全量对账）**对账闭环，所有对账任务运行于独立低优先级线程池与 ShedLock（Redis Provider）下，严禁干扰在线 50,000 QPS 主链路；批次汇总输出结构化日志与 Micrometer 指标，异常差异落库 `seckill_reconciliation_diff` 并按严重度分级自愈或 1 分钟内告警（NFR-12、NFR-14）。

### 5.1 域一：本系统内部一致性对账（Redis ↔ MySQL 订单/库存/审计流水）
- **实时层（T+2s ~ T+15s）**：`ReservationRecoveryJob` 回收未落单僵尸预占；订单取消 `afterCommit` 同步回补 Redis，失败走 `seckill-redis-sync` 自产自销 + `seckill_order_async_compensate` 扫 `redis_synced=0` 兜底。
- **准实时/终态层（每 5 分钟 & 活动结束 +30 分钟）**：
  - 逐 `(campaign_id, sku_id)` 核验守恒等式：`total_stock == sold_stock + pending_stock + remaining_stock`、`sold_stock == COUNT(PAID)`、`pending_stock == COUNT(PENDING_PAYMENT)`，并交叉核对 `seckill_audit_event`（发现极端丢失的异步审计行则按订单/退款记录自动补齐）。
  - 比对 `Redis seckill:stock + |seckill:resv|` 与 `MySQL remaining_stock`：若 Redis > MySQL（超放风险），通过 Lua CAS 下调 Redis 并发出 P1 告警；若 Redis < MySQL（少卖风险，且无在途 `resv`），按库存差值补偿上调 Redis。
  - 汇总本地故障窗口内因 `SYSTEM_BUSY` 拒绝且结束时有剩余的库存，生成“本地故障少卖归因项”（满足 NFR-5 ③ 与 AC-19 #4）。

### 5.2 域二：本系统 ↔ 支付系统对账（支付最终一致性）
- **三层机制**：
  1. **L1 实时超时前主动反查（T+15m 后 ≤ 60s，FR-11.2）**：超时取消任务对每笔已建支付单的到期订单必须先调用 `queryPaymentStatus(paymentId)`；若返回 `PAID` 则直接转 `PAID` 并置 `channel_deduct_status='PENDING'` 触发外部库存扣减，绝不误取消；若接口异常则暂缓取消。
  2. **L2 准实时增量对账（每 5 分钟，回看 `[now - 30m, now - 2m]`）**：
     - 扫描 `PENDING_PAYMENT` 且 `payment_sync_state='PENDING'` 超 30 秒的订单 → 幂等补建支付单；
     - 扫描近 30 分钟内转为 `CANCELED` 且 `payment_id IS NOT NULL` 的订单 → 主动反查 `queryPaymentStatus`（兜底“刚取消就支付且回调丢失”的隐蔽单边账），一旦发现支付系统为 `PAID`，自动标记 `NEED_REFUND` 并落 `seckill_refund_record` 触发退款；
     - 扫描 `REFUNDING` 超过 60 秒的退款单 → 幂等重调 `refund(paymentId)` 直到明确终态（`REFUNDED` / `REFUND_FAILED`），超时/失败 1 分钟内告警。
  3. **L3 活动终态（活动结束 +30 分钟）与 T+1 全量对账**：
     - 拉取支付系统账单/分页查询活动窗口内全部关联 `payment_id` 的终态，与本系统 `seckill_order` 及 `seckill_refund_record` 双向比对。
- **差异分类与处置矩阵**：

| 差异类型 | 现象描述 | 自动处置策略 | 告警级别 |
|---|---|---|---|
| **P1 单边已支付（漏通知）** | 支付侧 `PAID`，本侧仍 `PENDING_PAYMENT` | 自动 CAS 推进为 `PAID` 并同行置 `channel_deduct_status='PENDING'` 触发外部扣减（无需人工） | WARN（超阈值 P2） |
| **P2 取消后已支付漏退款** | 支付侧 `PAID`，本侧 `CANCELED` 且无退款记录 | 自动写入 `seckill_refund_record(REFUNDING)` 并触发 `refund(paymentId)` | P2（持续失败升 P1） |
| **P3 本侧已支付但支付侧未付** | 本侧 `PAID`，支付侧 `UNPAID/NOT_FOUND` | **禁止自动回滚！** 锁定差异单，人工排查资损/伪造通知 | **P0（1 分钟内紧急告警）** |
| **P4 同单多笔成功支付** | 同一 `order_id` 在支付侧有多笔 `PAID` | 主支付单维持 `PAID`，多余支付单自动写入 `seckill_refund_record` 退款（BR-15 ③） | P1 |
| **P5 退款悬挂/失败** | `REFUNDING` 超时或 `REFUND_FAILED` | `REFUNDING` 自动幂等重试；`REFUND_FAILED` 记录原因转人工处理 | **P1（1 分钟内告警，NFR-14）** |
| **P6 建单超时悬挂** | `payment_id IS NULL` 且建单曾超时 | 凭幂等键 `orderId` 重新调用 `createPayment` 获取原支付单或补建 | WARN |
| **P7 实付金额记录差异** | 实付金额与活动价不一致 | **仅记录审计报告，不拦截、不回滚**（遵守 C-14 / FR-10.7） | INFO（对账报表） |

### 5.3 域三：本系统 ↔ 外部商品和库存系统对账（渠道库存离线扣减最终一致性）
- **三层机制**：
  1. **L1 订单同行状态驱动 + RocketMQ 自产自销 + 稀疏扫表补偿（实时至 5 分钟内收敛，FR-10.9、NFR-9）**：
     - 在订单转 `PAID` 的**同一条 MySQL 更新语句**中置 `channel_deduct_status='PENDING'`，杜绝“订单已支付但扣减任务丢失”或“未支付订单被误扣”。
     - 事务提交后 `afterCommit` 发 `seckill-channel-deduct` 自产自销（失败用 RocketMQ 5.x 精确延迟重投 2s → 5s → 15s → 30s → 60s），并由 `seckill_order_async_compensate`（每 15 秒扫 `channel_deduct_status='PENDING' AND updated_at < NOW()-10s`）封堵发前崩溃、MQ 不可用与死信缺口。
     - 调用 `InventorySystemPort.deductChannelInventory(idempotencyKey=orderId, campaignId, skuId, qty=1)`，外部系统按 `orderId` 幂等保证每单精确扣 1 件；本地以 CAS `UPDATE seckill_order SET channel_deduct_status='SUCCEEDED' WHERE order_id=? AND channel_deduct_status='PENDING'` 确认仅首次成功后累加 `external_deducted_stock = external_deducted_stock + 1 WHERE external_deducted_stock < total_stock` 硬兜底防超扣。
  2. **L2 准实时巡检（每 5 分钟）**：
     - 核对是否存在 `status='PAID' AND channel_deduct_status='NONE'` 的异常订单（正常恒为 0，若发现自动置 `PENDING` + 告警）；
     - 核对是否存在 `channel_deduct_status='PENDING'` 滞留 > 60 秒的订单（1 分钟内 P1 告警，NFR-14）；
     - 校验 `COUNT(channel_deduct_status='SUCCEEDED') + COUNT(channel_deduct_status='PENDING') == COUNT(PAID) <= total_stock`。
  3. **L3 活动终态（活动结束 +30 分钟）与 T+1 跨系统账本核对**：
     - 通过 `InventorySystemPort.queryDeductionLedger(campaignId, skuId, timeWindow)` 拉取外部库存系统按 `orderId` 维度的实际扣减流水，与本系统已支付订单逐笔对账：
       - **I1 外部漏扣**：自动凭原 `orderId` 重新触发幂等扣减；
       - **I2 外部多扣/重扣 或 累计扣减 > 活动总库存**：**禁止自动调用外部增库存**（遵守 FR-13.5），记录 P0 差异单并触发 1 分钟内紧急告警人工调账。

### Rationale
将业务实时闭环（订单内嵌异步状态 + RocketMQ 自产自销 + 15s 稀疏扫表 + 支付反查）与准实时/T+1 双向对账分层解耦，以 6 张极简表实现了“任何故障恢复后 5 分钟内自动收敛”（NFR-9）与 100% 可审计对账（NFR-12）。

### Alternatives Considered
- **采用分布式事务（Seata AT / TCC）跨支付与外部库存强一致**：外部系统不提供 TCC 协议，且强一致两阶段锁会严重拖垮 50,000 QPS 吞吐并导致外部抖动直接造成抢购少卖（违背 C-13、BR-19）。已否决。
- **仅靠 RocketMQ 普通自产自销、无业务表状态字段与兜底扫表**：无法防范 DB 提交后发 MQ 前 `kill -9`、MQ 宕机、消费死信丢失以及支付回调彻底丢失的单边账。已否决。

---

## R6. 关键依赖不可用容错与降级策略

### Decision
遵循 `docs/implementation-standards.md` §2（单处重试、Deadline 预算、事务外 RPC、熔断降级保留语义）和需求底线（BR-19、NFR-9、AC-19），对 8 类内外部关键依赖建立分级容错矩阵（详见 `plan.md` 完整容错表）：

1. **外部认证服务不可用/超时**：**Fail-Closed**（NFR-11 严禁放行未认证请求）。超时 50 ms + Resilience4j 熔断/舱壁；C 端抢购返回 `SYSTEM_BUSY`（“活动太火爆”，FR-5.1），不发凭证、不占库存、系统错误 = 0；公开活动浏览与运营接口/支付回调不受影响。
2. **外部商品和库存系统不可用/超时**：
   - **抢购、支付、取消**：**100% 不受影响，零少卖**（已离线化，C-13）；
   - **已支付离线扣减**：`seckill_order.channel_deduct_status` 保持 `PENDING`，由 RocketMQ 延迟自产自销 + 15s 稀疏扫表异步退避重试，>60s 触发 1 分钟告警，恢复后 5 分钟内自动补齐（AC-27）；
   - **活动浏览**：读 Caffeine 本地缓存（活动元数据 + SKU 展示详情），未命中则降级仅展示 SKU ID 与本系统活动价/库存标识（FR-4.6）；
   - **运营创建/修改活动**：**Fail-Closed**，返回 `DEPENDENCY_UNAVAILABLE`（FR-1.9、FR-16.3）。
3. **外部支付系统不可用/超时**：
   - **抢购下单**：**不阻断抢购、零少卖**！保留 `PENDING_PAYMENT` 订单（兜底截止 = 订单创建 + 15 分钟，`payment_sync_state='PENDING'`）由 RocketMQ 延迟自产自销 + 稀疏扫表异步补建，补建成功后重算截止时间 = 补建成功 + 15 分钟（FR-9.2、AC-22）；
   - **用户主动获取未建出的支付单**：返回 `PAYMENT_UNAVAILABLE`（FR-9.2）；已建出支付单直接读 DB 返回不受影响；
   - **超时取消任务**：`queryPaymentStatus` 异常/熔断时**暂缓取消**（FR-11.2、AC-6 C），杜绝误取消已支付订单；
   - **退款调用**：保持 `REFUNDING` 异步重试至明确结果，1 分钟内告警（FR-15.2）。
4. **Redis 不可用/单分片故障**：
   - **抢购提交**：**Fail-Closed** 返回 `SYSTEM_BUSY`（禁止降级直穿 MySQL，防雪崩与超卖，不留僵尸库存）；
   - **活动浏览**：读 L1 Caffeine 宽限缓存；
   - **凭证查询**：通过受限 Bulkhead 直接回查 MySQL（超限返回 `SYSTEM_BUSY` 保护数据库）；
   - **订单支付/取消**：正常写 MySQL，取消订单行置 `redis_synced=0` 并发 `seckill-redis-sync` 延迟消息，Redis 恢复后自动补回；ShedLock（Redis Provider）在 Redis 故障期短暂暂停抢锁，恢复后 5 分钟内全部追赶收敛；若发生 Redis 数据丢失，先触发从 MySQL 权威重算预热再放开抢购入口。
5. **MySQL 主库不可用/主备切换**：
   - 短暂切换（< 5 秒）：RocketMQ 缓冲已中签消息，消费者退避重试，恢复后自动落单（仍满足 10 秒终态）；
   - 持续不可用（> 5 秒）：MySQL 熔断器触发 + MQ 积压告警联动入口熔断，新抢购请求快速返回 `SYSTEM_BUSY`；支付回调返回非成功状态（503），触发支付侧重发（FR-10.8）；恢复后 `ReservationRecoveryJob` 清理/重投未完成预占，对账确认无超卖与少卖归因。
6. **RocketMQ 不可用**：
   - 中签路径同步发送失败立即执行 Redis 回滚 Lua 并返回 `SYSTEM_BUSY`（零僵尸库存）；
   - **外部库存扣减、支付补建与 Redis 取消回补不受 RocketMQ 阻断**：主交易正常提交 `seckill_order` 状态字段，`seckill_order_async_compensate` 检测到 MQ 不可用时自动降级直驱外部 RPC/Redis 完成补偿！
7. **Nacos 不可用**：依靠客户端本地磁盘快照缓存继续使用已发现下游地址与最近有效配置，不影响线上交易。
8. **应用单实例/全集群强杀重启（NFR-8、AC-5）**：无状态内存依赖；重启后自动基于 MySQL 稀疏状态字段、Redis 预占账本与 RocketMQ 持久化日志恢复全部在途凭证、超时扫描与异步补偿，RPO = 0，RTO ~15–30 秒（远小于 5 分钟上限）。

### Rationale
针对每类依赖按“安全底线 vs 可用性底线”精确分类（Auth/Redis/Ops SKU 校验 Fail-Closed；外部库存/支付建单异步缓冲保成交；超时核验 Fail-Safe 防误杀），在保证超卖 = 0 的前提下最大化成交率与减少系统原因少卖。

### Alternatives Considered
- **Redis 故障时降级直连 MySQL 执行抢购**：50,000 QPS 直穿 MySQL 会瞬间拖垮整个数据库，连带导致已中签用户的支付回调和订单查询全部不可用。已否决。
- **支付查询失败时默认按未支付超时取消**：会导致支付系统抖动期间已支付用户被错误取消订单，引发大面积客诉与退款风暴，且直接违反 FR-11.2 与 AC-6。已否决。

---

## R7. 限频、缓存一致性与模块化 Profile 兼容策略

### Decision
1. **全局单用户限频（C-4、BR-18、NFR-13、AC-17）**：
   - 使用 Redis Lua **精准滑动时间窗口**（基于 ZSET 或定长环形时间戳 List/Hash 存储最近 5 次毫秒时间戳，淘汰 `now - 1000ms` 之前记录，`< 5` 则写入并放行，TTL = 2s）。
   - **为什么不用固定窗口 `INCR + EXPIRE 1s`？** 固定窗口存在临界突发 2 倍穿透（第 0.9s 放 5 次 + 第 1.1s 放 5 次 = 0.2s 内放 10 次），会导致 NFR-13（超出拦截率 ≥ 99%、误判 ≤ 0.1%）不达标！每用户最多存储 5 个 8 字节时间戳（~80 字节，TTL 2 秒），50,000 活跃用户仅占 ~4 MB Redis 内存，精确度近 100%！
2. **缓存与 ≤ 1 秒可见性保障（FR-13.4、FR-14.3、AC-21、AC-25）**：
   - **活动配置缓存**：未进入 T-5m 锁定窗的活动**不写 Caffeine、直查 MySQL**（未开抢活动流量极低，运营整量修改/取消在 10 节点零延迟强一致立即生效，满足 FR-3.5 / AC-14 / AC-28 且无需跨节点 Pub/Sub）；进入 T-5m 锁定窗后写入各节点本地 Caffeine 缓存 **30 分钟**（此时彻底锁定不可变，开抢峰值期零穿透 DB）；
   - **C 端库存标识（`IN_STOCK` / `SOLD_OUT`）**：各节点 Caffeine 本地短缓存（TTL = 500 ms），到期各自独立回源 Redis，天然保证售罄与回补后 ≤ 1 秒可见（FR-13.4、AC-21），10 节点合计仅 ~40 QPS 轻读 Redis；
   - **运营库存查询（FR-14）**：直接按活动 ID 查询 MySQL `seckill_campaign_sku`（单活动 ≤ 300 行，主键范围扫描 < 3 ms，且运维 QPS 极低），天然在事务提交后毫秒级反映变化（≤ 1 秒），在静默/对账时严格满足四项守恒，高并发下不加锁读（FR-14.4）。
3. **兼容项目默认构建与 `-Pintegrations` Profile（README.md & `docs/implementation-standards.md` §7）**：
   - 当前 `infrastructure/pom.xml` 默认构建仅含 `caffeine`，全部中间件依赖位于 `integrations` profile。
   - **架构约定**：`application` 定义全部出站端口与指标端口；`infrastructure` 提供两套实现：
     - `inmemory` / `standalone` 默认适配（仅依赖 JDK + Caffeine + Spring，支持 `mvn clean verify` 无外部中间件一键启动及单测/端到端逻辑验证）；
     - `integrations` 生产适配（由 `@ConditionalOnProperty` + `@ConditionalOnClass` 激活，提供 MySQL/MyBatis-Plus/Flyway、Redis/Lua、RocketMQ、gRPC/Resilience4j、ShedLock、Nacos 完整实现，支持 `mvn -Pintegrations clean verify` 及 Testcontainers 集成测试）。

### Rationale
滑动窗口 Lua 以极低内存精准达成 NFR-13；双 Profile 适配完全遵循项目现有 `pom.xml` 与 CI 双门禁规范，无需破坏任何既有模块边界。

### Alternatives Considered
- **把所有中间件依赖移出 `integrations` profile 放进默认依赖**：破坏 README 明确要求的“默认构建可以在没有外部服务的环境中启动”及双构建门禁规范。已否决。
- **使用 Guava / 本地内存限频替代 Redis 限频**：10 台无状态实例间请求经负载均衡打散，单机限频会造成单用户有效阈值放大至 10×5 = 50 req/s（或单机设为 0.5 req/s 误杀正常流量），无法满足 NFR-13。已否决。
