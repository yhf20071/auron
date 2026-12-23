<!--
- Licensed to the Apache Software Foundation (ASF) under one or more
- contributor license agreements.  See the NOTICE file distributed with
- this work for additional information regarding copyright ownership.
- The ASF licenses this file to You under the Apache License, Version 2.0
- (the "License"); you may not use this file except in compliance with
- the License.  You may obtain a copy of the License at
-
-   http://www.apache.org/licenses/LICENSE-2.0
-
- Unless required by applicable law or agreed to in writing, software
- distributed under the License is distributed on an "AS IS" BASIS,
- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
- See the License for the specific language governing permissions and
- limitations under the License.
-->

# Auron Native 引擎堆外内存管理改进方案

| 项目 | 内容 |
|---|---|
| 状态 | 方案草案，尚未实施 |
| 基线 | commit `fb879f5a`，分支 `v9.0.0-multi-arch` |
| 范围 | Spark 集成下的 native 引擎堆外内存 |
| 配套复核 | [production-sql-native-memory-review.md](production-sql-native-memory-review.md)（同基线） |

文中的行号均以基线 commit 为准。第 3 节列出的问题都是 master 上既有的，不是该分支引入的。
路径均相对于仓库根目录。

## 1. 结论

当前 native 引擎的内存模型是**软预算加事后溢写**，不是硬性准入控制。
`(executorMemory + memoryOverhead − Runtime.maxMemory()) × spark.auron.memoryFraction` 只是水位线的分母，没有任何路径会拒绝或阻塞一次分配。

这套机制对已注册的 5 类算子是完整的：sort、hash agg、shuffle 写、RSS shuffle 写、hybrid join 的 bucket 重分区。
但有几处分配完全不经过内存管理器，其中窗口函数那条可以无上限增长。

方案拆成 8 个独立 PR：

- PR-1：消掉唯一无上限的路径。
- PR-2、PR-3：让当前不可见的大块分配进入记账。
- PR-4：用 jemalloc 统计替代被 Java 堆污染的 RSS 水位线。
- PR-5：超限时把 executor 级失败降为 task 级失败。
- PR-6：限制单个 batch 过大造成的上报间增量。
- PR-7：让被 Spark 放弃的 task 在 native 侧及时停下。
- PR-8：让每个 task 的线程数和 `spark.task.cpus` 一致。

触发这次整理的生产案例见第 9 节。

## 2. 现状

### 2.1 预算推导

1. Spark 侧 `NativeHelper.totalMemory`（`spark-extension/src/main/scala/org/apache/spark/sql/auron/NativeHelper.scala:51`）等于 executor memory 加 memory overhead，driver 侧用 driver memory。它不含 `spark.memory.offHeap.size` 和 pyspark memory，因此偏保守。
2. `NativeHelper.nativeMemory` 等于 `totalMemory` 减去 `Runtime.getRuntime.maxMemory()`。
3. 该值经 `JniBridge.callNative(nativeMemory, …)` 传入 native 侧，由 `Java_org_apache_auron_jni_JniBridge_callNative`（`native-engine/auron/src/exec.rs:79`）执行 `MemManager::init(nativeMemory × spark.auron.memoryFraction)`。
4. `RuntimeMemManager` 是进程级单例（`OnceCell`），同一 executor 的所有并发 task 共用，首次初始化的值生效。

### 2.2 控制层次

| 层 | 机制 | 位置 |
|---|---|---|
| 记账 | 5 类 `MemConsumer` 每批上报估算用量，`mem_used_percent()` 按 fair share 计算 | `native-engine/auron-memmgr/src/mem_manager.rs` |
| 触发 | 水位线取逻辑与物理两者的最大值。L1 到 L2 之间只溢写最大的可溢写 consumer，达到 L2 后上报者自己溢写 | `native-engine/auron-memmgr/src/runtime_spill_coordinator.rs` |
| 逻辑水位线 | （所有 consumer 的上报量加 JVM direct buffer）除以托管预算 | `Mem::logical_watermark` |
| 物理水位线 | 进程 VmRSS 超过 (堆 + overhead) × `spark.auron.process.vmrss.memoryFraction` 时为 1.0，否则为 0.0。仅 Linux 有值 | `Mem::physical_watermark` |
| 溢写去向 | 优先写 JVM on-heap execution pool（可被 Spark 再落盘），否则写 Spark `diskBlockManager` 临时文件 | `native-engine/auron-memmgr/src/spill.rs` |
| 静态上限 | `batchSize` 10000 行、建议批 8MB、k 路归并 1MB、hash join build 128MB 后回退 hybrid join | 各配置默认值 |
| 取消 | `isTaskRunning()` 检查，但只在扫描循环、shuffle 写缓冲、UDF 和 UDTF 回调、出错路径上进行（问题 7）；`finalize()` 取消流并关闭 tokio runtime | `native-engine/auron/src/rt.rs` |

### 2.3 相关配置的默认值

| 配置 | 默认值 | 含义 |
|---|---|---|
| `spark.auron.memoryFraction` | 0.6 | 托管预算占 overhead 的比例 |
| `spark.auron.memory.spill.watermarkL1` | 0.8 | 低于它不溢写 |
| `spark.auron.memory.spill.watermarkL2` | 0.9 | 达到它后上报者自己溢写 |
| `spark.auron.memory.spill.maxSpillingConsumers` | 2 | 设计上限制并发溢写数，实际不生效（问题 3） |
| `spark.auron.process.vmrss.memoryFraction` | 0.9 | 进程 RSS 上限占 (堆 + overhead) 的比例 |
| `spark.auron.batchSize` | 10000 | 每批行数 |
| `spark.auron.suggested.batch.memSize` | 8MB | 建议批内存大小 |
| `spark.auron.suggested.batch.memSize.multiwayMerging` | 1MB | k 路归并的批内存大小 |
| `spark.auron.hybrid.join.mem.threshold` | 128MB | build 侧缓存超过它就回退 hybrid join |
| `spark.auron.hybrid.join.rows.threshold` | 100000000 | 同上，按行数 |
| `spark.auron.hybrid.join.group.mem.threshold` | 16MB | hybrid join 每个 bucket group 的目标内存 |
| `spark.auron.enable.window` | true | 窗口算子是否转 native |

## 3. 已确认的问题

| 编号 | 级别 | 问题 | 证据 |
|---|---|---|---|
| 1 | P0 | 全分区窗口无上限缓存且不记账 | `execute_window`，`native-engine/datafusion-ext-plans/src/window_exec.rs:227` |
| 2 | P0 | 没有准入控制，选不出可溢写 consumer 时只告警 | `elect_largest_spillable_consumer`，`runtime_spill_coordinator.rs:216` |
| 3 | P1 | 溢写并发上限是死代码 | `active_consumers`，`runtime_spill_coordinator.rs:141` |
| 4 | P1 | 物理水位线被 Java 堆的 RSS 污染 | `physical_watermark`，`mem_manager.rs:97` |
| 5 | P2 | hash join build 侧阈值是静态的且不记账 | `execute_build_hash_map`，`broadcast_join_build_hash_map_exec.rs:161` |
| 6 | P2 | agg 归并阶段按每个 spill 200KB 记账 | `AggTable::output`，`native-engine/datafusion-ext-plans/src/agg/agg_table.rs:227` |
| 7 | P1 | Spark 放弃一次 attempt 后，native 计算会跑到自然结束 | `is_task_running` 的调用点；`NativeHelper.scala:111` |
| 8 | P2 | 每个 task 的 tokio 运行时默认按节点核数开线程 | `NativeExecutionRuntime::start`，`native-engine/auron/src/rt.rs:109` |

**问题 1。** `percent_rank`、`cume_dist`、`lead` 需要 complete partition（`requires_full_partition`，`native-engine/datafusion-ext-plans/src/window/mod.rs:119`）。
没有 PARTITION BY 时，`execute_window` 把整个 task 输入存进 `staging_batches`，随后的 `concat_batches` 再整体复制一份。
`NativeWindowBase.requiredChildDistribution` 在 `partitionSpec` 为空时是 `AllTuples`，即整个数据集收到单个分区。
Spark 自己的 `WindowExec` 是可溢写的，native 路径不是。

**问题 2。** `update_mem_used` 永远返回成功，没有准入控制。`!spillable`、`new_used <= old` 或 `new_used <= min_trigger_size()` 的 consumer 在 `runtime_spill_coordinator.rs:291` 直接返回，不查询水位线，既不 spill 也不告警；内存来自未注册算子时连上报都没有。只有可 spill 且增长的 consumer 会进入协调器，水位达到 L1 后选不出可溢写 consumer 时才有限流 warn。

**问题 3。** `active_consumers` 在整个 crate 里从未被写入，所以 `spark.auron.memory.spill.maxSpillingConsumers` 不起作用，`WaitAndRetry` 不可达。
水位线达到 L2 后所有上报者同时溢写。现有测试只用单 consumer，没有覆盖这个上限。

**问题 4。** 上限是 0.9 × (堆 + overhead)，而 VmRSS 包含常驻的 Java 堆。默认 10% overhead 时上限约为 0.99 × 堆，堆基本常驻就会得到 1.0。
它还是二值、无滞回、只在 Linux 有值，且只在 consumer 上报时采样。
默认构建也没有设置 `malloc_conf`，allocator 滞留的页不可见。

**问题 5。** build 侧先缓存最多 128MB 才回退，期间不记账；之后 `coalesce_batches_unchecked` 和 `JoinHashMap` 还各占一份。
这个阈值不随预算和 task 并发度缩放。生成的 hash map 在整个 probe 期间驻留，同样不记账；缓存路径下它以 `Weak` 被同 executor 的并发 task 共享。

**问题 6。** `output()` 一开始就 `set_spillable(false)`，之后按 `spills.len() × 200000` 上报。
实际驻留的是所有 spill cursor 的桶数据加合并用的表，spill 多时可能接近预算本身。sort 的归并（`ExternalSorter::output`，`native-engine/datafusion-ext-plans/src/sort_exec.rs:796`）按 cursor 的实际用量上报，这里没有对齐。

**问题 7。** native 侧只在扫描循环、shuffle 写缓冲、UDF 和 UDTF 回调、出错路径上调用 `is_task_running()`，排序、归并、join、聚合这些最耗时的阶段都不检查。
Spark 侧主代码里只有 `SparkAuronAdaptor.isTaskRunning()` 和 Arrow 导入路径检查中断，native 的输出迭代器（`NativeHelper.executeNativePlan`、`AuronCallNativeWrapper.loadNextBatch`）没有。
`close()` 只由 task 完成监听器、task 失败监听器和迭代器读尽触发（`spark-extension/src/main/scala/org/apache/spark/sql/auron/NativeHelper.scala:111`），任务线程还在 native 里时不会被调用。
所以 speculation 或 stage 取消放弃一次 attempt 后，native 计算会继续占用 CPU 和内存直到自然结束。
`cancel_all_tasks`（`native-engine/datafusion-ext-plans/src/common/execution_context.rs:727`）用 `try_send` 往通道里塞错误，通道满时会被静默丢弃。

**问题 8。** `spark.auron.tokio.worker.threads.per.cpu` 默认是 0，此时 `NativeExecutionRuntime::start` 不设置 `worker_threads`，tokio 按进程可见的核数开 worker 线程。
每个 task 一个运行时，线程数等于并发 task 数乘以节点核数。
算子之间是流水线并发，单个 task 实际能占用多个核，`spark.task.cpus=1` 的资源假设不成立。

## 4. 目标与非目标

目标：

- 消掉唯一无上限的堆外路径（问题 1）。
- 让当前不可见的大块分配进入记账（问题 5，window 的 staging）。
- 给出可信的 native 内存总量信号，替代被污染的 RSS 水位线（问题 4）。
- 超限时把 executor 级失败降为 task 级失败。
- 限制单个 batch 过大造成的上报间增量。
- 让被 Spark 放弃的 task 在 native 侧及时停下（问题 7）。
- 让每个 task 的线程数和 `spark.task.cpus` 一致（问题 8）。

非目标见第 10 节。

## 5. 方案

### 5.0 实施顺序与依赖

| PR | 内容 | 主要改动位置 | 依赖 | 规模 |
|---|---|---|---|---|
| 1 | window planner guard | Spark 侧 2 个文件加 1 个配置 | 无 | 小 |
| 2 | 不可 spill 消费者，hash join build 侧记账与自适应回退 | `auron-memmgr` 加 3 个 join 文件 | 无 | 中 |
| 3 | window 记账 | `window_exec.rs` | PR-2 | 小 |
| 4 | jemalloc stats 物理水位线 | Cargo features、`system_stats`、`mem_manager` | 无 | 中 |
| 5 | task 级失败 | `runtime_spill_coordinator.rs` | PR-4 | 小 |
| 6 | 切分超大 batch | `execution_context.rs`、`array_size.rs` | 无 | 小 |
| 7 | native 侧任务存活检查 | `auron-memmgr`、`sort_exec.rs`、`SparkAuronAdaptor.java` | 无 | 小 |
| 8 | tokio 线程数默认值 | `rt.rs`、配置默认值 | 无 | 小 |

从 PR-1 开始，按编号顺序实施。建议从 master 切分支，不放在 `v9.0.0-multi-arch` 上，两者主题无关。
两处例外：PR-7 对应生产案例里"CPU 和内存降不下来、作业不结束"的现象，可以提前到 PR-2 之后；PR-8 改的是默认值，要先跑性能基线再动。

三条会改变做法的相互影响：

- **PR-2 和 PR-3 要配 PR-5 才完整。** 不可 spill 占用会抬高全局水位线，其他 task 会变成每批都溢写，而占用者自己不受约束。
- **PR-5 只对有记账的路径生效。** 没有 PR-2 和 PR-3，window 和 build 侧不会走到失败检查。
- **PR-6 有两个实现陷阱。** 内存大小按整块 buffer 上报，多个切片同时在世时会被高估；切分逻辑如果再用这个值判断，会死循环。

### PR-1：window planner guard

**目标**：无 PARTITION BY 的全分区窗口不再转 native，交回 Spark 可溢写的 `WindowExec`。

**改动点**

- 在 `spark-extension/src/main/scala/org/apache/spark/sql/auron/AuronConverters.scala` 加谓词 `isFullPartitionWindow(exec)`：`partitionSpec` 为空，且窗口表达式里有 `PercentRank`、`CumeDist` 或 `Lead`。名单要和 Rust 的 `requires_full_partition()` 一致，两处互相加注释。
- 转换入口（第 332 行）的条件改为 `enableWindow && !isFullPartitionWindow(e)`。在第 415 行附近的原因分支加一条，沿用现有 "Conversion disabled" 日志格式。
- `AuronConvertStrategy.scala:179` 同步加条件，避免策略标签和实际转换不一致。

**配置**：`spark.auron.enable.window.fullPartition`，默认 `false`。

**测试**

- 新增用例，用 `AuronQueryTest.isNativeOrPassThrough` 断言三种情况：`percent_rank() OVER (ORDER BY …)` 不转 native；带 PARTITION BY 的仍然转；`rank() OVER (ORDER BY …)` 仍然转。
- 新增一个把 `spark.auron.enable.window.fullPartition` 设为 `true` 的用例，保证无分区的 native 路径仍有覆盖。目前没有 Spark 侧用例覆盖这条路径。
- 现有用例不受影响：`AuronQuerySuite` 的 cume_dist 和 percent_rank、`AuronWindowSuite` 的 lead 都带 PARTITION BY；`AuronExecSuite` 的 "NativeWindowExec percent_rank requires ORDER BY" 直接构造 `NativeWindowExec`，不经过转换入口。

**回滚**：把配置设为 `true`。

### PR-2：build 侧记账与自适应回退

**目标**：build 侧的 staging 和 hash map 进入记账；executor 拥挤时早于 128MB 回退 hybrid join。

**改动点**

- **通用组件**。在 `native-engine/auron-memmgr/src/mem_manager.rs` 新增 `PinnedMemConsumer`，以 `spillable=false` 注册，`spill()` 返回 `Ok(())`，`Drop` 时注销。接口是 `register(name)`、`set(bytes).await` 和 `bytes()`。
- **map 大小**。`native-engine/datafusion-ext-plans/src/joins/join_hash_map.rs` 加 `mem_size()`，覆盖 data batches、key columns、`row_offsets` 和 table 里的 Vec。`JoinHashMap` 加一个可选的 tracker 字段，默认 `None`。
- **staging 阶段**。`native-engine/datafusion-ext-plans/src/broadcast_join_build_hash_map_exec.rs` 的 `execute_build_hash_map` 每推一批就上报累计大小。
- **probe 阶段**。`native-engine/datafusion-ext-plans/src/broadcast_join_exec.rs` 的 `collect_join_hash_map_without_caching` 对整张 map 挂一个 tracker 并上报一次。collect 阶段逐批累加。

**规则**

- 回退条件在现有两个静态阈值之外，增加 `mem_used_percent()` 超过 `spark.auron.hybrid.join.build.memoryFraction`。只在 staging 超过 16MiB 时评估，避免小表每批调 JNI。静态阈值保留做兜底。
- 不回退时，在 coalesce 之后和建完 map 之后各上报一次，反映约 2 倍的瞬时峰值。发出后归零。
- 回退后 staging 被 repartitioner 逐批消费时相应递减，避免和 repartitioner 的缓冲重复计数。
- tracker 随最后一个 `Arc<JoinHashMap>` 释放而注销，所以缓存路径多 task 共享时只记一次。
- hybrid 的分组 map 不记，它受 16MB 的 group 阈值约束。

**测试**

- memmgr 单测：pinned 占用会压缩 spillable consumer 的 `mem_used_percent` 分母；pinned 上报永远不会得到 `DoSpill`。
- 小预算下 build 侧早于 128MB 回退，写法可复用 `hybrid_fallback_metrics_exclude_output_wait`。
- 两个 task 共享缓存 map 时，`total_used` 只计一次。
- 4 个 join 测试文件里执行 build 路径但没有 `MemManager::init` 的测试，补上初始化。

**回滚**：把配置设为 100，关闭自适应触发，静态阈值仍生效。

### PR-3：window 记账

**目标**：window 的 staging 进入记账。

**改动点**

- `native-engine/datafusion-ext-plans/src/window_exec.rs` 的两个 `requires_full_partition` 分支各注册一个 `WindowStaging`，每推一批上报累计值。流式分支不注册。
- `flush_window_batches` 里 `concat_batches` 之后上报"原批加拼接批"，发送后归零。

**覆盖范围**：通过配置重新打开全分区 native 的情况，以及带 PARTITION BY 的倾斜分组。

**测试**：现有 8 个 window 测试补 `MemManager::init`；新增一个断言上报值在分组边界归零。

### PR-4：jemalloc stats 物理水位线

**目标**：用 native 侧的实际常驻内存替代 RSS，作为物理水位线的来源。

**背景**：默认 `release` profile 的 `buildWithFeatures` 为空，只启用 `jemalloc` feature。`tikv-jemalloc-sys` 默认 feature 不含 `stats`，build.rs 会传 `--disable-stats`，所以默认构建里统计是编译掉的。
`jemalloc-pprof` 是单独的 profile，它同时打开 `profiling` 和 `unprefixed_malloc_on_supported_platforms`，后者在 JVM 进程里需要单独评估，不适合当生产默认。

**改动点**

- `native-engine/auron-memmgr/Cargo.toml` 加 `jemalloc-stats`，只依赖 `tikv-jemalloc-ctl`。
- `native-engine/auron/Cargo.toml` 加同名 feature 并并入 `default`，`jemalloc-pprof` 也包含它。只开 `stats`，不开 `profiling` 和 `unprefixed`。
- `native-engine/auron-memmgr/src/system_stats.rs` 加 `get_native_allocated()` 和 `get_native_resident()`。读之前 advance epoch，结果按 50ms TTL 缓存，因为 ctl 有全局锁。
- `Mem::physical_watermark()` 在有 stats 时改为"native 常驻达到 托管预算 × `spark.auron.memory.nativeResidentFactor`"触发，降到 0.95 以下才解除。没有 stats 时保持原 RSS 行为。RSS 数值只进日志。
- `dump_status()` 增加 native allocated 和 resident。

**统计能做什么**

- 替代 RSS 物理水位线，一次解决堆混入、二值、仅 Linux、allocator 滞留不可见四个问题。
- 区分真实占用和 allocator 滞留，滞留应该 purge 而不是继续溢写。

**统计不能做什么**

- 不能替代每 consumer 的估算。统计是进程级的，并发 task 共用，无法归因。
- tokio 多线程加跨线程释放，也使线程级计数不能反映存活量。
- 所以估算仍是快速路径，jemalloc 总量做权威总量。"总量减去估算之和再减基线"就是未记账量。

**测试**

- 水位线函数把 resident 作为注入参数来测，写法同现有的 `PRESSURE`。
- 真实读数放在 Spark 集成测试里看日志，因为 `auron-memmgr` 单测不经过 jemalloc，而 `auron` 是纯 cdylib。

**多架构**：stats 会改变 jemalloc 的 configure 参数，x86_64、aarch64、macOS 三条流水线都要重跑。feature 变化会让构建缓存自动失效。

**回滚**：关掉 feature 即回到 RSS 行为。

### PR-5：task 级失败

**目标**：超限时让单个 task 失败，而不是整个 executor 被容器 kill。

**理由**：executor 被 kill 的代价是全部 task、shuffle 数据、executor 失败计数和重新申请。task 异常只重试该 task。

**规则**

- 在 `update_consumer_mem_used_with_custom_updater` 里，不可 spill 的 consumer 上报增长（超过 16MiB）时，满足两个条件就返回 `AURON_NATIVE_MEMORY_EXCEEDED` 错误：
  - native 常驻超过硬线，硬线是 `nativeResidentFactor` 的 1.2 倍。
  - 它是进程内最大的不可 spill consumer。
- "最大者失败"和现有"选举最大可 spill consumer"对称，避免误杀被挤压的无辜 task。
- 硬线也带滞回：触发后要降到硬线的 0.95 倍以下才解除，避免在阈值附近反复失败。
- 只在 PR-4 的信号可用时启用。

**配置**：`spark.auron.memory.failTaskOnNativeOverLimit`，默认 `true`。

**局限**：它是止损不是预防。native 失败目前没有回退 Spark 的机制，重试仍是 native。确定性原因重试同样失败，到 `spark.task.maxFailures` 后作业仍会失败。

**测试**：注入 resident，断言最大的不可 spill 上报者失败，较小者不失败，可 spill 上报者不走这条路径。

**回滚**：把配置设为 `false`。

### PR-6：切分超大 batch

**目标**：限制两次上报之间的增量，以及下游单批的临时量。

**现状**：只限制合并。行数超过 `batchSize / 4` 或达到 2MB 的批原样透传，`push_batch` 也只合并小批。行数有界但字节数没有，宽行场景下一批可以很大。
`coalesce_with_default_batch_size` 有 20 处调用。

**改动点**

- `native-engine/datafusion-ext-plans/src/common/execution_context.rs` 的透传分支（第 183 行）：单批超过 `suggested_batch_mem_size()` 且行数大于 1 时，按"目标大小 × 行数 ÷ 实际大小"估算每片行数。
- 切片直接放进 `completed_batches`，不再经过大小判断，保持顺序。单行超大的批无法切分，原样透传。
- `native-engine/datafusion-ext-commons/src/arrow/array_size.rs` 对切片按比例估算。定宽类型用 values buffer 宽度、变宽用 offsets buffer 推导父批行数，其余类型不缩放。

**收益**：窄行场景基本是空操作，宽行场景收益明显。Java 侧 `NativeHelper.executeNativePlan` 会把整批物化成堆上的 `UnsafeRow`，切分同时约束了 JNI 边界处的堆峰值。

**限制**：`slice` 是零拷贝，底层 buffer 不释放。它不减少 window、build 这类 staging 的总量。explode 的输出只按行数限制，切分点要放在它之后才覆盖得到。

**测试**：超大批被切成多片且顺序不变；切片估算的单测。

### PR-7：native 侧任务存活检查

**目标**：Spark 放弃一次 attempt 后，native 计算在一个 batch 的时间内停下。

**改动点**

- **集中检查点**。在 `update_consumer_mem_used_with_custom_updater` 里检查 `is_task_running()`。所有已注册的 consumer 每批都会走到这里，排序、shuffle 写、聚合的输入阶段一次覆盖。
- **补上归并和 join**。`ExternalSorter::output` 的输出循环、sort-merge join 的游标推进各加一次检查。这两个阶段不产出 batch，集中检查点覆盖不到。
- **补充存活信号**。`SparkAuronAdaptor.isTaskRunning()` 目前只看 `TaskContext` 的 `isCompleted()` 和 `isInterrupted()`。发起 `callNative` 时记下 task 线程，它的中断标志也计入判断。native 的检查发生在 tokio 线程上，所以不能直接用 `Thread.currentThread()`。
- 检查不通过时返回 `task completed/cancelled`，和 `cancel_all_tasks` 现有的错误文案一致。
- `cancel_all_tasks` 的 `try_send` 失败时至少打一条日志。

**成本**：`is_task_running()` 是一次 JNI 调用，每批多一次。上线前用基准确认开销。

**测试**：把 `is_task_running` 做成可注入的闭包，断言排序输入、归并输出、聚合输入三处在中断后都返回错误。

**回滚**：没有配置开关，还原代码即回滚。检查只在任务被放弃后才会生效，不影响正常运行的任务。

### PR-8：tokio 线程数默认值

**目标**：每个 task 的 worker 线程数不超过 `spark.task.cpus`，和 Spark 的资源核算一致。

**改动点**：`spark.auron.tokio.worker.threads.per.cpu` 的默认值从 0 改成 1，`rt.rs` 的计算逻辑不变。溢写用的 `spawn_blocking` 线程池不受影响。

**风险**：算子之间的流水线并发度下降，扫描解码和计算不再重叠在多个核上，可能影响吞吐。

**测试**：单元测试断言配置为 1、`spark.task.cpus` 为 1 时 `worker_threads` 等于 1；集成测试看 executor 的线程总数。

**回滚**：把配置设回 0。

## 6. 新增配置

| 配置 | 默认值 | 作用 | PR |
|---|---|---|---|
| `spark.auron.enable.window.fullPartition` | `false` | 是否把无 PARTITION BY 的全分区窗口转 native | 1 |
| `spark.auron.hybrid.join.build.memoryFraction` | `0.6` | build 侧 `mem_used_percent()` 超过它就回退 hybrid join。范围 (0, 100]，100 表示关闭 | 2 |
| `spark.auron.memory.nativeResidentFactor` | `1.25` | native 常驻达到托管预算的该倍数时触发物理水位线 | 4、5 |
| `spark.auron.memory.failTaskOnNativeOverLimit` | `true` | 超过硬线时是否让 task 失败 | 5 |
| `spark.auron.tokio.worker.threads.per.cpu`（已有配置） | 默认值从 0 改为 1 | 每个 CPU 核的 tokio worker 线程数。0 表示 tokio 按进程可见的核数开线程 | 8 |

## 7. 风险与应对

| 改动 | 收益 | 主要风险 | 应对 |
|---|---|---|---|
| PR-1 | 消掉唯一无上限的堆外路径 | 该 stage 回到 Spark 执行 | 这种查询本来就是单分区串行，性能损失有限 |
| PR-2 | 堵住高并发、小 overhead 下 N × 128MB 的隐性占用 | 负载越重越早回退 hybrid join；缓存路径重复计数 | 保留 128MB 静态兜底；tracker 绑定 map 的生命周期；默认值待基准校准 |
| PR-3 | 让 window 的占用可见 | 无 | 无 |
| PR-4 | 修正被污染的物理水位线 | 改 jemalloc 编译参数，所有产物都要重验 | 只开 `stats`；三条架构流水线重跑；关掉 feature 即回滚 |
| PR-5 | 把 executor 级损失降为单 task 重试 | 判据不准会误杀正常 task | 只用 native-only 信号；限定最大不可 spill consumer；加滞回；提供关闭开关 |
| PR-6 | 限制上报间增量和 JNI 边界处的堆峰值 | 切片后的内存大小被高估 | 记账改为按比例估算；切片不再经过大小判断 |
| PR-7 | 被放弃的 task 及时释放 CPU 和内存 | 每批多一次 JNI 调用 | 上线前用基准确认开销 |
| PR-8 | 线程数与资源核算一致 | 流水线并发度下降，可能影响吞吐 | 先跑改动前的性能基线再对比；设回 0 即回滚 |

## 8. 验收标准

- **压测**：小 overhead、高并发加宽行，不再出现 executor 级 OOM，超限时 task 以 `AURON_NATIVE_MEMORY_EXCEEDED` 失败。
- **窗口**：`percent_rank() OVER (ORDER BY …)` 在大表上不转 native，日志能看到跳过原因。
- **性能**：默认配置下跑 TPC-H 和 TPC-DS，溢写次数和耗时与改动前持平。
- **日志**：退出时的 `mem manager status` 能看到 native resident，且低于水位线。
- **被放弃的 task**：task 被 kill 后一个 batch 的时间内，对应的 `auron-native-stage-*` 线程退出。
- **线程数**：executor 的线程数不超过并发 task 数乘以 `spark.task.cpus`，再加上溢写用的阻塞线程池。

## 9. 生产案例与排查

> **2026-12-23 补充**：生产实际运行的是 `v8.0.0-rc0` + Spark 3.4.2，不是本文代码基线 `fb879f5a`；并且开关 A/B 显示关闭 Auron 后同样 SQL 运行 1 小时没有 CPU/内存飙升。本文第 9 节的假设按当前分支基线写成，未包含 8.0.0 默认关闭 hash join fallback、旧 `MemManager` 等差异。按新证据重排的生产原因与措施见 [production-sql-native-memory-review.md](production-sql-native-memory-review.md) 第 0 节（修订 2）；其中把 SHJ build 侧未记账、SMJ 热点 key 全组缓冲和 Tokio 线程数提到了更前面。

### 9.1 现象

生产环境开启 auron 加速的两条 Spark SQL，表现一致：YARN 节点 CPU 飙高，600G 内存几乎占满，其中一条作业没有自动结束。

原因尚未用日志确认。下面是两条 SQL 的特征、按可能性排序的假设、排查步骤和临时缓解。

### 9.2 两条 SQL 的特征

- **大量全量排序。** 第一条的窗口函数要按 `(cust_id, CNT_PTY_ACCT_NUM, tx_dt, tx_tm)` 排序一年的交易明细。第二条有 20 多个按 `cust_id` 的 join，两边都大时走 sort-merge join，每个输入都要排。
- **单个 task 里同时存活很多 consumer。** 第二条的 `vt_prod_temp_m2` 是 11 次 left join 加聚合。它落在同一个 stage 时，一个 task 里同时有 12 个排序器。
- **查询结构放大。** 第一条的 CTE 多处引用，`tmp_mxsj_in` 和 `tmp_mxsj_out` 各 3 次，`tmp_mxsj_cu_st_in` 5 次。两条 SQL 都有 `count(distinct)`，走 Expand 成倍复制行。第一条 `union` 的两个分支文本相同，外层已经 `distinct`，去掉一个结果不变。

native 托管预算只有 0.6 × `memoryOverhead`，按 executor 进程共享，和堆大小无关。堆再大，排序能用的内存也只有这一点，还要被所有并发 task 和每个 task 里的所有 consumer 均分。

### 9.3 假设

| 编号 | 假设 | 对应问题 | 解释的现象 |
|---|---|---|---|
| A | 溢写风暴 | 4 | CPU 飙高，作业极慢 |
| B | 归并阶段不可溢写，内存无上限 | 2、6 | 节点内存占满 |
| C | 堆内溢写占满堆 | 按设计工作，不是缺陷 | 节点内存占满，GC 抢 CPU |
| D | 被放弃的 task 在 native 侧继续跑 | 7 | CPU 和内存降不下来，作业不结束 |
| E | tokio 线程按节点核数开 | 8 | CPU 飙高 |
| F | YARN 没有强制容器内存上限 | 运维层 | 表现为节点吃满，而不是 OOM |

- **A**。executor 堆很大、overhead 用默认的 10% 时，物理水位线恒为 1.0（问题 4）。任何 consumer 上报超过 16MiB 就被溢写，排序产生大量小 run，之后是高扇入的归并加反复编解码。jemalloc 默认不急着把释放的页还给 OS，RSS 降不下来，触发就一直持续。
- **B**。12 个归并器同时在一个 task 里，乘上并发 task 数，这部分内存可以远超 overhead。选不出可溢写 consumer 时没有任何东西让它停下来。
- **C**。大堆 executor 下，堆使用率低于 90% 时溢写优先写 JVM 堆（`isOnHeapAvailable`）。节点内存被占满的部分可能主要是堆，堆接近满时 GC 线程会抢 CPU。"内存占满"本身不一定是 native 超了。
- **D**。见问题 7。前提是开着 speculation，或者运行中发生过 stage 取消。
- **E**。见问题 8。
- **F**。容器内存不被强制时，超限的表现是节点被吃满，而不是 task 失败。

### 9.4 排查步骤

1. **预算。** executor 日志里 `mem manager initialized with total memory` 那一行就是托管预算。同时确认堆、overhead、`spark.executor.cores` 的配置。
2. **是否溢写风暴。** 搜 `spill coordinator elected`，看 `mem_used` 是不是只有十几 MB。搜 `found NO spillable consumer`，看其中的 `logical watermark` 是不是远低于 0.8，是则说明触发的是物理水位线。
3. **内存归属。** Spark UI 的 executor 指标里对比堆内存和堆外内存。再用 `pmap -x <pid>` 看大块匿名内存是 JVM 堆区域还是 jemalloc 的大块映射。
4. **是否有被放弃的 task 还在跑。** `top -H -p <pid>` 看名为 `auron-native-stage-S-part-P-tid-T` 的线程，和 Spark UI 里在跑的 task 对比，多出来的 tid 就是。`/proc/<pid>/status` 的 `Threads` 能看出线程总数。
5. **join 策略。** 用 `explain cost` 看物理计划，重点是 sort-merge join 的数量，以及 CTE 是否被重复计算。

### 9.5 临时缓解

| 手段 | 对应假设 | 说明 |
|---|---|---|
| `spark.auron.process.vmrss.memoryFraction=1.0` | A | 物理水位线退到容器边界。溢写日志立刻变少，则假设成立 |
| 调大 `spark.executor.memoryOverhead`，或调小 `spark.executor.cores` | A、B | 提高每个 task 的预算份额 |
| `spark.auron.tokio.worker.threads.per.cpu=1` | E | |
| 关闭 speculation | D | PR-7 落地前止血 |
| 调低 `spark.auron.onHeapSpill.memoryFraction` | C | 溢写更早落盘，代价是磁盘 IO |
| 把多处引用的 CTE 落成中间表，第二条拆成几段执行 | 全部 | |
| 开启 YARN 容器内存强制 | F | 把节点吃满变成 task 失败 |

## 10. 不在本次范围

- window 真 spill。三个 processor 都以"整分区在一个 batch 里"为前提，需要两遍扫描或可随机访问的溢写存储。先看 PR-1 的回退频率再定。
- 溢写并发上限（问题 3）。启用 `WaitAndRetry` 后，spill 没有释放内存时等待者不会被唤醒，需要补唤醒并加超时。
- agg 归并阶段记账（问题 6）。
- 跨 task 的推送式溢写。现有设计只在 consumer 自己上报时溢写，被选举本身不会触发动作。

## 11. 流程约束

每个 PR 独立通过以下检查。PR 模板的 AI 披露填 `Generated-by`。

```bash
./dev/reformat --check
cargo test -p <改动的 crate>
./auron-build.sh --pre --sparkver 3.5 --scalaver 2.12 --sparktests true
```

## 12. 假设与待验证项

- 以上结论来自代码阅读，没有运行验证。
- 第 9 节的假设来自 SQL 文本和代码阅读，没有看到 executor 日志、内存配置和物理计划，原因未确认。
- Spark 放弃一次 attempt 时的具体信号（`TaskContext` 是否被标记中断、是否中断线程）没有对照 Spark 源码核实，PR-7 实施时要先确认。
- "堆常驻导致物理水位线恒为 1.0"是由公式和 JVM 常见行为推出的，需要用日志里的 `proc resident` 和 `total` 确认。
- jemalloc-ctl 的 MIB 名和读取开销没有实测。
- 默认值 0.6 和 1.25 是按公式推的起点，需要基准校准。
- PR-1 之后窗口以下的子树是否保持 native 没有核实，不影响结果正确性。
- `AggTable` 的用量是估算值，没有逐个核对变长累加器是否被低估。
