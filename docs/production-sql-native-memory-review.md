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

# 生产 SQL 高 CPU/内存与 native 堆外内存 Review（修订 2：v8.0.0 + Spark 3.4.2）

| 项目 | 内容 |
|---|---|
| 日期 | 2026-12-23（修订 2） |
| 生产基线 | `v8.0.0-rc0` @ `f2a603ae` + Spark 3.4.2 |
| 当前分支对照 | `v9.0.0-multi-arch`（代码基线 `462d77e1`，后续 docs commit 不改代码）；相对 v8.0.0 为 168 个 commit、375 个文件；与 `master` 的 merge-base 为 `1d7d1380` |
| master 参照 | `c9d050f4`（包含当前分支 fork 之后才合入的修复；review 后已 cherry-pick 其中 8 项，见文首状态更新） |
| 对照文档 | [native-memory-management.md](native-memory-management.md)（同基线的治理方案草案） |
| 输入 | 2 条生产 SQL 的 7 张截图（第 1 条 2 张，第 2 条 5 张）；补充生产运行时（8.0.0 + Spark 3.4.2）和 Auron 开关 A/B 结果 |
| 性质 | 代码阅读 + SQL 结构分析；**没有** 拿到 Spark UI、物理计划、executor 配置或现场内存分解，所以原因是按可能性排序的假设 |

截图里的 SQL 没有空格、部分字符被水印遮挡。下文只保留判断所需的结构，不保证逐字还原；表名、列名以截图辨认结果为准。

> 本文件初版的代码基线是当前分支 `v9.0.0-multi-arch`。补充生产版本后，**生产判断以第 0 节为准**；第 1～8 节保留为当前分支的复核细节和通用治理清单，其中涉及 8.0.0 的适用性已在本节逐项注明。

> **状态更新（第 9 节 review 之后）**：当前分支随后 cherry-pick 了第 9 节中 8 个直接候选：`b3c5a50e`（#2762）、`dba02c95`（#2834）、`7df392e0`（#2840）、`9e85b4ec`（#2800）、`3aa50b83`（#2843）、`2714b35d`（#2845）、`c5fbe387`（#2852）、`c90770cb`（#2865）。因此第 0、3、9 节中关于当前分支尚未包含这些修复的描述，是 review 当时的状态；按当前 HEAD，这批修复已经进入分支。剩余问题和最终排序见第 10 节。

---

## 0. 修订 2：生产 v8.0.0 + Spark 3.4.2 下的重新判断

### 0.1 两条新事实如何改变结论

1. **生产版本不是初版使用的当前分支。** v8.0.0-rc0 到当前分支有 168 个 commit、375 个文件的变化，内存管理器、hash join 的大 build 侧 fallback、Spark 内存预算、DataFusion/Arrow 都不一样。初版里的 L1/L2 水位线、`active_consumers` 从未写入、`spark.auron.hybrid.join.*` 默认值等事实属于 v9；**8.0.0 的旧 `MemManager` 没有这些字段/配置**。初版第 3、4 节不能当作生产 8.0.0 的代码证据，生产代码事实见 0.2、0.3。

2. **Auron 开关 A/B 是现在最强的证据。** 关闭 Auron 后同一 SQL 运行约 1 小时、被人为 kill，但没有内存和 CPU 飙升；打开 Auron 才出现。这把“SQL 自身 fanout 是根因”的权重降为“放大条件”：同样的 SQL 和数据，在 Spark 自己的 join/sort/agg 内存管理与溢写机制下可以稳定地运行得很慢，而不是把 CPU/内存打爆。如果仅 fanout 就足以打满节点，关掉 Auron 也应出现同样现象。现在应优先找 **native 路径独有的、不受内存约束的分配和 CPU 放大**。A/B 目前只有定性结论；还需要确认两次运行的 executor、并发、AQE、stage 和观察窗口一致，并补齐分时内存/CPU 曲线。

3. **SQL 侧的问题仍然值得改，但不再是“Auron-on 才飙升”的直接解释。** 初版第 2 节的 fanout、`Expand`、宽聚合和重复扫描可以解释“为什么要跑 1 小时”，也可以放大 native 的任何缺陷；但它应与“为什么只有 native 失控”分开排序。生产优先动作见 0.4、0.5。

4. **“600G 节点内存几乎占满”仍不能直接等同于 native 堆外泄漏。** 8.0.0 的 native 预算默认约为 `(executorMemory + overhead − maxHeap) × 0.6`；默认 10% overhead 时约等于 6% executor 内存（v8 `NativeHelper.scala:51-79`、`exec.rs:79-82`）。进程 RSS 还包括 JVM 堆、Metaspace、线程栈、direct buffer、on-heap spill，节点统计还可能有文件缓存。A/B 只能说明差异在 Auron/native 这一侧，不能说明 600G 全部是 native 分配；必须先看 `/proc`、`jcmd`、cgroup 和 executor 日志的分解。

### 0.2 8.0.0 上的可能原因

#### P0-1：native hash join 的大 build 侧在 8.0.0 默认没有上限

这是 **8.0.0 与当前分支之间最直接、最需要先验证的差异**；前提是这条 SQL 的某个大 join 在物理计划里是 `ShuffledHashJoin`。

- 8.0.0 的 `spark.auron.smjfallback.enable` 默认是 `false`（`v8.0.0:spark-extension/src/main/java/org/apache/auron/spark/configuration/SparkAuronConfiguration.java:230-236`）。
- `v8.0.0:native-engine/datafusion-ext-plans/src/broadcast_join_build_hash_map_exec.rs:151-190` 中，**只有** `smj_fallback_enabled` 为 true 才累计行数/大小并检查 10M 行、128MB；默认 false 时 `staging_batches` 会保留整个 build 输入。输入结束后 `coalesce_batches_unchecked` 再拼成一份数据（额外一份内存）并 `JoinHashMap::create_from_data_batch`。staging、合并副本和最终 hash map **全程没有注册 `MemConsumer`，不记账、不溢写、不会拒绝**。
- 也就是说，v8 的 10M/128MB 阈值在默认配置下根本不会执行；实际约束是“没有约束”，不是 128MB。两条 SQL 都有大 join 的候选：第 1 条交易明细自连接和多路关联，第 2 条 11 个月 `LEFT JOIN` 链和最终多路 `left join`。若 build 侧不是广播的小表，而是大/倾斜的 shuffle 分区，build 输入本身以及 hash map 就可以把单个 task 的内存推到很大；`cust_id`、`cnt_pty_acct_num` 都是可能出现大 build/热点 key 的列。
- 当前分支已经改了默认：`spark.auron.hybrid.join.enable` 默认 true，超过 128MB 或 1 亿行会转 bucket 化的 hybrid join（4096 个 bucket、16MB 一组），`BucketRepartitioner` 是注册过的可溢写 consumer（`broadcast_join_build_hash_map_exec.rs:153-275`，`BucketRepartitioner` 的注册在 225 行）。但初始 staging 仍然可以先积累到 128MB 不记账，且 build map 本身仍无 tracker。**若计划里有大 build 的 SHJ，这是 8.0→当前分支最相关的修复，升级可能让告警明显缓解。**
- 验证：看 `EXPLAIN FORMATTED`/Spark UI 的 join 类型；若是 `ShuffledHashJoin`，看 build 侧行数/字节、`build_hash_map_time`/`input_batch_mem_size`、对应 stage 的 peak execution memory。按作业关 `spark.auron.enable.shj`（或 8.0 上打开 `spark.auron.smjfallback.enable` 并观察）做 A/B 可以确认。

#### P0-2：native sort-merge join 对同一个 key 组的两侧全量缓冲

这条在 8.0.0 和当前分支都存在，**当前分支没有修**；它是否命中取决于物理计划是不是 `SortMergeJoin`。

- 8.0.0 `v8.0.0:native-engine/datafusion-ext-plans/src/joins/smj/full_join.rs:130-215` 的 `FullJoiner::join` 在 key 相等时，把两侧属于同一 key 的行先全部收进 `equal_lindices`/`equal_rindices`（`while l_equal && r_equal` 扫完整组）再输出；`StreamCursor` 要保留索引指向的整个组的 batch。这些 buffer 没有 `MemConsumer`，不能 spill，也没有上限。
- 当前分支的 `group_merge` 只是把这个逻辑改成按 group 处理，仍然是整个 group 缓冲；master 上的 `20b0dd20`（#2853，“Stream one-sided hot key groups in native sort-merge joins”）才把它改成按 batch 流式消费。它在当前分支 fork 之后，**只在 master 上，不在当前分支**。
- Spark 的 `SortMergeJoinExec` 用 `ExternalAppendOnlyUnsafeRowArray` 缓冲匹配行，达到阈值会溢写；这正好能解释“关闭 Auron 时慢但不飙升”。而且 Spark 默认 `spark.sql.join.preferSortMergeJoin=true`，生产如果没有改过这个默认值，两条 SQL 中非 broadcast 的等值 join 更可能是 SMJ 而不是 SHJ。**因此如果计划是 SMJ，本条应与 P0-1 并列最高嫌疑，甚至更可能。**
- 验证：看计划的 join 类型；对 `cust_id`/`cnt_pty_acct_num` 等 key 统计每组行数（最大、P99、总乘积），确认是否存在热点 key；按作业关 `spark.auron.enable.smj` 做 A/B，或试用/合入 master 的 #2853。native 的 `sort_merge_join_exec` 指标和 stage 内存可以辅助判断。

#### P1-3：8.0.0 旧 `MemManager` 的 RSS 阈值被 Java 堆污染，且各 consumer 独立溢写

这通常不单独解释“峰值内存到 600G”，但能解释“CPU 飙升 + 溢写风暴”。代码见 `v8.0.0:native-engine/auron-memmgr/src/lib.rs:303-423`：

- 托管预算本身只有约 6% executor 内存，远小于关闭 Auron 时 Spark 可用的 executor 内存。同样的 sort/agg 在 native 下会更早、更频繁地 spill；这能放大 CPU 和耗时，但不解释超过预算的内存增长——那部分来自未入账分配（见 P0-1、P0-2）。

- 每次可溢写 consumer 的内存**先更新、后判断**；满足 `total_overflowed || consumer_overflowed || proc_overflowed`、`new_used > 16MiB` 且 `new_used > old_used` 时，若 `new_used > consumer_mem_min`（公平份额的 1/8）就调用该 consumer 自己的 `spill()`，否则 Wait 10 秒。没有分配前的拒绝，也没有 L1/L2 水位线、没有“先只溢写最大 consumer”的协调。**初版的 `active_consumers`/L2 死代码问题不适用于 v8**（旧管理器没有这个字段）；但旧版同样没有并发的硬上限。
- `proc_overflowed` 的阈值是 `VmRSS > 0.9 × (executorMemory + overhead)`（`lib.rs:366-374`），而 `getTotalMemoryLimited()` 返回的 `NativeHelper.totalMemory` 包含 Java 堆（`v8.0.0:spark-extension/src/main/scala/org/apache/spark/sql/auron/NativeHelper.scala:51-79`）。默认 10% overhead 时阈值约等于 0.99 × executorMemory；JVM 堆常驻接近上限时就很容易为真。RSS 还包含 direct buffer、线程栈、on-heap spill。
- 当未记账的 join buffer 把 RSS 推高后，所有已登记、正在增长且超过 1/8 公平份额的 sort/agg/shuffle consumer 都可能各自 spill。spill 的序列化、压缩、写盘花 CPU；on-heap spill 把 native 内存搬到 JVM 堆，RSS 不下降，水位继续为高，于是下一批再次 spill。**这可以把 P0-1/P0-2 的一个未记账峰值放大成持续的 CPU 飙升。** 旧版 `Wait` 10 秒也无效：它只在“已入账的 consumer 会释放”时有用，未入账的 join buffer 不在其中。
- 当前分支改成了共享 `RuntimeMemManager` + `RuntimeSpillCoordinator`（L1=0.8 选最大、L2=0.9 各自），理论上比旧版更有协调；但初版指出的“无硬准入”“`active_consumers` 从未写入”“join 不记账”仍在。升级会减轻、不会自动解决。

#### P1-4：每个 task 的 Tokio 运行时默认按节点核数开线程

`v8.0.0:auron-core/src/main/java/org/apache/auron/configuration/AuronConfiguration.java:42-48` 的 `spark.auron.tokio.worker.threads.per.cpu` 默认 0；`v8.0.0:native-engine/auron/src/rt.rs:107-139` 在 `worker_threads_per_cpu * task_cpus == 0` 时不给 `worker_threads`，Tokio 按进程可见的全部核数开 worker。每个 task 一个 runtime，同一 executor 上 N 个 task 就会有 N × 节点核数 条 `auron-native-stage-*` 线程。这和“Auron 打开后 CPU 飙升”高度吻合，也可以贡献线程栈、JVM attach 的内存；但它不是堆外 join buffer 的根因。

这个问题当前分支仍是默认 0；master 的 `b915bdce`（#2762）才把默认改成 1，并在提交说明里记录了 64 核机器上曾出现约 7.4 万条 native 线程。可以先用 `spark.auron.tokio.worker.threads.per.cpu=1` 做一次按作业的 A/B，并数 `jstack` 里的 `auron-native-stage-*` 线程数。

#### P1-5：8.0.0 忽略 Spark 的 memoryOverheadFactor（仅当生产改过默认值时）

8.0.0 `NativeHelper.scala:51-61` 固定用 `max(10% × executorMemory, 384MiB)` 计算 overhead，不读取 `spark.executor.memoryOverheadFactor` / `spark.kubernetes.memoryOverheadFactor`；当前分支的 `65b67d95`（#2568）才修正。**如果生产把这些 factor 设成 >0.10，8.0.0 的 nativeMemory 预算和进程 RSS 阈值都会小于 Spark 的真实内存预算，导致更早、更频繁的 spill（CPU 上升），但它本身不会让 join map 有界。** 若没有显式设置 factor（默认 0.10 且 min 384），这一条不成立，无需作为主因。请同时核对 executor 日志里 `memory total: ..., onheap: ..., offheap: ...` 与实际 Spark 配置。

另外，pom 的 spark-3.4 profile 编译依赖是 3.4.4，生产运行时是 3.4.2。补丁级差异一般不构成内存问题，但应确认 fat jar 是按 `spark-3.4` shim 构建而不是误拿 3.5 的 shim；先用 `NativeHelper` 初始化日志和 shim 版本确认，再排除。

#### P2-6：手动 kill 后 native 可能不立即停止；SQL 放大仍然存在

- v8 的 `is_task_running()` 同样只覆盖扫描、shuffle 写缓冲、UDF/UDTF 和出错路径，不覆盖排序、归并、join、聚合；master 的 #2835（`338b2f5f`）才补上取消后等待 batch 的挂起检查。若“kill”只是取消 Spark task 而不是杀 executor，已经启动的 native 长阶段可能继续跑，因此 CPU/内存不会立刻下降。这解释的是“为什么停不下来”，不是最初的飙升。
- 初版第 2 节和问题 6 仍成立：`count(distinct)` 带来的 `Expand`、11 个月明细的 fanout、宽 agg 的 `AggTable::output` 按 `spills.len() × 200000` 记账等，都会把进入 native join/sort 的数据量和 spill 量放大。它们不解释 A/B 差异，但可能解释 1 小时耗时；在修 native 缺陷的同时仍应做行数验证和 SQL 改写。
- 两条 SQL 没有 `percent_rank`/`cume_dist`/`lead`，`row_number()` 和 running `sum()` 是 streaming window，**全分区 window staging（初版问题 1）不是本次触发点**。这一点没有变化。

### 0.3 8.0.0 与当前分支的关键差异

| 维度 | v8.0.0-rc0 | 当前分支 `v9.0.0-multi-arch` | 对本次的意义 |
|---|---|---|---|
| hash join 大 build | `smjfallback.enable=false` 默认；默认整个 build staging → coalesce → map，全部不记账、不溢写 | `hybrid.join.enable=true` 默认；128MB/1 亿行后 4096 bucket、16MB group；bucket repartitioner 可溢写 | **最相关的版本改进**；若计划是 SHJ，优先升级到这一版 |
| build side 选择 | 按大小等统计选边 | 同样，且当前分支没有 master 的 skew-aware 选择 | master #2843/#2865 才按最大 shuffle 分区和 AQE 运行时大小选边；倾斜 build 仍可能选中热键侧 |
| SMJ 热点 key | 整个 key 组两侧缓冲 | 同样（group_merge） | 8→当前分支**没有修**；master #2853 才流式化 |
| 内存管理器 | 旧单级 `MemManager`：total/consumer/proc 三阈值 → Wait 10s 或自己的 spill；无 L1/L2 | 共享 manager + coordinator：L1/L2、选最大；但 `active_consumers` 未写入，L2 并发上限无效 | 当前行为不同，但不是硬准入；升级仍需观察 spill 风暴和未记账内存 |
| Spark overhead | 固定 10%、min 384MiB | #2568 按 Spark factor | 只有在 production 设置非默认 factor 时才相关 |
| Tokio 线程 | 默认 0（每 task 全部核数） | 默认 0 | master #2762 才默认 1；先设 1 做 A/B |
| 任务取消 | 长阶段不检查 | 同样；master #2835 才补等待挂起 | 可解释手动 kill 后继续占资源 |
| DataFusion/Arrow | 旧版本 | DataFusion 55.2/Arrow 59.2 升级 (#2656) | 不是已知内存修复，升级需功能/性能回归 |
| 其它内存修复 | — | #2514 的 spill IO 失败记账、#2350 sort shuffle 的 spill 锁、#2423 的 RSS shuffle 阈值 | 范围较小，不能解释本次主要现象 |

**结论：升级到当前分支不等于拿到所有相关修复。** 当前分支有 hybrid join 默认开启和内存管理器重写，这是 8.0→当前分支最可能相关的两项；但 #2853（SMJ 热点 key）、#2843/#2865（SHJ 选边）、#2762（Tokio 线程默认）、#2835（取消 hang）都在当前分支 fork 之后的 master 上，**不在当前分支**。只比较 v8.0.0 和当前分支会漏掉它们。第 9 节按问题逐项 review 了这 49 个 master-only commit，并给出可合入的 commit 清单和组合。

### 0.4 立即可做的事（0～1 天，不改代码）

1. **先拿计划和分时数据，不要先调大 `memoryOverhead`。**
   - 对两条 SQL 取 `EXPLAIN FORMATTED`/Spark UI：标记每个大 join 是 `SortMergeJoin` 还是 `ShuffledHashJoin`，build 侧是谁；确认有没有 `Expand`、`Window`、`Sort`、AQE 拆分后的 stage。
   - 看 stage 的 per-task `spill (memory/disk)`、`peak execution memory`、GC 时间、task duration 长尾；看 native `build_hash_map_time`、`input_batch_mem_size`、`mem_spill_count/size`。
   - executor 上同一时刻采集：`jcmd <pid> GC.heap_info`、`jcmd <pid> VM.native_memory summary`、`jstack <pid> | grep auron-native-stage | wc -l`、`/proc/<pid>/status`、`/sys/fs/cgroup/memory.current|max`；日志里找 `memory total: ... onheap: ... offheap: ...`。
   - 最关键的行数验证：SMJ 的 join key 两侧每组最大/前 N 大行数；SHJ 的 build 侧总行数/字节；`count(distinct)` 实际行数、`Expand` 前后行数；如果 fanout 很大，它也解释前面的慢。

2. **按作业做单变量 A/B（不要全局改）：**
   - 若计划是 SMJ：`spark.auron.enable.smj=false`（把 SMJ 交回 Spark），观察 CPU/内存是否立刻恢复。这是验证 P0-2 最直接的办法。
   - 若计划是 SHJ：8.0.0 上设 `spark.auron.smjfallback.enable=true`（可同时把 `spark.auron.smjfallback.mem.threshold` 降到 32～64MB，默认 128MB），或设 `spark.auron.enable.shj=false` 做对照。注意 fallback 到 native SMJ 后仍可能命中 P0-2 的热点 key 缓冲，必须继续看内存。
   - 当前分支（不是 8.0.0）可保持 `spark.auron.hybrid.join.enable=true`；建议把 `spark.auron.hybrid.join.mem.threshold` 从 128MB 降到 32～64MB、按基准决定是否降低 1 亿行的 rows threshold。
   - `spark.auron.tokio.worker.threads.per.cpu=1`（单独一轮；同时数线程数）。
   - 若计划里确实有 `Expand`，再试 `spark.auron.enable.expand=false`；第 1 条的窗口全是 streaming window，`spark.auron.enable.window=false` 只作为独立对照，不要期待它解决全分区问题。
   - 减少单 executor 的并发 task（降低 cores 或增加 executor）会同时减少 N × join buffer 和 N × Tokio 线程，是短期止血；但会让本来 1 小时的查询更慢，需权衡。
   - 在 8.0.0 上 `spark.auron.smjfallback.enable` 默认就是 false；先确认生产没有人为改成 true、以及 `spark.auron.enable.shj/smj/expand/window` 的实际值，否则 P0-1 的默认前提不成立（若已经为 true，则直接看阈值/回退后的 SMJ 路径）。
   - 如果 `spark.executor.memoryOverheadFactor`/k8s factor 被设成非默认值，8.0.0 要么升级到含 #2568 的版本，要么设置显式 `spark.executor.memoryOverhead` 使其与真实 overhead 一致，作为预算修正。
   - `spark.auron.memory.spill.maxSpillingConsumers` 在当前的 v9 是死代码；**8.0.0 根本没有 L1/L2/该配置**，不要把它当保护或移植它来调。

3. **暂时规避与监控**：可以让这两条作业继续 `spark.auron.enable=false`（作业级），或只关闭最可疑的 native join；不要全局关闭。上线改动前，先记录两轮的 CPU/RSS/native/spill 曲线和耗时。

### 0.5 升级/合入建议

1. **如果这两条 SQL 的大 join 是 SHJ：** 当前分支的 hybrid join 默认开启是最直接的修复方向；升级后用 0.4 的阈值和 A/B 验证。若 build 侧严重倾斜，还需 master 的 #2843/#2865 选边修复。
2. **如果大 join 是 SMJ：** 当前分支也没有修；需要 master 的 `20b0dd20`（#2853）或把它移植到生产版本；否则 `spark.auron.enable.smj=false` 才是立即可用的止血。
3. **CPU 方面**：先做 `spark.auron.tokio.worker.threads.per.cpu=1` 的 A/B；要固化为默认值需要 master 的 #2762（当前分支/8.0.0 都是 0）。手动 kill 后资源不回落，需要 #2835 或至少确认 kill 的是 executor 进程。
4. **代码侧仍需补的通用治理**（对 8.0.0 和当前分支都成立）：join build staging/coalesce/map 与 SMJ group buffer 都用 pinned `MemConsumer` 记账并设上限；分配前准入；用 jemalloc 的 allocated/resident 而非包含 Java 堆的 RSS；修复 `active_consumers`/溢写并发；补运行中内存与 spill 的周期日志（`dump_status()` 目前只在退出时打，OOM/kill 来不及）；窗口全分区 staging 和 agg 归并的记账继续按 [native-memory-management.md](native-memory-management.md) 处理。

### 0.6 初版 8 个问题在 8.0.0 的适用性

| 初版问题 | 8.0.0 是否成立 | 与本次的关系 |
|---|---|---|
| 1 全分区 window 不记账 | 成立 | **低**：SQL 没有 `percent_rank`/`cume_dist`/`lead`，`row_number`/running sum 是 streaming window |
| 2 无准入，事后 spill | 成立（旧 `MemManager` 同样是先记账后判断，Wait 也不是准入） | 高 |
| 3 `active_consumers` 死代码 | **不适用 v8**（旧管理器没有该结构），但旧版也没有并发溢写上限 | 中（当前分支的问题） |
| 4 RSS 被 Java 堆污染 | 成立（0.9 × totalMemory 含堆） | 高（CPU spill 风暴） |
| 5 hash join build 不记账 | 成立且更重（默认连 fallback 阈值都不启用） | **最高**（若计划是 SHJ） |
| 6 agg 归并按 200KB/spill 记账 | 成立 | 中高（宽聚合大量 spill 时） |
| 7 取消后 native 仍继续 | 成立 | 中（手动 kill 后不回落） |
| 8 每 task Tokio 线程按节点核数 | 成立（默认 0） | 高（CPU/线程内存） |
| 新增：SMJ 热点 key 全组缓冲 | 成立；当前分支也未修 | **最高**（若计划是 SMJ） |
| 新增：忽略 Spark memoryOverheadFactor | 成立（仅非默认配置时） | 低～中 |
| 新增：旧管理器各 consumer 独立 spill | 成立 | 中～高（CPU 放大） |

---

## 1. 证据与边界

> 本节的代码行号对应**当前分支** `fb879f5a`；生产 v8.0.0 的旧 `MemManager`、join 默认值和预算计算不同，见 0.2、0.3。不要把本节的 L1/L2、`active_consumers` 等结论直接套到 8.0.0。

已确认的代码事实（当前分支）：

- 预算：`NativeHelper.scala:49-86` → `NativeHelper.nativeMemory = totalMemory − Runtime.maxMemory()`；`native-engine/auron/src/exec.rs:79-82` 执行 `MemManager::init(nativeMemory × memoryFraction)`。`auron.memoryFraction` 默认 0.6（`AuronConfiguration.java:31-36`）。
- 全局单例、所有并发 task 共享预算：`RuntimeMemManager` 由 `OnceCell` 构造，native 侧是进程级。
- 逻辑水位线：`(total_used + jvm_direct) / total`；物理水位线：Linux VmRSS > `(堆+overhead) × 0.9` 时为 1，否则 0（`mem_manager.rs:96-119`，`system_stats.rs:18-52`）。两者取最大值。
- 事后溢写：`update_consumer_mem_used_with_custom_updater` 先改记账，再决定是否 spill；新值没有增长、`new_used <= 16MiB`、或 consumer 不可溢写时不会走到 spill（`runtime_spill_coordinator.rs:255-297`）。**没有任何分配前的拒绝/阻塞路径。**
- L1/L2 协调器：L1 和 L2 之间只选举一个最大可溢写 consumer；L2 以上本意是限制并发数，但 `active_consumers` 在整个 crate 只被声明和读取，从未被写入（`runtime_spill_coordinator.rs:43,109,125,141`），所以 L2 以上每个上报增长的可溢写 consumer 都会 `DoSpill`。
- 可溢写消费者实际覆盖：`ExternalSorter`、`AggTable`、shuffle / RSS shuffle repartitioner、hybrid-join bucket repartitioner。以下大块内存不进入这个列表：join build 的 hash map/staging、window staging（全分区路径）、`Expand` 输出、各算子读入/写出的 batch、agg 归并时的 work set。
- 当前分支相对 9.0 fork point 的 13 个代码 commit 有 33 个文件变更，但 **不涉及上述内存相关文件**（这是相对 fork point 的增量，不是相对生产 8.0.0 的增量）。分支的 decimal Sum/Avg 兼容改动只把 Decimal Sum 的状态从单个 Decimal 换成 `(sum, isEmpty)`（`agg/decimal_sum.rs`，`NativeAggBase.scala:310-320`），并在 `mem_used` 中显式计入 `non_empty` 位图。它可能增加少量状态/部分聚合输出的宽度（每 group 每个 decimal sum 多一个 boolean），但没有引入不记账的增长；正式发布前值得核对一次宽表 agg 的 spill/序列化开销。

仍未拿到的东西：`EXPLAIN`/Spark UI、stage 的 spill/GC/peak execution memory、`spark.executor.memory`、`memoryOverhead`、`memoryFraction`、每节点 executor 数、节点总内存的构成、是否有其他进程/多条 SQL 并发、是否开了 AQE。Auron 开关 A/B 证明“打开 Auron”会触发问题，但具体哪些算子转了 native 仍要看物理计划。所以下文是“应先验证的假设清单”，不是根因结论。

---

## 2. 两条 SQL 的结构与放大点

> 修订 2 说明：以下放大点仍然成立，但在 Auron 开关 A/B 之后，它们被定位为“放大条件/长耗时来源”，不是“只有 Auron 打开才飙升”的直接解释。最新根因排序见第 0 节。

### 2.1 第 1 条 SQL：交易关联 / 资金往来分析

```
tmp_01
  DM_V62_DPST_ACCT_BAL_EDWTAG(dt=20251231)
    → group by CORE_CUST_ID，HAVING 年日均余额 >= 500000

tmp_yxk
  DM_V62(dt 覆盖 2025 全年)
    inner join DM_V69_EXCHG_RATE_PARA_EDWTAG
      on CUR_CD = CUR_CD and data_dt = data_dt
         and dt ∈ 全年 and BANK_NUM = '001'
    inner join tmp_01 on CORE_CUST_ID
    → group by CORE_CUST_ID, DATA_DT
    → HAVING 当日折人民币余额 >= 500000
    → 外层 count(DISTINCT DATA_DT) >= 90

tmp_mxsj_cust_in
  DM_V65_CORP_CURR_DPST_CNT_PTY_EDWTAG（全年）
    → 过滤交易码、DEBT_CRDT_TYP_CD、cust_id in tmp_yxk、非空对手账户
    → group by cust_id, CNT_PTY_ACCT_NUM
    → HAVING sum(tx_amt_to_rmb) >= 500000
    → 每个 (cust_id, 对手账户) 一行，含 min(tx_dt) as tx_dt_50min

tmp_mxsj_in / tmp_mxsj_out
  上面这张明细表分别做“流入/流出”过滤
  → 两个窗口：
       sum(tx_amt_to_rmb) OVER (PARTITION BY cust_id, CNT_PTY_ACCT_NUM
                                ORDER BY tx_dt, tx_tm)
       row_number() OVER (同一窗口)
  → 再 inner join tmp_mxsj_cust_in，
  → tmp_mxsj_out 外层再筛 sum_amt_rmb_cnt_pty_out >= 500000

temp_result_1
  tmp_mxsj_in t1
    join tmp_mxsj_out t2 on t2.cust_id = t1.cust_id
                          and t2.CNT_PTY_ACCT_NUM = t1.CNT_PTY_ACCT_NUM
    join tmp_mxsj_cust_in t3 on 同上
    where 1=1 and t2.TX_DT >= t3.tx_dt_50min
  UNION
  反向（取 t2 的列）的同一组连接
  → 外层 row_number() OVER (PARTITION BY cust_id, CNT_PTY_ACCT_NUM
                             ORDER BY tx_dt, tx_tm)

最终结果
  DISTINCT（约 30 个字段）
    inner join 客户基本信息
    inner join 机构信息
  LIMIT 1000000
```

**放大点（按对本事故的可能影响排序）**

1. **交易级多对多自连接（最高嫌疑）。** `tmp_mxsj_in t1` 直接 `join tmp_mxsj_out t2`，只按 `cust_id + 对手账号` 关联；如果某账号有 `I` 笔流入记录、`O` 笔流出记录，join 结果就是 `I × O` 行，而不是按“最近 50 分钟”一对一匹配。`t3.tx_dt_50min` 是每个 `(cust_id, 账号)` 的 `min(tx_dt)`，是**账号级最早时间**，不是每对交易的时间差约束；它无法限制连接的行数。然后两条 `UNION` 各自取出 t1 或 t2 的列，可能再次放大。窗口 `row_number` 是在这个放大后的结果上排序，`LIMIT 1000000` 又在最后，不能阻止中间结果爆炸。
2. **汇率 join 可能扇出。** 条件是 `t2.data_dt = t1.data_dt and t2.dt ∈ 全年 and BANK_NUM='001'`。若 `DM_V69_EXCHG_RATE_PARA_EDWTAG` 以 `dt` 为快照日、`data_dt` 为生效日，同一个 `(CUR_CD, data_dt)` 在全年多个 `dt` 快照下会出现多行，则 365 天 × 每天的余额被成倍乘起来；`sum(acct_bal*rate)` 语义也会被改变。**必须核对 `(CUR_CD, data_dt, BANK_NUM, dt)` 的唯一性**；若本来只想用 `t1.dt` 当天的快照，应该补上 `t2.dt = t1.dt`（或先做去重/取最新一条）。
3. **`count(DISTINCT DATA_DT)` 的 `Expand`。** `tmp_yxk` 的内层已经 `group by CORE_CUST_ID, DATA_DT`，每个客户每个日期只有一行，因此外层 `count(DISTINCT DATA_DT)` 可直接改成 `count(*)`，`HAVING count(DISTINCT DATA_DT) >= 90` 可改成 `HAVING count(*) >= 90`。不改时，Spark 默认的 `RewriteDistinctAggregates` 通常会用 `Expand` 把行复制再按“分组键 + distinct 值”聚合；Auron 默认 `auron.enable.expand=true`（`SparkAuronConfiguration.java:474-478`），会把这个复制/聚合留在 native。对本查询，这既可能引入不必要的 shuffle，也会把行数翻倍。
4. **三个 window 的排序。** `tmp_mxsj_in`、`tmp_mxsj_out`、`temp_result_1` 各有 `PARTITION BY + ORDER BY`，至少三次全量大排序（输入是经过 join 的宽交易明细）。这里的 `row_number` / running `sum` 是流式 window（不需要全分区缓冲），但排序的 `ExternalSorter` 会占用预算并在压力下 spill；宽行 + 大基数 + 多并发 task 时，CPU 会主要花在比较、序列化和压缩上。
5. **重复扫描与重复计算。** `DM_V62` 被 `tmp_01` 和 `tmp_yxk` 扫两遍（一遍单日，一遍全年）；`DM_V65` 被 inflow / outflow 各扫一次，再被 `tmp_mxsj_cust_in` 扫一次；`tmp_mxsj_in/out` 又被最终 `UNION` 的两个分支重复使用。Spark 不会自动把 CTE 物化，不能假设公共子表达式只算一次。
6. **最终 `DISTINCT` + `LIMIT`。** 约 30 列宽的 distinct 要在放大后的结果上做 shuffle；`LIMIT 1000000` 是最后的 `GlobalLimit`，不会把窗口排序变成 TopN。
7. **其它需要确认的细节**：HAVING 中的日期函数是否是常量计算；`tmp_yxk` 的 `t2.dt` 过滤是否可下推并裁剪分区；`tx_amt_to_rmb`、`acct_bal` 的 decimal 精度/溢出；`sum() over (order by ...)` 的 RANGE 默认 frame 是否有影响（这是正确性，不是内存）。

### 2.2 第 2 条 SQL：AUM 客群分层 / 月日均

```
VT_V61_PAYROLL_AGEN_ORG_CUST_INFO
  DM_V61_PAYROLL_AGEN_ORG_CUST_INFO_EDWTAG（dt=20261130, Valid_Ind=1）
    left join DM_V62_CUST_ACCT_ATTR_EDWTAG
    left join DM_V61_INDV_CUST_VERF_BELG_INFO_EDWTAG
    含大量 CASE/trim/COALESCE 标准化

v_table_daifa_cust_id
  按 payroll_cust_id 汇总 Payroll_Agen_Amt，筛渠道/客户有效标志

vt_prod_type
  BDS_PBNK_V_PD_RETL_PROD_DIM_EDWTAG 的两位产品码（去重）

vt_prod_temp_m2
  t0 = SELECT DISTINCT cust_id FROM DM_V61_INDV_CUST_AUM_EDWTAG
         WHERE dt = '20261130' AND bank_num='001'
  LEFT JOIN 20261130 的 ...CUST_AUM_ACCT_BAL_DTL_EDWTAG p1
  LEFT JOIN 20261031 的 p2
  ...
  LEFT JOIN 20260131 的 p11          （共 11 个月）
    每条的 ON：pN.cust_id = t0.cust_id
              AND pN.DT = 对应月末
              AND pN.Acct_Bal_To_Rmb > 0
              AND pN.prod_unif_encd IN (SELECT prod_unif_encd FROM vt_prod_type)
  GROUP BY cust_id，得到 PBAL1..PBAL11（每月一个 SUM）

v_table_lq_total_chicang → 每月 PBAL 求和
v_table_lq_m_chicang →
  一个很大的 CASE（11 个月余额的多种组合，生成 chicanglm / chicang3m / chicang6m）

TMP_CUST_AUM
  再用 20261130 / 20251231 的 AUM、月日均、客户属性
  计算 bin_0、shangsong、aum_bal、aum_yrj、stl_dpst_bal...
  （含 TC 表、ICM 表、ADS t4/t5/t6、T11/T12/T14/T16 等大量连接）

最终
  t1 客户基本信息（20261130）
    left join 20261130 / 20251231 两个 AUM 快照
    left join ADS AUM 信息（两期）
    left join T11（TD、20261130）、T12（LYE、20261130）
    left join T14（ZLB、20261130）、T16（ZLB、20251231）
    left join ICM1、t6
  GROUP BY 1..7（dt、bin_0、XJBCOM_CONTR_IND、qianyue/chicang 类标志、
                chicanglm、chicang3m、chicang6m）
  count(DISTINCT cust_id)、count(DISTINCT CASE WHEN shangsong=1 THEN cust_id END)
  + 约 20~30 个 SUM(...)
  LIMIT 1000000
```

**放大点（按对本事故的可能影响排序）**

1. **11 个月明细的同客户 `LEFT JOIN` 链（最高嫌疑）。** `vt_prod_temp_m2` 的每个 `pN` 都是 `..._CUST_AUM_ACCT_BAL_DTL_EDWTAG`（`ACCT_BAL_DTL`，账户/产品粒度，不是客户粒度），但连接条件只有 `cust_id` 和过滤条件，没有账户号/产品号匹配。若客户在一个月有 `r_i` 行，连接结果就是 `r_1 × r_2 × ... × r_11` 行；即使每个月只有 2 个账户，2^11=2048 倍。之后 `GROUP BY cust_id` 再求和，得到的结果也会被重复放大。**必须先验证这张表每个 (cust_id, DT) 的行数分布**；若 >1，这条 SQL 的语义本身就有 fanout，不能只靠调内存解决。
2. **`T11` / `T12` 的 `GROUP BY 1,2` 还包含 `DATA_DT`，但最终只按 `cust_id` 连接。** 如果同一 `dt`、同一 `cust_id` 的 `DATA_DT` 有多个值，派生表每个客户会返回多行，最终聚合的 SUM 会被重复累加。需要确认 `DATA_DT` 在 `where dt=... and DATA_TYPE=TD/LYE` 下是否唯一；若不唯一，应在派生表里只留 `cust_id` 并把 `DATA_DT` 作为常量/过滤条件，或改成先按 (cust_id) 聚合。
3. **11 次月度余额扫描 + 后续十余次月快照扫描。** `vt_prod_temp_m2` 已经要扫 11 次 `...AUM_ACCT_BAL_DTL...`；最终还要分别扫 20261130 / 20251231 的 AUM、TD/LYE、ZLB、客户属性、收入费用等表，并为 T11/T12/T14/T16 各做一次 `group by cust_id`。**CPU 高是必然的**。分区裁剪/谓词下推有没有生效要看计划；如果一个月表里 `dt` 不是分区列，或者 `Acct_Bal_To_Rmb > 0` 无法下推，代价更大。
4. **最终两个 `count(DISTINCT cust_id)`。** 7 个分组维度基数很低（类型/客户层标志），而 distinct 值是大基数 cust_id。默认启用 Spark 的 RewriteDistinctAggregates 时，每一行通常会 Expand 两次，然后做“维度 + cust_id”级别的聚合；每个最终组的 distinct 集合可能包含数百万客户。相比 11 路 fanout，这个次之，但若计划确认有 `Expand`，它就是明确的放大点，且 Expand 在 native 默认启用。
5. **宽 hash 聚合状态。** `vt_prod_temp_m2` 每个客户 11 个 decimal sum，最终还有 20~30 个 sum。`AggTable` 的 `mem_used` 会把这些状态计入（`acc.rs` 的 `mem_used`），但预算很小、分组基数大时会频繁 spill。`AggTable::output` 把 147 行的 `set_spillable(false)` 打开了，而 spill 的归并阶段只按 `spills.len() × 200000` 记账（`agg_table.rs:227`）；归并时实际存在的 bucket acc table、map、cursors 远大于 200KB/spill。这个阶段会把进程推高，是文档问题 6 的具体体现。
6. **巨量 CASE 的 CPU 成本。** `v_table_lq_m_chicang` 的 CASE 比较 11 个 PBAL 的许多组合，逐客户逐行求值。它本身不缓存内存，但会显著增加 CPU；如果表达式被 Spark 优化成多次扫描/多次计算，成本更高（需看计划是否做了一次投影复用）。
7. **连接策略未知。** 最终几十个 `LEFT JOIN` 在 Spark 里可能是 `SortMergeJoin`（两侧全排序、spill），也可能是 `ShuffledHashJoin`（build 侧 hash map 大且**当前完全不记账**），还可能是错误的广播选择。无论哪种，宽表、大基数下都会放大内存；先确认每个 join 的 strategy 和 build side 的行数/字节数。
8. **`v_table_daifa_cust_id` 从截图看未出现在最终 FROM 中**，最终字段是 `sum(0) as daifa_amt`。若确实未引用，Spark 可能把它裁掉；若本应使用，则是业务遗漏。另外可检查 `vt_prod_type` 的 `IN` 子查询是否被复用（11 次 join 中每次都写了一遍），是否产生重复的广播/标量子查询。

### 2.3 两条 SQL 的共同放大机制

- **两条都有 `count(DISTINCT)` 引入的 `Expand`**：第 1 条在 `tmp_yxk`，第 2 条在最终聚合。若计划里有 `Expand`，单批的行/宽都会增加；`ExpandExec` 本身不缓存，但它把下游 agg 的状态和 shuffle 量成倍放大，而 auron 的 expand 转换默认开启。
- **两条都有多个窗口/大排序。** 第 1 条具体；第 2 条主要是聚合和 join 的 shuffle 排序。Sort 是可溢写、可记账的，但“可溢写”只意味着不会在单点无限增长，**不意味着便宜**：spill 的序列化、压缩、磁盘 IO、归并都要 CPU，这正是“CPU 飙高”最常见的来源。
- **两条都有多张宽表 join 与大量 COALESCE/SUM。** 行宽大导致每批字节数远大于 8MB 目标（行数 10000 只限制行数，不限制字节数；`execution_context.rs:179-188` 也只按行数/字节阈值透传），会更快触发 spill，并让窗口/聚合的峰值预算更容易被突破。
- **这两条都不需要文档 P0 的全分区窗口路径**（没有 `percent_rank`/`cume_dist`/`lead`）。所以本次排障不应先去改 `window_exec.rs`。

---

## 3. 当前分支（v9.0.0-multi-arch）的内存控制 re-review

> 这是**当前分支**的控制链，不是生产 8.0.0 的控制链。8.0.0 的旧 `MemManager` 是单级的，没有 L1/L2 和 `active_consumers`，两者的差异见 0.2、0.3。

### 3.1 控制链（代码实况）

```
Spark:
  spark.executor.memory + spark.executor.memoryOverhead
    − Runtime.maxMemory()
    = nativeMemory
  MemManager::init(nativeMemory × memoryFraction)        // 默认 0.6
    ↓ 进程级 OnceCell，所有 task 共享
  MemConsumer（sort/agg/shuffle/hybrid repartitioner）
    每批 update_mem_used(估算值)
      → 更新 total_used
      → 若 spillable 且增长 >16MiB
          → 逻辑水位 = (total_used + jvm direct) / budget
          → 物理水位 = RSS > 0.9 × (heap + overhead) ? 1 : 0
          → 取 max，进入 L1/L2 协调器
          → 决定 DoSpill / (不可达的) WaitAndRetry
    ↓
  spill：优先写 Spark on-heap execution pool，满/不可用才写 Spark diskBlockManager 临时文件
```

关键缺口（都是基线既有，文档已列出）：

- **没有准入**：`update_mem_used()` 不会在增长前拒绝或等待；超额后才可能 spill。`!spillable`、`new_used <= old` 或 `new_used <= min_trigger_size()` 的路径在 coordinators 之前就 return（`runtime_spill_coordinator.rs:291`），**既不 spill 也不告警**；只有进入 L1-L2 选举、且找不到可溢写者时才有 warn（`runtime_spill_coordinator.rs:215-238`）。
- **`active_consumers` 是死字段**：L1-L2 的 `!active_consumers.is_empty()` 恒假，L2 的并发上限恒不触发；`maxSpillingConsumers` 实际无效。开启 `WaitAndRetry` 前必须补“溢写完成唤醒 + 超时 + 死锁测试”，否则可能挂住。
- **RSS 水位线被 Java 堆污染**：默认 10% overhead 时上限约 `0.9 × 1.1 × heap`，堆常驻就接近 1.0；且二值、无滞回、只在上报时采样、仅 Linux。`on-heap spill` 会把 native 释放的内存搬进 JVM 堆，RSS 不会下降，水位更容易一直为 1，导致所有 spillable 每批都 spill（CPU 放大）。
- **未入账的内存**：
  - `BroadcastJoinBuildHashMapExec` 的 staging 和合并后的 map（`broadcast_join_build_hash_map_exec.rs:161-199`）。它只按 128MB/1 亿行静态阈值回退；`coalesce_batches_unchecked` 还会复制一份；
  - `broadcast_join_exec.rs:1015-1045` 的 `try_collect()` 会把整个 hash map 的 batches 收进 Vec，再建 map；SHJ 和 Broadcast join 都走这里（`broadcast_join_exec.rs:99` 的注释明确 `is_built` 区分两者）；
  - agg 归并阶段（问题 6）；
  - window 全分区 staging（问题 1），且 `concat_batches` 再复制一份；
  - 各算子的输入/输出 batch、`Expand` 的行复制、表达式 vector 临时数组，都没有 `MemConsumer`。
- **预算口径**：`nativeMemory` 用 `totalMemory − maxHeap`，它把 `memoryOverhead` 全部当成“可供 native 使用”。如果 `spark.memory.offHeap.size` 开启（Spark 自己的 off-heap execution/storage 池通常需要在 overhead 里预留）或 PySpark 内存也占同一块 overhead，native 预算就会与它们重叠；文档称“不含 `spark.memory.offHeap.size`，因此偏保守”，这个判断不完全成立：预算分母确实没算它，但求解 `total − maxHeap` 时也没有给它留出份额。实际生效前要按进程实际 cgroup 限额重算。
- **每 consumer 公平份额**：`mem_used_percent` 的分母是 `(total − jvmDirect − unspillable) / spillable 数`（`mem_manager.rs:170-182`）。一旦引入文档 PR-2 的 pinned consumer，不可溢写占用会压缩所有可溢写 consumer 的阈值，可能产生“越修越频繁 spill”的副作用；要配套测试与限流。

### 3.2 当前分支的 diff 影响

> 下面的 33 个文件是相对 9.0 fork point 的增量，不是相对生产 8.0.0 的增量。8.0.0 到当前分支（含 master 上的变化）的差异见 0.3。

`git diff master...HEAD` 的 33 个文件里没有 `auron-memmgr`、`sort_exec.rs`、`window_exec.rs`、`agg_table.rs`、`broadcast_join*`、`shuffle*`。因此：

- 这条分支的 8 个问题与 `master` 基线相同；文档“不是分支引入”的判断成立。
- 与内存最相关的是 decimal Sum/Avg 兼容：
  - `sum.rs:47-49` 把 Decimal128 Sum 的 buffer 声明为 `(Decimal128, Boolean)`；
  - `decimal_sum.rs:127-129` 的 `mem_used` 计入 `non_empty` 的 BitVec；
  - `NativeAggBase.scala:310-320` 同步了聚合 buffer 的 data type。
  - 影响：每个 group 每个 decimal sum 多 1 bit 状态、部分聚合输出多 1 个 boolean 列（每组每 agg 约 1 字节）。对“单条 SQL 有几十个 sum、几千万 group”的场景，会增加 spill/shuffle 字节，但不是泄漏，也不影响硬预算逻辑。合入前应把这部分新增字节纳入一次宽聚合的基准。
- `ORC` 改的是谓词下推正确性；`spark_hash`、`concat_ws`、`files_read`、multi-arch/build 改动都不持有长生命周期内存。没有发现新的泄漏点。

### 3.3 与两条 SQL 直接相关的分支 review 结论

- 若生产确实走 native，且 Spark 的默认 distinct 改写生效，那么第 1 条的 `count(distinct)` 与第 2 条的两个 `count(distinct)` 会落到 `Expand`（native 转换默认开启）；`hash agg` 走 `AggTable`，会记账但会 spill。
- 第 1 条的窗口全部是 streaming window，**不是**文档问题 1；排序走 `ExternalSorter`，已记账。
- 两条 SQL 的大额 join build（特别是第 2 条 SHJ 候选）不记账；这是本次“内存占满”最可能被漏掉的 native 侧原因之一。
- 没有内存指标导出/周期日志：`dump_status()` 只在 JNI `onExit` 调用（`native-engine/auron/src/exec.rs:142-149`），进程被容器 OOM kill 时来不及打印；任务运行中只有 init/consumer 注册等日志。要在 600G 现场定位，必须先补这个观测缺口。否则只能看到操作系统“内存满”。

---

## 4. 与 `docs/native-memory-management.md` 的对比（当前分支复核）

> 以下表格是当前分支的复核。8.0.0 的适用性（尤其问题 3 不适用、问题 5 更严重）见 0.6。

### 4.1 文档 8 个问题逐项复核

| # | 文档结论 | 复核 | 对本次两条 SQL 的相关性 |
|---|---|---|---|
| 1 | 全分区窗口不记账、无上限（P0） | **确认**：`window_exec.rs:227-296` 的 staging 无论有无 partition 都未注册 consumer；无 partition 时 `concat_batches` 再复制一份（324-326）；`NativeWindowBase.scala:86-89` 的无 partition 分布是 `AllTuples` | **不触发**：两条 SQL 没有 `percent_rank`/`cume_dist`/`lead`。`row_number`/`sum` 的 streaming 路径不走这里 |
| 2 | 没有准入，不可溢写只 warn | **确认其核心**：`!spillable` 在 coordinators 前静默 return；`new_used <= old`/<=16MB 也跳过；溢出无法拒绝 | **高相关**：这是所有“未入账 + 大 fanout”最终变成 executor 内存失控的根因 |
| 3 | `active_consumers` 死代码 | **确认**：只在 109/125/141 读，从未 write；`maxSpillingConsumers` 无效 | **高相关**：RSS 假阳性后所有消费者同时 spill，CPU 放大 |
| 4 | 物理水位线被 Java 堆污染 | **确认**：`mem_manager.rs:96-108` + `system_stats.rs`；默认 0.9；仅 Linux；无滞回。补充：on-heap spill 还会把 native 换成 JVM 堆，RSS 更不可能降 | **高相关**：CPU 飙高的直接推手之一 |
| 5 | join build 侧 128MB 阈值静态、不记账 | **确认**：`broadcast_join_build_hash_map_exec.rs:153-199`；此外 SHJ/BHJ 的 `collect_join_hash_map_without_caching` 的 `try_collect`（`broadcast_join_exec.rs:1015-1045`）也不记账，`load_from_hash_map_batches` 还要承载 metadata/table bytes | **很高**：第 1 条多个自连接、第 2 条 11 路 join + 最终多路 left join |
| 6 | agg 归并按 200KB/spill 记账 | **确认**：`agg_table.rs:66,147,227`；`output` 期间 map/acc_table/cursors 不计；`set_spillable(false)` 也没有其他保护 | **高**：第 2 条每个客户几十个 decimal sum，最易触发大量 spill 后进入 output merge |
| 7 | Spark 放弃一次 attempt 后 native 计算会跑到自然结束 | **确认（代码阅读）**：`is_task_running()` 只在扫描、shuffle 写缓冲、UDF/UDTF 回调和出错路径上；排序、归并、join、聚合不检查，`close()` 只挂在 task completion/failure listener 和迭代器读尽上（`NativeHelper.scala:111`） | **中相关**：与“一条作业没有自动结束”的现象相符，需确认是否开启 speculation 或发生过 stage 取消 |
| 8 | 每个 task 的 tokio runtime 默认按节点核数开线程 | **确认**：`spark.auron.tokio.worker.threads.per.cpu` 默认 0，此时 `NativeExecutionRuntime::start` 不设 `worker_threads`（`rt.rs:109`）；每个 task 一个 runtime | **中相关**：可解释 CPU 飙高，也打破 `spark.task.cpus=1` 的资源假设；可先设 `spark.auron.tokio.worker.threads.per.cpu=1` 做 A/B |

### 4.2 文档需要修正或补强的点

1. **P0 的“唯一无上限”说法过强。** PR-1 只处理“无 PARTITION BY”的全分区窗口。带 partition 但某个 partition 倾斜到数亿行的 `lead`/`cume_dist`/`percent_rank` 仍会在单个 partition 内 staging；PR-3 只是记账，不是可溢写实现（如果 `WindowStaging` 是 pinned，则只能报警/失败，不能回收）。这类倾斜场景此两条 SQL 不涉及，但文档的“消掉唯一无上限路径”结论不严密。
2. **PR-6 的切片收益被高估。** `slice` 为零拷贝，父 batch 的 buffer 在切片存活期间仍是完整一份；切片“按比例估算”会让总账接近实际，却不会减少正在持有的内存。它只降低下游单批临时量和 JNI 边界堆峰值；对“先产生的超大 batch 已经分配”无效，且可能因为高估而更早 spill。文档自己提到限制，但应把“不能降低 window/build staging 总量、不能避免分配前的峰值”写进验收风险。
3. **PR-5 默认 `failTaskOnNativeOverLimit=true` 过激进。** 在未有 jemalloc 数据、且 `mem_used_percent` 会受 pinned 消费者影响时，把“最大不可 spill consumer”判为超限者可能误杀正常 task（例如 window staging、共享缓存 map 的元数据）。建议先只上报/metrics，观察一周再打开，默认 false；同时限定错误名、可重试语义与任务失败计数，避免确定性失败的重试风暴。文档已经指出“确定性问题仍随重试失败”，但默认打开会把一次内存压力变成作业失败。
4. **PR-4 的 jemalloc resident 需要 purge 策略。** 文档说“滞留应该 purge 而不是继续溢写”，但方案只描述了用 resident 触发；如果不设置 `dirty_decay_ms` / 调 `mallctl` 回收，或同时看 `allocated`，`resident` 可能因 jemalloc 保留页长期不降，导致 L2 永久触发。应在实现里把 `allocated` 与 `resident` 分开上报，配 purge 后再决定水位。
5. **预算口径建议重新算。** 文档 2.1 说“不含 `spark.memory.offHeap.size` 和 pyspark memory，因此偏保守”。但 `total − maxHeap` 是 `executorMemoryOverhead + (executorMemory − maxHeap)`，它并没有为 Spark off-heap execution pool、PySpark worker、JVM Metaspace/线程栈预留；如果用户开启 off-heap 或调大 PySpark memory，预算会把这部分和 native 重复计算。至少是“没有把这部分算进 total”，不能直接推出“偏保守”。需要按 cgroup/容器实际限额求可用值。
6. **文档没有覆盖本事故最重要的两类放大：SQL fanout 和 `count(distinct)` 的 Expand。** 这两条不是 memmgr 的 bug，但决定进入内存控制器的数据量。仅讨论“谁能 spill”而不管“上游先把行数放大 1000 倍”，无法控制 CPU/内存。
7. **观测缺失。** 文档的 PR 列表没有“可观测性”项。`dump_status()` 只在退出时打，OOM kill 看不到。建议先加周期/on-demand 的 `total_used/total/jvm_direct/RSS/native allocated/resident`、每个 consumer 的 used/spillable/spill 次数、L2 时无可溢写 consumer 的告警计数和指标。没有这些，600G 无法归因到 driver/executor、heap/native、单 task 还是总并发。
8. **文档的 L1/L2 触发假设是“上报增长 >16MB”。** 当 batch 很大或容量翻倍时，一次 `update_mem_used` 可能在已分配之后才触发；文档 PR-6 只处理 batch 拆分，未提 hash map/acc table 的容量翻倍瞬时峰值（`try_reserve` 的旧/新两份同时存在）。这类瞬时峰值也应是硬上限设计的一部分。
9. **文档没有把 `ExpandExec` 的默认开启与 `count(distinct)` 联系到内存预算。** 建议在 `Expand` 输出加行数/字节 metrics，并考虑 >= 阈值的 `Expand` 不转 native 或在 Spark 侧处理（只是方向，需谨慎）。

### 4.3 建议的优先级（相对文档的 PR 顺序）

文档顺序是 PR-1 → 2 → 3 → 4 → 5 → 6 → 7 → 8。针对“这两条 SQL 的 CPU/内存告警”，建议改成：

1. **先观测 + 验证 SQL fanout**（不涉及代码 PR，但必须先做；否则后面是盲调）。
2. **join build 记账 + 不可溢写消费准入**（合并文档 PR-2 与 PR-5 的“记账”部分；先 metrics-only）。
3. **agg 归并记账 + Expand/distinct 改写的查询侧推进**。
4. **native 侧任务存活检查**（文档 PR-7；对应“CPU 和内存降不下来、作业不结束”的现象，先确认 Spark 取消和 speculation 的实际信号）。
5. **jemalloc 总量/物理水位线**（文档 PR-4，先观测再控制）。
6. **task 级失败**（文档 PR-5 的最后一步；默认先关）。
7. **batch 拆分**（PR-6；知道它不治本）。
8. **tokio 线程数默认值**（PR-8；可先设 `spark.auron.tokio.worker.threads.per.cpu=1` 做 A/B，再决定是否改默认）。
9. **window guard**（PR-1，通用 P0 的正确性/容量修复，但与本次告警无关），再接 window 记账。

---

## 5. 建议

> 生产 8.0.0 的立即动作与升级建议已按新证据重排在 0.4、0.5。以下 5.1～5.4 保留初版针对当前分支的通用清单，其中 `spark.auron.hybrid.join.*` 在 8.0.0 不存在，8.0.0 对应的是 `spark.auron.smjfallback.*`。

### 5.1 立即做（0~1 天，不改代码）

1. **先取现场证据，不要先调 `memoryOverhead`：**
   - Spark UI / `EXPLAIN FORMATTED`：确认以上 SQL 是否含 `Expand`、`Window`、`Sort`、`SortMergeJoin`/`ShuffledHashJoin`/`BroadcastHashJoin`；看每个 stage 的 `spill (memory/disk)`、`peak execution memory`、GC time。
   - executor 机器上按 PID 看：`ps -o pid,rss,cmd`、`jcmd <pid> GC.heap_info`、`jcmd <pid> VM.native_memory summary`、`/proc/<pid>/smaps_rollup`、cgroup `memory.current/memory.max`。区分 Java 堆 vs native；RSS 高但堆很低才是 native/allocator。
   - 找 `NativeHelper` 的日志 `memory total / onheap / offheap`，确认 native 预算的实际数值；记录 `spark.executor.memory`、`memoryOverhead`、`memoryFraction`、每节点 executor 数/cores、失败前后是否 GC 频繁。
   - 已完成的开关 A/B 显示：同配置下 `spark.auron.enable=false` 的 SQL 跑了 1 小时但没有飙 CPU/内存，因此差异来自 native 路径或计划转换；仍需确认两轮的 executor 配置、并发和观察窗口一致。
2. **核对 fanout（用一天分区/抽样即可）：**
   - 第 1 条：`tmp_mxsj_in` / `tmp_mxsj_out` 按 `(cust_id, cnt_pty_acct_num)` 的 I/O 行数、最大 `I×O`、总 `sum(I×O)`；`DM_V69` 在全年 `(CUR_CD, data_dt, BANK_NUM)` 是否唯一；`tmp_yxk` 外层每个 cust 的 DATA_DT 是否内层已经唯一。
   - 第 2 条：11 张月表按 `(cust_id, DT)` 的行数分布（max/avg/sum）；`T11/T12` 的 `(cust_id, DATA_DT)` 唯一性；每个客户是否有多个产品/账户；`vt_prod_type` 有多少行，11 个 `IN` 子查询是否被计划复用。
3. **临时止血（按证据开关）：**
   - 两条作业单独设置 `spark.auron.enable=false`（不要全局关）做对照/规避；或用 `spark.auron.enable.window=false` 让第 1 条窗口回到 Spark 的 `WindowExec`（Spark 的窗口缓冲是可 spill 的）；或用 `spark.auron.enable.expand=false` 让含 `Expand` 的部分回到 JVM。A/B 后决定，记录性能差异。
   - **当前分支（9.0）**保持 `spark.auron.hybrid.join.enable=true`；在确认 build 大小后把 `spark.auron.hybrid.join.mem.threshold` 从 128MB 降到 32~64MB 可降低单 join 峰值，但代价是更多分桶和额外 spill/shuffle，需要基准。**8.0.0 没有这项配置**，对应的是 `spark.auron.smjfallback.enable`（默认 false，见 0.4）。
   - 降低单 executor 并发 task 数（减少 `spark.executor.cores` 或加 executor），可以减轻 `task 数 × 每 task 未入账缓冲` 的乘数；不要只是把 overhead 调大。
   - 若开着 speculation 或发生过 stage 取消，先关闭 speculation，避免被放弃的 attempt 在 native 侧继续跑（文档问题 7）。
   - 将 `spark.auron.tokio.worker.threads.per.cpu=1` 作为 A/B 开关，观察 CPU、线程数和吞吐的变化（文档问题 8）。

### 5.2 SQL 侧改动（减少放大，仍需做）

**第 1 条**

- 把 `count(DISTINCT DATA_DT)` 改成 `count(*)`（内层已按 cust, DATA_DT 分组）。这直接去掉一个 `Expand`，语义应完全等价；用旧 SQL 对同一天/同客户做验收。
- 验证并修掉汇率 join 的扇出：若 `data_dt` 在全年多个 `dt` 快照重复，先按 `(cur_cd, data_dt, bank_num)` 取所需快照（例如 `t2.dt = t1.dt` 或按 latest `dt` 去重）再 join；否则 `sum` 结果和内存都被放大。
- 重构 `temp_result_1` 的交易自连接：
  - 若业务只是想“找出同一对手账户在 50 分钟窗口内有匹配的进出交易”，应把“是否存在/时间差 <= 50min”的条件放到**每对交易**的半连接/区间连接里；现在 `t3.tx_dt_50min` 只是该账户最早流入时间，等于几乎没有时间限制。
  - 如果输出是交易对，考虑先按 `(cust_id, 账号, 时间桶)` 聚合，或通过窗口 `lead/lag` 找下一笔反方向交易，避免 `I × O`；若只需要存在性，用 `EXISTS`/`left semi join` 而不是取两套列再 UNION。
  - `UNION` 两个分支列来自 t1 与 t2，若最终只要一张表，检查是否真的需要两倍数据；必要时先 `SELECT DISTINCT` 或按 key 聚合再窗口。
- `tmp_01`、`tmp_yxk` 是巨大的重复扫描：在验证 `tmp_yxk` 过滤后结果规模可控（客户数不是千万级）时可以考虑 cache/persist 两个 CTE 结果，或者把结果写成临时表复用；不要缓存未过滤的全年明细。注意缓存本身也占内存，先用行数/字节估计。
- 复算 3 个 window 的排序量：至少去掉不必要的 `rn` 列/窗口；如果同一个 `(cust, acct)` 的两次窗口可以用一次窗口生成后再复用，避免重复 sort。

**第 2 条**

- 把 11 个月 AUM 月明细改成“一次 union 扫描 + 按 cust_id 条件聚合”：

  ```sql
  with monthly as (
    select cust_id, dt, sum(Acct_Bal_To_Rmb) as bal
    from ...AUM_ACCT_BAL_DTL_EDWTAG
    where dt in ('20261130', '20261031', ..., '20260131')
      and bank_num = '001'
      and Acct_Bal_To_Rmb > 0
      and prod_unif_encd in (select Prod_Unif_Encd from vt_prod_type)
    group by cust_id, dt
  )
  select cust_id,
         sum(case when dt = '20261130' then bal end) as PBAL11,
         sum(case when dt = '20261031' then bal end) as PBAL10,
         ...
  from monthly
  group by cust_id
  ```

  这把 11 个 left join 的乘积关系变成笛卡尔积前的 customer×month 聚合，也顺带把各月扫描降到同一个 scan（Spark 若能用一次 scan 覆盖多个分区）。
- 检查 `T11/T12` 在 `group by 1,2` 后 `DATA_DT` 是否唯一；若不，聚合到 `cust_id` 后再 join，避免对最终 SUM 重复累加。
- 最终两个 `count(distinct)` 改成两级聚合：
  ```sql
  with base as (
    select dt, bin_0, xjbcom_contr_ind, qianyue_and_chicang,
           chicanglm, chicang3m, chicang6m, t1.cust_id,
           max(shangsong) as shangsong
    from ...  -- 大 join 之后
    group by 1,2,3,4,5,6,7,8
  )
  select ...,
         count(*) as cnt,
         sum(case when shangsong = 1 then 1 else 0 end) as shangsong_cnt
  from base
  group by 1,2,3,4,5,6,7
  ```
  先按 (维度, cust_id) 去重，再 count/sum，可消除 `Expand` 与千万级 distinct 集合；同时保证结果等价（`count distinct` 的语义就是分组后计数）。
- 合并重复的月快照聚合：TD/LYE 两次扫描、ZLB 两个日期两次扫描，可以用条件聚合 `sum(case when ... )` 或 union 后分层聚合减少扫描。把 20251231/20261130 的属性按一次 join 生成宽表，减少重复 join。
- 把所有 `IN (SELECT ... vt_prod_type)` 的固定产品码先物化成小表并只 join 一次，或在生成 monthly 时一次性过滤；确认 `vt_prod_type` 是否真的需要子查询。
- `v_table_daifa_cust_id` 若未被最终引用（截图看 `sum(0) as daifa_amt`），删掉或确认业务意图；不要保留无用的 CTE。

> 所有 SQL 改写都要先用原 SQL 做结果对比（行数、各 SUM/COUNT 的 checksum/diff），尤其是 `count(distinct)`→先分组再 count、以及 JOIN 扇出的修复。

### 5.3 代码侧建议（按优先级，可拆 PR）

> 5.3 保留初版的逐项细节；最终合并后的优先级、复杂度/风险和依赖以第 10 节为准。

1. **先加观测（阻塞项）**
   - 在 `MemManager` 增加周期（或每个 task 完成/每 N 秒）日志/指标：`total`、`total_used`、`jvm_direct`、RSS、native allocated/resident（jemalloc）、consumer 数、spillable 总字节、L2 触发次数、无可溢写消费者次数。
   - 在 Spark 侧暴露 `NativeHelper.totalMemory/nativeMemory` 的初始化日志到 UI/event log；至少保证 executor 日志能看到。
   - 记录每个 stage 的 spill bytes/count、spill 明细（on-heap vs file）和 task 并发数；否则 600G 现场不可复现。
2. **join/build 记账（文档 PR-2 的完整版）**
   - 覆盖 `BroadcastJoinBuildHashMapExec` 的 staging、coalesce 后和 `JoinHashMap` 创建/存活；覆盖 `broadcast_join_exec.rs:1015-1045` 的 `try_collect()` 峰值和 `load_from_hash_map_batches`。使用 `PinnedMemConsumer`（不可溢写）或可释放 tracker；按 `Arc<JoinHashMap>` 生命周期注销，避免缓存路径重复计数。
   - 阈值使用 `mem_used_percent` 时注意 `mem_used_percent` 的分母会因 pinned 占用收缩；先用默认 0.6 并基准验证，提供关闭开关。
3. **把“不可溢写”变成有界行为（文档 PR-5 的方向，但要更谨慎）**
   - 先在观测模式记录“超限时的最大不可溢写 consumer”而不杀 task；确认无误报后再默认开启。
   - 不要只靠 `new_used > old` 触发；对于未入账的消费者，必须在可能增长的入口登记。对单次大分配（batch、map 扩容）要能在分配前估算/拒绝。
   - 修复 `active_consumers` 之前不要依赖 `maxSpillingConsumers`；若开启 `WaitAndRetry`，补超时、唤醒和死锁回归。
4. **物理水位线（文档 PR-4）**
   - 尽快用 jemalloc stats 替换 RSS 主水位；但同时输出 `allocated` 和 `resident`，实现 purge/decay 策略；保留 RSS 作为诊断字段。不要仅因 resident 高就无限溢写。
   - 给 `nativeResidentFactor` 设硬上限 `min(1.25×budget, cgroup_limit − heap − reserve)`，避免“预算本身大于容器可用内存”。
5. **window（文档 PR-1/3）**
   - `percent_rank/cume_dist/lead` 无分区时不转 native 是必要的正确性/容量护栏；给 Rust 的 `requires_full_partition` 与 Scala guard 两处加对应测试和同步注释。
   - 但只修无分区不够：带 PARTITION BY 的倾斜单分区仍是 per-partition 无上限，PR-3 的记账不会释放内存。至少给 window staging 加“超过阈值时 task 级失败”，并在执行前（或从 partition 统计）识别过大分区。这个方向不是本次两条 SQL 的止血点。
6. **batch 与瞬时峰值（文档 PR-6）**
   - 切分超大 batch 只解决下游单批临时量/ JNI 边界；不要把它当作 staging 或 map 的修复。对 `coalesce_batches_unchecked`、`concat_batches` 产生的临时副本最好也记账/限制。切片的估算不要超过父 batch 实际占用，避免过早 spill。
7. **agg 归并记账（文档问题 6）**
   - `AggTable::output` 的 merge 阶段应把 `map`、`acc_table`、`cursors`、bucket acc table 都按实际用量上报，不能按 200KB/spill 估算；`spill()` 后的 `update_mem_used(0)` 不能代表整个 output 的真实占用。
   - 这也是第 2 条宽聚合最可能的内存峰值区。
8. **Expand / count distinct 防护**
   - 至少在 `Expand` 上输出 rows/bytes metrics；对 `Expand` 后行数超过阈值的计划，可以考虑不转 native 或分片执行（不改变语义的只是执行层切分）。
   - 更通用的是让 query optimizer 把“内层已唯一”的 count distinct 改写成 count(*)（SQL 侧优先）。在 native 内不必为 `count(distinct)` 单独造状态。
9. **预算与配置文档**
   - 明确 `memoryFraction × memoryOverhead` 的实际含义；在默认 10% overhead + 0.6 下 native 只有约 6% executor 内存，这对 11 路 join/宽 agg 显然偏小。建议文档加一张“executor memory / overhead / fraction → native budget”的表，并提醒 `spark.memory.offHeap.size`、PySpark、Metaspace 的共享关系。
   - 不要用简单调大 `memoryFraction` 作为“修复”；它只是放大软预算，不增加硬上限。
10. **native 侧任务存活检查（文档 PR-7）**
    - 至少按文档 PR-7 覆盖排序、归并、join 和聚合的长阶段；先确认 Spark 取消一次 attempt 时 `TaskContext` 与 task 线程中断标志的实际信号，再决定检查点。
    - 对“CPU 和内存降不下来、作业不结束”的现象，这一项的收益和成本都直接可验证。
11. **tokio 线程数（文档 PR-8）**
    - 默认值从 0 改成 1 前先跑性能基线；可先按作业或整体设置 `spark.auron.tokio.worker.threads.per.cpu=1`，验证线程数与 `spark.task.cpus` 一致，并观察吞吐回退。

### 5.4 配置层面的短期建议

- **当前分支**先保留 `spark.auron.hybrid.join.enable=true`；按实测把 `spark.auron.hybrid.join.mem.threshold` 降到 32~64MB，并观察 hybrid join 的额外 shuffle 是否抵消收益（默认 128MB × 并发 task 仍可能很大）。**8.0.0 上对应的是 `spark.auron.smjfallback.enable`，默认关闭**。
- 检查 `spark.auron.batchSize` / `auron.suggested.batch.memSize`：宽行 SQL 可把目标 batch 从 8MB 降到 4MB；这降低单批临时量但增加 batch 数和调度开销，需用基准。
- 检查 `spark.sql.shuffle.partitions` / AQE：过少分区 → 单 task 过大；过多 → 小文件/调度开销。两条 SQL 的 join 键多为 `cust_id`（可能倾斜），确认 AQE skew join 是否生效，并对 `cnt_pty_acct_num` 这种高倾斜 key 做抽样统计。
- 不要设置 `spark.auron.memory.spill.maxSpillingConsumers` 当作保护：当前它是死代码。
- 如果怀疑有被放弃的 task 仍在 native 侧运行，先关闭 speculation；`spark.auron.tokio.worker.threads.per.cpu=1` 也适合作为这一轮 A/B 的临时配置。
- 如果只是应急，给两条作业单独 `spark.auron.enable=false`；不要全局关闭。将 `spark.auron.enable.window=false` 与 `...enable.expand=false` 作为按需 A/B 的旋钮，记录是否仍走 native 的其他算子（转换失败可能让整个子树回退，性能差异要用真实查询测）。

---

## 6. 风险与待验证项

| 措施 | 收益 | 主要风险 | 建议 |
|---|---|---|---|
| `count(distinct)`→先分组再 count / `count(*)` | 去掉 Expand、降低 shuffle/状态 | 只有内层唯一性成立才等价 | 用原 SQL 对拍；对第 1 条很确定，第 2 条按两级聚合实现 |
| 修 11 路 join / 交易自连接 | 直接消掉行数放大 | 改变结果语义；时间段定义需业务确认 | 先只加 COUNT 验证 fanout，再改 SQL；对拍 |
| 作业级关 native | 判断问题是否在 native；立即止损 | 性能差异/部分函数回退不一致 | 仅作为 A/B 和临时规避，不同步改全局 |
| 降低 hybrid threshold / batch | 降低单 join 峰值 | 额外分桶/排序、更多 spill，可能更慢 | 基准后启用 |
| 加入 pinned 记账 | 堵住 join map/window 的盲区 | 分母收缩→更多 spill；共享 map 重复计数；生命周期复杂 | 先 metrics-only + 按 `Arc` 生命周期；先测 |
| jemalloc 水位线 | 摆脱 Java 堆污染 | 构建/架构回归，resident 不降，统计开销 | 先只观测，加 purge/decay 与 allocated 对照 |
| task 级失败 | 将 executor kill 降为单 task 重试 | 误杀正常 task；确定性失败让作业仍失败；重试风暴 | 默认关闭/先演练，限定最大不可溢写者与错误语义 |
| 调大 overhead / memoryFraction | 减少 spill | 预算仍非硬上限；可能更快耗尽节点内存；掩盖 fanout | 先确认 fanout 与真实预算，再把 overhead 调到合理值 |
| PR-6 切片 | 降低下游每批/JNI 堆峰值 | 零拷贝父 buffer 仍在；估算高估；不解决 staging 总量 | 作为辅助，不作为主修复 |

**必须补充验证的假设（文档 11 节也列了，下面补上本报告特有的）：**

- 第 1 条 `tmp_mxsj_in/out` 的 `I×O` 是否达到百万/亿级；`t3.tx_dt_50min` 是否真是账号级最早时间，而非每对交易的时间窗。
- 第 1 条汇率表在全年快照下的唯一性，以及 `sum` 是否已因重复快照而偏大。
- 第 2 条 11 个月 `...AUM_ACCT_BAL_DTL...` 的每客户行数；`T11/T12` 的 `DATA_DT` 唯一性；`vt_prod_temp_m2` 在 group by 前的结果行数。
- 开关 A/B 已证明差异与 Auron 路径相关；仍需从 `EXPLAIN`/Spark UI 确认具体哪些算子转 native（`Expand`、`Window`、`Sort`、join），以及是否被 AQE 拆成多个 stage。
- 现场 `spark.executor.memory`、`memoryOverhead`、`memoryFraction`、executors/cores；600G 是单节点总内存还是容器 limit；RSS/堆/native 的分解。
- `spark.memory.offHeap.size`、PySpark memory 是否开启；`native` 预算与这些池是否重叠。
- 是否并发执行这两条 SQL / 同节点其他 Spark 作业；是否开启 `spark.auron.enable` 的默认值以外配置。
- 文档中“堆常驻导致 RSS 水位恒为 1”的假设需要 `proc resident`/`total` 日志确认；jemalloc stats 的 MIB 名、读取开销、`resident` 的 purge 行为需要实测。

---

## 7. 给现场的最小观测清单（可直接照做）

1. **Spark 侧**：对两条 SQL 收集 `EXPLAIN FORMATTED` 或 Spark UI 的物理计划；标记 `Expand`、`Window`、`Sort` 和 join 类型/ build side；记录每个 stage 的 spill（memory/disk）、peak execution memory、GC time、task duration 分布（是否长尾/skew）。
2. **预算日志**：搜索 executor 日志中的 `memory total:`、`onheap:`、`offheap:`、`mem manager initialized with total memory`，记录实际 native budget。
3. **节点内存**：采样 `/proc/<pid>/status` 的 VmRSS、`jcmd GC.heap_info`/`VM.native_memory`、`smaps_rollup`、`/sys/fs/cgroup/memory.current|memory.max`；确认 600G 是 RSS 还是 container 统计（含文件缓存/其他进程）。
4. **fanout 计数**（只需 1 个 dt / 抽样）：
   - 第 1 条：`select sum(in_cnt), sum(out_cnt), max(in_cnt*out_cnt) ... group by cust_id, acct`;
   - 第 2 条：`select dt, max(c), sum(c), count(*) ... group by dt`，`c = count(*) group by cust_id, dt`；再检查 `(cust_id, DATA_DT)` 唯一性。
5. **对照实验**：同一 SQL 分别在 `spark.auron.enable=true/false`、不同 threshold/cores 下跑；先证明问题是 SQL 放大还是 native 未入账，再决定代码 PR 优先级。

---

## 8. 最终判断

- **在保留 8.0.0 + Spark 3.4.2 和 Auron 开关 A/B 这两个新事实后，根因优先级已从“SQL fanout”转为“native join 路径的未记账、无上限缓冲”。** 第 0 节给出两个首选：默认关闭 fallback 的 8.0.0 hash join build（P0-1，若计划为 SHJ），以及 8.0.0/当前分支都未修复的 SMJ 热点 key 全组缓冲（P0-2，若计划为 SMJ，且 Spark 默认更常选 SMJ）。Auron 关闭时同样的 SQL 可以稳定地跑 1 小时，说明 SQL 的 fanout/Expand 是放大条件和耗时来源，不足以解释“只有 Auron 打开才飙升”。
- **初版对当前分支的内存机制分析仍然基本正确，但不能原样套到 8.0.0。** 8.0.0 的旧 `MemManager` 没有 L1/L2、没有 `active_consumers`；它的问题是另一种：RSS 被 Java 堆污染、每个 consumer 独立 spill、阈值只影响已登记的 spillable consumer。文档列的 8 个问题在 8.0.0 上只有问题 3 不适用，而问题 5 在默认配置下更严重（v8 的 128MB/10M fallback 阈值根本不会被检查）。
- **当前分支不是“所有相关修复”的集合。** 它相对 8.0.0 引入了 hybrid join 默认和内存管理器重写（对 SHJ 重要）；但 #2853（SMJ 热点 key）、#2843/#2865（SHJ 选边）、#2762（Tokio 默认 1 线程/CPU）、#2835（取消 hang）都在当前分支 fork 之后的 master 上。仅从 v8.0.0 升到当前分支，若计划是 SMJ，问题仍在。
- **要控制、避免堆外内存失控，至少需要四层：**
  1. 数据层：SQL fanout / distinct / 重复扫描收敛（初版第 2 节；现在定位为放大条件）；
  2. 记账层：join build staging/coalesce/map、SMJ group buffer、window staging、agg merge、Expand/batch 临时量全部可见且按生命周期计账；
  3. 准入层：预算用独立的 native 信号（jemalloc allocated/resident）而不是被堆污染的 RSS；超过阈值要有滞回、可拒绝/可限流，不能只 warn；
  4. 失败层：在不可回收时降级为 task 级失败/回退或回 Spark，避免 executor 被容器 OOM kill；默认先观测、先在单作业演练。
- **建议落地顺序**：先用 0.4 的物理计划和单变量 A/B 确认是 SHJ build 还是 SMJ 热点 key → 对 SHJ 评估当前分支的 hybrid join，对 SMJ 需要 master #2853 → 同时做 `tokio...per.cpu=1` 的 CPU A/B → 再补 join 记账和通用治理。`docs/native-memory-management.md` 继续作为基线治理方案，但请按第 0 节的生产优先级调整，而不是按 8 个 PR 的原顺序推进。

---

## 9. master 分支候选修复 commit 清单（2026-12-23 review）

Review 范围：`1d7d1380..c9d050f4`，即 review 当时 master 上 **49 个当前分支还没有的 commit**。当前分支从同一个 fork point 出发另有一些分支 commit（本文件及之前的文档、multi-arch、decimal 修复等），不在本节范围。随后当前分支 cherry-pick 了 8 个直接候选（见文首状态更新，以及第 10 节）；下面保留 review 时的状态和过滤依据。

Review 结论先说三点：

- **49 个 commit 里没有任何一个修改 `native-engine/auron-memmgr`**（`git diff HEAD..master -- native-engine/auron-memmgr` 为空），也没有新的 join build / SMJ group buffer `MemConsumer` 注册。因此第 0 节提到的记账、硬准入、`active_consumers`、jemalloc 物理水位线等仍是待开发项，不能靠升级 master 解决。
- 对本次最直接的是 **SMJ 热点 key 的 #2853**、**SHJ/hybrid 选边和热点 bucket 的 #2843/#2800/#2865/#2845**、**Tokio 线程默认的 #2587/#2762**、**取消挂起的 #2834/#2835**。
- master 的很多改动是性能优化，不是内存边界修复。它们只能在先消除未记账峰值后降低 CPU/耗时，不能替代 P0-1/P0-2 的修复。

### 9.1 直接相关，优先评估

| commit | 内容 | 对应问题 | 适用条件与限制 |
|---|---|---|---|
| `20b0dd20` (#2852/#2853) | native SMJ 的单侧热点 key 改为按 batch 流式消费，不再把整个相等 key 组的两侧都留在内存里 | **P0-2（最高）** | 直接命中；没有配置开关。若物理计划是 SMJ，这是最值得先合的 commit。当前分支没有它 |
| `53d315d6` (#2842/#2843) | inner SHJ 按“最大单个 shuffle 分区”而非总大小选择 build side；新增 `spark.auron.hybrid.join.skewAwareBuildSide`（默认 true） | P0-1 / hybrid | 只对 **inner** SHJ 且启用 hybrid、AQE 时生效；LEFT JOIN 不能换 build side。防止把热 bucket 选成 build side，而 hybrid 无法拆开这个 bucket |
| `c9d050f4` (#2864/#2865) | 透过 native 子计划使用 AQE 运行时大小选 SHJ build side，不再退回逻辑估算 | P0-1 / hybrid | 与 #2843 配套；native 子计划掩盖 AQE stats 时尤其需要。当前分支没有 |
| `7846d72e` (#2799/#2800) | 修复 `forceShuffledHashJoin` 下 AQE 被 `ForceNativeExecutionWrapperBase` 遮住、选错 build side 的问题 | P0-1 / forced SHJ | 只在启用 `spark.auron.forceShuffledHashJoin` 时相关；否则优先级低，但建议与 #2843/#2865 一起合 |
| `674d3e74` (#2844/#2845) | hybrid join 的 `BucketGroupBuilder` 无法切 bucket 边界时不再每个输入 batch 都重扫整个 staging；避免单热 bucket 的 O(n²) 扫描和“CPU 转、内存涨、作业不结束” | P0-1 / hybrid | 直接针对 hybrid join；当前分支已经默认启用 hybrid，所以升级/使用 hybrid 时必须带。注意它只去掉重复扫描，单个热 bucket 仍要作为一个 group 构建，内存上界仍在 |
| `b915bdce` (#2762/#2587) | `auron.tokio.worker.threads.per.cpu` 默认从 0 改为 1，使每个 task 的 Tokio worker 数等于 `spark.task.cpus` | P1-4 | 直接降低“每 task 按全节点核数开线程”的 CPU/线程内存。也可先在 8.0 上显式设 `spark.auron.tokio.worker.threads.per.cpu=1` 做 A/B |
| `338b2f5f` (#2834/#2835) | 等待 native batch 时每 100ms 检查 task 状态；在 output batch 边界检查取消，减少任务取消后的挂起 | P2-6 | 部分修复：主要覆盖“等待 batch”和 output 边界，仍不是所有排序/聚合内部循环都检查。若 kill 后 native 还在跑，这个有帮助 |
| `b8957e80` (#2840/#2841) | 把 native hash aggregation 和 hybrid join 的 spill bucket 数统一成可配的 `spark.auron.spill.numBuckets`（默认 4096，范围 1～65536） | 初版问题 6、agg 归并、hybrid | 只是 tuning 旋钮：agg 的归并 bucket 太大导致 output OOM 时可增大；不改变总记账和硬上限。默认值不变 |
| `de12a981` (#2837/#2838) | native shuffle 写在按大小分组之后，再对超长的分区 run 按 `batchSize` 截断行数 | 初版问题 6（batch 行数） | 针对“窄行批量在字节目标内但行数过大”的情况；不处理大宽行、不处理 join buffer，也解决不了未记账内存 |
| `a53631d7` (#2759/#2760) | native join/filter 的 lazy materialization：延迟 payload 的物化、避免第二份完整 payload 拷贝，部分查询有约 20% 改善 | P0-1/P0-2 的峰值/拷贝开销 | 不是上限/记账修复；改动很大（47 文件、6673 行），要完整回归。可作为性能/内存拷贝改善项，但不能代替热点 key 流式化和记账 |
| `59a4c398` (#2857/#2858) | `percent_rank`/`lead`/`cume_dist` 按 batch 处理，不再对 staging 做整段 `concat_batches` | 初版问题 1（一般性） | **这两条 SQL 不触发**（没有这三种函数）；而且它仍先 staging 整个分区，只是去掉 concat 副本并分批处理。不能当作本事故修复 |

### 9.2 观测/诊断与次要 CPU 优化

这些不能替代 9.1，但能帮助定位“CPU 在 hash join、聚合、shuffle 还是表达式回退”，或在 P0 修完后改善 1 小时耗时。

| commit | 内容 | 用途 |
|---|---|---|
| `93c62857` (#2660/#2661) | Spark UI / 计划诊断保留 native 转换 fallback 原因 | 确认哪些 join/agg 真的转了 native，避免只看 `enable=true` 误判 |
| `af57b12b` (#2806/#2807) | 新增 `Native.aggregating_time`，把聚合累加器更新时间从 `Native.hashing_time` 中拆出 | 判断 CPU 是花在分组 hash 还是 SUM/COUNT 累加 |
| `463485a0` (#2786/#2787) | shuffle 写按组批量 gather，并增加 `sort_time`/`serialize_time`/`compress_time`/`output_io_time` 指标 | 观测 + 降低小分区写开销；不能解决未记账内存 |
| `0047f789` (#2788/#2789) | shuffle 写多段数据时直接序列化，避免先物理 concat 一份中间 batch | 减少临时拷贝和分配，和问题 6 的 batch/峰值有关但非主修复 |
| `af9f24f9` (#2792/#2793) | Spark 默认 hash partitioning 的 shuffle 写 fast path | 降低 shuffle 写 CPU；它是 `9c6e7777` 性能回归的恢复 |
| `66a57b61` (#2774/#2780) | 为 Spark row→Arrow 转换生成 schema-specific writer | 降低转换 CPU/临时对象，可能缩短 1 小时耗时 |
| `11ba06f6` (#2772/#2775) | 表达式回退到 JVM 时的 Java codegen/fusion/subexpression reuse；新配置 `spark.auron.udf.fallback.evalMode` 默认 `interpreted`，可设 `grouped_fused` | 这两条 SQL 的 CASE/COALESCE 等表达式如果回退到 JVM，可降低 CPU；属于可选优化，不是根因修复 |
| `56c1983d` (#2790/#2791) | 单列整数聚合/join key 的专用 hash map | CPU/分配优化；同时影响统计/顺序，需验证 |
| `883ecdc2` (#2814/#2815) | COUNT/SUM/MIN/MAX 累积器使用 raw accessor，减少边界/有效性检查 | 宽 SUM 聚合 CPU 优化 |
| `282946fa` (#2160/#2161) | JoinHashMap probe 的 SIMD short-circuit | 降低 join probe CPU，收益小且与数据命中率相关 |
| `4c552c54` (#2783/#2784) | semi/anti join 中已匹配的 build 行跳过重复 key 比较/residual 过滤 | 只影响半/反连接（SQL 里的 `IN` 子查询若走 semi join 可能相关） |
| `699a4e09` (#2804/#2805) | shuffle 读取在真正开始读时才发起 fetch | 空 build 侧的 inner join（probe 不读）可少拉 shuffle；不解决内存 |
| `ededc943` (#2816/#2817) | native shuffle 支持 push-based shuffle | 只在集群启用 push-based shuffle 时可能有用，属性能项 |
| `42642adf` / `c1d591ee` / `fdab3cee` / `9c6e7777` | array interleave、bitmap 拼接、非等值 join 比较、partition ID 表达式的局部优化 | 都是微优化，相关性低于上面几项 |

未列入的 master-only commit 主要是构建/CI/依赖升级、无关函数新增或纯结果正确性修复（如 `8ed018bb`、`82815ee8`、`47072deb`、`fd9af34f`、`093e70d9`）。它们不是本次内存/CPU 问题的候选修复。

### 9.3 建议的合入组合

1. **先看物理计划再选组合**：
   - 如果是 **SMJ**：`20b0dd20` 是唯一直接消除热点 key 全组缓冲的 master commit。只合 #2843/#2865 不会解决它。
   - 如果是 **inner SHJ + hybrid**：当前分支的 hybrid 默认 + `53d315d6` + `c9d050f4` + `7846d72e`（仅在 forced SHJ 时） + `674d3e74`。LEFT JOIN 的 SHJ 不能换 build side，不适用 #2843。
2. **CPU/线程**：先合 `b915bdce`，或在 8.0 上先按作业设 `spark.auron.tokio.worker.threads.per.cpu=1` 验证；`11ba06f6` 可同时把 `spark.auron.udf.fallback.evalMode=grouped_fused` 作为第二个单变量 A/B。
3. **取消/挂起**：`338b2f5f`。这是对初版问题 7 的部分修复，不能去掉“排序/聚合内部仍可能不检查取消”的待办。
4. **agg 归并 / spill 压测**：`b8957e80`（调大 `spark.auron.spill.numBuckets`，如 8192 或 16384，先基准）+ `de12a981`；若只是 CPU 而非内存，再看 `56c1983d`/`883ecdc2`。
5. **观测**：`af57b12b` + `93c62857` + `463485a0`，用于判断是否值得继续追 P0-1/P0-2。
6. **仍必须自行开发的**：join build/SMJ group buffer 的 pinned 记账和上限、分配前准入、jemalloc 物理水位、`active_consumers`/溢写并发、运行中内存日志。这些在 master 的 49 个 commit 中没有对应修复。如果 cherry-pick，建议按 master 的时间顺序成组摘取并一起验证；#2843/#2800/#2865 互相补全，#2845 依赖 hybrid join。

---

## 10. 修复路线：结合 5.3、master review 与观测约束

### 10.0 当前状态和总体判断

第 9 节 review 完成后，当前分支已经 cherry-pick 了 8 个直接候选（本地提交号）：

| 本地提交 | 对应 master commit / issue | 内容 |
|---|---|---|
| `b3c5a50e` | `b915bdce` / #2762 | tokio 线程数默认 1 |
| `dba02c95` | `338b2f5f` / #2834 | 取消后等待 batch 不再挂起（接收侧） |
| `7df392e0` | `b8957e80` / #2840 | `spark.auron.spill.numBuckets` 可配置 |
| `9e85b4ec` | `7846d72e` / #2799 | forced SHJ 的 AQE build side |
| `3aa50b83` | `53d315d6` / #2842 | SHJ 按最大 shuffle 分区选 build side |
| `2714b35d` | `674d3e74` / #2844 | hybrid 热 bucket 不再重扫 staging |
| `c5fbe387` | `20b0dd20` / #2852 | SMJ 单侧热点 key 流式消费 |
| `c90770cb` | `c9d050f4` / #2864 | native 计划下的 AQE runtime size |

这些提交改变了下面几条的“依赖”和“收益”，因此不能照抄 5.3 的原顺序：

- `#2852` 减少 SMJ 热点 key 的缓冲，但只保留较小一侧的完整 run，**不设上限、不记账**；#2840 只改 bucket 数，不改 `AggTable::output` 的记账；#2834 只覆盖等待和输出边界，排序/归并/聚合内部循环仍靠 PR-7。它们都是“缓解”，不是“封顶”。
- 原表的依赖 #2852 / #2840（第 3 项）和 #2834（第 5 项）现在都已满足（这些提交已到当前分支）。PR-2 仍然要做。
- 原表没有列 tokio；它已经由 #2762 进入当前分支，不再需要新开发，只做回归和默认值观察。
- `59a4c398`（#2857，window 按 batch 处理）是可选 backport，对这两条 SQL 不触发；PR-1/PR-3 仍按原计划排后。
- 第 0 节的“master 候选”是 review 当时的状态；本节以当前 HEAD 为准。仍未 cherry-pick 的候选（如 `a53631d7` 的 lazy materialization、`59a4c398` 的 window、`de12a981` 的 shuffle 写行数限制、各 CPU 优化）属于性能/边缘项，不进入下面的必要修复序列。

**排序原则**：先让信号可信（观测、jemalloc），再让不可见的内存可见（记账），再决定超限时的动作（task 失败/准入），最后处理取消、并发漏洞和低概率的 window/batch。先修会改变水位线和 spill 行为的项，再修只影响极端路径的项。

### 10.1 剩余修复项：顺序、复杂度、风险和收益

复杂度：S = 小（局部改动）；M = 中（跨 2～5 个文件或需要新同步逻辑）；L = 大（跨模块、生命周期/并发复杂）。时间不包含 review、压测和上线观察。

| 顺序 | 修复项 | 对应问题 / PR | 复杂度 | 收益 | 主要风险 / 依赖 |
|---|---|---|---|---|---|
| 1 | **O-1：零影响观测**（见 10.2） | 观测缺失；是验证后面所有项的入口 | M | 得到总预算/已用/JVM direct/RSS/jemalloc/阈值触发/溢写/最大 consumer 的可信快照；能确认 #2852/#2840 后是否还触发 spill 风暴 | 必须遵守 10.2 的硬约束；不改变水位线和 spill 决策；默认先关闭，经基准证明后再开。无功能依赖 |
| 2 | **PR-4：jemalloc stats 物理水位线** — 用 native `allocated`/`resident` 替代包含 Java 堆的 RSS；加滞回，`resident` 偏高但 `allocated` 低时先 purge/decay | 问题 4 | 中高 | 直接消除“堆常驻 → 水位线恒 1 → 排序/聚合反复 spill”的 CPU 风暴；给 PR-5 提供可信信号 | jemalloc stats 的构建开关和平台差异；`resident` 不下降会把溢写卡在 L2，必须区分 `allocated` 和 `resident`；只看 resident 会导致过度溢写。与记账互不依赖，构建工作可立即并行启动 |
| 3 | **PR-2：不可溢写内存记账** — build staging/coalesce/`JoinHashMap`、#2852 之后 SMJ 留在内存的较小 run、`AggTable::output` 的 cursor/表；以 pinned consumer 计入水位线，build 侧自适应回退 | 问题 5、6、9 | 高 | 让未入账的峰值可见；让 PR-5 有对象可选；build 大时更早 fallback | pinned 占用会压缩 `mem_used_percent` 分母，导致其他可溢写 consumer 更早 spill；共享 map 可能重复计数；生命周期跟踪复杂。记账不释放内存，不能单独解决 OOM。前置 #2852 已合入、#2840 已提供可调 bucket；建议先 metrics-only 上线 |
| 4 | **PR-5：task 级失败/准入** — 超硬线时只让最大的不可溢写 consumer 所在 task 失败或短暂阻塞，绝不让 executor 被 OOM kill | 问题 2 | 中 | 把 executor 级 kill 降为单 task 重试，保护整个 executor 和其他作业 | **依赖 PR-4 和 PR-2**；误杀正常 task、确定性错误导致重试风暴；用 `mem_used_percent` 时 pinned 分母会变化。先只观测/告警，默认不强制执行，按单作业开关 |
| 5 | **PR-7：native 侧任务存活检查** — 在现有 consumer 上报入口集中检查；补 sort 归并输出、SMJ 游标推进等不产出 batch 的长阶段 | 问题 7 | 中 | Spark 放弃 attempt 后一个 batch 内停下，释放 CPU 和内存 | #2834 已在分支，但只修“等待 batch”和输出边界；排序/归并/聚合内部仍不会停。`is_task_running()` 是 JNI 调用，不能每行检查，按 batch 或时间节流并基准；需确认 TaskContext 的取消信号 |
| 6 | **修复 `active_consumers`** — DoSpill 时写入、结束时移除；补 Wait/唤醒超时和死锁测试；让 `maxSpillingConsumers` 真正生效 | 问题 3 | 中 | 阻止 L2 时所有 consumer 同时 spill；让等待者不会每批重复触发 spill；为 PR-4/PR-5 的压测提供稳定行为 | 这是并发状态机改动，死锁/饿死/唤醒丢失风险；当前 `WaitAndRetry` 因为 active_consumers 为空实际不可达，贸然启用可能挂住。不要把它放在观测之前，也不要把 `maxSpillingConsumers` 当短期配置 |
| 7 | **PR-1 + PR-3：window** — 无 PARTITION BY 的 `percent_rank`/`cume_dist`/`lead` 不转 native；全分区 staging 记账 | 问题 1 | S + M | 一般性正确性/容量修复；避免倾斜/无分区窗口把 task 打爆 | **这两条 SQL 不触发**；PR-3 依赖 PR-2；`59a4c398` 只去掉 concat 副本，staging 仍然在。排在最后 |
| 8 | **PR-6：切分超大的 batch** | 初版问题 6 的 batch 方案 | 中 | 降低下游单批临时量和 JNI 边界峰值 | 只解决单批，不解决 staging/map 总量；切片的内存估算会高估（父 buffer 仍在）；切分逻辑若用估算判断会死循环。低优先级，最后做 |
| 并行 | **SQL 侧与可观测查询** — `count(distinct)` → 先去重再 count / `count(*)`；消掉 11 个月 join 的 fanout；修交易自连接的时间窗；Expand rows/bytes 日志；`memoryFraction`/overhead/budget 文档 | 放大条件；初版第 2、5.2 节；5.3 第 8、9 项 | S～M | 直接减少进入 native join/sort 的数据量，缩短 1 小时耗时 | 改变语义的风险，必须原 SQL 结果对拍；不直接解释“只有 Auron 开才飙升”。可与代码修复并行 |

**依赖关系（更新后）**：

- 1 → 2、3 的观测/验证。PR-4 的构建和特性工作可在 O-1 完成前并行，但对照实验需要 O-1。
- 2、3 → 4（PR-5 需要可信水位线 + 有记账的不可溢写 consumer）。
- 3 → PR-3（window 记账）。
- #2834 → 5（仍缺内部循环检查）；#2840/#2852 → 3（已经落地，解除了原表第 3 项的等待）。
- 6 可独立做，但必须在观测、PR-4 之后验证，不能在 PR-2 之前依赖它。
- 7、8 不阻塞主链；SQL 侧不依赖代码。

### 10.2 观测：绝不能影响运行的实现方案

这一节只讨论第 1 项 **O-1**。目标不是“多加日志”，而是一个**只读、旁路、可随时关闭的观测通道**。5.3 提出的“每秒一条”在本节改成“状态驱动的限额摘要”，原因是 1 秒一条在持续压力下并不小（见 10.2.3 的计算）。

#### 10.2.1 原则：红线

1. **不参与任何决策。** 观测值不进入 `watermark`、`update_mem_used`、spill 选择或 budget。观测开启/关闭必须产生完全相同的 spill 次数、字节和 task 结果；这条用 A/B 和单测验证。
2. **不在分配/上报热路径增加可感知工作。** `update_consumer_mem_used_with_custom_updater` 不新增锁、JNI、syscall、堆分配或字符串格式化。采样线程只用 `try_lock` 读取已有的 `ManagerStatus`/`ConsumerInfo`，锁被占就跳过本次样本，绝不阻塞分配。唯一允许新增的指令是在已有 JNI 返回值上做一次 Relaxed atomic store（缓存 `jvm_direct` 最近值），其开销必须由 10.2.5 的基准证明低于噪声。
3. **不产生额外的全局锁或阻塞。** 采样使用独立线程和已有的 manager/coordinator 状态；不在 task 线程上 `await`、不把观测数据回灌、不发通知、不调用 `spill()`。
4. **失败不影响任务。** `/proc` 读取失败、JVM 值尚未缓存、jemalloc 不支持、日志 appender 忙，都只丢一条样本；采样线程自身出错不得使 task/executor 失败。
5. **输出有界。** 默认不按 batch、不按 consumer、不按 spill 事件打日志；一条摘要行固定字段，带硬限流；不进入 Spark event log；不把 consumer 名/任务 ID 等高基数字段做成 metric label。
6. **可完全关闭。** 配置在 `MemManager::init` 时读一次；关闭时不启动采样线程、不保留样本缓冲区。建议先默认关闭，经 10.2.5 的证明后再只对摘要默认开启。

**关于“绝对零影响”**：任何线程和一次 `Instant::now()` 都不是数学意义上的零；这里的可验证要求是——**热路径零新增工作、不改变任何决策、不阻塞分配、失败静默**。如果基准不能证明采样线程的影响低于测量噪声，O-1 保持默认关闭，不能拿“先开着看”作为默认发布。

#### 10.2.2 机制：一个进程级采样线程，读已有快照

- **线程**：`MemManager::init` 成功后按配置启动一个 daemon 采样线程（一个 executor 一个，不是每个 task 一个；不占 Tokio worker）。睡眠用 `park_timeout` 或 `sleep`，不是忙轮询。
- **采样周期和日志周期分离**：内部每 1 秒唤醒一次检查状态，只有满足 10.2.3 的触发条件才格式化并写日志。低于 L1 时不写任何周期性日志。
- **数据来源**（全部是读现成的）：
  - manager：`total`、`total_used`、`num_consumers`、`num_spillables`、`mem_spillables`，在 `try_lock` 下复制；
  - `jvm_direct`：复用已有的 `logical_watermark()`/JNI 调用，把**最近一次**值存到 Relaxed atomic；采样线程不新建 JVM attach/JNI 调用。如果从未更新，输出 `jvm_direct=unknown`；
  - RSS：从采样线程调用现有 `system_stats::get_proc_memory_used()`（`/proc/self/statm`）；非 Linux 输出 `n/a`；
  - jemalloc：PR-4 完成后读 `allocated`/`resident`（失败则 `n/a`），不在每个 batch 读；
  - 事件计数器：`L1/L2 episode`（阈值区间变化）、`no_spillable`、spill 开始/结束、spill 字节，在 coordinator 已经持锁的代码路径里做整数加法，不新增锁、不打日志。需要“每次 L2 决策次数”时也复用该锁内计数器；不要每 batch 打日志；
  - consumer 明细：只在首次进入 L1 或显式排查请求时读取 top-5（`try_lock` 且最多 5 个，名字截断）；周期心跳只输出聚合值，不遍历/输出全部 consumer；`dump_status()` 仍只在退出时保留完整列表。
- **状态机**：
  - `<L1`：不输出。保留进程内峰值（覆盖写，不增长）。
  - 首次跨过 L1：立即输出 1 行，附 top-5（如果有）和累计计数。
  - 持续在 L1～L2：按 heartbeat 输出聚合摘要；跨到 L2 时立即输出 1 行并增加一次 episode 计数，之后仍只按 heartbeat，不按每次决策输出。
  - 回到 `<L1`：输出 1 行恢复摘要（最高值、各计数器、被抑制的行数），然后重置。
  - 所有输出都必须经过 token bucket；即使状态变化多，也受 10.2.3 的硬上限约束。
- **失败处理**：`try_lock` 失败或读 `/proc`/jemalloc 失败只跳过本样本；不重试到阻塞。采样线程外层的 panic 需要捕获并关闭观测（只 warn 一次），不影响 executor。

#### 10.2.3 频率和日志体积：为什么默认不是 1 秒一条

按一行约 300 字节估算：

- **默认**：heartbeat = 60 秒，只在 >=L1 时输出。约 1,440 行/天/executor ≈ 0.41 MiB/天/executor；即使 100 个 executor 持续压力，也约 41 MiB/天。再加跨 L1/L2/恢复的几条转换行。
- **调试**：允许 1 秒一条，但最多 86,400 行/天/executor ≈ 25.9 MiB/天/executor；100 个 executor 约 2.6 GiB/天。**不能当默认值**，只能显式打开、限定时间（例如最多 10 分钟）后自动回到默认。
- **硬限流**：每个 executor 一个 token bucket。默认长期不超过 1 行/60 秒、突发不超过 2 行/分钟；调试模式绝对不超过 1 行/秒。超限的样本只增加 `suppressed` 计数（无锁整数），在下一条允许的摘要行里输出 `suppressed=N`，**不写"日志被抑制"的告警行**。
- **不按处理量放大**：摘要里只放计数/最大值，不放每批数字；`spill` 次数/字节由计数器累加，而不是每条 spill 一行。现有 `spill coordinator elected ...` 的 info 日志（`runtime_spill_coordinator.rs:204`）可能随每次上报 election 重复，和 `found NO spillable consumer` 的 warn 一样要接到限流器或降到 debug；新增 O-1 后不能保留两套重复的日志风暴。
- **日志格式**：固定 ASCII 单行，如
  `AURON_MEM state=L1 total=.. used=.. pct=.. jvm_direct=.. rss=.. native_alloc=.. native_res=.. consumers=.. spillable=.. spillable_bytes=.. l1_ep=.. l2_ep=.. no_spillable=.. spill_n=.. spill_bytes=.. suppressed=.. top=[name:bytes,...]`
  字段数固定；consumer 只在 L1 首次出现时 top-5；不输出完整任务 ID/路径，不带堆栈。

#### 10.2.4 日志和 Spark event log 的边界

- **默认只写 executor 日志（log4j），不写 Spark event log**。不新增 SparkListener 事件，不把敏感/高基数 consumer 名作为 SQL metric 的 key。
- 不要把这些指标做成每个 batch 更新的 `SQLMetric` 或每条 task 的 listener 事件；Spark event log 会随 task 数、stage 数放大。若后续确实需要在 Spark UI 看，只允许**每个 stage/query 结束时一个固定大小的聚合记录**（例如 `peak_total_used`, `peak_rss`, `peak_native_resident`, `spill_bytes`, `spill_count`, `l2_episodes` 6 个标量），不包含 consumer 明细，仍不按 batch 发送；并且默认关闭。
- 任何观测输出都要能按配置关闭；`spark.auron.memory.observation.verbose` 这类调试开关必须有秒数上限，不能长期开在全部 executor。
- 保留现有 `dump_status()` 的退出全量 dump（只发生一次，OOM kill 时仍然看不到，所以不能代替 O-1）。

#### 10.2.5 验收标准：证明“观测不影响程序”

O-1 的 PR 必须带以下证据，否则不默认开启：

1. **决策等价测试**：同一个小预算的确定性 workload，在 observation on/off 下比较 `total_used` 轨迹、spill 次数/字节/文件、task 输出和是否失败——必须完全一致；观测值不得反馈到 watermark 或 coordinator。
2. **不阻塞测试**：测试中持有 manager/consumer 锁，采样线程必须跳过（记录 skip）而不是等待；热路径代码 review 确认没有新增 `lock()`/JNI/syscall/`String` 分配。
3. **开销基准**：Criterion/bench 对 `update_consumer_mem_used` 做 on/off（最好确认差异在测量噪声内）；对采样线程测 CPU 占用，目标 < 0.1% 单核。若不能证明，默认关闭。
4. **日志体积测试**：模拟 1 小时持续 >=L1（以及 10 分钟 debug），断言行数、单行字节和总字节不超过 10.2.3 的预算；`suppressed` 正确计数；验证不产生 event log 记录。
5. **故障注入**：锁冲突、`/proc` 不可读、jemalloc 不可用、日志 appender 失败都不影响 task 结果/退出；采样线程 panic 被隔离。

### 10.3 与前一版顺序的差异和最终建议

- 保留“观测第一、PR-4 次之、PR-2 第三、PR-5 第四、PR-7 第五、并发上限第六、window 第七、batch 第八”的总体方向；但 **观测的具体方案改为状态驱动 + 限流摘要**，不再默认 1 秒一条，也不允许每 batch/每 consumer 输出。
- 已把已落地的 #2762/#2834/#2840/#2800/#2843/#2845/#2852/#2864 从待办中移除；#2852/#2840/#2834 只解除依赖，不消除 PR-2/PR-3/PR-7 的必要性。
- 不要先调大 `memoryOverhead` / `memoryFraction` / batch：这些只改变软预算或削弱可见性；可在完成 PR-4/PR-2 并用 O-1 验证后再按实测调。
- 如果只做一件事：确认计划类型后，对 SMJ 保证 #2852 已生效、对 SHJ 保证 hybrid + #2843/#2865 已生效；若仍有问题，先做 O-1，再做 PR-4，再做 PR-2。时间有限时不要把工作花在 window、batch 或仅仅扩大预算上。
