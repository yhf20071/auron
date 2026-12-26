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

# ORC 读取优化技术方案

| 项目 | 内容 |
|---|---|
| 日期 | 2026-12-25 |
| 代码基线 | `v9.0.0-multi-arch` @ `b7375a45`（已含 ORC 补丁 0001～0005 和 panic 诊断钩子）。补丁 0006 是审查后的独立修复，已作为独立提交合入本分支（第 9 节） |
| 对照 | Spark `v3.4.2` @ `0c0e7d4087c`，内置 ORC 1.8.6 |
| 读取路径 | `native-engine/datafusion-ext-plans/src/orc_exec.rs` + vendored `orc-rust` 0.7.1（`dev/vendors/packages/orc-rust`，补丁在 `dev/vendors/patches/orc-rust/`） |
| 性质 | 源码分析 + 方案设计。**除补丁 0006 外尚未实现，未跑基准。** 文中收益数字是按代码结构推出来的估计，实施前必须按 2.7 的门槛实测 |
| 开关 | 对照 Spark 的 ORC 配置，只新增 `spark.auron.orc.filterPushdown` 一项，默认值继承 Spark 的 `spark.sql.orc.filterPushdown`（第 4 节） |
| 引用约定 | 行号对应上述基线；orc-rust 的 `src/statistics.rs`、`src/row_group_filter.rs` 被补丁 0006 改动，行号按含 0006 的版本。`spark-v3.4.2:`、`orc-1.8.6:` 前缀是对照仓库里的路径；ORC 1.8.6 源码取自 `~/.m2` 的源码包，对应官方 tag 的 `java/core/src/java/`；第 9 节的实测用 `~/.m2` 里的 ORC Java 1.9.2 读写样本文件 |

本文把 ORC 读取评估落成技术方案：列出全部优化方向，按收益排序，每个方向给出设计、收益、风险、复杂度，以及回滚、验证、调试的办法。

---

## 0. 结论与排序

### 0.1 现状判断

以下五条都已逐行核对源码。

1. **行组裁剪不省 I/O。** orc-rust 先把整个 stripe（索引流和数据流）读进内存，之后才用 row index 求值谓词（`dev/vendors/packages/orc-rust/src/stripe.rs:215-228`、`src/async_arrow_reader.rs:191-235`）。落选行组只是不构造 Arrow 数组：数据照常读盘、解压，RLE 解包也在 `skip_values` 里照做（`src/encoding/integer/rle_v2/mod.rs:148-175`，代码里留着 `TODO(optimization): avoid decode`）。上一轮合入的 bloom 裁剪（补丁 0005）正确性没有问题，但收益同样只到“少构造数组”为止。
2. **读取次数多。** 投影列的每个 stream 单独做一次 JNI 定位读（`native-engine/datafusion-ext-commons/src/hadoop_fs.rs:88-95`），无谓词时也照读 ROW_INDEX 和 BLOOM 流。HDFS 上每次定位读是一次独立的 DataNode 请求。
3. **谓词覆盖不足。** 字面量只认 boolean、整数、浮点、string（`orc_exec.rs:821-834`）；decimal 谓词在 Spark 侧被整体屏蔽（`spark-extension/src/main/scala/org/apache/spark/sql/execution/auron/plan/NativeFileSourceScanBase.scala:96-102`）；只支持顶层列。Spark 的 `OrcFilters` 支持 date、timestamp、decimal 和 struct 子字段。
4. **解码 CPU 有优化空间，但未定量。** 主要有：所有流经 `Read` 接口逐字节解包、字典字符串每批 cast、带 writer 时区的时间戳逐行走 chrono-tz。需要先 profile 再决定做哪些。
5. **字符串统计的长值边界曾经误裁行组（补丁 0006 已修复）。** min 或 max 超过 1024 字节时，writer 只记录 `lowerBound/upperBound`。orc-rust 原先忽略这两个字段，缺失的一端被当成空串，`=`、`>`、`>=`、`IN` 会裁掉实际命中的行组。这是当前分支可达的错误结果，与优化排期无关，所以单独修复（第 9 节）。

Spark/ORC-Java 的做法是：读 stripe footer，有过滤条件时读索引流，用 min/max 和 bloom 选行组，再只读命中行组的数据区，全部落选就不读（`orc-1.8.6:org/apache/orc/impl/RecordReaderImpl.java:1290-1313`）。相邻区间合并成一次读（`RecordReaderUtils.java:478-489`）。

### 0.2 排序总表

收益 = 适用面 × 量级。复杂度口径沿用 [production-sql-native-memory-review.md](production-sql-native-memory-review.md)：S = 小（局部改动）；M = 中（跨 2～5 个文件或需要新同步逻辑）；L = 大（跨模块，或语义/并发复杂）。回滚一栏里，“开关”指 `spark.auron.orc.filterPushdown`，“revert”指回退该项自己的补丁或提交。

| 顺序 | 编号 | 优化方向 | 收益 | 适用条件 | 复杂度 | 主要风险 | 回滚 |
|---|---|---|---|---|---|---|---|
| 前置 | O0 | 读取观测基线（指标、调试日志、谓词解释） | 无直接性能收益；是其余各项的验证入口 | 全部 | S～M | 指标基数、日志量 | revert |
| 1 | O1 | 索引先行 + 整个 stripe 跳过 | **高** | 有过滤条件，且存在整体落选的 stripe | M | 偏移计算；外部 row selection 对齐 | 开关；revert |
| 2 | O2 | 流读取合并 + 无谓词不读索引流 | **中高** | 全部 ORC 扫描；HDFS 远程读 + 宽表最明显 | S～M | 低 | revert（有自动回退） |
| 3 | O3 | 谓词类型扩展（date、decimal、timestamp） | **中高**，是 O1 的放大器 | 过滤列是 date/timestamp/decimal | date：S；decimal：M；timestamp：M～L | 语义正确性 | 开关；revert |
| 4 | O4 | 落选行组内存定位（跳过解压和解包） | 中 | stripe 部分命中 | M～L | positions 布局理解错误导致数据错位 | 开关；revert（有自动回退） |
| 5 | O5 | 按行组范围读盘 | 中 | stripe 部分命中 | L | 读取范围不足或错位 | 开关；revert（有自动回退） |
| 6 | O6 | 嵌套列裁剪 + 嵌套子字段谓词 | 中，仅嵌套表 | 宽嵌套表只取少数子字段 | 裁剪 L；谓词 M | 按名/按位置映射 | Spark 自己的配置；开关；revert |
| 7 | O7 | 多文件并行扫描 | 低到中 | 一个 task 里有很多小文件 | S | 线程与内存 | 已有配置；revert |
| 8 | O8 | 解码 CPU 优化 | 中，未定量 | CPU 受限的全表扫描 | 见 3.8 | 低到中 | revert |
| 9 | O9 | stripe 级统计裁剪 | 低 | 无行索引的旧表上相对明显 | S | 低 | 开关；revert |
| 10 | O10 | 解压上下文复用 | 低 | 全部压缩表 | S | 低 | revert |

排序说明：

- **O1 峰值最高。** 收益与落选 stripe 的比例成正比；按日期等值过滤且数据按日期聚集时，Spark 几乎不读数据，当前分支全量读。
- **O2 适用面最广。** 对所有扫描都成立，量级取决于存储延迟：每个 stripe 的读次数从 `1 + 流数` 降到约 2～3。
- **O3 单独做收益小**（没有 O1 时只省数组物化），但它决定 O1/O4/O5 能否覆盖数仓里最常见的日期、时间、金额过滤，所以排在 O4/O5 之前。
- **O7 从“I/O 预取 + 多文件并行”缩成只做多文件并行。** stripe 级预取 Spark 没有对应配置，又是唯一引入并发的一项，没有开关就不能按作业关闭，所以不排期（第 7 节）。
- **实施顺序和收益顺序不同**（见第 5 节）：O2 的流表和合并读取是 O1 的基础设施，先做 O2。

---

## 1. 现状与差距

### 1.1 两条读取链路

**Spark 3.4.2**：按 `spark.sql.files.maxPartitionBytes`（默认 128MB）切文件，每个 task 串行读。每个文件打开时读 footer（向量化路径会读两次，且不缓存）。每个 stripe 依次：读 stripe footer；有 SARG 时读索引流（相邻区间合并）；`pickRowGroups` 用 min/max 和 bloom 选行组；只读命中行组的数据区，全部落选则不读；逐列向量化解码到 Hive `VectorizedRowBatch`，零拷贝包装成 `ColumnarBatch`，下游按行取值。批大小 4096（`spark-v3.4.2:sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala:1188-1193`）。

**当前分支**：`OrcExec` 用 DataFusion `FileStream` 串行逐文件打开（`orc_exec.rs:210-215`）。每个 stripe 依次：读 stripe footer（1 次 JNI 定位读）；把投影列的全部流逐个读完；此时才用 row index 求值谓词，生成 `RowSelection`；逐列解码，跳过行组时照常解压、解包。批大小默认 10000。每个 task 默认 1 个 tokio 工作线程（`native-engine/auron/src/rt.rs:111-115`），读取是阻塞 JNI 调用，与解码完全串行。

### 1.2 差距表

| 维度 | Spark 3.4.2 | 当前分支 | 证据（当前分支） |
|---|---|---|---|
| 每个 stripe 的读次数 | 宽投影约 2 次（无谓词）或 3 次（有谓词） | `1 + 流数`，每列通常 2～4 个流 | `stripe.rs:215-228` |
| 无谓词时的索引流 | 不读 | 照读 ROW_INDEX、BLOOM | 同上 |
| 行组裁剪省 I/O | 是 | 否 | `async_arrow_reader.rs:191-235` |
| 整个 stripe 落选 | 不读数据区 | 数据区照读 | 同上 |
| 谓词字面量类型 | boolean、整数、浮点、string、date、timestamp、decimal | boolean、整数、浮点、string | `orc_exec.rs:821-834` |
| decimal 谓词 | 下推 | Spark 侧整体屏蔽 | `NativeFileSourceScanBase.scala:96-102` |
| 字符串 min/max 超过 1024 字节 | 用 `lowerBound/upperBound` 裁剪，边界端点不算在区间内（`RecordReaderImpl.java:516-530`） | 补丁 0006 之前把缺失的一端当成空串，误裁命中的行组；0006 之后与 Java 一致 | `src/statistics.rs`、`src/row_group_filter.rs` |
| 嵌套子字段谓词 | 支持 | 仅顶层列 | `orc_exec.rs:660-783` |
| 嵌套列裁剪 | 默认开启 | 不支持；整列读入并全部解码后再 cast | `src/projection.rs:20`、`src/array_decoder/struct_decoder.rs:40-55` |
| 字典字符串 | 零拷贝引用共享字典 | 每批 cast 成 `StringArray` | `src/array_decoder/string.rs:208-228` |
| 带时区的时间戳 | 读写时区规则相同时不逐行转换 | 文件带 writer 时区就逐行走 chrono-tz | `src/array_decoder/timestamp.rs:241-286` |
| 位解包 | 对齐位宽有 8 值批量读 | 全部经 `Read` 接口，非对齐位宽逐字节读 | `src/encoding/integer/util.rs:148-218` |

文件切分（都以 stripe 起点落在 split 内为准）、footer 读取（都先读 16KB 尾部）、支持的压缩格式、批大小，两边基本等价或当前分支占优。下游取值上 Spark 每行要分配 `java.sql.Timestamp`、`BigDecimal`、`UTF8String` 对象（`spark-v3.4.2:sql/core/src/main/java/org/apache/spark/sql/execution/datasources/orc/OrcAtomicColumnVector.java:104-145`），Auron 是列式 Arrow 直通，也占优。差距集中在 I/O 规划和裁剪覆盖面。

---

## 2. 通用保障机制

四个要求（可实施、可回滚、可验证、可调试）对每个优化方向用同一套机制落地，各节只写差异。总的原则：**开关对照 Spark，只加一项；回滚靠“一个运行期开关 + 已有的整体回退 + 自动回退 + 按项 revert”，不靠堆开关。**

### 2.1 一优化一补丁一提交

- **orc-rust 内的改动**做成 `dev/vendors/patches/orc-rust/` 下的独立编号补丁（0007 起；0006 是审查后的字符串统计修复，不属于优化项），与 0001～0006 一样用 `./dev/vendors/setup-vendors.sh orc-rust` 应用。
- **orc-rust 内部保留旧的读取路径**，通过 builder 的读取策略参数选择。Auron 固定传新策略；旧策略只给两处用：orc-rust 自己的新旧等价测试（同一份构建里对比两条路径），以及 2.4 的自动回退。orc-rust 自身 API 的默认值仍是上游行为，上游单测和集成测试不改即可通过。
- **Auron 侧的改动**（`orc_exec.rs`、配置、Spark 侧过滤）按普通提交，一个优化一个提交。
- 不新增依赖：orc-rust 目前没有 `log` 依赖，调试信息通过回调（2.6）交给 Auron 输出。`Cargo.lock` 不应有变化。

### 2.2 开关：对照 Spark，只加一项

Spark 的 ORC 读相关配置如下（`spark-v3.4.2:sql/catalyst/src/main/scala/org/apache/spark/sql/internal/SQLConf.scala`）：

| Spark 配置 | 默认值 | 控制什么 |
|---|---|---|
| `spark.sql.orc.filterPushdown` | `true` | 是否把过滤条件交给 ORC 做行组裁剪。**唯一控制“利用谓词跳过数据”的开关** |
| `spark.sql.orc.columnarReaderBatchSize` | 4096 | 批大小 |
| `spark.sql.orc.enableVectorizedReader` | `true` | 是否走向量化读取 |
| `spark.sql.orc.enableNestedColumnVectorizedReader` | `true` | 嵌套类型是否走向量化读取 |
| `spark.sql.orc.aggregatePushdown` | `false` | 聚合下推 |
| `spark.sql.orc.mergeSchema` | `false` | 是否合并各文件的 schema |
| `spark.sql.orc.impl` | `native` | ORC 实现选择 |

区间合并、只读命中行组、索引流的按需读取这些 I/O 规划，在 Spark 里是 ORC 库的内部行为，**没有任何开关**。Auron 照此处理：

- **新增且只新增 `spark.auron.orc.filterPushdown`**，对应 Spark 的 `spark.sql.orc.filterPushdown`。它统一控制谓词驱动的裁剪：行组和 stripe 跳过、bloom、按行组范围读盘、内存定位、全部谓词类型（含 date、decimal、timestamp）、嵌套子字段谓词。
  - **优先级**：显式设置的 `spark.auron.orc.filterPushdown` 最优先；没有设置时取 `spark.sql.orc.filterPushdown`；两者都没有时为 `true`。
  - 声明方式与 `auron.enable.scan.orc` 相同（`SQLConfOption`，`spark-extension/src/main/java/org/apache/auron/spark/configuration/SparkAuronConfiguration.java:547-551`），从会话的 `SQLConf` 读取（同文件 `609-630`）。默认值用已有的 `withDynamicDefaultValue` 从 `SQLConf.get()` 读 `spark.sql.orc.filterPushdown`（同类写法见同文件 `202`、`210`）。
  - 在驱动端构造 native 扫描时判断：关闭时不序列化 pruning 谓词（`NativeFileSourceScanBase.scala:99-102`），native 侧拿不到谓词，自然不裁剪。这与 Spark 在 `OrcFileFormat.scala:179-184` 的做法一致。
  - 会话里 `SET spark.auron.orc.filterPushdown=false` 即生效，不需要重启作业。没有显式设置 Auron 开关时，`SET spark.sql.orc.filterPushdown=false` 同样生效。
  - **迁移行为**：Spark 的开关只在 `OrcFileFormat.scala:161`、`179` 里被读取，不会清空 `FileSourceScanExec.dataFilters`，所以今天的 Auron 不受它影响，设了 `false` 的作业在 Auron 上照样裁剪。新开关落地后，这类作业的 Auron 裁剪随之关闭；要保留 Auron 裁剪，显式设 `spark.auron.orc.filterPushdown=true`。这一点要写进发布说明。
- **不设开关的项**：O2（区间合并、无谓词不读索引流）、O8、O10（解码和解压的内部实现，输出逐字节相同）；O0（观测）；O6(a)（跟随 Spark 自己的 `spark.sql.optimizer.nestedSchemaPruning.enabled`）；O7（复用已有的 `spark.auron.numParallelScanFiles`）。
- **阈值固定为内部常量**：区间合并的小间隙阈值取 0（与 `orc.min.disk.seek.size` 的默认值一致，`orc-1.8.6:org/apache/orc/OrcConf.java:205-210`）；按行组范围读盘的落选比例阈值取 0.2。本方案不把它们做成配置。

完整的 Spark ↔ Auron 配置对照见第 4 节。

### 2.3 回滚

从轻到重四级：

1. **运行期开关，不需要重新构建。**
   - `spark.auron.orc.filterPushdown=false`：关闭全部谓词驱动的裁剪（O1、O3、O4、O5 的裁剪部分、O6(b)、O9，以及已合入的 bloom）。没有显式设置它时，`spark.sql.orc.filterPushdown=false` 效果相同。
   - `spark.auron.enable.scan.orc=false`（已有）：ORC 扫描整体回到 Spark 原生读取器（`spark-extension/src/main/scala/org/apache/spark/sql/auron/AuronConverters.scala:450-456`），改由 Spark 自己的 `spark.sql.orc.*` 控制。这是整个方案的兜底。
   - `spark.sql.optimizer.nestedSchemaPruning.enabled=false`（Spark 自己的配置）：关闭 O6(a)。
   - `spark.auron.numParallelScanFiles=1`（已有，也是默认值）：关闭 O7。
2. **自动回退，不需要人工介入。** 读取计划违反不变量（2.4）或 O4 的统计核对不通过时，该 stripe 自动改走旧路径并打 ERROR 日志。
3. **按项 revert。** 每个优化是一个独立的补丁或提交。没有依赖的可以单独 revert；有依赖链的按逆序：O5 → O4 → O1 → O2。
4. **回退构建。** O2、O8、O10 没有运行期开关，代码回滚只能 revert 或回退构建。它们各自单独成提交，每个都能单独 revert，但**随所在批次一起发版**，不要求单独成版：O1 依赖 O2，O3 与 O8、O10 同批，拆开成版只会拉长交付，风险并不会因此隔离。这三项出问题时，先用 `spark.auron.enable.scan.orc=false` 止血（ORC 扫描整体回到 Spark 读取器，对三项都有效），再按逆序 revert（O1 → O2），或者回退到上一个构建。

所有优化都只改读路径，不改写出的数据，回滚后不存在数据兼容问题。

**构建提醒**：native 构建缓存的校验范围是 `Cargo.toml`、`Cargo.lock`、`native-engine/`、`dev/vendors/patches/`、`dev/vendors/packages/`，加上 RUSTFLAGS 和构建脚本 `dev/mvn-build-helper/build-native.sh`（不含 `_build/`，所以 arm64 与 x86 两个平台可以共用一个检出目录，各建各的）。改动其中任何一项都会自动重建，补丁 0006 也是这样生效的。只有手工替换 `native-engine/_build/` 下的库时才需要删掉对应的 `.build-checksum.*.cache`。

### 2.4 等价性保护

没有运行期开关之后，新路径的正确性靠下面三层保证：

- **计划不变量（始终开启，用于 O1、O2、O5）。** 每个 stripe 在读取前比较旧路径的流列表 L 和新路径的读取集合 N，检查三条：(1) N 里的每个区间都落在该 stripe 的流范围内；(2) stripe 未被跳过时，解码器需要的每个数据流都被 N 覆盖；(3) stripe 被跳过当且仅当 `final_selection` 选中行数为 0。检查只比较两份计划，不额外读盘，开销是流数量的线性级。违反时该 stripe 改用旧的逐流读取，并打 ERROR。这既是验证手段，也是 2.3 第 2 级的自动回退。
- **统计核对（始终开启，只用于 O4）。** 见 3.4。
- **解码对拍（精确比较）。** 同一个 stripe 用旧路径和新路径各解码一遍，逐列比较 Arrow 数组（值、有效位、offset 都要相等）。它让解码耗时翻倍，所以只在两处用：测试里对全部语料做；线上只在 `trace` 日志级别做。

验收要求：测试语料上 0 条不一致；灰度作业的日志里没有不变量或核对触发的 ERROR。

### 2.5 指标

`OrcExec` 新增一组 **partition 级聚合**指标，不带 filename label，基数有界，始终开启。现有的 `bytes_scanned`（按 filename，`orc_exec.rs:457-469`）保持不变。

| 指标 | 含义 | 主要用途 |
|---|---|---|
| `read_requests` | 实际发起的读取次数（JNI `readFully` 调用数） | 验证 O2、O1、O5 |
| `bytes_read` | 实际读取的字节数，含合并时桥接的多读字节 | 与 Spark task 的 `bytesRead` 对比 |
| `index_bytes_read` / `data_bytes_read` | 索引流、数据流各自读取的字节 | 定位读取构成 |
| `stripes_total` / `stripes_skipped` | stripe 总数、被整体跳过的数量 | 验证 O1、O9 |
| `row_groups_total` / `row_groups_pruned` | 行组总数、统计或 bloom 判定落选的数量 | 验证 O3、谓词效果 |

### 2.6 调试手段

不设调试开关，输出由已有的 `spark.auron.native.log.level`（`auron-core/src/main/java/org/apache/auron/configuration/AuronConfiguration.java:37-40`）驱动：

| 级别 | 新增输出 |
|---|---|
| `info`（默认） | 只有 ERROR：不变量被违反、统计核对不通过、自动回退发生。每个 task 最多 20 条 |
| `debug` | 每文件一行摘要；每次扫描一行谓词解释 |
| `trace` | 在 `debug` 之上，每个 stripe 一行计划 dump（合并后的读取区间、每个谓词列的行组判定），并启用解码对拍 |

- **每文件摘要**：`AURON_ORC file=<path> mode=legacy|coalesced|index_first|ranges stripes=N skipped=S row_groups=G pruned=P reads=R bytes=B index=I data=D`，其中 `mode` 是该文件实际走的读取模式。
- **谓词解释**：data filter 总数、成功下推数、未下推的谓词及其原因（类型不支持、嵌套列、函数不支持、操作数不是裸列、OR 部分不可下推）。需要把 `convert_predicate_to_orc`（`orc_exec.rs:471-477`）的返回值从 `Option<Predicate>` 改成“谓词 + 被拒谓词及原因”。回答的是“为什么这条 SQL 没有裁剪”。
- **本地复现**：orc-rust 单测用一个记录调用的 `AsyncChunkReader`（记录每次 `get_bytes` 的 offset 和 length），可以直接断言读次数和读区间，不需要真实文件系统。

orc-rust 通过一个回调把上述信息交给 Auron，自己不打日志、不依赖指标实现：

```rust
pub trait ReadObserver: Send + Sync {
    fn on_read(&self, offset: u64, length: u64) {}
    fn on_stripe(&self, summary: &StripeReadSummary) {}
}

pub struct StripeReadSummary {
    pub stripe_index: usize,
    pub mode: ReadMode, // Legacy | Coalesced | IndexFirst | RowGroupRanges
    pub rows: u64,
    pub reads: u64,
    pub index_bytes: u64,
    pub data_bytes: u64,
    pub data_bytes_skipped: u64,
    pub row_groups: usize,
    pub row_groups_pruned: usize,
    pub skipped: bool,
}
```

`ArrowReaderBuilder::with_read_observer(Arc<dyn ReadObserver>)` 设置回调，默认空实现。

### 2.7 通用验收门槛

每个优化合入前必须全部满足：

1. **工作区检查**：`./dev/reformat --check`（AGENTS.md 的要求）、`cargo fmt --all -- --check`、`cargo clippy --all-targets --workspace -- -D warnings`、`cargo test --workspace --all-features` 通过。
2. **orc-rust 自身测试**：在 `dev/vendors/packages/orc-rust` 目录下执行 `cargo test --offline`。该 crate 被工作区 `exclude`，从仓库根目录用 `cargo test -p orc-rust` 会报 `cannot be tested because it requires dev-dependencies and is not a member of the workspace`。当前基线（含补丁 0006）：单测 154、`basic` 37、`integration` 29（另有 5 个 ignored）、`row_selection` 23、doc-test 11，全部通过；后续补丁新增的单测计入其中。
3. **新旧路径等价**：对 orc-rust 测试语料加上 Java 写出的补充文件，逐文件比较旧读取策略和新策略的输出 batch，逐数组相等。语料是 `dev/vendors/packages/orc-rust/tests/basic/data`（`alltypes` 六种压缩、`nested_*`、`pyorc_*`、`overflowing_timestamps` 等）和 `tests/integration/data`；Java 补充文件按第 3.3 节的矩阵生成。
4. **Spark 端三方一致**：用 `spark.auron.enabled=false` 写 ORC 文件并算出基准结果；再用 Auron 分别在 `spark.auron.orc.filterPushdown=true` 和 `false` 下读，三者结果相等。写法沿用 `spark-extension-shims-spark/src/test/scala/org/apache/auron/AuronQuerySuite.scala` 里的 `withTempPath` + `withSQLConf` 模式。
5. **指标符合预期**：相关指标朝预期方向变化（如 `read_requests` 下降、`stripes_skipped` 上升），且 `bytes_read` 与 Spark 的 `bytesRead` 同量级或更低。
6. **无自动回退触发**：测试和灰度作业的日志里没有不变量或统计核对触发的 ERROR。
7. **补丁可独立应用**：删掉 `dev/vendors/packages/orc-rust` 后重新执行 `./dev/vendors/setup-vendors.sh orc-rust` 成功，`Cargo.lock` 无 diff。

---

## 3. 各优化方向

每个方向按“问题与证据 / 设计 / 收益 / 风险 / 复杂度 / 回滚 / 验证 / 调试”写。

### 3.0 O0：读取观测基线（前置项）

**问题与证据**：现在只有 `bytes_scanned` 一个指标，没有读次数、没有裁剪统计，谓词为什么没下推也看不出来。没有这些信号，后面每一项都无法验证和排障。

**设计**：实现 2.4～2.6 的内容：`ReadObserver` 回调、partition 级指标、按日志级别输出的摘要和谓词解释、计划不变量检查的骨架。本身不改变任何读取行为。

**收益**：无直接性能收益。它是 O1～O9 的验证入口，也用来回答“这条 SQL 为什么慢/为什么没裁剪”。

**风险**：
- 指标基数：新指标必须是 partition 级聚合，不能带 filename 或 stripe 级 label，否则随文件数放大到 Spark event log。
- 日志量：摘要和谓词解释每文件、每次扫描各一行，且只在 `debug` 及以上输出。
- 回调开销：默认空实现，应被内联消除；用 `cargo bench` 或对比前后的解码吞吐确认在噪声以内。

**复杂度**：S～M。

**回滚**：无开关。观测代码常驻，输出由日志级别控制。

**验证**：单测断言计数；Spark 测试断言 `read_requests` 和 `bytes_read` 的值；模拟大量小文件时确认日志行数等于文件数。

**调试**：见 2.6。对比方法：同一条 SQL 看 Spark UI 里 Spark 的 `bytesRead` 和 Auron 的 `bytes_read`。

### 3.1 O1：索引先行 + 整个 stripe 跳过

**问题与证据**：裁剪发生在读之后（0.1 第 1 条）。整体落选的 stripe 仍然付出全部 I/O、解压和解包。Java 在全部行组落选时不执行数据读取（`RecordReaderImpl.java:1290-1313`）。

**设计**：把 `Stripe::new_async` 拆成三段，`StreamMap` 增量构建：

```text
读 stripe footer（1 次）
  ├─ 无谓词 → 按 O2 一次性读取数据流（不读索引流）→ 解码                     [现状的等价路径]
  └─ 有谓词
       ├─ 只读索引流：谓词列的 ROW_INDEX 和 BLOOM，以及投影列的 ROW_INDEX（合并成 1～2 次读）
       ├─ read_row_indexes → evaluate_predicate → RowSelection（复用现有求值代码）
       ├─ 选中行数为 0 → 记 stripes_skipped，推进外部 row selection，读下一个 stripe   [新增的收益点]
       └─ 否则读数据流（合并）→ 带选择的解码器
```

实现要点：
- 流表从 `footer.streams` 按出现顺序累加偏移得到（与现有 `stripe.rs:213-228` 一致），字段为 (column, kind, offset, length)。索引类流是 ROW_INDEX、BLOOM_FILTER、BLOOM_FILTER_UTF8，其余是数据流。
- 跳过判定放在现有状态机算出 `final_selection` 之后（`async_arrow_reader.rs:238-250`）：外部 `row_selection` 仍按 `split_off(stripe_rows)` 推进，保证后续 stripe 的对齐不变；`final_selection` 选中行数为 0 才跳过。这样“跳过”与“解码器不产出任何 batch”按构造等价。
- 谓词求值出错或文件没有行索引时，退化为读全部数据，与现状一致。
- 谓词列不在投影里时（过滤列只用于裁剪），仍然读它的 ROW_INDEX 和 BLOOM。现有实现只解析投影列的行索引（`src/row_index.rs:241-283`），这类谓词现在完全不裁剪。
- 只读谓词列的 bloom 流，其他列的 bloom 流不再读取。
- 新状态放进 `ArrowStreamReader` 的状态机（`async_arrow_reader.rs:165-281`）。旧的 `Reading` 分支保留为 2.4 自动回退的目标。

**收益**：整体落选的 stripe，数据区（通常占 stripe 字节的 95% 以上）零读取、零解压、零解码。估计量 = 落选 stripe 比例 × 扫描在 task 时间里的占比。没有选择性谓词时没有收益，也不退化（索引和数据分两次读，多 1 次小读，O2 的合并可抵消）。

**风险**：
- 偏移计算错误导致读错流或越界。缓解：计划不变量 (1)(2)，违反即自动回退。
- 外部 row selection 对齐错误。Auron 目前不使用外部 row selection，但仍要测，单测覆盖“跳过的 stripe 后面还有选中的 stripe”。
- 内存：索引阶段只读谓词列的 bloom，不会放大。

**复杂度**：M（`stripe.rs`、`async_arrow_reader.rs`、`row_index.rs` 的小改，加测试）。

**回滚**：无独立开关。`spark.auron.orc.filterPushdown=false` 后 native 拿不到谓词，不再跳过任何 stripe，行为回到读全部数据。代码回滚是 revert 本项补丁（要先于 O2 回滚）。

**验证**：
- 单测：多 stripe 文件 + 谓词只命中部分 stripe；用记录型 reader 断言被跳过的 stripe 没有任何数据区读取，且输出与旧策略相同。
- 覆盖：谓词列不在投影中；文件无行索引；谓词求值出错；空投影（`count(*)` 带 filter）。
- Spark 端三方一致（2.7 第 4 条），断言 `stripes_skipped` 和 `bytes_read`。

**调试**：`stripes_total` / `stripes_skipped` / `data_bytes_skipped`（摘要日志）；`trace` 级别的计划 dump 看每个 stripe 的行组判定。

### 3.2 O2：流读取合并 + 无谓词不读索引流

**问题与证据**：每个流一次定位读（0.1 第 2 条）。Java 把相邻或重叠的区间合并成一次读（`RecordReaderUtils.java:478-489`，`orc.min.disk.seek.size` 默认 0，`OrcConf.java:205-210`），并且只在有 SARG 时读索引流（`RecordReaderImpl.java:238-247`）。

**设计**：
- 由 stripe footer 生成流表（与 O1 共用），按 offset 排序。
- 过滤流种类：无谓词时不读 ROW_INDEX、BLOOM_FILTER、BLOOM_FILTER_UTF8（解码器只用 PRESENT、DATA、LENGTH、DICTIONARY_DATA、SECONDARY）。
- 合并：相邻或重叠的区间（`next.offset <= current_end`）合并成一次 `get_bytes`，再用 `Bytes::slice` 零拷贝切回各个流。小间隙不桥接，与 Java 默认行为一致。
- 与 O1 的关系：O1 落地后，合并分别用于索引阶段和数据阶段；O1 未落地时，一次读完需要的流。

**收益**：每个 stripe 的读次数从 `1 + S` 降到 `1 + R`（R 是合并后的区间数，宽投影时约 2）。以 50 列、S≈125～175 为例，每 stripe 少一百多次串行请求。估计：HDFS 远程读每次请求 0.3～2ms（含握手），每 stripe 省几十到一百多毫秒；task 耗时 1～5 秒时约 5%～20%。本地盘或短路读上收益降到 2% 以内。另外无谓词扫描不再读行索引和 bloom 字节。

**风险**：低。合并只改变读取的切分方式，不改变任何字节内容。`bytes_scanned` 的口径不变。

**复杂度**：S～M。

**回滚**：无开关。合并后的区间若违反计划不变量，该 stripe 自动改用逐流读取并打 ERROR。代码回滚是 revert（先 revert 依赖它的 O1）；来不及 revert 时用 `spark.auron.enable.scan.orc=false` 止血或回退构建。本项单独成提交，随所在批次发版（2.3 第 4 级）。

**验证**：单测用记录型 reader 断言读次数（例如 10 列无间隙时应为 1 + 1 次）和每次读取的区间；有间隙、有重叠各一例；输出与旧策略逐数组相等。

**调试**：`read_requests`、`index_bytes_read`、`data_bytes_read`；`trace` 级别的计划 dump 打印合并后的区间。

### 3.3 O3：谓词类型扩展（date、decimal、timestamp）

**问题与证据**：Spark 侧把 date、timestamp 谓词下发了，但 native 的 `convert_scalar_value` 不认 `ScalarValue::Date32`、`Timestamp*`，直接丢弃（`orc_exec.rs:821-834`）。decimal 谓词在 Spark 侧被整体屏蔽，注释指向 issue #1032（`NativeFileSourceScanBase.scala:96-102`）。根因在 orc-rust 上游的统计求值：
- decimal 用**字符串**比较 min/max（`src/row_group_filter.rs:314-329`，注释写着 simplified implementation），`'9'` 和 `'10'` 的字典序与数值序不一致，会裁掉命中的行组。
- timestamp 分支要求 `Int64` 字面量并与 `min_utc/max_utc` 比较（`row_group_filter.rs:299-312`）。数值域是对的（见下面 timestamp 的设计），但有三处会裁掉命中的行组：统计是毫秒、Auron 的字面量是微秒，直接比数量级差一千倍；`minimumUtc/maximumUtc` 缺失时读成 0；上界截断到毫秒，丢了亚毫秒部分。
- date 分支接受 `Int32`/`Int64`（`row_group_filter.rs:284-297`），语义碰巧正确，但 Auron 从不生成这种字面量。

这三处现在从 Auron 都走不到（`convert_scalar_value` 不生成这些字面量），所以没有线上问题；但扩展类型前必须先把它们改对。

同一模块里还有一处**现在就可达**的错误：字符串的 min 或 max 超过 1024 字节时，writer 只记录 `lowerBound/upperBound`，不记录 `minimum/maximum`（`orc-1.8.6:org/apache/orc/impl/ColumnStatisticsImpl.java:716-747`）。orc-rust 原先忽略这两个字段，缺失的一端被当成空串，`=`、`>`、`>=`、`IN` 会裁掉实际命中的行组。已由补丁 0006 修复，独立于本方案的优化项：解析时用边界补位并带上边界标记，比较按 Java `ValueRange` 的语义（`RecordReaderImpl.java:516-530`），边界端点不算在区间内。测试夹具 `tests/integration/data/string_statistics_bounds.orc` 由 ORC Java writer 生成，覆盖“只有上界”“只有下界”“两个都是边界”三种行组。

**设计**：按 date → decimal → timestamp 的顺序，分三个提交落地。不做按类型的开关，统一归 `spark.auron.orc.filterPushdown`。

公共部分：
- orc-rust `PredicateValue` 新增 `Date32(Option<i32>)`、`Decimal128(Option<i128>, precision, scale)`、`Timestamp(Option<i64>, TimeUnit)`。
- `convert_scalar_value` 按列的文件类型决定是否转换，字面量类型与列类型不一致时不下推（例如整数列对 date 字面量）。
- 解析失败的统计一律保留行组。

date：
- 统计 `TypeStatistics::Date { min, max }` 是距 epoch 的天数（`src/statistics.rs:82-87`），与解码出的 `Date32` 同域，直接数值比较。只接受 `Date32` 字面量，替换掉现有的 Int32/Int64 分支。
- bloom：Java 对 date 用 `testLong(epochDay)`（`RecordReaderImpl.java:945-947`）。补丁 0005 的 `ValueHash::for_column` 已经对 DATE 返回 `Some(ValueHash::Long)`（`src/bloom_filter.rs:143-150`），不用改。缺的是两处：`PredicateValue` 没有 date 变体（`src/predicate.rs:28-44`，新增 `Date32` 见公共部分）；`hash_value` 里没有对应分支，补 `(ValueHash::Long, PredicateValue::Date32(Some(days))) => hash_long(days as i64)`（`src/bloom_filter.rs:224-243`）。

decimal：
- 统计是字符串形式的 min/max（`statistics.rs:76-81`）。把统计和字面量都对齐到两者中较大的 scale，转成 i128 非标度值后做数值比较；乘 10 的次方用 checked 运算，溢出则保留行组。替换掉字符串比较。
- **ORC-517 保护**：writer 版本是 `ORC_135`（ORC 1.5.0～1.5.5）且精度 ≤ 18 的 decimal 列，写出的 min/max 是坏的，Java 对这类列直接不下推（`orc-1.8.6:org/apache/orc/impl/RecordReaderImpl.java:689-697`）。`evaluate_predicate` 现在拿不到 writer 版本，要从 footer 传进来；命中时保留行组。测试矩阵要包含 `ORC_135` 版本写出的 decimal 文件。
- bloom：Java 用十进制的字符串形式做哈希（`RecordReaderImpl.java:928-933`），且旧的 BLOOM_FILTER 版本对 decimal 有缺陷。本方案不接 decimal 的 bloom，只做统计裁剪。
- Spark 侧去掉整体屏蔽（`NativeFileSourceScanBase.scala:96-102`）。decimal 谓词和其他类型一样受 `spark.auron.orc.filterPushdown` 控制。

timestamp：
- **直接用字面量与 `min_utc/max_utc` 比较，不做任何时区换算。** 解码值的数值域是 writer 时区的墙上时钟（`src/array_decoder/timestamp.rs:241-286`），而 `min_utc/max_utc` 恰好就是解码值的 min/max：writer 对每个值计算 `utc = millis + offset_writer(millis)` 并记入 `minimumUtc/maximumUtc`（`orc-1.8.6:org/apache/orc/impl/writer/TimestampTreeWriter.java:112-113`、`SerializationUtils.java:1376-1379`），orc-rust 对同一个值做的是同一个变换。native 过滤拿字面量和解码值直接比数字，所以裁剪也直接比。把字面量按 session 时区或 writer 时区换算，反而会裁掉命中的行组。实测数据见第 9 节。
- **不用 `min/max`。** 现代 writer 只写 `minimumUtc/maximumUtc`（`orc-1.8.6:org/apache/orc/impl/ColumnStatisticsImpl.java:1739-1750`），`minimum/maximum` 读出来是 0（`src/statistics.rs:91-100`）。
- **单位**：统计是毫秒，解码值和字面量是微秒或纳秒。把统计区间换算到字面量的单位再比，上界放宽到 `(max_utc+1)·U − 1`（U 是每毫秒的单位数），因为 `max_utc` 截断到毫秒，`maximumNanos` 在解析时被丢弃（`statistics.rs:160-169`）。
- `minimumUtc/maximumUtc` 缺失时保留行组。解析时保留 `Option`，不要落到 0。
- writer 版本早于 ORC_135 时不裁剪，与 Java 一致（`RecordReaderImpl.java:677-688`）。这类旧文件本来就没有 UTC 字段，上一条已经覆盖；版本判断留作第二道保险。
- bloom 不接（Java 的做法依赖时区换算，`RecordReaderImpl.java:934-944`；保持补丁 0005 的保守策略）。

**收益**：让 O1/O4/O5 对 date、timestamp、decimal 上的过滤生效。数仓里按日期、时间、金额过滤很常见，没有这一项，这些过滤在当前分支的裁剪率为零。单独上线（O1 未开）只有很小的 CPU 收益。

**风险**：中，集中在语义正确性：
- timestamp：裁剪判定必须与 native 过滤一致。以“关闭开关时的结果”为基准做对拍，矩阵覆盖 writer 时区 × session 时区 × 夏令时边界。与 Spark 原生结果是否一致取决于时间戳值本身，那是另一个问题（第 8 节第 3 条），裁剪规则不改变它。
- decimal 的 scale 对齐与溢出；ORC-517 的 writer 版本保护漏判。
- date 在 1582 年之前的历法重基准：Java 的统计裁剪按 epoch day 直接比较（`orc-1.8.6:org/apache/orc/impl/ColumnStatisticsImpl.java:1537-1548`），重基准由 Spark 在向量层处理（`OrcAtomicColumnVector.java:94-101`）。本方案与 Java 一致，按 epoch day 比较。

**复杂度**：date S；decimal M；timestamp M～L。

**回滚**：`spark.auron.orc.filterPushdown=false` 一次关闭全部谓词类型，效果与 Spark 关闭 `spark.sql.orc.filterPushdown` 相同。某一类出问题时 revert 对应的提交，不影响另外两类。

**验证**：
- 用 Java 写出的文件做矩阵：类型 × writer 版本（含 `ORC_135`）× 有无 bloom × 压缩有无；行组覆盖 null、全 null、min/max 恰好等于字面量、不同 scale、带亚毫秒值的时间戳。
- timestamp 另加 `minimumUtc/maximumUtc` 缺失的旧文件，decimal 另加 `ORC_135` 版本写出的文件，两类都断言整组保留。
- 单测直接调用 `evaluate_predicate`，对每个行组比较“裁剪判定”与“实际解码后是否存在命中行”：判定为落选的行组里必须确实没有命中行。
- Spark 端：`dt = to_date('2024-04-30')`、`ts >= '2024-04-30 00:00:00'`、`amount = 123.45` 三类谓词的等值比较和范围比较，三方一致。
- decimal 落地后跑一遍 `auron-spark-tests`，确认 #1032 描述的错误结果不再出现。

**调试**：`debug` 级别的谓词解释日志（该谓词是否下推、原因）；`row_groups_pruned`；`trace` 级别的计划 dump。

### 3.4 O4：落选行组内存定位

**问题与证据**：数据已读进内存后，解码器从流开头顺序 `skip_values`。被跳过的行组仍然全部解压，整数流还照常解包（`src/array_decoder/mod.rs:313-364`、`src/encoding/integer/rle_v2/mod.rs:148-175`、`src/array_decoder/string.rs:171-191`）。

**设计**：用行索引里已有的 `positions`（`src/row_index.rs:51`，orc-rust 已解析并保留）直接定位到第一个选中的行组，代替顺序跳过。

positions 的布局以 Java 为准（`orc-1.8.6:org/apache/orc/impl/RecordReaderUtils.java:199-266`）。每个行索引条目的 positions 是按 PRESENT、DATA、LENGTH/SECONDARY 的顺序拼接的元组，压缩流比未压缩流多一个开头的压缩块起点：

| 流 | 元组起始位置 | 备注 |
|---|---|---|
| PRESENT | 0 | 仅列有 null 时存在 |
| DATA（所有类型） | base | `base = 有 PRESENT ? PRESENT 元组宽度 : 0` |
| LENGTH（非字典编码的 string/binary） | base + DATA 元组宽度 | |
| SECONDARY（decimal） | base + DATA 元组宽度 | |
| SECONDARY（timestamp） | base + DATA 元组宽度 | |

各类流的元组宽度来自 Java 的常量（`RecordReaderUtils.java:199-202`）：未压缩时字节流 1、RLE 字节流 2、位流 3、RLE 整数流 2；压缩时各加 1。

元组内部依次是压缩块起点、块内字节偏移、解码器状态（RLE 已消费的值个数或位偏移）。精确语义以各 reader 的 `seek` 实现为模型：`RunLengthIntegerReaderV2.seek`、`BitFieldReader.seek`、`RunLengthByteReader.seek`、`InStream.CompressedStream.seek`。

实现要点：
- `Decompressor` 增加 `seek_block(block_offset)`：丢弃块起点之前的数据，不解压中间的块；`DecompressorIter` 现在持有整流的 `BytesMut`（`src/compression.rs:220-236`），按块边界截断即可。
- 各解码器实现 `seek(positions: &[u64])`：先定位流，再丢弃该 run 里属于前面行组的值（等价于定位后调用现有 `skip_values`）。
- `next_with_row_selection` 的 skip 分支：skip 段的终点落在行组边界上、且该 stripe 所有叶子列都有 positions 时，改用 `seek`；否则走原来的 `skip_values`。外部 row selection 的任意分割点不能 seek。
- 行索引解析扩展到投影列的全部叶子列（现在只解析顶层列，`row_index.rs:255-280`），嵌套列才能用。
- **统计核对（始终开启）。** 每批解码完成、交给下游之前，用这批覆盖的行组的行索引统计核对结果：非 null 值必须落在 `[min, max]` 内。布尔列核对 true 计数，时间戳按 `min_utc/max_utc` 核对（与解码值同域，见 3.3），字符串的边界照常可用（值落在两个边界之间，补丁 0006）。没有可用 min/max 的列跳过核对（binary、嵌套类型、带 NaN 或无穷的浮点）。越界说明定位错了：丢弃这一批，用顺序 `skip_values` 从 stripe 开头重新解码到当前位置（之前输出的批次都通过了同样的核对），并打 ERROR。这是必要条件而不是充分条件，挡不住恰好落在范围内的错位；精确对拍靠测试和 `trace` 级别的解码对拍。

**收益**：部分命中的 stripe 省掉落选前缀行组的解压和解包，是 CPU 和内存带宽的收益，不省 I/O。量级 = 落选比例 × 解码在该列上的耗时。只对每个连续选中段之前的 skip 有效；选择非常零散时收益小，这时应退回 `skip_values`。

**风险**：中。positions 布局理解错误会让数据错位，而且可能不报错。缓解：统计核对自动回退；解码对拍；测试矩阵必须覆盖类型 × 压缩有无 × RLE v1/v2 × 字典有无 × null 有无 × 首行组被裁掉 × 末行组被裁掉 × 多段选中。

**复杂度**：M～L（每种流各一个 seek 实现，加上面的测试矩阵）。

**回滚**：无独立开关。`spark.auron.orc.filterPushdown=false` 后没有行组选择，回到全量顺序解码；统计核对不通过时该 stripe 自动回退；代码回滚是 revert。

**验证**：测试矩阵下输出与旧策略逐数组相等；Spark 端三方一致；单测里故意写错一个 positions 偏移，断言统计核对能触发并回退到正确结果。

**调试**：ERROR 日志给出文件、stripe、行组、列和越界的值；`trace` 级别的计划 dump 打印每个 skip 段是走了 seek 还是 skip。

### 3.5 O5：按行组范围读盘

**问题与证据**：O4 只省 CPU，部分命中的 stripe 仍然全量读盘。Java 只规划选中行组的字节范围（`orc-1.8.6:org/apache/orc/impl/reader/StripePlanner.java:564-608`）。

**设计**：在 O4 的 positions 之上计算每个流的字节范围：
- 选中段起点 = `stream.offset + 位置元组的第一个值`（压缩流是块起点；第 0 个行组恒为流开头）。
- 终点 = 下一个落选行组的块起点 + 冗余量，或流结尾。冗余量照搬 Java：压缩流 `(2 + (512×8−1)/bufferSize) × (3 + bufferSize)`，未压缩流 `2 + 8×512`（`RecordReaderUtils.java:183-197`）。
- 字典流（DICTIONARY_DATA，以及字典编码下的 LENGTH）总是整流读取（`RecordReaderUtils.java:281-289`）。
- 相邻范围合并（复用 O2），一次读。解码器在截断后的缓冲上 seek，块起点要减去范围起点。
- 落选比例低于内部常量 0.2 时整段读取数据区，避免一次大读变成很多小读。

**收益**：部分命中的 stripe 省掉落选行组的 I/O，并降低驻留内存。量级 = 落选比例 × 数据区字节。这是与 Java 对齐的最后一环，做完后行组裁剪在 I/O、解压、解码三层都生效。

**风险**：中高。在 O4 的风险之上再加一条：范围算小了会读到不够的字节。缓解：范围只可能比 Java 大（冗余量相同、字典整读）；计划不变量 (2) 改为“每个选中行组需要的范围被覆盖”，不满足即自动回退到整段读取；可选做一次 Java 对照（对若干样本文件比较 Java `StripePlanner` 规划的范围是本方案范围的子集）。

**复杂度**：L。

**回滚**：无独立开关。`spark.auron.orc.filterPushdown=false` 后不再按行组裁剪；计划不变量提供自动回退；代码回滚是 revert（要先于 O4 回滚）。

**验证**：与 O4 相同的矩阵，叠加“压缩块很大、行组很密”和“行组跨度超过一个压缩块”两类；断言读次数和读区间；Spark 端三方一致；`bytes_read` 下降。

**调试**：`trace` 级别的计划 dump 打印每个流的范围和冗余量；`bytes_read`、`read_requests`。

### 3.6 O6：嵌套列裁剪 + 嵌套子字段谓词

**问题与证据**：`ProjectionMask` 只能按顶层列投影，代码里留着 `TODO: be able to nest project`（`src/projection.rs:20`、`33-45`）。struct 的子解码器按位置与请求字段 zip（`struct_decoder.rs:40-55`）。整列读入并全部解码后，再由 Auron 每批 cast 丢掉多余子字段（`native-engine/datafusion-ext-plans/src/scan/mod.rs:255-285`）。谓词只认顶层 `Column`（`orc_exec.rs:660-783`）；Spark 侧 `NativeConverters` 没有嵌套字段取值的专门转换，会落到 `!__unsupported_pruning_expr__` 哨兵（`spark-extension/src/main/scala/org/apache/spark/sql/auron/NativeConverters.scala:388-400`）。

**设计**：(a) 列裁剪和 (b) 子字段谓词分两步，先做 (a)。

(a) 嵌套列裁剪：
- Spark 的 `SchemaPruning` 已经在计划阶段把嵌套类型裁成子集（`spark.sql.optimizer.nestedSchemaPruning.enabled` 默认 true）。Auron 把裁剪后的嵌套类型传给 orc-rust（`with_schema`），orc-rust 据此生成叶子列 id 集合（叶子及其祖先）。
- `RootDataType::project` 支持嵌套（`src/schema.rs:138-151` 现在只过滤顶层子列）：只保留选中的子字段，`Stripe::new_async` 就不会读被裁子字段的流（它按 `contains_column_index` 过滤）。
- `StructArrayDecoder` 改成按名映射子字段；`force_positional_evolution` 为真时按位置。list/map 元素内的 struct 同理。
- 输出 schema 等于裁剪后的嵌套 schema，Auron 的 `map_batch` cast 变成恒等。

(b) 嵌套子字段谓词：
- Spark 侧为 `GetStructField` 增加转换，输出列路径；native 侧解析成带路径的 orc-rust `Predicate`。
- orc-rust 的 `find_column_index` 支持路径，行索引解析到嵌套叶子（与 O4 的扩展相同）。

**收益**：只对嵌套表有效。查询只取 struct 里 1/N 个子字段时，I/O 和解码按比例减少；扁平表收益为零。

**风险**：中。
- 按名与按位置映射的语义（schema evolution、大小写）必须与顶层列的规则一致。
- 现有“读全 struct 再 cast”路径在“被裁子字段不是第一个”的场景下是否正确，本次评估没有验证。动手前先补一个回归测试固定现状，再改。
- (b) 依赖 Spark 侧表达式转换，改动面跨到 `spark-extension`。

**复杂度**：(a) L；(b) M。

**回滚**：(a) 不设 Auron 开关，跟随 Spark：`spark.sql.optimizer.nestedSchemaPruning.enabled=false` 后 Spark 下发的就是未裁剪的 schema，Auron 自然读全量，不需要重新构建。(b) 归 `spark.auron.orc.filterPushdown`。代码回滚都是 revert。

**验证**：struct 嵌套两层、裁首个/中间/末尾子字段、list<struct>、map 的 value 为 struct、schema evolution（文件多一列、少一列、列改名）；输出与改动前一致，并与 Spark 原生一致；断言被裁子字段的流没有被读取。

**调试**：`debug` 级别的谓词解释日志；`trace` 级别的计划 dump 列出投影到的叶子列 id；`data_bytes_read`。

### 3.7 O7：多文件并行扫描

**问题与证据**：`OrcExec` 用 DataFusion `FileStream` 串行逐文件打开（`orc_exec.rs:210-215`），一个 task 里文件很多、每个又很小时，读取和打开文件的等待会串行累加。仓库里已有 `parallel_scan`（`native-engine/datafusion-ext-plans/src/scan/parallel.rs:31`），目前只有 Parquet 使用（`parquet_exec.rs:306-311`）。

**设计**：`OrcExec::execute` 在 `spark.auron.numParallelScanFiles > 1` 时改用 `parallel_scan`，与 Parquet 完全一致。不新增配置。

**收益**：低到中，只对小文件多的分区有效。注意读取是阻塞 JNI 调用，在默认的 1 个 tokio 工作线程上不会重叠，要配合 `spark.auron.tokio.worker.threads.per.cpu` 调大才有明显效果；线程数的内存影响见 [production-sql-native-memory-review.md](production-sql-native-memory-review.md) 的 P1-4。

**风险**：中。并行的文件各自占一个 batch 通道，内存随并行度上升；收益依赖线程数，而线程数本身是之前治理过的对象。

**复杂度**：S。

**回滚**：`spark.auron.numParallelScanFiles=1`（已有配置，默认值）。代码回滚是 revert。

**验证**：与 Parquet 路径相同的并行扫描测试；多文件分区下输出与串行一致（排序后比较）；Spark 端三方一致。

**调试**：`read_requests`、`io_time` 相对 `elapsed_compute` 的比例。

### 3.8 O8：解码 CPU 优化

**问题与证据**：见 0.1 第 4 条。各项相互独立，分别成提交。

| 子项 | 问题与证据 | 做法 | 复杂度 | 风险 |
|---|---|---|---|---|
| O8a 字典字符串直接物化 | 每批先解码出 `Int64` key 的 `PrimitiveArray`，构造 `DictionaryArray`，再 `cast` 成 `Utf8`（`string.rs:65-83`、`208-228`，上游留着 `This costs performance` 的 TODO） | 直接把索引解码进复用缓冲，一趟 gather 成 `StringArray`；输出类型不变 | S | 低 |
| O8b 时间戳快速路径 | 只要文件带 writer 时区就逐行走 chrono-tz（`timestamp.rs:241-286`）；Java 在读写时区规则相同时不转换（`orc-1.8.6:org/apache/orc/impl/TreeReaderFactory.java:1245`、`1289-1292`） | (i) writer 时区是 UTC 时恒等，直接跳过；(ii) 把 `timestamp_micros().single().naive_local()` 换成取 `offset_from_utc_datetime` 的偏移量再做一次加法，与原式按定义等价 | S | 低 |
| O8c 批量位解包 | 所有字节经 `Decompressor: Read` 逐个读取（`compression.rs:313-347`），非对齐位宽每个值要读多次（`util.rs:148-197`） | `Decompressor` 暴露当前解压块的切片，`read_ints` 和 varint 直接从切片消费；未压缩流零拷贝 | L | 中 |
| O8d 小项 | `Vec<bool>` 再转 `NullBuffer`（`array_decoder/mod.rs:209-213`）；timestamp/decimal 每批分配临时数组（`encoding/timestamp.rs:61-64`）；每行 `10_i128.pow`（`array_decoder/decimal.rs:138-166`）；建解码器时整流拷贝一次（`compression.rs:228-236`）；每个压缩块新建解压器（`compression.rs:142-159`） | 按位构造有效位图；复用缓冲；查表；直接持有 `Bytes` | S～M | 低 |

O8b 只做严格等价的改写。按小时缓存偏移量一类的做法无法证明与逐行转换处处相等（历史上存在非整点、非整分的时区切换），不做。

**收益**：取决于解码 CPU 在 task 时间里的占比，目前没有定量数据。先做 O0 之后在本地盘上 profile 一次，按火焰图决定顺序。O8a 对低基数字符串列、O8b 对时间戳列的效果应当最直接。

**风险**：O8a、O8d 低；O8b 低（等价性由解码对拍保证）；O8c 中（改动面大，覆盖所有解码器）。

**复杂度**：见上表。

**回滚**：无开关。每个子项一个提交，revert 即回滚；来不及 revert 时用 `spark.auron.enable.scan.orc=false` 止血或回退构建。随所在批次发版（2.3 第 4 级）。

**验证**：每个子项的输出与改动前逐数组相等（O8b 的语料要覆盖各时区的夏令时切换日和 1582 年以前的时间）；Spark 端三方一致。性能对比用 orc-rust 自带的基准：在 vendored 目录执行 `cargo bench --bench arrow_reader --offline`，它读 `tests/basic/data/demo-12-zlib.orc`（约 192 万行，Int32 加字典字符串），对 O8a 正好对口；其他子项要给 `benches/arrow_reader.rs` 补 `alltypes.*.orc` 的用例后再比。

**调试**：`trace` 级别的解码对拍；profile 对比。

### 3.9 O9：stripe 级统计裁剪

**问题与证据**：文件尾 metadata 区的 stripe 统计在打开文件时已经解析（`src/stripe.rs:74-76`、`104-117`），但没有任何地方使用。orc-core 1.8.6 自己也不做 stripe 级裁剪，所以这一项是超出 Spark 的。

**设计**：读 stripe footer 之前，先用该 stripe 的列统计对谓词求值一次；全部不命中时不读 footer 和索引，直接跳过。实现上把 stripe 统计包装成只有一个条目的行索引，复用 `evaluate_predicate`。stripe 统计只在文件带 `metadata.stripe_stats` 时存在，没有就跳过这一步。

**收益**：小。O1 之后每个落选 stripe 还要读 footer 和索引（2 次小读），这一项把它降到 0。对没有行索引的旧表，它是唯一可用的裁剪手段，这时收益相对明显。

**风险**：低。stripe 级 min/max 是行组 min/max 的外包络，判定逻辑与行组级相同。

**复杂度**：S。

**回滚**：归 `spark.auron.orc.filterPushdown`。代码回滚是 revert。

**验证**：单测覆盖带/不带 stripe 统计的文件；输出与改动前一致；`stripes_skipped` 上升、`read_requests` 下降。

**调试**：摘要日志里区分 `skipped_by_stripe_stats` 和 `skipped_by_row_groups`。

### 3.10 O10：解压上下文复用

**问题与证据**：每个压缩块新建一次解压器：zlib 每块一个 `DeflateDecoder`，zstd 每块一个 `zstd::Decoder`（`compression.rs:142-159`），解压输出的 scratch 缓冲每块被 `mem::take` 走后重新分配（`compression.rs:260-264`）。

**设计**：每个流持有并复用解压状态和输出缓冲。

**收益**：低，解压耗时的百分之几量级，未实测。

**风险**：低。替换为 zlib-ng/libdeflate 之类需要 C 依赖的后端不在本分支考虑（多架构交叉编译成本）。

**复杂度**：S。

**回滚**：无开关。revert；来不及 revert 时用 `spark.auron.enable.scan.orc=false` 止血或回退构建（2.3 第 4 级）。

**验证**：各压缩格式（zlib、snappy、lz4、zstd、lzo、none）下输出不变；`benches/arrow_reader.rs` 前后对比。

---

## 4. 配置对照

### 4.1 Spark 的 ORC 配置与 Auron 的对应项

key 省略 `spark.` 前缀。

| Spark 配置（默认值） | Auron 配置（默认值） | 说明 |
|---|---|---|
| `sql.orc.filterPushdown`（`true`） | `auron.orc.filterPushdown`（默认继承左列，**新增，唯一新增项**） | 控制谓词驱动的全部裁剪；SQLConf，可会话级 `SET`。显式设置优先，未设置时跟随 Spark 的开关（2.2） |
| `sql.orc.columnarReaderBatchSize`（4096） | `auron.orc.batchSize`（10000，已有） | Auron 的批大小跟随 `auron.batchSize`，有意大于 Spark |
| `sql.orc.enableVectorizedReader`（`true`） | 无 | Auron 只有列式路径 |
| `sql.orc.enableNestedColumnVectorizedReader`（`true`） | 无 | 同上 |
| `sql.optimizer.nestedSchemaPruning.enabled`（`true`，通用配置） | 直接沿用 Spark 的 | O6(a) 的开关就是它，Auron 不另设 |
| `sql.orc.aggregatePushdown`（`false`） | 无 | Auron 不做聚合下推 |
| `sql.orc.mergeSchema`（`false`） | 无 | Auron 不合并 schema |
| `sql.orc.impl`（`native`） | `auron.enable.scan.orc`（`true`，已有） | 关闭后 ORC 扫描回到 Spark 读取器，是整体回退手段 |
| 无 | `auron.enable.scan.orc.timestamp`（`true`，已有） | 保护开关：关闭后，要读 timestamp 字段的 ORC 扫描在转 native 时断言失败（`spark-extension/src/main/scala/org/apache/spark/sql/auron/AuronConverters.scala:557-563`），作业报错，不回退到 Spark 读取器 |
| `orc.force.positional.evolution`（`false`，Hadoop conf） | `auron.orc.force.positional.evolution`（`false`，已有） | |
| `orc.schema.evolution.case.sensitive`（跟随 `sql.caseSensitive`） | `auron.orc.schema.caseSensitive.enable`（`false`，已有） | |
| `orc.min.disk.seek.size`（0，Hadoop conf） | 无 | 合并间隙的阈值固定为 0，与 Spark 默认行为一致 |
| 无 | `auron.orc.timestamp.use.microsecond`（`false`，已有） | Auron 特有 |
| 无 | `auron.numParallelScanFiles`（1，已有，通用配置） | O7 复用 |
| 无 | `auron.native.log.level`（`info`，已有，通用配置） | 驱动本文的调试输出 |

调整后 ORC 专用配置共 7 项：4 个已有的读取参数（`batchSize`、`force.positional.evolution`、`timestamp.use.microsecond`、`schema.caseSensitive.enable`）、2 个已有的扫描开关（`enable.scan.orc`、`enable.scan.orc.timestamp`）、1 个新增的（`orc.filterPushdown`）。没有其他变化。

### 4.2 每项的回滚手段

| 编号 | 运行期（不需要重新构建） | 自动回退 | 代码 |
|---|---|---|---|
| O0 | 无需 | — | revert |
| O1 | `auron.orc.filterPushdown=false` | 计划不变量 | revert（先于 O2） |
| O2 | 无；`auron.enable.scan.orc=false` 可止血 | 计划不变量 | revert（O1 之后） |
| O3 | `auron.orc.filterPushdown=false` | — | 按类型 revert |
| O4 | `auron.orc.filterPushdown=false` | 统计核对 | revert |
| O5 | `auron.orc.filterPushdown=false` | 计划不变量 | revert（先于 O4） |
| O6 | (a) `sql.optimizer.nestedSchemaPruning.enabled=false`；(b) `auron.orc.filterPushdown=false` | — | revert |
| O7 | `auron.numParallelScanFiles=1` | — | revert |
| O8 | 无；`auron.enable.scan.orc=false` 可止血 | — | 按子项 revert |
| O9 | `auron.orc.filterPushdown=false` | — | revert |
| O10 | 无；`auron.enable.scan.orc=false` 可止血 | — | revert |
| 全部 | `auron.enable.scan.orc=false`（已有） | — | — |

---

## 5. 实施顺序、依赖与灰度

下面是建议的实施顺序。箭头表示先后；有依赖关系的必须先做前者（O1 依赖 O2，O5 依赖 O2 和 O4），其余只是建议：

```text
O0 ──► O2 ──► O1 ──► O9
                └──► O3(date) ──► O3(decimal) ──► O3(timestamp)
O2 ──► O4 ──► O5
O0 ──► profile ──► O8a / O8b / O8d ──► O8c
独立：O6(a) ──► O6(b)；O7；O10
```

建议分四批。进入第 1 批前有两个前置：补丁 0006（字符串统计修复）先合入；`spark.auron.orc.filterPushdown` 及其默认继承随 O0 的提交一起落地。O3 的两个前置（timestamp 比较规则、decimal 的 ORC-517 保护）已在 3.3 写定，第 2 批动手前按它实现。

| 批次 | 内容 | 出批条件 |
|---|---|---|
| 第 1 批 | O0、O2、O1、O9 | 读次数和 `bytes_read` 在测试作业上符合预期；有过滤条件的代表性 SQL 的 `bytes_read` 明显下降；日志里没有自动回退的 ERROR |
| 第 2 批 | O3(date)、O3(decimal)、O3(timestamp)、O8a、O8b、O8d、O10 | 三类谓词三方一致；#1032 的场景通过；profile 显示对应热点下降 |
| 第 3 批 | O4、O5 | 测试矩阵 0 条不一致；部分命中的场景 `bytes_read` 下降 |
| 第 4 批 | O6、O7 | 嵌套表回归通过；线程和内存峰值在预算内 |

每一批的灰度步骤相同：

1. 每个优化一个补丁或提交，合入前过 2.7 的门槛。
2. 每批出一个候选构建，在测试集群对代表性作业跑一遍：指标对照、结果三方一致、日志里没有自动回退的 ERROR。
3. 候选构建先上少量生产作业。出问题时先用运行期开关止血（`auron.orc.filterPushdown`、`auron.enable.scan.orc`、Spark 的 nested schema pruning、`auron.numParallelScanFiles`），再定位到具体提交 revert。
4. O2、O8、O10 没有运行期开关，止血手段只有 `auron.enable.scan.orc=false` 或回退构建。它们各自单独成提交，可以单独 revert，随所在批次一起发版；回滚按依赖逆序（O1 → O2）。说明见 2.3 第 4 级。

第 1 批上线后用下面三条对照确认收益，结果决定后续批次的权重：

- 同一条 SQL 对比 Spark 的 `bytesRead` 和 Auron 的 `bytes_read`；
- 每个文件的 `read_requests`；
- 本地盘上的解码 profile。

---

## 6. 数据侧前提

裁剪类优化（O1、O3、O4、O5、O9，以及已合入的 bloom 补丁）的效果取决于表是怎么写的。代码改完后如果这些前提不满足，收益仍然为零。

| 前提 | 作用 | 不满足时的后果 | 查看方法 |
|---|---|---|---|
| 行索引 `orc.row.index.stride` > 0（默认 10000） | 所有行组级裁剪的依据 | 行组级裁剪全部失效，只剩 O9 | `orc-tools meta` 看 footer 的 rowIndexStride |
| bloom filter：`orc.bloom.filter.columns` | 等值和 IN 谓词在 min/max 之外再排除 | 不影响正确性，只是少了 bloom 这一层 | footer 里的 BLOOM_FILTER 流 |
| 数据按过滤列排序或聚簇 | 决定落选比例 | 谓词没有选择性时，min/max 和 bloom 都裁不掉 | 抽样看 row index 的 min/max 分布 |
| stripe 大小 | stripe 越大，O2 每 stripe 省的读次数越多；但 O1 的粒度越粗 | — | footer 里的 stripe 数量和字节数 |
| 列数 | 列越多，O2 的收益越大 | — | 表结构 |

---

## 7. 未纳入的方向

| 方向 | 不做的原因 |
|---|---|
| stripe 级 I/O 预取 | Spark 没有对应配置；是所有候选里唯一引入并发的一项（专用线程、多占一个 stripe 的内存、取消时的线程回收）；O1 落地后可预取的内容变小，收益下降。没有开关就不能按作业关闭，所以不排期。需要时按独立提交合入，用 revert 回滚 |
| 替换解压后端（zlib-ng、libdeflate） | 引入 C 依赖，多架构分支的交叉编译成本高；收益只在 zlib 表上 |
| 保留字典编码的输出类型 | 改变下游算子的输入类型，影响面不可控；O8a 在输出类型不变的前提下拿到大部分收益 |
| footer 缓存 | Spark 也不缓存；每个文件只读一次 16KB 尾部 |
| stripe 内按列并行解码 | `spark.task.cpus` 默认为 1，没有空闲核 |
| 谓词函数下推（LIKE、前缀等） | ORC 1.8.6 的 SARG 不支持；Auron 侧需要自行证明语义 |
| 按小时缓存时间戳偏移量 | 无法证明与逐行转换处处相等（O8b 的说明） |
| 透传 `orc.min.disk.seek.size` 一类的读取参数 | Spark 虽然允许在 Hadoop conf 里设置，但它控制的是“多读多少字节换少一次 seek”，属于调优参数。本方案先固定为与 Spark 默认值相同的 0，有实测需求再议 |

---

## 8. 待确认项

实施前需要用现场数据回答，答案会影响第 0 节排序的实际权重：

1. **代表性表的属性**：列数、stripe 大小和数量、压缩格式、行索引 stride、bloom 列、是否按过滤列排序。
2. **Spark 与 Auron 的读取字节对比**：对 `data_aging_start_date = '20240430'` 这类按非分区列过滤的 SQL，比较 Spark task 的 `bytesRead` 与 Auron 的 `bytes_scanned`。差距大，O1 的收益就大。
3. **时间戳值与 Spark 原生是否一致**：与裁剪无关，但它决定 O3(timestamp) 对拍时能不能拿 Spark 原生结果当基准。orc-rust 把 ORC 时间戳解码成“写入值 + writer 时区偏移”（`src/array_decoder/timestamp.rs:241-286`）；Spark 原生读回的是“写入值 + writer 时区偏移 − executor 默认时区偏移”（`orc-1.8.6:org/apache/orc/impl/SerializationUtils.java:1441-1449`）。两者只有在 executor 默认时区是 UTC 时才相等，与文件的 writer 时区无关；executor 默认时区不是 UTC 时，两者相差该时区的偏移量。实测（ORC Java 1.9.2 writer，默认时区 Asia/Shanghai）：写入 `1700000000000`，文件 `minimumUtc` 和 orc-rust 解码值都是 `1700028800000`；Java 读取器在默认时区等于 writer 时区时读回 `1700000000000`，在默认时区 UTC 时读回 `1700028800000`。要做的确认：看 executor 的默认时区；把 `spark.auron.enable.scan.orc=false` 前后的 timestamp 列对比一次。裁剪规则（3.3）不改变这个事实。
4. **嵌套字段取值在 native 计划里的表达式形态**：决定 O6(b) 在 Spark 侧要新增哪种转换。

原第 5 条（没有运行期开关的项能否接受“回退构建”作为回滚手段）已于 2026-12-25 确认：接受。O2、O8、O10 随所在批次发版，回退构建作为兜底，见 2.3 第 4 级。

---

## 9. 审查订正记录（2026-12-25）

对基线 `b7375a45` 的审查提出 7 条意见，逐条核对源码后全部成立，已合入正文。本节记录每条的结论和落点，便于复核，不再单独约束正文。

| # | 审查意见 | 结论 | 落点 |
|---|---|---|---|
| 1 | timestamp 统计的数值域假设与 ORC 1.8.6 writer 相反：现代文件只写 `minimumUtc/maximumUtc`，原 3.3 却拿字面量跟 `min/max` 比 | 成立，原规则会把统计读成 `[0, 0]`，裁掉几乎所有行组。审查建议的“字面量换算到 UTC”**没有采用**：`min_utc/max_utc` 与 orc-rust 的解码值同域，应直接比较，只换算单位 | 3.3 timestamp、第 8 节第 3 条 |
| 2 | 字符串统计的 `lowerBound/upperBound` 未处理，现有路径误裁行组 | 成立，当前分支可达，已端到端复现。**补丁 0006 已修复** | 0.1 第 5 条、1.2、3.3 问题与证据、2.7 |
| 3 | decimal 统计裁剪缺 ORC-517 的 writer 版本/精度保护 | 成立 | 3.3 decimal、风险、验证 |
| 4 | 新开关没有和 `spark.sql.orc.filterPushdown` 对齐 | 成立。保留 `spark.auron.orc.filterPushdown`，默认值继承 Spark 的开关，显式设置优先 | 2.2、2.3、4.1 |
| 5 | O2 的“单独发版”与批次计划矛盾 | 成立。改为风险绑定：单独成提交，随所在批次发版；止血用 `spark.auron.enable.scan.orc=false` | 2.3、3.2、3.8、3.10、4.2、5 |
| 6 | 3.3 对 date bloom 的现状描述有误 | 成立。`ValueHash::for_column` 已对 DATE 返回 `Long`，缺的是 `PredicateValue::Date32` 和 `hash_value` 分支 | 3.3 date |
| 7 | 4.1 漏了已有的 `auron.enable.scan.orc.timestamp` | 成立 | 4.1 |

### 9.1 证据

- **timestamp 数值域**。ORC Java 1.9.2 writer，JVM 默认时区 Asia/Shanghai，写入 `java.sql.Timestamp(1700000000000)`：

  | 读取方 | 读到的值（毫秒） |
  |---|---|
  | 文件里的 `minimumUtc` | 1700028800000 |
  | orc-rust 解码值 | 1700028800000 |
  | Java 读取器，默认时区等于 writer 时区 | 1700000000000 |
  | Java 读取器，默认时区 UTC | 1700028800000 |

  `minimumUtc` 与 orc-rust 解码值是同一个数，字面量直接与 `min_utc/max_utc` 比较即可。现代文件里 `hasMinimum`、`hasMaximum` 为 false。另外量到两处当前分支的潜在缺陷：字面量按微秒传入时，`=`、`>=` 的保留结果是 `[false, false]`，实际应为 `[true, false]`、`[true, true]`；`minimumUtc/maximumUtc` 缺失时读成 0。这两处现在从 Auron 走不到（`convert_scalar_value` 不转换时间戳字面量），O3 接入前必须修。

- **字符串误裁**。Java writer 生成一个两行组的文件，第一个行组里有 999 个 `"target"` 和一个 1500 字节的字符串。修复前，`s = 'target'` 下推后返回 0 行，实际命中 999 行。在新夹具上，`s = 'zzz'` 修复前只返回 1000 行，应为 2000 行。

### 9.2 补丁 0006

- 改动：`src/statistics.rs` 解析时用 `lower_bound`/`upper_bound` 补上缺失的 min/max，并带上 `min_is_lower_bound`/`max_is_upper_bound`；`src/row_group_filter.rs` 按边界端点不含在区间内的规则比较；`src/bin/orc-stats.rs` 标出边界。
- 测试：新增 2 个单测（解析结果；6 个操作符在 4 种边界形态下的 30 组保留结果）和 1 个集成测试（Java writer 生成的 `tests/integration/data/string_statistics_bounds.orc`）。集成测试在未修复的源码上失败，修复后通过。
- 验证：vendored 目录下 `cargo test --offline` 全部通过（单测 154、`basic` 37、`integration` 29 加 5 个 ignored、`row_selection` 23、doc-test 11）；`cargo fmt --check`、`cargo clippy --all-targets` 无新增告警；0001～0006 在上游 `v0.7.1` 的干净克隆上依次应用，结果与被测代码逐字节一致；Auron 侧 `cargo test --offline -p datafusion-ext-plans orc_exec` 41 个单测通过。
- 状态：补丁文件和 vendored 目录已更新，已作为独立提交合入本分支。它是正确性修复，先于优化排期合入。

### 9.3 执行口径

- 补丁 0006 独立合入，不等第 1 批。
- 第 1 批（O0、O2、O1、O9）的前置：补丁 0006 先合入；新开关及其默认继承已实现（第 4 条）。
- 第 2 批的 O3 以第 1、3 条的设计为前置。
- 第 5 条只改文字，已合入。

---

## 10. 落地记录：O0、O2、O1（2026-12-26）

第 1 批里的 O0、O2、O1 已落地，O9 未做。正文保持设计原貌；本节记录实际落点、量到的读取行为、验证结果和与正文的偏差，便于复核。

### 10.1 落点

| 项 | 落点 | 内容 |
|---|---|---|
| O0 | 补丁 `0007-auron-report-what-the-orc-reader-reads.patch` | `src/read_plan.rs`：`ReadObserver`（`on_read`、`on_stripe`、`on_fallback`）和 `StripeReadSummary`，字段同 2.6（`RowGroupRanges` 留给 O5，未加）；`ArrowReaderBuilder::with_read_observer`。旧路径逐流上报，每个 stripe 报一条摘要。orc-rust 不依赖 `log` |
| O2 | 补丁 `0008-auron-coalesce-orc-stream-reads.patch` | `StripeStreams` 流表（由 stripe footer 累加偏移）、`coalesce_ranges`（只合并相邻或重叠的区间，不桥接间隙）、`check_plan`（不变量 (1)(2)）、`ReadStrategy::Coalesced`、`ReadMode::Coalesced`。builder 的默认策略仍是 `Legacy`，上游测试不改即可通过 |
| O1 | 补丁 `0009-auron-read-orc-row-group-indexes-first-and-skip-stripes.patch` | `PlannedStripe` 两步读取：先读谓词列的 ROW_INDEX 和 bloom，求值后再读数据流；不变量 (3)；`ReadMode::IndexFirst`；`RowSelection::prefix`、`RowSelection::intersect`、`Predicate::columns` |
| Auron | `native-engine/datafusion-ext-plans/src/orc_exec.rs`；`spark-extension` 的 `SparkAuronConfiguration`、`NativeHelper`、`NativeFileSourceScanBase`、`NativeOrcScanBase`；`AuronQuerySuite` | `orc_reader_builder` 固定传 `ReadStrategy::Coalesced` 和观察者；2.5 的八个 partition 级计数（`OrcScanMetrics`），`bytes_scanned` 不变；每文件一行 debug 摘要 `AURON_ORC file=…`，回退时每个 task 最多 20 条 ERROR。Spark 侧由 `NativeHelper.getNativeOrcScanMetrics` 注册同名 SQLMetric（显示名 `Native.orc_*`），`NativeFileSourceScanBase.nativeFormatScanMetrics` 是给文件格式扫描挂指标的钩子；`spark.auron.orc.filterPushdown` 按 2.2 实现：显式值优先，否则继承 `spark.sql.orc.filterPushdown`，关闭时驱动端不序列化 pruning 谓词 |

### 10.2 实测读取行为

无谓词时，读次数按 stripe 计，不含文件尾部的 1 次读：

| 文件 | 旧策略每 stripe 读次数 | 新策略每 stripe 读次数 | 读到的索引字节（旧 → 新） | 读到的数据字节 |
|---|---|---|---|---|
| `over1k_bloom.orc`（11 列，2 个 stripe） | 41 / 43 | 2 / 2 | 18459 → 0 | 22931，新旧相同 |
| `TestOrcFile.test1.orc`（12 列，含嵌套） | 51 | 2 | 570 → 0 | 243，新旧相同 |
| `bloom_filter.orc`（7 列） | 26 | 2 | 12838 → 0 | 1422，新旧相同 |
| `TestOrcFile.testDate1900.orc`（2 列，8 个 stripe） | 7 | 2 | 663 → 0 | 29307，新旧相同 |

`bloom_filter.orc` 的数据区只有 1422 字节，旧策略为它读了 12838 字节的 bloom。

有谓词时每个 stripe 读 footer，再读**谓词列**的 ROW_INDEX 和 bloom（谓词列按文件根类型解析，可以不在投影里），求值后行组全被裁掉的 stripe 不再读，其余 stripe 再读数据流。谓词求值出错、文件没有行索引、谓词列在文件里不存在时保留全部行，与旧路径一致。

### 10.3 验证

- **orc-rust 自身测试**（补丁 0001～0009 之后，`cargo test --offline --locked`）：单测 167、`basic` 37、`integration` 29（另 5 个 ignored）、`read_strategy` 19、`row_selection` 23、doc-test 15，共 290 个，全部通过。`cargo fmt --all --check` 通过。`cargo clippy --all-targets` 在默认、`--no-default-features`、`--all-features` 三种配置下的告警与只打到 0006 的基线完全相同（基线自身有 2 条 `explicit_counter_loop`，在 `src/encoding/integer/rle_v2/delta.rs`，不是本次引入）。
- **新旧路径等价**（2.7 第 3 条）：`tests/read_strategy` 里的 `coalesced_reader_decodes_the_same_batches_as_the_legacy_reader` 对 `tests/basic/data` 的 24 个文件（两个近两百万行的 `demo-*` 文件除外）和 20 个集成测试文件，逐列分别用 `is_not_null`、`is_null` 做谓词，比较两种策略的 batch 序列相等，并逐 stripe 比较行组数和裁剪数相等；同时断言“stripe 被跳过当且仅当它的行组全部落选”。比较用的是 `RecordBatch` 的 `PartialEq`（schema 和各列数组相等），没有再逐数组比较 offset 缓冲。
- **读取行为**：无谓词时每个 stripe 的读区间就是 footer 加数据区里相邻流的合并区间，`index_bytes` 为 0；谓词裁掉整个 stripe 时数据区零读取，`data_bytes_skipped` 等于旧策略为该 stripe 读的数据字节；谓词列不在投影里时同样裁剪；没有行索引的文件和谓词列不存在时整 stripe 保留且不读索引流；bloom 单独裁掉 stripe；`file_byte_range`；外部 row selection 一行未选的 stripe 只读 footer，部分选中的 stripe 与谓词选择求交；selection 用尽之后（含一开始就为空）的 stripe 整条读取，与旧路径输出一致，selection 在 stripe 中间用尽时再与谓词并存也不 panic，输出等于不带谓词时选中的行。
- **补丁链**：上游 `v0.7.1` 的干净克隆依次 `git apply --3way` 应用 0001～0009，全部干净应用，结果与 vendored 工作树逐文件一致；`Cargo.lock` 与基线一致。
- **Auron 侧**：`cargo test -p datafusion-ext-plans` 259 个单测通过（3 个 ignored），其中新增 4 个覆盖无谓词时的读取区间与指标、谓词跳过 stripe、谓词列不在投影、指标名与 Spark 侧注册的一致；`cargo clippy`、`cargo fmt --all -- --check` 无新增问题。夹具 `native-engine/datafusion-ext-plans/test-data/over1k_bloom.orc` 取自 orc-rust 的测试数据。
- **Spark 侧**（Spark 3.5、Scala 2.12、JDK 17，native 库用改动后的代码重建）：`AuronQuerySuite` 新增两个测试，连同该套件的既有测试共 59 个全部通过；`spark-extension-shims-spark` 整套 313 个测试里其余 312 个在第一次运行时通过（当时新增的裁剪测试还在，因夹具假设不成立而失败，断言改为相对关系后通过）。三方一致（2.7 第 4 条）的写法是：用 Spark 写出一个 30000 行、id 有序、行索引 5000、stripe 很小、id 上有 bloom 的 ORC 文件，`WHERE id = 12345` 在 Auron 下开关开、关两种取值的结果都与预期相同。指标符合预期（第 5 条）：全表扫描 `read_requests` 等于每个 stripe 2 次加文件尾 1 次，`index_bytes_read` 为 0；带谓词时 11 个行组裁掉 10 个、6 个 stripe 跳过 5 个，`data_bytes_read` 小于全表扫描；`spark.sql.orc.filterPushdown=false` 或 `spark.auron.orc.filterPushdown=false` 时裁剪数为 0、不读索引流，显式的 `spark.auron.orc.filterPushdown=true` 覆盖继承值。整套测试的日志里没有自动回退的 ERROR（第 6 条）。
- **一处要留意的夹具事实**：这个 Spark 写出的文件每个 stripe 是 5120 行而不是 5000 行——Spark 的 writer 以 1024 行的批次喂 ORC，stripe 在跨过行索引边界后的第一个批次结束处落盘，所以每个 stripe 里是一个 5000 行的行组加一个 120 行的零头，6 个 stripe 共 11 个行组。另外 id 上的 bloom 每个 stripe 约 8KB，带谓词读它花了 46892 字节，而读到的数据只有 389 字节：高基数列上的 bloom 让索引阶段的字节数远大于数据，这种列上 O1 省下的只是数据流。

### 10.4 与正文的偏差和遗留

1. **回退路径没有 reader 级用例。** 不变量 (1)(2) 的检测（`check_plan`）有单测，不变量 (3) 的判定逻辑在读取流程里；但构造不出一个违反不变量又能正常解码的文件，所以“违反后改走逐流读取并上报 `on_fallback`”这个分支只经过代码审查，没有测试覆盖。
2. **2.6 的 `trace` 级计划 dump、解码对拍、谓词解释没有做。** 目前只有每文件一行的 debug 摘要；“这条 SQL 为什么没裁剪”仍要靠摘要里的 `row_groups_pruned` 推断。
3. **根列的 ROW_INDEX。** ORC 文件里根列（column 0）也有一个 ROW_INDEX，旧路径对任何投影都会读它；新路径只读谓词列的索引流，不读它。所以同一个带谓词的查询，新旧路径的 `index_bytes_read` 不能直接对比。
4. **外部 row selection。** 新路径只在“该 stripe 一行未选”时跳过，此时只读 footer；部分选中的 stripe 仍然读全部数据流（按行组范围读盘是 O5）。selection 不必覆盖整个文件：用尽之后（包括一开始就为空）的 stripe 不再受它约束，整条读取，与旧路径的 `row_count() > 0` 判断一致；selection 在某条 stripe 中间用尽时，只对它覆盖的行与谓词选择求交，其后的行视为未选。这两处是评审发现的缺陷，已修复并有回归测试：修复前 Coalesced 把用尽的 selection 当成“后面每条 stripe 都不选”，静默丢掉其后的行；selection 在 stripe 中间用尽且与谓词并存时，会在 `intersect` 的长度断言上 panic。旧路径在外部 row selection 与谓词并存时用 `and_then` 求组合选择，外部选择没有选中整个 stripe 时会 panic，这是上游 orc-rust 的既有问题，旧路径未改。
5. **谓词按文件里的列名解析。** 表列名与文件列名不同时（`_colN` 形式的 positional schema evolution），谓词列在文件里找不到，保留全部行。旧路径也是这样，不是退化。
6. **`./dev/reformat --check` 没有完整跑。** 该脚本对 Spark 3.x 要求 JDK 8、对 Spark 4.x 要求 JDK 17；本机只有 JDK 17。只对改动涉及的模块（`spark-extension`、`spark-extension-shims-spark` 及其上游）跑了 Spark 3.5 下的 `spotless:check`、`scalafix` CHECK、compile、test-compile，也就是该脚本 `run_maven_format` 的检查部分；其余 Spark 版本的编译和连接器模块没有跑。
7. **vendored 目录不会随补丁更新。** `dev/vendors/setup-vendors.sh` 对已存在的目录直接跳过，改了补丁之后要删掉 `dev/vendors/packages/orc-rust` 再执行脚本，否则工作树里还是旧代码。本次工作树已与 0001～0009 的应用结果逐文件核对一致。
