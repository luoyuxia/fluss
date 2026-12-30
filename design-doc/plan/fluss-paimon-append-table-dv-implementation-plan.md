<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Fluss PK → Paimon Append Table + DV 的 Benchmark 实施计划

**第一阶段先跑通 C1 的四轮入湖。** 通过正常建表入口创建 Fluss 主键表，逐行 Tiering 到 Paimon 无主键追加表。每轮只用 Paimon 原生批读验证最新状态，再检查 Fluss 的位置索引。第二阶段由 Tiering 执行 Compaction，重写时同步记录新位置，省掉重读输出文件建索引的开销。

本文记录要改哪些代码、按什么顺序验证。对比方案、成本口径和实验矩阵见[实验设计](../benchmark/paimon-append-dv/README.md)，历史估算见[文件级模型](../benchmark/paimon-append-dv/compaction-model.md)。

## 1. 起点和范围

| 项目 | 已确认的状态 |
|---|---|
| 本地分支 | `benchmark/paimon-append-dv`，基于 `upstream/main` 的 `fca47be09`，实验材料提交为 `d1fb4489d` |
| [PR #5830](https://github.com/apache/fluss/pull/5830) | 已按顺序 cherry-pick 两个提交，`2b016ac3f → cf10df49b`、`c15cc1105 → 83f1902fc`。计划编写时这两个提交仅在本地 |
| 验证范围 | 引入 PR 后，16 个测试类共 221 个定向用例通过。Paimon C1 另跑了 3 个 Tiering IT、2 组建表参数、15 个 Writer 用例和 8 个索引缓冲用例，全部通过 |
| 实施进度 | 第 1–5 步和第一阶段独立 ITCase（`e27381efe`）已完成。第 6 步的 Tiering Compaction 和配套用例（`8a81ca4ea`）已通过本地验收。Benchmark 驱动待实现 |

**为什么保留 #5830。** 第一轮从空湖开始，写完后注册快照 S1 及位置增量。第二轮 Tiering 要求 Leader 返回基于 S1 的 DV。即使 Leader 始终不变，也要加载这份增量、推进可读边界并重新应用尚未入湖的删除。保留 PR 的快照切换、增量加载、发布和写入确认逻辑。

- **输入与存储**　新建非分区表，按键有序，整行 Upsert 和按键 Delete。保留完整 Fluss KV、WAL、副本及 Position Index。首轮从 offset 0 开始，保证所需日志可读。
- **实验边界**　整个 Benchmark 使用新表、固定 Leader、连续运行。切主和恢复均不在实验范围内。普通 Fluss KV Snapshot、Flink Checkpoint 和 Paimon Snapshot 提交按原配置运行。
- **文件维护**　仅允许当前 Tiering 作业写湖。禁用独立的 Paimon Compaction 作业。第一阶段关闭写入时自动合并。第二阶段由 Tiering 调用 Paimon 原生 Manager 选文件，在同一轮提交重写结果。
- **后续再做**　Union Read、外部重写后的 Reindex、分区生命周期留到后续。C2 的 Native Arrow 批写单独测量。若全行 KV 的成本抵消了湖端收益，再评估 `PK → version offset`。

## 2. 第一阶段 · 跑通多轮入湖

### 1. 关闭 Position Index Checkpoint，截断 Manifest 历史

仅对开启 DV 的非分区 Fluss PK → Paimon 实验表生效，不增加配置项。

- [x] [关闭位置索引检查点][manager]。不调度检查点任务，不写或上传检查点 SST。[加载器][loader] 跳过检查点查找，每轮照常加载增量、切换快照并发布 DV。
- [x] [截断 Manifest 历史][retention]。保留的注册条数达到 20 的倍数时，取所有已入湖桶共同确认的最新基准快照，向前再保留两条。[下一次成功注册][registration] 将新快照和截断后的历史一并写入 ZooKeeper，随后异步删除失去引用的 offset 文件、索引 Manifest 和增量 SST。WAL 和 Paimon 快照清理策略不变。

**如何确认进度**　实验只有一个 Tiering 作业。每个日志 Split 先取得匹配基准快照的 DV，提交时再次校验基准快照。因此，如果某个桶的入湖 offset 从 R16 到 R17 有增长，就能确认该桶已加载 R16。若之后该桶一直空闲，就沿用这次确认的进度。没有足够依据时保留历史。

例如，在 R20 检查时，A 最后一次推进 offset 是 R20，B 是 R17。由此可确认 A 已加载 R19，B 已加载 R16。在 R16 前多保留 R15 和 R14，下一次成功注册 R21 时保留 R14 至 R21。这里的序号表示注册顺序，不能直接对 Snapshot ID 做减法。

**本地验证**　服务端用例分别覆盖连续 60 轮更新同一主键和 60 轮双桶增量注册。前者核对 DV 是否指向上一轮文件，并检查没有调度检查点。后者检查空闲桶限制截断范围、进度追平后继续截断、注册失败时保留文件、成功后再清理。Paimon 端到端验证在第 5 步进行。

### 2–3. 正常建表并映射为同分桶的 Paimon Append Only 表

- [x] [建表校验][validation] 放行开启 Fluss DV 的非分区 Paimon 主键表。保留入湖、主键、KV value tag 和 Row TTL 互斥校验。Iceberg 仍按原逻辑处理。
- [x] [Paimon 建表映射][schema] 保留业务键列、Fluss 桶数和分桶键。湖表没有主键，使用 Parquet，开启 `deletion-vectors.enabled=true`，不设置 `changelog-producer=input`。仅设置 `paimon.deletion-vectors.enabled=true` 的 Fluss 主键表仍映射为 Paimon 主键表。现有 Paimon 表迁入和校验逻辑保持原样。
- [x] 普通追加表沿用 [PaimonLakeWriter][bucket] 和 [AppendOnlyWriter][append]。实验表由第 4 步的专用 Writer 直接按 Fluss Bucket ID 写入对应的 Paimon Bucket。例如，Fluss 按 `tenant` 分 16 桶时，Paimon 使用 `bucket=16`、`bucket-key=tenant`，两侧的 7 号桶对应同一组数据。
- [x] 运行 [Admin 建表用例][create-test]，确认 [CoordinatorService][layout] 设置了携带版本 offset 的 KV 布局，对照普通 Paimon PK + DV 表。[双桶 IT][two-buckets] 另行验证文件滚动和主键位置。

### 4. 实现 DV Writer 并把位置增量传到 Committer

[PaimonLakeTieringFactory][factory] 根据 Fluss 表的 DV 配置选择 [PaimonDeletionVectorWriter][writer]。每个 Split 只写一个桶，复用现有 [DeletionVectorSplitHandler][handler] 和 [PositionIndexBuffer][buffer]。

| 输入 | 数据文件处理 | 位置索引处理 |
|---|---|---|
| Log DV 已屏蔽的记录、`-U` | 由现有 Split Handler 过滤 | 不写记录 |
| 有效的 `+I`、`+U` | 作为新行追加 | 按原日志 offset 记录主键、实际文件名和从 0 开始的物理行号 |
| `-D` | 不追加数据行 | 按原日志 offset 写入索引删除标记，确保删除后重插以新位置为准 |
| Lake DV | 在第一条日志前通过 `writePositionDeletes` 接收，按基准快照中的数据文件归并位置 | 旧文件仍存在时只屏蔽失效行。文件被重写时按第 6 步更新映射 |

- [x] 复用 Fluss 物理主键编码。写一行前记录当前文件序号和行号，文件关闭时核对实际行数。用 Paimon 返回的文件名[暂存位置增量][stage]，无需回读 Parquet。
- [x] 普通轮次仅在收到非空 Lake DV 时，按基准快照和桶加载 [Paimon 的已有位图][dv]。关闭自动合并时，Writer 信任 Fluss 登记的位置，保留负数行号检查，跳过额外的数据 Manifest 扫描。位图变化时，Paimon 会重写这个桶的整份 DV 文件，保留未修改文件的位图。第 6 步选文件时复用已有扫描，校验基准快照中是否存在对应的文件，以及行号是否越界。
- [x] [PaimonWriteResult][result] 通过 `StagedBucketProvider` 携带暂存索引元数据。[序列化器][serde] 只支持当前版本。纯删除时，即使没有新增 Parquet，仍传递索引删除标记和本轮产生的 DV 文件信息。
- [x] 沿用 [TieringCommitter.publishPositionIndexDelta][publish] 发布增量 Manifest。Paimon 的提交消息携带新数据文件和 DV 文件，Fluss 的提交器从同一份 Split 结果中取出索引元数据。
- [x] 运行 [Writer 用例][writer-test]，核对文件滚动、先删后插、Flink 序列化、位置增量发布、连续两轮纯删除和无效位置。端到端快照可见性在第 5 步验证。

**仅限单写入方的实验假设。** 缺少独立校验时，Writer 无法保证每次都按 [LakeWriter 契约][writer-contract] 拒绝基准快照中缺失的文件，也不会检查行号上界。提交前仍校验基准快照 ID。若位置索引有误，旧版本可能继续可见。跳过的读取仅限 Writer 为校验位置所做的数据 Manifest 扫描，已有 DV 的索引元数据及提交过程中的读取仍计入成本。

### 5. 提交一个立即可读的 Paimon 快照

**每个已发布快照都要能单独读出正确结果。** 第 4 步的 Writer 把新行和变更桶的 DV 放进同一个 Paimon `DataIncrement`。即使本轮只有 offset 推进，仍提交带元数据的快照。执行 Compaction 时，文件替换也放进这次提交。

- [x] [PaimonLakeCommitter][commit] 仅对 Paimon 自己维护的 DV 查找可读快照。Fluss 生成 DV 的追加表和未开启 DV 的表直接返回本轮提交的 Snapshot ID。
- [x] [提交前][commit-base] 检查 offset 文件和位置增量 Manifest 的路径是否非空，核对 Paimon 最新快照与本轮基准是否一致。校验与提交分两步执行，期间依赖单个 Tiering 作业独占写入，禁止外部作业并发重写。
- [x] [TieringCommitter][register] 用同一份 offset 文件注册写入进度和可读进度。若提交结果未确认，保留文件，下一轮[查找未登记的快照][missing]。对实验表只使用该快照自己的 offset 和位置增量 Manifest，缺失时停止这轮登记。
- [x] 运行[提交用例][commit-test]和[多轮入湖用例][it]，覆盖纯删除、只推进 offset、基准变化、缺失元数据、补登记以及同一旧文件的多轮删除。

### 第一阶段验收

[PaimonDeletionVectorTieringITCase][it] 直接继承 `FlinkPaimonTieringTestBase`，自行启动 Fluss 集群和 Tiering 作业。每轮等待入湖 offset 推进，核对可读快照、offset 文件和位置增量 Manifest，并确认 Leader 能返回该快照的 DV。

用 Paimon 原生批读核对可见行和分桶，记录每行的文件名和过滤前的物理行号。按注册顺序将每个桶的增量 SST 导入临时 RocksDB，逐键对照这些位置，并检查已删除的键没有残留映射。表中 `A@1` 表示键 A 的第 1 版，S1 至 S4 表示各轮实际提交的快照。

| 轮次 | 输入 | Paimon 最新可见行 | 额外断言 |
|---|---|---|---|
| S1 | 插入 A、B、C | `A@1, B@1, C@1` | 三个键都能定位到正确行，记录原始文件和行号 |
| S2 | 更新 A，删除 B | `A@2, C@1` | 屏蔽 `A@1` 和 `B@1`，B 无映射，C 的位置不变 |
| S3 | 再次更新 A，插入 D | `A@3, C@1, D@1` | `A@2` 不可见，C 的位置不变 |
| S4 | 删除 A | `C@1, D@1` | 无新增数据文件，A 无映射，C 和 D 的位置不变 |

[双桶用例][two-buckets] 按 Fluss 分桶规则为每个桶选 3 个键。启动 Tiering 前分批写入连续更新和先删后插，每个文件最多写 2 行。验证两个桶在首个快照一同提交，各产生 2 个文件，每个键只保留最终版本。关闭 Compaction 后可单独测量不含文件重写的短期成本。

## 3. 第二阶段 · 由 Tiering 执行 Compaction

### 6. 在重写过程中同步更新位置

**选文件与 Paimon 2.1.0 的固定分桶 Append 批写对齐。** 开启 `table.datalake.auto-compaction` 后，每个有日志记录的 Split 在 [complete()][stage] 关闭追加文件，再把本轮新文件与基准快照的旧文件一起交给 [BucketedAppendCompactManager][native-manager]。即使第一轮从空湖开始，多个新文件也可能发生合并。

| 表属性 | 默认值 | 在实验中的作用 |
|---|---|---|
| `table.datalake.auto-compaction` | `false` | Fluss 控制是否在 Tiering 中执行自动合并 |
| `paimon.compaction.min.file-num` | `5` | Paimon 的候选文件数阈值。六轮 IT 设为 `4` |
| `paimon.target-file-size` | `256 MiB` | Append 表的目标文件大小，影响选文件和输出滚动 |

**与 Paimon 的共同开销。** [Paimon 的 flush][native-flush] 先把新文件交给 Manager，再触发普通合并。[Fluss 的实现][selection] 同样调用 `addNewFile`、`triggerCompaction(false)` 和 `getCompactionResult(true)`。[Paimon 批写][native-batch] 会等待合并完成。实验使用相同的[单线程执行器][native-executor]。一个 Split 仅在末尾 flush 一次。此时新 Parquet 已关闭且可读取，即使尚未发布到湖快照也能参与合并。后台线程执行重写，Tiering 线程等待结果，然后生成索引 SST 和提交消息。一次批写内，追加与合并串行执行，合并耗时计入本次入湖延迟。长生命周期的流式 Writer 可能跨多个 flush 并行执行写入和合并。

[原生规则][native-pick] 按最小序列号从小到大取候选文件。文件数达到阈值时选中这组文件，否则若总大小已达到两倍目标文件大小，移出最早的候选文件，继续尝试。普通自动合并不看失效比例。本轮新文件如果被选中，仍需经历首次写入、合并读取和重写。三笔 I/O 都应计入 Benchmark。历史模型按 30% 失效比例选文件，不能直接套用其估算结果。

**Fluss 的额外工作。**

1. 加载基准快照中该桶的 DV，合入本轮位置删除，校验文件及物理行号。[重写][compact-write] 使用 Paimon 原生读取器过滤 DV，跳过完全失效的文件，沿用[原生重写][compact]的序号和按字节滚动规则。
2. 追加和合并都通过同一个 [DataWriter.append][append-row] 写行，每写一行就编码主键并记录实际文件 ID 和物理行号。旧文件的存活行排在日志变更前，本轮新文件的重写位置排在日志变更后。排序用的 `-1` 和 `Long.MAX_VALUE` 只在本轮索引缓冲中使用。
3. 本轮新文件被合并后，[标记该文件][discard-file]，在[生成 SST 的最终归并][filter-positions]中过滤已被替换的位置。这一步同时处理内存和 spill 条目。只有同键的重写条目才能替换原位置。连续两条未被屏蔽的写入、未被屏蔽的写入后接删除，都会触发重复主键校验。
4. [原生 Manager][native-dv] 删除被合并文件的旧位图，按需写出桶 DV。本轮创建又被替换的临时文件在提交前清理，不登记到湖快照或位置索引。最终新增文件、被替换的历史文件和桶 DV 一起放进 [DataIncrement][increment]，避免 [Paimon 分别提交追加与 COMPACT 快照][snapshot]。Fluss 的 offset 与位置增量 Manifest 对应同一个可读快照。

例如，键 A 在本轮先删除再插入，首次写入位置为 `F1:0`，随后合并到 `F3:2`。按键和排序值归并时，删除标记排在首次写入之前，重写位置排在最后。最终 SST 只保留 `A → F3:2`。即使首次写入的索引条目已 spill，也不需要回读输出 Parquet。

**成本口径。** 本轮新文件中每个再次写出的行都会再编码一次主键，并增加一条需要排序、可能 spill 的临时索引记录。正式测量应单列这部分行数和索引开销。如果主键编码或排序成为瓶颈，再评估复用首次编码的主键并换算位置。

**区分关闭合并和本轮未触发合并。** 关闭时跳过选文件。开启后，有日志写入且已有基准快照的桶仍会加载已有 DV、扫描数据 Manifest，并调用 Manager 选文件。若没有选中任何文件，本轮无需为合并读取或重写 Parquet，也不会为搬迁行再生成索引条目。正常追加、位置增量和本轮删除引起的 DV 更新照常提交。

**第二阶段验收。** [六轮 IT][six-rounds] 在 S4 后打开自动合并，阈值设为 4。S4 有 3 个旧文件，只有把 S5 的新文件纳入候选才能触发合并。S6 再追加 1 个文件，累计 2 个，低于阈值。

| 轮次 | 输入 | Paimon 最新可见行 | 额外断言 |
|---|---|---|---|
| S5 | 更新 D，合并 3 个旧文件与 1 个新文件 | `C@1, D@2` | 仅新增一个 `OVERWRITE` 快照。C 和 D 落在同一输出文件，旧文件的 DV 已清除 |
| S6 | 更新 C | `C@2, D@2` | 唯一的 DV 命中 S5 文件中 `C@1` 的物理行号，D 的位置不变。回读 S1 仍可见原始版本 |

- [x] [Writer 用例][compact-test] 覆盖关闭合并时跳过数据 Manifest 扫描、启用合并时由后台线程读取存活输入、无效位置、全失效输入、未重写文件的 DV、首轮新文件合并、索引 spill 后旧位置过滤、先删后插、提前关闭和重复主键。
- [x] [第二阶段 IT][six-rounds] 逐轮核对 Paimon 可见行、文件集合、主键位置和 Fluss 注册信息。

### 本地验收记录

2026-12-30 在本地验证了第二阶段代码（`8a81ca4ea`）。只选历史文件时，要求本轮新文件参与合并的 1 个 IT 和 2 个 Writer 用例均失败。对齐原生选文件时机、统一每次写入的位置记录后，Maven 定向 `verify` 的 28 个不同用例全部通过，0 失败、0 错误、0 跳过。

复现验收时从仓库根目录运行以下命令。

```bash
./mvnw -B -ntp -pl fluss-lake/fluss-lake-paimon -am verify \
  '-Dtest=PaimonDeletionVectorTieringITCase,PaimonDeletionVectorWriterTest,LakeEnabledTableCreateITCase#testCreateBucketedPaimonDvTable,PositionIndexBufferTest' \
  -Dsurefire.failIfNoSpecifiedTests=false
```

**100 轮选文件模拟。** 每轮向同一桶追加一个 1 MiB 文件，含 1,024 行。每行假定为 1 KiB，候选阈值为 5，目标大小为 256 MiB。用原生 Manager 选文件，用模型计算存活行和输出大小。每轮固定更新一组键，其余行都是新键。表中重写行数只计合并输出，不含首次追加。

| 每轮重复键数 | 新文件当轮参与，合并次数 / 重写行数 | 下一轮才参与，合并次数 / 重写行数 |
|---|---|---|
| 0 | 24 / 1,253,376 | 24 / 1,253,376 |
| 512 | 24 / 638,976 | 24 / 626,688 |
| 1,024 | 24 / 24,576 | 19 / 0 |

纯追加时，当轮参与的首次合并发生在第 5 轮，延后一轮则发生在第 6 轮。之后均每 4 轮合并一次。全部更新同一批键时，等待一轮会使旧候选文件全部失效，合并无需输出存活行。这个模拟没有读写真实 Parquet，不能据此估算 CPU、I/O 或稳态吞吐。正式实验应单列新文件当轮参与合并的次数和字节数、存活行重写量及索引开销。

## 4. 开始测量前

- [ ] 准备可重放的相同输入，A 为直接写 Paimon PK，B 为直接写 Paimon PK + DV，C1 为 Fluss PK + Paimon Append + DV。A、B 不引入 Fluss。使用相同输入前缀和可见结果对齐测量窗口。
- [ ] 首轮交叉验证 E1 行宽和 E7 单桶批量，固定 PK、更新序列和目标输入速率。先分别记录初始化与稳态，再测多轮 Compaction。保留窄行大批量作为对照。
- [ ] 记录全链路 CPU、峰值内存、本地 SSD、远端读写和请求数。对 C1 另拆出 WAL 与复制、完整行 KV、位置索引、DV、Tiering 及文件回收。计入重写时更新索引的成本。
- [ ] 单列位置增量上传、[提交时下载并重写增量 SST][sst-publish]、加载和历史清理的 CPU、I/O、保留条数及峰值空间。按桶记录 DV 文件读写字节数和 Manifest 读取开销。标明本次关闭 Position Index Checkpoint、提前截断历史且不测恢复。未开启文件回收的结果只用于分析前台路径。当前实验不能据此推算包含故障恢复和检查点的生产总成本。

[manager]: ../../fluss-server/src/main/java/org/apache/fluss/server/kv/deletionvectors/DeletionVectorManager.java#L319
[loader]: ../../fluss-server/src/main/java/org/apache/fluss/server/kv/deletionvectors/PositionIndexLoader.java#L70
[retention]: ../../fluss-server/src/main/java/org/apache/fluss/server/coordinator/PositionIndexRetentionManager.java#L175
[registration]: ../../fluss-server/src/main/java/org/apache/fluss/server/coordinator/LakeTableHelper.java#L181
[validation]: ../../fluss-server/src/main/java/org/apache/fluss/server/utils/TableDescriptorValidation.java#L303
[layout]: ../../fluss-server/src/main/java/org/apache/fluss/server/coordinator/CoordinatorService.java#L1400
[schema]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/utils/PaimonConversions.java#L517
[bucket]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonLakeWriter.java#L59
[append]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/append/AppendOnlyWriter.java#L90
[create-test]: ../../fluss-lake/fluss-lake-paimon/src/test/java/org/apache/fluss/lake/paimon/LakeEnabledTableCreateITCase.java#L1454
[factory]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonLakeTieringFactory.java#L43
[writer]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriter.java#L88
[writer-test]: ../../fluss-lake/fluss-lake-paimon/src/test/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriterTest.java
[sst-publish]: ../../fluss-common/src/main/java/org/apache/fluss/lake/deletionvectors/index/FsIndexDeltaWriter.java#L177
[handler]: ../../fluss-flink/fluss-flink-common/src/main/java/org/apache/fluss/flink/tiering/source/DeletionVectorSplitHandler.java#L178
[buffer]: ../../fluss-common/src/main/java/org/apache/fluss/lake/deletionvectors/index/PositionIndexBuffer.java#L131
[stage]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriter.java#L371
[result]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonWriteResult.java#L36
[serde]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonWriteResultSerializer.java#L47
[publish]: ../../fluss-client/src/main/java/org/apache/fluss/client/tiering/TieringCommitter.java#L428
[commit]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonLakeCommitter.java#L127
[commit-base]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonLakeCommitter.java#L237
[missing]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonLakeCommitter.java#L343
[commit-test]: ../../fluss-lake/fluss-lake-paimon/src/test/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriterTest.java#L410
[register]: ../../fluss-client/src/main/java/org/apache/fluss/client/tiering/TieringCommitter.java#L345
[it]: ../../fluss-lake/fluss-lake-paimon/src/test/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorTieringITCase.java#L126
[two-buckets]: ../../fluss-lake/fluss-lake-paimon/src/test/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorTieringITCase.java#L217
[six-rounds]: ../../fluss-lake/fluss-lake-paimon/src/test/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorTieringITCase.java#L132
[compact-test]: ../../fluss-lake/fluss-lake-paimon/src/test/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriterTest.java#L230
[selection]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriter.java#L255
[discard-file]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriter.java#L392
[filter-positions]: ../../fluss-common/src/main/java/org/apache/fluss/lake/deletionvectors/index/PositionIndexBuffer.java#L223
[compact-write]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriter.java#L291
[native-manager]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/append/BucketedAppendCompactManager.java#L72-L109
[native-pick]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/append/BucketedAppendCompactManager.java#L203-L230
[native-dv]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/append/BucketedAppendCompactManager.java#L341-L362
[native-flush]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/append/AppendOnlyWriter.java#L252-L274
[dv]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/deletionvectors/BucketedDvMaintainer.java#L61-L121
[compact]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/operation/BaseAppendFileStoreWrite.java#L274-L311
[snapshot]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L339-L399
[increment]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/io/DataIncrement.java#L30-L56
[append-row]: ../../fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonDeletionVectorWriter.java#L508
[writer-contract]: ../../fluss-common/src/main/java/org/apache/fluss/lake/writer/LakeWriter.java#L53
[native-batch]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/table/sink/TableWriteImpl.java#L319-L324
[native-executor]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L706-L714
