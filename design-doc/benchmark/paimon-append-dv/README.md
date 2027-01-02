<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Paimon 主键表的维护开销对比实验

[用相同 Flink Source 复测的订单实验](flink-orders/README.md)提供原型复现步骤、逐批 CPU 和文件流量、快照扫描记录及离线汇总脚本。

> **实验进度**　分支基于 Apache Fluss `upstream/main` 的 [`fca47be09`][f-rev]。C1 已通过多轮快照可见性和合并后再次更新的集成测试，详见[实施计划与验收记录](../../plan/fluss-paimon-append-table-dv-implementation-plan.md)。首轮实验固定 Leader，关闭位置索引 Checkpoint，截断索引 Manifest 历史，不测切主和恢复。历史估算见[文件级模型数据](compaction-model.md)。
>
> **核心问题**　直接使用 Paimon 主键表，和引入 Fluss 维护主键、将数据写入开启 DV 的 Paimon Append Table，哪条路径处理同一批更新的总成本更低？行宽、更新分布和读写比例如何影响结果？

**建议的验证顺序**

1. 用第 2.4 节的更新序列校验两组 Paimon 基线和保留全行 KV 的 C1。先看行宽和单桶批量对端到端成本的影响。
2. 在 C1 的同一份输入上增加 C2，验证 Arrow 批量入湖能否降低宽行转换开销。
3. 若全行 KV 的 SSD 占用、后台归并或旧值读取抵消了湖端节省，再单独验证第 4.2 节的 `PK → version offset` 方案。基线不提前扣减这部分成本。

## 1. 三组方案，两个问题

从同一份可重放的业务变更序列出发。A 和 B 都直接写入 Paimon，部署中没有 Fluss。只有 C 引入 Fluss。三组最终都通过 Paimon 原生批读返回每个主键的最新状态。

| 组别 | A · Paimon PK | B · Paimon PK + DV | C · Fluss PK + Paimon Append Table + DV |
|---|---|---|---|
| 输入路径 | 直接写 Paimon | 直接写 Paimon | 写 Fluss 主键表，再通过 Tiering 入湖。C1 逐行处理，C2 批量处理 Arrow 日志 |
| Paimon 表 | 主键表，关闭 DV | 主键表，开启 DV | 无主键追加表，开启 DV |
| 湖端主键 LSM | 维护 | 维护 | 无。按文件位置标记失效行 |
| 本地资源 | 写缓冲和临时文件，无 Fluss KV | 另有按文件构建的 Lookup 缓存，无 Fluss KV | 完整行 RocksDB KV、位置索引、待处理删除和各副本日志 |
| 何时重写历史数据 | 主键 LSM 选中重叠文件时可能重写 | 保留主键 LSM 合并，部分文件可以直接升级 | C1 开启自动合并时，Paimon 按桶内候选文件数和大小选文件，独立于本地 KV 归并 |
| 主键更新语义 | Paimon 按键合并版本 | Paimon 查找旧版本并维护 DV | Fluss 识别被淘汰版本并维护位置索引，入湖任务提交新行及 DV |
| 湖端批读 | Merge On Read（MOR），合并重叠版本 | Merge On Write（MOW），应用 DV | 读取追加文件并应用 Paimon 原生 DV |
| 主要维护工作 | 排序、Flush、LSM Compaction | 排序、Flush、LSM Compaction、Lookup、DV | Fluss 日志、副本、全行 KV、位置索引、Tiering、DV 和文件回收 |
| 状态 | Paimon 原生能力 | Paimon 原生能力 | C1 已通过功能验证，C2 待实现 |

1. **C 对 A**　当业务只需要 Paimon 主键表提供的最新状态时，引入 Fluss 的全部成本能否被减少的湖端排序、重写和读时合并抵消？先比较相同写入量，再加入固定数量的原生批读。
2. **C 对 B**　两组读者都使用 DV。由 Fluss 提供旧位置后，省下的 Paimon Lookup 和主键 LSM 维护成本，是否超过 Fluss 自身开销？这是对位置索引方案最直接的系统级检验。

**C 内部再做一次对照。** 先用 C1 与 A、B 比较。具备兼容的 Native Parquet 后端后，将 C1 和 C2 接到同一个 Writer，单独测量让宽表业务列在入湖过程中保持 Arrow 格式能省多少 CPU。两者使用相同的 Fluss 主键表、位置索引和 Paimon DV 提交逻辑。第 4.3 节说明实现缺口，第 5.3 节说明如何验证真正走了批写。

另外用 A 和 B 的差值观察 Paimon 自身如何在读写之间分配成本。B 与 C 同时改变了主键维护位置、文件布局和写入链路，不能把总差值全部归因于一次 Lookup。

**判定原则。** C 计入部署和运行 Fluss 所需的全部资源。若 C 的湖端成本较低、全链路成本较高，就如实报告这个结果。实验只研究主键处理开销。三组处理相同输入并推进到相同可读状态，数据新鲜度、实时查询和 Union Read 不参与收益计算。

### 1.1 定性评估

**建议优先测量列数多、更新频繁、单桶批量小的业务。** 这类负载下，A、B 可能反复搬运仍然有效的宽行。C 可以让 RocksDB 在本地完成多次主键归并，同时让未参与合并的湖端历史 Parquet 文件留在原位。收益取决于少重写了多少行、每次重写能省多少 CPU，以及两者能否覆盖 Fluss 的全部新增成本。

| 负载 | 预判 | 可能改变判断的因素 |
|---|---|---|
| 以插入为主、键范围很少重叠、查询较少 | 更看好 A | 如果小文件仍需频繁整理，应按实际重写量修正 |
| 每个活跃 Bucket 的批量小、更新分散、列数多 | C 最有机会低于 B，也可能低于 A | 历史文件反复归并的比例、Lookup 缓存命中率和 Fluss 本地盘成本 |
| 单批足够大、历史文件重写少 | A 或 B 可能更省 | B 若仍频繁重建 Lookup SST，C 仍可能节省 I/O |
| 存量很大、单位时间更新少 | 更看好直接使用 Paimon | C 需要为长期保留的全行状态付费，节省的 Compaction 次数可能太少 |
| 更新和全表分析都很频繁 | B、C 值得比较 | A 的读时归并成本，以及 C 的文件布局和失效行比例 |
| 对象存储请求或流量费用较高 | C 有机会降低远端开销 | 从少读写的 Parquet 中扣除远端日志、检查点、DV 和元数据的请求及传输费用 |
| 本地 SSD 昂贵，或单机磁盘接近容量上限 | 优先评估 A、B | C 若需为容量单独扩容，应按新增节点的整机费用计算 |

对 C 相比 B 的收益更有信心，因为 B 同时承担主键 LSM 和 DV 定位工作。对 C 相比 A 的判断更依赖实际重写量。即使完全没有查询，A 的后台 Compaction 也可能主导成本。优先量化列式归并的 CPU 成本和历史文件的读写量，再按第 7.4 节折算同一周期的净节省。

### 1.2 为什么把主键归并与湖文件整理分开

```text
A / B    新版本 → 形成有序数据文件 → 按主键区间归并 → 可能重写历史 Parquet
                                     B 额外定位旧行并维护 DV

C        新版本 → Fluss KV 和日志 → 本地 RocksDB 归并
                   └─ 入湖任务 → 追加有效新行并提交 DV
                                 └─ 按小文件和失效比例整理，回传新位置
```

设一次更新使一个大文件中的一行失效。A、B 是否重写该文件，还取决于其他有序文件的大小和键区间。C 可以先记录失效位置，把物理回收留到适合整理该文件的时候。本地 RocksDB 合并 SST 不改变湖文件名和行号。反过来，一旦湖端重写文件，C 就要更新所有搬迁行的位置。两种维护任务可以独立调度，仍需通过快照和位置索引保持一致。

两项收益要分别验证。第一项是**减少湖端重写量**，观察每 GiB 业务更新引起多少 GiB 历史数据读写。第二项是**降低归并相同数据量的 CPU 开销**，观察 RocksDB 与 Parquet 各自每 GiB 归并输入消耗多少 CPU 秒。两者都改善时，仍要把日志复制、Tiering、位置索引和额外 SSD 计入总账。

## 2. 三条数据路径

### 2.1 A 和 B 直接使用 Paimon 主键表

```text
同一批 Upsert / Delete，保证同一个键内的事件顺序
  → Paimon 缓冲 KeyValue，排序并合并缓冲区内的版本，写入 L0 文件
     ├─ A  后台合并 Sorted Runs，批读时按键合并仍然重叠的版本
     └─ B  Lookup Compaction 处理新行，定位旧版本并生成 DV
```

两组均使用 `deduplicate`，不生成独立的全量 Changelog。按 [Paimon 表模式][p-mow]，A 可以在读时处理重叠版本，B 在写入侧处理旧行位置。A 也有 Compaction，B 的每次文件升级也不一定重写数据。分别统计真实的扫描和重写字节。

### 2.2 C 由 Fluss 维护主键，Paimon 存储追加数据和 DV

本文的 **Paimon Log Table** 指 Paimon 的 Append Table。湖表保留业务键列，不声明 `PRIMARY KEY`。Fluss 仍维护完整行 KV，额外保存按快照定位历史行的 `PK → (file, row position)` 映射。位置索引自身也使用 RocksDB。待验证的收益来自减少湖端对完整行的排序与合并。

```text
Fluss PK 表
  ├─ 旧版本还在日志中 → Log DV 标记被淘汰的 offset
  └─ 旧版本已在湖中   → Position Index 查 (file, row position) → Lake DV
                               ↓
入湖任务选定基准快照 S 和各 Bucket 的日志区间
  ├─ 过滤已失效日志版本，追加有效新行 → Paimon 数据文件
  ├─ 合并同一历史文件的新旧删除位置   → Paimon 原生 DV 文件
  └─ 记录新增、替换、删除的主键位置   → Fluss Position Index 增量
                               ↓
Paimon 在同一快照 S' 提交数据文件和 DV 变更
  → Fluss 注册 S'、索引增量和各 Bucket 的可读进度
```

三个概念要分开。

- **Log DV** 标记尚在 Fluss 日志范围内、已被后续变更淘汰的行。Tiering 仍需读取相应日志范围。
- **Lake DV** 描述相对于基准快照 S 新增的失效位置。入湖任务据此生成需要写入 Paimon 的删除位置。
- **Paimon DV** 是湖快照的一部分。提交后，仅用 Paimon 读取 S' 就应得到该进度对应的正确结果。Fluss 的内存位图不能代替这一步。

Paimon [Append Table 行级操作][p-append]已支持 `deletion-vectors.enabled=true`。Fluss [原有建表转换][f-convert]会把主键声明传到 Paimon，[原有 Writer][f-writer]按目标表主键选择写入路径。实验分支在 Fluss 主键表开启 `table.datalake.deletion-vectors.enabled=true` 时，将其映射到与 Fluss 分桶一致的 Paimon Append Only 表。仅设置 `paimon.deletion-vectors.enabled=true` 仍会得到 Paimon 主键表。只切换配置或沿用依赖 COMPACT 的 Paimon 原型，都不能证明 C 的收益。主线已有的 [日志过滤][f-filter]、[位置查询][f-index]和 [Iceberg 写入器][f-ice]是可借鉴的代码路径。

### 2.3 三张 Paimon 表的示意 DDL

示例使用 Paimon Catalog 下的 Flink SQL。A 和 B 接收相同输入。C 通过 Fluss 创建主键为 `id`、按 `id` 分 16 桶的表。下面的 C 仅展示对应的湖表结构，实际由 Fluss 创建。

```sql
-- A
CREATE TABLE orders_pk (
    id BIGINT NOT NULL,
    row_version BIGINT,
    payload BYTES,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'bucket' = '16',
    'file.format' = 'parquet',
    'merge-engine' = 'deduplicate',
    'deletion-vectors.enabled' = 'false',
    'changelog-producer' = 'none'
);

-- B
CREATE TABLE orders_pk_dv (
    id BIGINT NOT NULL,
    row_version BIGINT,
    payload BYTES,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'bucket' = '16',
    'file.format' = 'parquet',
    'merge-engine' = 'deduplicate',
    'deletion-vectors.enabled' = 'true',
    'changelog-producer' = 'none'
);

-- C
CREATE TABLE orders_log (
    id BIGINT NOT NULL,
    row_version BIGINT,
    payload BYTES
) WITH (
    'bucket' = '16',
    'bucket-key' = 'id',
    'file.format' = 'parquet',
    'deletion-vectors.enabled' = 'true'
);
```

在 C 中，`id` 是普通列。直接连续追加两行相同的 `id` 会保留两个版本。只有入湖任务同时提交旧位置的 DV，读者才能看到期望的主键快照。Paimon 沿用 Fluss 的桶数和分桶键。Tiering 将 Fluss Bucket ID 直接传给 Paimon Writer，按文件的 Bucket ID 维护位置索引、DV 和 Compaction。

### 2.4 同一组更新在三条路径中的结果

先看 C 的物理位置。假设同一个 Fluss Bucket 在 S 中有文件 `F1`，行号从 0 开始。用 K1 至 K4 代表业务键。`F1[0] = K1:v1`，`F1[1] = K2:v1`，`F1[2] = K3:v1`，`F1[3]` 已被之前的 DV 屏蔽。为便于演示，区间 `[100, 104)` 使用不含 before image 的四条变更。

| Offset | 事件 | 被淘汰的版本 | 处理 |
|---:|---|---|---|
| 100 | 更新 K1 → v2 | `F1[0]` | Lake DV 加入 `F1[0]` |
| 101 | 更新 K1 → v3 | 日志中的 `K1:v2` | Log DV 标记 offset 100 |
| 102 | 删除 K2 | `F1[1]` | Lake DV 加入 `F1[1]`，索引删除 K2 |
| 103 | 插入 K4 → v1 | 无 | 写入 K4 并登记位置 |

假定 Writer 按顺序写出 `F2[0] = K1:v3` 和 `F2[1] = K4:v1`。提交后应同时满足以下条件。

| 检查对象 | 预期 |
|---|---|
| `F1` 的已提交 DV | 原有 `{3}` 与本轮 `{0, 1}` 取并集得到 `{0, 1, 3}` |
| Position Index | `K1 → F2[0]`、`K3 → F1[2]`、`K4 → F2[1]`，K2 无映射 |
| Paimon 原生读取 S' | 恰好读到 `K1:v3, K3:v1, K4:v1` |
| 回读仍保留的 S | 仍得到 `K1:v1, K2:v1, K3:v1` |

将这四次变更原样回放给 A 和 B，两组也应只读到 `K1:v3, K3:v1, K4:v1`。三组的物理文件和行号可以不同。对 A 和 B 使用输入事件编号对齐，无需 Fluss offset。

在 C 中，如果之后合并 `F1` 和 `F2` 生成 `F3`，必须为所有搬迁的有效行更新位置，包括本轮从未被用户修改的 K3。用下一轮更新 K3 验证能否命中新文件，比只校验合并前后的行数更有效。

## 3. 成本从哪里来

### 3.1 B 与 C 如何定位旧行

A 在本实验配置下不需要为生成 DV 定位旧行。它的读时版本合并单独计量。以下只比较 B 和 C 的定位方式。

B 先根据 Key Range 选择候选文件，然后按文件名查本地 Lookup File。命中时查询本地 SST。未命中时，若可获取兼容的远端 SST，就下载后复用。否则 [LookupLevels][p-cache] 会[遍历该数据文件并构建 SST][p-build]。**一次 PK 查询就可能触发整份候选文件的必要列扫描**，后续查询则可分摊建索引成本。

在 `deduplicate`、无 Sequence Field、无记录级过期、无需 Lookup Changelog 的 DV 路径上，[Paimon 可以投影掉业务 Value 列][p-projection]，只持久化行位置。假设文件内有 100 万条有效记录，PK 为 8 字节，遍历这些键涉及 800 万字节原始键数据。实际远端读取量还取决于压缩、附加列、预读及缓存。

用两组各 1,000 次命中历史行的更新隔离这个因素。在冷缓存、无远端 SST、每个键只涉及一个候选文件的受控条件下，第一组集中更新同一文件，第二组各命中不同文件。若文件都没有被替换且缓存能保留它们，两组分别只需为 1 和 1,000 个文件建索引。这是构造的边界例子。自然负载中应记录真正触达和重建的文件数。

C 在 TabletServer 上使用 [RocksDB 批量查位置][f-index]。位置索引有效时，可以省去为了定位旧行而扫描历史 Parquet 的工作。它仍会产生 RocksDB 读、缓存淘汰、索引增量和 DV 文件 I/O。稀疏随机更新也可能触达很多 DV 文件，需要两边一起测。

### 3.2 三组都需要付出的数据维护成本

| 环节 | A · Paimon PK | B · Paimon PK + DV | C · Fluss PK + Append + DV |
|---|---|---|---|
| 接收业务更新 | Paimon Sink 缓冲 KeyValue | 同 A | Fluss 写日志、复制、维护当前行和待删除状态 |
| 排序与落盘 | 对完整行按 PK 排序，可能 Spill 或提前 Flush | 同 A | Fluss KV 仍有 Flush 和 Compaction。入湖时顺序追加数据，另对索引条目排序 |
| 处理重复更新 | 缓冲区内去重，跨文件合并 | 同 A，另维护旧位置 | Log DV 过滤同一轮已淘汰的行，所有输入都先经过 Fluss |
| 新 L0 文件读取 | 按合并策略读取 | 直接升级时也可能为执行 Lookup 遍历新文件 | 写文件时同步记录行号，避免为生成 DV 重读新行 |
| 数据重写 | 合并 Sorted Runs、清理旧版本 | 合并文件、清理旧版本并维护 DV | 合并小文件，回收已删除行，为搬迁行更新位置 |
| 原生批读 | 合并重叠版本，处理删除 | 读取数据文件并应用 DV | 读取追加文件并应用 DV，检查失去 PK 排序后文件裁剪效果 |

源码依据见 [Paimon 排序缓冲][p-sort]、[写入和 Flush][p-flush]、[L0 升级策略][p-upgrade]、[遍历与重写分支][p-iterate]、[合并文件选择][p-compact]及 [Fluss 位置索引缓冲][f-buffer]。索引条目的实际内存还包括对象、排序辅助数据和键编码。参考实现按 `80 + key.length` 预留单条条目的空间，实验应以实际测量为准。

**同周期重复更新的上限。** 对 C 只考虑 Upsert，设一轮有 N 次业务写入，覆盖 K 个不同的 PK。每个 PK 只保留最后一个有效版本，则交给数据 Writer 的行数从 N 降至 K，减少比例为 `(N − K) / N`。例如 100 万次写入覆盖 10 万个 PK，可在 Writer 前过滤 90% 的候选行。全部 N 次写入的 Fluss 处理成本仍计入 C。A 和 B 也能在缓冲区合并，最终 Parquet 字节节省比例要另测。删除、撤销和重插使用独立用例。

### 3.3 行宽实验要同时观察两条曲线

固定 PK 长度、存量键数、更新序列及每秒更新行数，逐步增大非主键列。

- **湖端成本。** A 和 B 可能缓冲、解码和重写更多完整行。C 的位置索引条目主要由键、文件位置和版本信息组成，单条大小可能相对稳定。
- **端到端成本。** C 的日志、复制和 KV 存储也要处理宽行。即使索引成本接近持平，C 的全链路 CPU 和 I/O 仍可能与 A 或 B 同速增长，甚至增长更快。

每档行宽分别报告 C 相对 A、C 相对 B 的绝对差值。针对每个指标，只有从较高成本变为较低成本，才报告发生交叉的实测区间。若未观察到交叉，不外推阈值。

还需记录数据的可压缩性、每文件行数及文件数量。B 对历史 Lookup 做了列裁剪，若 L0 大多直接升级，增加行宽未必显著放大 Lookup 成本。C1 按桶重写 DV。在变更桶数相同的情况下，数据文件变多可能增加每个桶的位图条目和索引字节数。

**取版本号也可能读出完整 Value。** 在主线的 [普通整行 WAL 更新路径][f-version-write]上，即使可以略过旧行的业务合并，启用 DV 后仍要取得被覆盖的版本号。[`lookupVersionOffset`][f-version] 先查 PreWriteBuffer，未命中时 [`lookupRocksDB`][f-get] 调用 `rocksDBKv.get` 获取编码后的完整值，再读版本标记。命中缓存时不一定发生磁盘读取。这里要分别统计返回的 Value 字节、实际磁盘读字节和解码 CPU。B 的历史 Lookup 在第 3.1 节所列条件下可以跳过业务列，这一点可能缩小 C 在宽行上的优势。

### 3.4 普通 Paimon PK 表也有 Compaction 读写放大

在 A 中，MOR 允许读者合并仍然重叠的版本，后台仍会整理 Sorted Runs。[UniversalCompaction][p-universal] 依据空间放大、Run 大小比例和数量等条件选择本轮输入。[IntervalPartition][p-interval] 对选中的文件按键区间分组，[MergeTreeCompactTask][p-compact] 决定哪些文件能直接升级，哪些需要重写。B 仍有这套机制，另外需要处理 DV。

例如，某次合并选中了三个旧文件，键区间分别为 `[1,100]`、`[101,200]`、`[201,300]`。新文件只更新键 2 和 299，它的区间是 `[2,299]`。下界 2 小于第一个文件的上界 100，上界 299 又覆盖第二个文件并进入第三个文件，四个文件因此处在同一重叠区间。即使中间文件没有一行发生变化，也可能随本次归并重新写出。这个例子以四个文件已被选中为前提，不能据此推断每次小更新都会触发全量合并。

分开统计 **Compaction 读放大**（维护读入的数据文件字节 / 首次写出的新版本数据字节）和 **Compaction 写放大**（维护写出的数据文件字节 / 同一分母）。L0 为生成 DV 所做的额外扫描、历史 Lookup 和前台查询读取分别列账。C 的湖端无需按键区间合并，但会按需回收无效行，其 RocksDB 也有独立的本地读写放大。

### 3.5 搬运相近的数据量，CPU 仍可能相差很大

RocksDB 常规归并通常可以把业务 Value 当作编码后的字节串处理，仍有键比较、块解压和再压缩等成本。Paimon 的 [MergeTree 重写路径][p-rewrite]读取、归并并写出记录。重写 Parquet 时还可能涉及按列解码、组织输出列、重新编码和构建统计信息。这些步骤取决于列数、类型、编码和压缩方式。直接升级的文件无需支付完整重写成本。

因此 E1 要分两次做。先固定列数增加单行字节数，再固定单行字节数改变列数，同时尽量保持数据类型和压缩率可比。报告每 GiB 实际归并输入的 CPU 秒及每 GiB 业务更新的总 CPU 秒，分别识别单位处理成本和放大倍数。

### 3.6 已有分项实验及其边界

以下是 2026 年 12 月 19–20 日的分项实验记录，按组件列出。原始 CSV 未保留，数字尚未独立复核，仅用来确定需要进一步测量的环节。

**实验一，固定每行 512 B，改变列数和类型，执行随机整行更新。**

| 存储和布局 | Compaction 读放大 | 写放大 | Compaction CPU 秒 |
|---|---:|---:|---:|
| RocksDB Leveled | 4.89× | 3.86× | 1.81–2.63 |
| Paimon，1 个二进制列 | 4.17× | 3.01× | 1.93–2.07 |
| Paimon，16 个二进制列 | 4.49× | 3.24× | 4.26 |
| Paimon，64 个数值列 | 4.20× | 3.03× | 7.38 |
| Paimon，64 个数值列，开启 DV | 4.57× | 3.11× | 8.61 |
| Paimon，127 个 INT 列 | 4.26× | 3.07× | 14.01 |

这组记录中，Paimon 64 列的普通主键表写放大低于 RocksDB，Compaction CPU 却更高。单个二进制列时两者的 CPU 区间重叠。列数和类型同时变化，结果支持继续研究列式重写开销，无法单独确定列数的因果效应。历史放大倍数沿用原记录口径。

**实验二，64 个业务列、每行 512 B、随机更新。** 下表按每写入 32 MiB 新版本的 CPU 秒归一化。湖端和三副本 Fluss 分别测量。

| 成本项 | 每批 128 KiB | 每批 512 KiB |
|---|---:|---:|
| Paimon PK + DV | 12.60 | 4.19–5.48 |
| Paimon Append + DV | 6.46 | 3.58 |
| 湖侧节省 | 6.14 | 0.61–1.90 |
| Fluss WAL 模式 | 1.70 | 1.22 |
| Fluss FULL 模式 | 2.34 | 2.07 |

按表中舍入值，128 KiB 档在扣除 Fluss FULL 后还剩 `6.14 − 2.34 = 3.80` CPU 秒。512 KiB 档剩余 `0.61 − 2.07 = −1.46` 到 `1.90 − 2.07 = −0.17` CPU 秒。这里的差额只反映已测组件，不能作为端到端或货币节省比例。

实验二使用本地 SSD、16 MiB 有效数据、1 MiB 目标文件和自定义 30% 失效清理阈值。位置索引用内存模拟，缺少持久化、位置回传、Tiering 消费和快照协调成本。它也没有回答持续租用本地 SSD 的费用能否被覆盖。

### 3.7 文件级模型估算，单桶批量如何影响读写放大

[文件级模型与原始数值摘录](compaction-model.md)固定一个维护范围内的 100 GiB 有效数据、512 MiB 目标文件和均匀随机整行更新。主键表按 Paimon Universal Compaction 和默认的激进 L0 推进策略选文件。追加表按 Iceberg 风格的小文件合并与 30% 失效阈值选文件。下表对比两种文件维护策略，未模拟 A，也未运行 C 的完整实现。

| 单桶每批更新 | 主键表 + DV 读放大 | 主键表 + DV 写放大 | 按文件清理读放大 | 按文件清理写放大 | 模型中减少的维护读写量 |
|---:|---:|---:|---:|---:|---:|
| 32 MiB | 75.78× | 74.71× | 6.20× | 5.20× | 92.4% |
| 128 MiB | 22.29× | 21.14× | 5.83× | 4.83× | 75.5% |
| 512 MiB | 8.55× | 7.28× | 4.33× | 3.33× | 51.6% |

分母为批内去重后的新增版本字节，分子排除首次写入，读量包含 L0 单独扫描。以 128 MiB 档为例，每新增 1 GiB 版本，主键表的维护读写合计 `22.29 + 21.14 = 43.43 GiB`，按文件清理合计 `5.83 + 4.83 = 10.66 GiB`，因此模型中的减少比例为 `(43.43 − 10.66) / 43.43 ≈ 75.5%`。

该模型假设随机更新产生的有序文件组覆盖整个键域，且写入方已知旧行位置。两种策略的清理程度不同。模型未计入 Lookup、DV 文件、索引、日志复制和元数据。因此这些比例只用来选择值得验证的批量范围，不能当作 C 的实际 I/O 或费用降幅。第 3.6 节的 KiB 级实验和本节的 MiB 级模型使用不同存量与文件大小，不能把两组结果连成一条曲线。

## 4. 方案 C 的实现边界与新增成本

| 问题 | 原型需要做到什么 | 必须统计的代价 |
|---|---|---|
| Fluss 全量状态 | 维护每个存活键的当前值，持久化并复制日志，运行 Coordinator 和 TabletServer | 全行 KV 的本地 I/O 和 Compaction，快照上传与保留，副本通信、日志及后台服务资源 |
| 文件和行号 | 在实际追加和滚动文件的边界取得物理位置。一个 Bucket 的索引必须能解析到正确的分区和文件 | Writer 跟踪、文件映射表、索引排序与 Spill |
| 持久化 DV | 每个有湖内删除的桶由一个 Writer 加载基准快照中已有的 DV，按数据文件加入本轮新增的删除位置 | 旧 DV 读取、修改及未修改位图重写、Manifest I/O |
| 快照发布 | Paimon 的新行和旧行屏蔽必须同一快照可见。Fluss 只发布匹配的快照、索引和各 Bucket 进度 | 提交冲突、重试、索引加载及快照切换的 CPU 和 I/O |
| 索引生命周期 | 首轮固定 Leader，加载位置增量、删除失效映射并截断 Manifest 历史。检查点和切主恢复留待单独验证 | RocksDB 读写、后台 Compaction、增量 SST 传输及历史清理 |
| 文件重写 | 小文件合并或回收失效行时，重建所有搬迁行的位置，并处理重写期间到达的更新 | 数据文件重写、位置重映射和重新发布 |
| 失去湖侧主键约束 | 原型限定由 Fluss 维护主键语义，其他写入方或外部重写须协调索引变更 | 额外协调成本、读性能变化、支持范围 |

**C1 的 DV 按桶重写。** 关闭自动合并时，Paimon 2.1 [固定分桶追加表][p-dv-factory]的 Writer 第一次收到非空的湖内删除位置才会[加载基准快照中该桶的所有已有位图][p-dv-load]。只要有一个位置从有效变为已删除，[BucketedDvMaintainer][p-maintain] 就将该桶所有位图写入一份新的 DV 索引文件。例如，同桶的 F1、F2 已有位图，本轮只删除 F1 的一行，F2 的位图也会写入新索引。这个过程无需重写 F1 或 F2 的 Parquet 数据。若收到的全是已删除位置，则读取旧 DV 后跳过写入。

**开启自动合并后单列选文件成本。** 有基准快照时，处理日志的 Writer 即使只追加新行，也要加载桶内已有 DV 并扫描数据 Manifest。若本轮新文件参与合并，计入首次写出、合并读取和重写的数据量，以及再次编码主键、排序和暂存位置的开销。原生普通合并不按历史模型中的 30% 失效阈值选文件。

**用 E2 和 E7 隔离 DV 维护成本。** 固定本轮新增删除位置数和命中的桶数，改变这些桶已有的 DV 字节数。再固定每桶已有的 DV 大小和本轮新增删除位置总数，将删除集中到少量桶或分散到更多桶。每轮分桶记录旧 DV 读取字节、新 DV 写入字节、合并与序列化的 CPU 时间，单列 Manifest I/O。关闭自动合并时，用纯插入轮核对 Writer 的 DV 读写是否为零。通过这两组对照判断历史位图大小和更新分布对成本的影响。

**验证提交边界。** [FileStoreCommitImpl][p-commit] 对普通变更和 Compact 变更可能分别提交。C1 将最终新增文件、被替换的历史文件和桶 DV 放进同一个 [DataIncrement][p-inc]，相关用法可参考 Paimon 的 [Spark 写入路径][p-spark]。六轮集成测试验证了合并时只产生一个快照，下一轮更新能命中搬迁后的行。Paimon 的快照提交与 Fluss 元数据注册仍存在独立的故障窗口。

**索引维护不能漏算。** 主线的 [DeletionVectorManager][f-manager] 会批量查询位置索引并应用删除。作为恢复方案的参考，[PR #5830](https://github.com/apache/fluss/pull/5830) 中的 [Checkpoint Writer][f-cp] 会遍历位置索引并生成 SST。该实现尚未包含在本分支的起始提交中。首轮实验单列位置增量 SST 的暂存、提交时重写和加载开销。若后续评估恢复成本，再启用位置索引 Checkpoint，覆盖多个检查点并记录实现版本。另需测量 [Append Compaction][p-append-compact] 回收失效行后更新位置的代价。

### 4.1 本地磁盘可能决定方案 C 的经济性

主实验假定 Fluss 保留全部活跃主键的最新完整行。即使一天只更新少量键，其余键的状态也占用本地 SSD。Paimon 的列式编码对低基数、重复值多的数据可能有更好的压缩效果，Fluss 行式 KV 还要存储键及版本等信息。另一方面，[Fluss 的分层压缩配置][f-compression]也使用 LZ4 和 ZSTD。不能预设行存一定是列存的几倍。

| 项目 | 如何计算 |
|---|---|
| 最新行的常驻开销 | 在相同有效行集合下，对照各 Leader 的活跃 KV SST 总量与尽量清除失效行后的 Parquet 数据量。另记正常运行中的旧版本、索引和元数据 |
| 复制与保留 | [Fluss 的活跃 KvTablet 位于 Leader][f-architecture]。Follower 复制日志。分别汇总 Leader KV 和各副本实际保留的本地日志。三副本不代表三份活跃全行 KV |
| 其他状态 | 加上位置索引、Pending Deletes、各状态库的临时文件，以及快照、恢复与 Compaction 期间同时存在的新旧文件。硬链接按实际占用去重 |
| 容量采购 | 同时记录平均使用量、各节点同时占用峰值、热点 Bucket 偏斜和故障接管余量。按需要配置的 SSD 容量与时长计费。A、B 的 Lookup 缓存和 Spill 盘也要计入 |

列存与行存的压缩差异只影响其中一部分。即使压缩后大小相同，C 仍要在保留湖端数据的同时额外维护本地最新状态。最有意义的指标是每 TiB 存量在一个月内承载了多少更新，以及每 TiB 更新可少花多少湖端维护费。

**容量示例，仅用于说明计算方法。** 假设同一份 10 TB 逻辑数据，Parquet 的逻辑量与物理量之比为 5∶1，RocksDB KV 为 2∶1。则湖端有效数据占 `10 / 5 = 2 TB`，C 额外保留的本地最新 KV 占 `10 / 2 = 5 TB`。两者同时存在。采购本地盘还要计入日志副本、旧版本、位置索引和归并峰值，实际压缩比应以同一批业务数据测量。

### 4.2 后续方向，Fluss 本地 KV 只存 `PK → version offset`

若业务只需要在 Paimon 读取最新状态，且输入为按键有序的整行 Upsert 和按键删除，可以探索让 Fluss 的主键 KV 只保存每个存活键最新版本的日志 offset。完整行由日志和湖文件承载。**这个变体缩小的是主键 KV，C1 和 C2 仍保留全行 KV。**

| 状态 | 回答的问题 | 第 2.4 节中处理完 offset 101、尚未提交 S' 时 |
|---|---|---|
| 主键 KV，`PK → version offset` | 下一次更新会覆盖哪个版本？ | K1 最新版本为 v3，记为 `K1 → 101` |
| 快照 S 的 Position Index，`PK → (file, row position)` | 基准快照中应屏蔽哪一行？ | S 中仍是 v1，记为 `K1 → F1[0]` |

以 S 的 `readableOffset = 100` 为例。S 已覆盖 offset 小于 100 的日志。处理这两次更新的 Pending Deletes 时，按[旧版本的 offset 与快照边界][f-offset-split]决定删除位置。

- v2 覆盖 v1。v1 的 offset 小于 100，按 K1 查询 S 的位置索引，把 `F1[0]` 标入 Lake DV。
- v3 覆盖 v2。v2 的 offset 为 100，恰好等于边界，尚未入湖，把 100 标入 Log DV。

这一步无需解析旧行的业务列。去掉全行 KV 有机会减少宽表的 SSD 占用和 RocksDB 归并字节，日志、副本、Pending Deletes、位置索引及恢复成本仍要计入。

**实现限制。** 当前 [Fluss 删除路径][f-delete-row]会把旧行写入 `-D` 日志。只存 offset 时，按键删除需要定义只带键的删除记录，或回取旧行。还要验证删除重插、日志过期后的恢复，以及湖文件重写后的位置更新。在线整行查询、Before Image、局部更新等依赖旧值的功能需要额外取值。该变体的 SSD、Compaction 和取值成本应独立评估。

### 4.3 主键表能否直接从 Arrow 日志写入 Native Parquet

**写入端可以复用 Arrow 批写接口，主键表的批读、DV 过滤和具体的 Native Parquet 后端还需要接通。** Fluss 主键表可以使用 Arrow 日志。[日志构建器][f-arrow-log]把变更类型和 Arrow 数据分开存放。Tiering 可以先根据日志位置和变更类型选择有效行，仅为位置索引提取主键，让其余业务列保持列式布局。

| 环节 | 已有能力和限制 |
|---|---|
| Fluss 读取 | [批读接口][f-arrow-scan]拒绝 CDC，[Tiering 的批读条件][f-arrow-gate]也排除了有主键的 Fluss 源表。即使目标是无主键的 Paimon 表，这两个限制仍然存在 |
| DV 处理 | [DV Split][f-arrow-dv] 单独调用 `poll()`，逐行执行 `shouldWrite`。只放宽普通 Tiering 的批读条件不会改变这条路径 |
| Paimon 追加写 | [AppendOnlyArrowBatchHelper][f-arrow-append] 能将匹配目标表的 `VectorSchemaRoot` 包装为 `ArrowBundleRecords`，按固定分区调用 `writeBundle`。历史分区可能需要逐行路由 |
| Native 编码 | [ArrowBundleWriter][p-arrow-writer] 提供向 Native Writer 传递 Arrow 数据的接口。实验需要单独提供兼容的 Parquet 实现，核对实际加载的 Writer、平台和类型支持。本分支没有附带该实现 |

调用 `writeBundle` 仍可能逐行写。Apache Paimon 2.1.0 的 [Java Parquet Writer][p-parquet-row] 只实现了 `FormatWriter`，[SingleFileWriter][p-bundle] 会遍历行。即使启用了 Native Writer，[ArrowBundleWriter][p-arrow-writer] 也会检查 schema 和各向量的根分配器。检查通过时才将 Arrow 数组和 schema 地址通过 C Data Interface 交给 Native Writer，否则可能逐行重新组装 Arrow。

**C2 的原型设计**

```text
Fluss PK 的 Arrow 日志批次 + 原始 offset + ChangeType
  ├─ 结合本轮日志范围和 Log DV，选出有效的 +I、+U
  │    ├─ 业务列 → 复用、切片或按列收集 → ArrowBundleRecords → Native Parquet
  │    └─ 主键和原始 offset + Writer 返回的文件及行号 → 位置索引增量
  ├─ -U 跳过，-D 产生索引删除记录
  └─ 基准快照的 Lake DV → 合并历史文件的删除位置 → 与新数据一起提交
```

沿用第 2.4 节的四条日志。假设它们恰好在同一批中，批内下标依次为 0、1、2、3。Log DV 淘汰下标 0 的旧版本，下标 2 是删除，剩余下标为 `[1, 3]`。写入空文件 F2 后，原始 offset 101、103 分别对应 `F2[0]`、`F2[1]`。若 Writer 将第二行写到新文件，它的行号就从 0 重新开始。因此原型要由 Writer 回传实际文件和行号范围，再按写出顺序关联主键。不能用批内下标推算物理行号。

整批有效且列布局兼容时可以复用原批次。有效行连续时优先切片，分散时按选中的下标收集各列，计入缓冲区拷贝和峰值内存。即使整批复用，Parquet 编码和压缩仍要消耗 CPU。若没有有效数据行，仍须处理删除、提交 DV 并推进已消费的日志进度。

## 5. 公平对比与实验范围

### 5.1 三组共享业务输入和结果校验

使用独立负载生成器，预先生成带有 `event_id` 的可重放事件。每个键内顺序固定，执行完整行 Upsert 和 Delete，最后一次变更决定当前状态。每个方案单独运行，使用相同初始行、事件、随机种子和目标输入速率。输入无需经由 Fluss。

- A 和 B 用同一写入引擎和 Paimon Sink。都配置 `changelog-producer=none`，唯一区别为是否启用 DV。记录最终生效选项，保留调优后的结果。
- C 的输入端写入 Fluss PK，Tiering 向 Paimon Append Table 写入有效版本和 DV。计入这条链路独有的所有组件。若需要额外转换、路由或持久化，也要计入。
- 主键合并以输入源规定的每键顺序为准。每轮记录输入分区的事件边界，C 另保存对应 Fluss Bucket 的 offset 映射。不能直接比较不同系统的快照 ID 或 offset 数值。
- 三组只要求 Paimon 原生批读能得到同一份最新状态。普通 [Append Table 流读][p-stream]不提供完整的逐行变更历史。实验不承诺完整 CDC、部分列更新、多写入方或用户自定义合并规则。

### 5.2 资源和维护口径

- **全链路预算。** 每组使用相同的总 CPU、内存和本地盘预算，使用同一远端存储环境。A、B 可把预算用于 Paimon 作业。C 要在相同总额中分配 Fluss 服务、写入和 Tiering 资源，不能额外免费提供 Fluss 集群。固定部署的空闲开销计入主结果。
- **计量边界。** 以共同输入交给各自写入客户端为起点，计入客户端、处理作业、状态、存储、副本、网络和维护的成本。公共的离线事件生成、只做结果验证的读取单列。不同路径需要的专属队列或恢复日志计入对应组。
- **可靠性。** 三组使用相同的可重放输入、故障模型和已提交数据不丢失要求。记录副本数、持久化选项、Checkpoint 周期和外部依赖。若实现提供的保障不同，标明差异及其资源开销。
- **文件与布局。** 固定 Parquet 编码、压缩算法、目标文件和 Row Group 大小。A、B 和 C 使用相同的分桶键和桶数，C 的湖表与 Fluss 逐桶对应。行级写入与 Arrow 批写分开跑，避免混淆编码和主键维护收益。
- **维护终点。** 相同快照保留政策下，等待三组完成同一批输入，记录各自追平开销。持续写入期间检查积压、无效行比例和占用空间。后台维护未完成时，补测达到相同空间预算所需的回收成本。
- **缓存。** 分开报告冷启动、预热后和工作集超出缓存三种情况。B 记录本地 Lookup File 和远端 SST 状态，C 记录 RocksDB Block Cache，三组均记录 OS 缓存控制方式。
- **调优。** 同一轮先使用可比默认配置，再给三组相同调优预算。A 调整合并策略，B 另测 Lookup Cache 和远端 SST，C 调整索引缓存与检查点。调优后仍须落在同一总资源和存储预算内。

### 5.3 C1 和 C2 如何隔离 Arrow 批量入湖的收益

| 变体 | 日志读取和过滤 | 送给同一个 Native Parquet Writer 的数据 |
|---|---|---|
| C1 逐行 Tiering | 读取 Arrow 日志，按 `ScanRecord` 判断变更类型和 Log DV | 逐行传入 `InternalRow`，Writer 重新组装 Arrow 后编码 |
| C2 批量 Tiering | 读取带变更类型的 Arrow 批次，按第 4.3 节选择有效行 | 传入过滤后的 `ArrowBundleRecords`，兼容时直接交给 Native Writer |

1. **固定输入和语义。** 从内容相同的基准快照出发，固定每个 Bucket 的日志区间、变更类型、批次边界和 DV。先校验两组选择的有效 offset 序列、删除集合和最终可见行一致。保持压缩、Row Group、文件滚动策略与资源预算相同，记录实际文件大小及数量。
2. **确认运行路径。** 按写出的数据行数分别统计原批复用、连续切片、按列收集和逐行回退。记录实际 Writer 类、JNI 调用及回退原因。C1 重新组装 Arrow 后也会调用 JNI，所以单看 JNI 调用次数无法确认 C2 批写成功。
3. **分开计量。** 同时报告每百万业务事件的 Tiering CPU 和全链路 CPU。以相同口径的 C1 成本减去 C2 成本，得到批量处理的净节省。拆出扫描、过滤及拷贝、提取主键、维护位置索引、编码压缩的 CPU，并记录拷贝字节和堆外内存峰值。
4. **核对对照组。** A、B、C1 优先使用相同版本的 Parquet 后端。若某组只能用 Java Writer，则另列同后端结果或标明差异。C1 和 C2 若用了不同后端，差值只能代表两条链路的综合变化。

## 6. 实验矩阵

建议先交叉做 E1 和 E7，固定存量与更新总量，分别改变列数、行宽和单桶批量。第一轮同时保留窄表大批量的对照，检验 C 的收益在什么条件下消失。随后用 E2 解释更新分布的影响，用 E8 和 E9 检查读成本和长期维护开销。下面的数值是预跑起点。

| 编号 | 自变量 | 重点观察 | 要回答的问题 |
|---|---|---|---|
| E1 行宽与列数 | 行宽分 128 B、512 B、1 KiB、4 KiB、10 KiB 五档，另固定 512 B 改变列数 | 每百万次更新的 CPU 秒、本地和远端 I/O、网络与数据重写量 | C 在湖端减少的工作能否抵消全行 KV 和日志成本？ |
| E2 更新分布 | 集中在少量文件、均匀随机、Zipf 热点、跨文件稀疏更新 | B 的历史 Parquet 扫描与建索引次数，C 的位置查询及 DV 重写，A 的合并量 | 访问局部性如何改变三组成本？ |
| E3 周期内重复更新 | 固定 N，每个活跃 PK 平均写入 1、2、10、100 次 | 各阶段行数、排序开销、实际落盘字节 | 提前过滤相对缓冲区去重能多省多少？ |
| E4 事件类型 | 纯插入、混合更新、纯更新、纯删除、删除后重插 | 更新历史位置的比例、DV 字节、日志与 KV 写入量 | 更新比例多低时仍值得维护索引？ |
| E5 存量与缓存 | 固定行宽，存量约 10 GiB、100 GiB、1 TiB | 全部状态大小、SST 重建、缓存命中、Checkpoint I/O | 存量超过内存后，哪部分开销最先上升？ |
| E6 内存预算 | 固定并行度，改变整组可用内存 | 峰值内存、Spill、Flush、GC、读时合并内存 | 同样的内存上限下，谁需要更多磁盘 I/O？ |
| E7 批次大小 | 固定总事件量，改变每个活跃分区桶每轮的实际更新量 | 每桶 L0 文件和字节、元数据请求、合并量、索引批量写入成本 | 小批量是否导致历史数据反复归并？ |
| E8 读写比例 | 每百万次更新后执行 0、1、10 轮相同的 Paimon 批查询 | 版本合并、文件裁剪、数据及 DV 的扫描字节、CPU 秒 | A 节省的写入工作在多少次读后会被抵消？ |
| E9 长期维护 | 持续运行至少 24 小时，覆盖多轮合并、回收和检查点 | 空间趋势、失效行比例、重写量、索引搬迁和后台 CPU | 短期收益在相同空间预算下是否仍成立？ |
| E10 Arrow 批量入湖 | 对 E1 各档行宽配对运行 C1、C2。分别构造整批有效、连续保留、分散保留和整批淘汰。连续与分散两档保留相同行数 | 批写和回退行数、列拷贝字节、堆外内存、Tiering 及全链路 CPU | 避免宽行逐行转换能节省多少？分散过滤的拷贝何时抵消收益？ |

### 6.1 第一轮执行步骤

1. **先跑 A、B。** 两组直接写 Paimon，用第 2.4 节的四次变更和第 8 节的校验检查结果。C 需要完整原型。单独测得的索引或 Writer 数字只用于定位开销。
2. **准备存量。** 建议从 1,000 万个键开始。A、B、C 均使用 16 个 Paimon Bucket，C 同时使用 16 个 Fluss Bucket。单列初始导入、索引构建成本，并报告包含初始化的全程总量。
3. **控制行宽。** 固定 `id BIGINT`、`row_version BIGINT`，调整 `payload` 长度。第一组保持列数不变，第二组在相近行宽下改变列数。固定生成规则，补跑高压缩和低压缩载荷。
4. **统一负载。** 先用纯更新和相同目标键序列。预跑最宽行，选择三组都能持续处理的固定速率。用共同的事件窗口对齐写入及维护，记录实际提交边界。若某组持续积压，标注无法承载该负载，不用更少的完成量做比较。
5. **分离写入和读取。** 先测只写加维护，待相同输入前缀可读后，再对冻结快照执行相同的查询。E8 每轮包括全表聚合、主键范围过滤和非键谓词。对齐查询引擎、并行度和投影列，校验各组返回值。另做真实读写混跑验证资源竞争。
6. **重复采样。** 预热至少 5 个输入窗口，记录至少 30 个窗口。每组至少独立重复 3 次，轮换执行顺序，发布每次结果和中位数。采样覆盖多轮维护，测量期后继续统计追平与必要回收。
7. **验证原因。** 在相同目标文件大小之外，再尝试匹配每文件行数或文件分布。用真实的文件触达、重写字节和索引大小解释行宽实验中的变化。

## 7. 成本计算与结果展示

### 7.1 写入和维护成本

设 N 为固定输入窗口内业务事件总数。一次更新即使在内部转成 `-U`、`+U` 两条记录也只计一次。每个事件对最终状态的影响必须正确，包括被后续操作覆盖的事件。设 D 为统一输入编码下这些事件的逻辑字节，删除只计键和操作信息。失败重试产生的消耗计入分子。

| 指标 | 口径 |
|---|---|
| CPU 秒 / 百万事件 | 所有相关进程的 CPU 秒之和 × 10⁶ / N，单列各阶段 |
| 本地和远端 I/O / 百万事件 | 各自物理读、写字节分别 × 10⁶ / N。区分 Parquet、日志、KV、DV、索引和元数据 |
| 网络 / 百万事件 | 计入客户端发送、重分区、Fluss 副本同步和 Tiering 传输。统一从发送端统计 |
| 远端写入比 | 窗口内及追平阶段的远端物理写字节 / D，同时报告压缩率 |
| 数据文件重写比 | Compaction 输出数据文件字节 / 首次写出的数据文件字节。分母为零时报告绝对字节数 |
| 每个新增删除位置的 DV I/O | 将测量窗口内旧 DV 的读取字节和新 DV 的写入字节分别求和，各自除以窗口内实际新增的删除位置总数。按 `(bucket, fileName, rowPosition)` 去重，基准快照中已删除的位置不计入分母。分母为零时仅报绝对字节数 |
| 内存和空间 | 进程总内存峰值、内存占用时间积分，以及本地和远端的活动状态、保留历史、日志副本与缓存占用 |
| 请求和费用 | GET、PUT、LIST、DELETE 次数和存储时长。若换算费用，给出机器、存储、请求及流量的计价口径 |

主表显示每组总量，副表拆分湖端与 Fluss 端。每个请求只归入一个用途，共享读写单列。线程 CPU 是进程总量的拆分。若按整机计费，避免再次以 CPU 秒和内存用量计入相同费用。没有统一单价时，各维度独立报告。

### 7.2 如何判定引入 Fluss 是否划算

对每个可累加的指标分别计算。以 CPU 秒为例，每百万次更新的写入与维护成本记为 `W`，相同快照规模与缓存条件下执行一轮固定批查询的成本记为 `Q`，每百万次更新后执行 `r` 轮查询。

1. 在只写实验中，`r = 0`，分别报告 `W_C − W_A`、`W_C − W_B`。负数表示 C 的该项成本较低。
2. 对分阶段测量，若每轮读成本稳定，则 `T_i(r) = W_i + r × Q_i`。对任一基线 `X ∈ {A, B}`，相减得到 `T_C(r) − T_X(r) = (W_C − W_X) + r × (Q_C − Q_X)`。
3. 若 `W_C > W_X` 且 `Q_C < Q_X`，要使差值小于零，移项得到 `r × (Q_X − Q_C) > W_C − W_X`。由于 `Q_X − Q_C > 0`，可得 `r > (W_C − W_X) / (Q_X − Q_C)`。只在实测范围内讨论这个阈值。
4. 若 C 的写、读成本都不低于 X，两项差值均非负。对任意 `r ≥ 0`，其总差值也非负。其他情况直接按每档测量比较。若读写并发或缓存变化使单轮成本不稳定，以混跑的总量为准。

这套计算只适用于可累加的同单位指标。内存峰值和容量需求直接比较实测值。CPU 更低且存储更高时，分别给出差值，不合并成没有计价依据的百分比。

### 7.3 建议论文图表

1. **行宽与端到端成本。** 主图对比 A、B、C1 的 CPU、远端读写和本地 I/O。附图对比 C1、C2 在不同有效行分布下的 Tiering CPU 与全链路 CPU，标出实际批写比例。
2. **每百万次更新的工作量。** 展示排序、Lookup、数据重写、日志复制、KV、位置索引、DV 和后台维护。保留未归因部分。
3. **更新分布与缓存。** 对照 B 的文件级索引重建、C 的 RocksDB 读取与 DV 索引重写，标出 A 的同负载成本。
4. **固定读写比例的成本。** 以批查询次数为横轴，标出两组对比各自的交叉区间。未交叉的区间直接保留。
5. **长稳时间线。** 对齐 CPU、存储占用和重写量，标注合并、回收和检查点。

### 7.4 Paimon Compaction 的节省能否覆盖 Fluss 本地 SSD

**接受额外磁盘的条件是全链路净成本下降，同时单节点容量和恢复余量满足要求。** 将同一存量、同一更新量、同一查询负载下的成本换算到同一计费周期。分别对 A 和 B 计算，避免以开销较高的一组代替另一组。

1. 对基线 `X`，记其全链路月费用为 `C_X`。方案 C 的月费用按互斥范围拆成湖端 `L`、Fluss 及接入链路非本地盘费用 `F`、Fluss 新增本地盘费用 `S`。C 的全部费用为 `L + F + S`。
2. 要求 C 比 X 更省，即 `L + F + S < C_X`。两侧扣除 `L + F`，得到 `S < C_X − L − F`。右边就是可用于覆盖新增本地盘的月度预算上限。若上限小于等于零，仅降低磁盘单价无法取得正收益。
3. 若 SSD 按容量线性计费，单价为 `p > 0`，配置容量为 `D`，则 `S = p × D`。代入并同除以正数 `p`，得到 `D < (C_X − L − F) / p`。若按整机采购且磁盘包含在机价中，直接比较满足容量和性能要求的整机方案，不能再次加算同一块 SSD。

**示例，仅用于演示口径。** 假设直接写 Paimon 每月花费 100 个成本单位，C 的湖端花费 55，Fluss 除本地盘外花费 30，则新增盘的预算上限为 `100 − 55 − 30 = 15`。若盘花费 12，C 合计 97，净省 3。若盘花费 18，C 合计 103，反而多花 3。CPU 秒、读写字节和磁盘容量必须先按实际计费方式折算。预付费集群节省的 CPU 若无法缩容，单列为释放的容量。

优先绘制**存量与月更新量的成本分界图**。固定存量时逐步增大每月更新量，固定月更新量时再增大存量。每档分开记录列数、每个活跃 Bucket 的实际批量和文件重写量。同样的作业总吞吐分散到更多 Bucket 后，单桶批量可能更小。对无分桶的 Append Table 则记录实际文件分布。

### 7.5 净节省需要多大的月更新量

固定存量、查询负载和单桶批量，在无需扩容且单位更新成本相对稳定的区间内，可以估计盈亏平衡点。对任一直接写 Paimon 的基线 `X`（A 或 B），将月费用分成固定费用 `f_X` 和每 TiB 更新的可变费用 `v_X`。方案 C 对应 `f_C` 和 `v_C`，其中 `f_C` 包含常驻服务和配置的本地盘，`v_C` 包含随更新量变化的日志、复制、索引及湖端维护开销。每笔费用只归入一项。

1. 设月更新量为 `U` TiB。两组月费用分别为 `f_X + U × v_X` 和 `f_C + U × v_C`。
2. 从基线费用中减去 C 的费用，得到月净节省 `U × (v_X − v_C) − (f_C − f_X)`。
3. 若 C 的固定费用更高，且 `v_X > v_C`，要求月净节省为正。先移项，再除以正数 `v_X − v_C`，得到 `U > (f_C − f_X) / (v_X − v_C)`。
4. 若 `f_C ≥ f_X` 且 `v_C ≥ v_X`，则对任意 `U ≥ 0`，月净节省均不大于零。此时增加更新量无法覆盖新增固定费用。

分别计算 C 对 A 和 C 对 B 的净节省。只有两项同时为正，才说明 C 在该负载下比两个直接写入方案都省。若更新量增加同时改变了单桶批量、缓存命中率或节点数，应逐档使用真实费用，不能用一条直线外推。

## 8. 正确性检查

用独立程序逐键重放输入，生成每个检查点的参考状态。固定输入前缀，等待对应变更全部提交并可由 Paimon 原生批读读取。逐键校验最新值和可见行数。大规模实验可先按业务键分组比较行数与内容摘要，再对差异做逐键核对。

| 范围 | 用例 | 预期 |
|---|---|---|
| A、B、C | 连续更新、跨批更新、纯删除、删除重插、空批次 | 每个存活键恰好一行，删除键不可见。读保留的旧快照仍得到当时的状态 |
| A、B、C | 合并文件后继续更新同一批旧键 | 与参考状态一致。读取不能漏行或暴露旧版本 |
| A、B、C | 提交前后失败、恢复并重放 | 比较同一事件前缀，不能因丢失写入或少做维护得到较低开销。恢复产生的额外成本单列 |
| B、C | 同一文件多次生成 DV、多个文件共享 DV 索引 | 新旧删除位均保留，未修改文件的位图不丢失 |
| C | 只有删除没有新增行、Writer 滚动、合并后再次更新 | 删除正常提交，索引中的每个存活键都指向对应的实际物理行 |
| C | 湖提交后但 Fluss 注册前失败、切主、丢失本地位置索引 | 重试后快照、可读进度与位置索引匹配，继续更新旧键仍能正确删除旧版本 |
| C1、C2 | 批次跨越入湖区间边界，混合 `+I/-U/+U/-D`，有效行不连续、整批无输出或发生文件滚动 | 同一日志区间的有效 offset 和索引删除记录一致。按各自索引回读文件能找到正确版本。无输出也推进消费进度 |

## 9. 如何解读结果

- **C 仅在湖端更省。** 若加上 Fluss 后总成本回升，结论限于 Paimon 侧减少了多少工作。不能据此建议只需 Paimon 的用户增加一套 Fluss 集群。
- **C 低于 B，但高于 A。** 说明在该工作负载下，相比 Paimon 原生 DV 路径有优势。若用户接受读时合并，仍需用 E8 的真实读写比例比较 A 和 C。
- **C 在宽行上优势扩大。** 先看 C1 与 A、B 的排序、重写、日志和 KV 成本，再用 E10 看 C2 额外省下的转换开销。如果只有 C2 占优，应说明结论依赖批写比例和过滤分布，不能把全部收益归给 DV 或减少 Compaction。
- **C 只在稀疏随机更新或冷缓存下获益。** 记录 B 的文件重建率，并报告启用远端 SST 或调整缓存后的结果。
- **C 的长期成本逆转。** 核查 DV 索引文件重写、无效数据回收、搬迁行重新定位及检查点。短期趋势与长期结果都保留。

### 9.1 VLDB 论文的研究问题与证据

> Should primary key maintenance be decoupled from columnar data storage in lakehouses?

哪些负载值得将主键状态维护与列式湖文件整理分开？论文可以围绕以下三项候选贡献组织，分别提供机制、正确性与成本证据。

| 候选贡献 | 要说明的机制 | 需要的证据 |
|---|---|---|
| 架构 | Fluss 维护主键状态，Paimon Append Table 保留列式数据并应用 DV，湖端无需维护主键 LSM | 通过原生 Paimon 批读校验相同结果，比较三组的全链路总拥有成本（TCO） |
| 算法 | 用版本偏移、Log DV 和快照对应的 Position Index 区分被覆盖的日志行和湖行，再将 Lake DV 合入湖快照 | 同键反复更新、删除重插、文件搬迁、重试与切主后，每个存活键仍恰好可见一次 |
| 系统实现 | 本地 RocksDB 归并与湖文件回收独立调度，文件重写时同步更新行位置 | 分解单位归并 CPU 与历史数据重写量，验证节省在长稳、相近空间预算和相同查询负载下仍存在 |

最有说服力的结果是，即使业务原先没有 Fluss，C 在一类有代表性的宽表 CDC 负载下仍比 A、B 的总费用低。若 C 只在部分区间占优，应报告列数、每桶增量、存量与月更新量对应的分界。若只有湖端变便宜，就将结论限定在文件维护机制上。

## 10. 复现清单

- [ ] 三组的执行引擎、Paimon 版本、客户端、资源预算和集群拓扑。C 另记录 Fluss 版本、副本与保留配置。
- [ ] 完整 DDL、生效配置、文件布局、压缩、缓存、合并和清理策略。
- [ ] E10 的 Tiering JAR、Paimon 依赖和 JNI 库版本，Native 写入开关、实际 Writer 类、Arrow 批次大小、有效行分布及回退统计。
- [ ] 初始数据、事件生成参数、随机种子、每个输入窗口的事件边界与校验结果。
- [ ] 每组处理的事件数、快照、文件变化、重试和账单明细。C 额外记录 Bucket 进度和索引增量。
- [ ] 预热、测量、追平与回收阶段的原始监控数据，各次运行结果、异常及绘图脚本。

### 源码版本

除单独标注的 PR #5830 检查点实现外，Fluss 源码链接固定到 [upstream/main 的 fca47be09][f-rev]。Paimon 参考 [release-2.1.0][p-rev]。历史模型使用另一组版本，详见[模型说明](compaction-model.md)。运行实验时单独记录实际提交和依赖版本。

[f-offset-split]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-server/src/main/java/org/apache/fluss/server/kv/deletionvectors/PendingDeletes.java#L103-L118
[f-delete-row]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-server/src/main/java/org/apache/fluss/server/kv/KvWriteProcessor.java#L617-L628
[f-arrow-log]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-common/src/main/java/org/apache/fluss/record/MemoryLogRecordsArrowBuilder.java#L192-L261
[f-arrow-scan]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-client/src/main/java/org/apache/fluss/client/table/scanner/log/LogScannerImpl.java#L217-L229
[f-arrow-gate]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-flink/fluss-flink-common/src/main/java/org/apache/fluss/flink/tiering/source/TieringSplitReader.java#L570-L583
[f-arrow-dv]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-flink/fluss-flink-common/src/main/java/org/apache/fluss/flink/tiering/source/TieringSplitReader.java#L302-L329
[f-arrow-append]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/append/AppendOnlyArrowBatchHelper.java#L121-L160
[p-parquet-row]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-format/src/main/java/org/apache/paimon/format/parquet/writer/ParquetBulkWriter.java#L33-L54
[p-bundle]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/io/SingleFileWriter.java#L144-L159
[p-arrow-writer]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-arrow/src/main/java/org/apache/paimon/arrow/writer/ArrowBundleWriter.java#L66-L112

[p-universal]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/UniversalCompaction.java#L66-L107
[p-interval]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/IntervalPartition.java#L67-L124
[p-rewrite]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactRewriter.java#L78-L115
[f-architecture]: https://fluss.apache.org/docs/concepts/architecture/
[f-compression]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-common/src/main/java/org/apache/fluss/config/ConfigOptions.java#L3071-L3090
[f-version-write]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-server/src/main/java/org/apache/fluss/server/kv/KvWriteProcessor.java#L567-L588
[f-version]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-server/src/main/java/org/apache/fluss/server/kv/KvStateAccessor.java#L98-L116
[f-get]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-server/src/main/java/org/apache/fluss/server/kv/KvStateAccessor.java#L203-L212
[p-mow]: https://paimon.apache.org/docs/2.1/primary-key-table/table-mode/
[p-append]: https://paimon.apache.org/docs/2.1/append-table/row-level-operations/
[p-stream]: https://paimon.apache.org/docs/2.1/append-table/streaming/
[f-convert]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/utils/PaimonConversions.java#L515-L539
[f-writer]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-lake/fluss-lake-paimon/src/main/java/org/apache/fluss/lake/paimon/tiering/PaimonLakeWriter.java#L80-L104
[f-filter]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-flink/fluss-flink-common/src/main/java/org/apache/fluss/flink/tiering/source/DeletionVectorSplitHandler.java#L173-L194
[f-index]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-server/src/main/java/org/apache/fluss/server/kv/deletionvectors/PositionIndex.java#L84-L107
[f-ice]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-lake/fluss-lake-iceberg-common/src/main/java/org/apache/fluss/lake/iceberg/tiering/writer/DeletionVectorTaskWriter.java#L161-L210
[f-buffer]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-common/src/main/java/org/apache/fluss/lake/deletionvectors/index/PositionIndexBuffer.java#L54-L142
[f-manager]: https://github.com/apache/fluss/blob/fca47be09f16a1477f16c0b60e78561c1c46304c/fluss-server/src/main/java/org/apache/fluss/server/kv/deletionvectors/DeletionVectorManager.java#L191-L225
[f-cp]: https://github.com/apache/fluss/blob/c15cc1105f5d0798039e433b5a84835293ac0cab/fluss-server/src/main/java/org/apache/fluss/server/kv/deletionvectors/PositionIndex.java#L213-L257
[p-cache]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/LookupLevels.java#L185-L213
[p-build]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/LookupLevels.java#L308-L418
[p-projection]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactManagerFactory.java#L348-L363
[p-sort]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/SortBufferWriteBuffer.java#L124-L183
[p-flush]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/MergeTreeWriter.java#L227-L259
[p-upgrade]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/LookupMergeTreeCompactRewriter.java#L138-L173
[p-iterate]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/ChangelogMergeTreeRewriter.java#L125-L225
[p-compact]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/MergeTreeCompactTask.java#L85-L164
[p-dv-load]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/deletionvectors/BucketedDvMaintainer.java#L164-L171
[p-maintain]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/deletionvectors/BucketedDvMaintainer.java#L61-L121
[p-dv-factory]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/AppendOnlyFileStore.java#L96-L129
[p-spark]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-spark/paimon-spark-common/src/main/scala/org/apache/paimon/spark/write/PaimonDeltaWriteBase.scala#L175-L224
[p-inc]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/io/DataIncrement.java#L29-L56
[p-commit]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L339-L399
[p-append-compact]: https://github.com/apache/paimon/blob/release-2.1.0/paimon-core/src/main/java/org/apache/paimon/append/AppendCompactTask.java#L69-L121
[f-rev]: https://github.com/apache/fluss/commit/fca47be09f16a1477f16c0b60e78561c1c46304c
[p-rev]: https://github.com/apache/paimon/tree/release-2.1.0
