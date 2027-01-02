<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Flink to Paimon with and without Fluss

This research prototype compares the CPU cost of making the same full-row order changes visible in Paimon snapshots. Both paths replay a precomputed input through [the same Flink Source](src/FlinkInput.java). No external CDC service or business transformations run during measurement.

- **B** runs a Flink job with a Paimon primary-key sink and deletion vectors. It waits for a COMPACT snapshot covering each input batch, with `commit.force-compact=true`.
- **C** runs a Flink job with a Fluss Sink, a local Fluss cluster with three replicas, and a separate Flink Tiering JVM. Tiering writes a bucketed Paimon append table with deletion vectors. The driver checks the completed upstream checkpoint, Fluss log end offset, readable lake snapshot and installed position index before admitting the next batch.

## Inspect the published measurements

| Workload | B CPU (s) | C CPU including Fluss and Tiering (s) | CPU saved | Final full scan B / C (MiB) | Final full scan B / C (s) |
|---|---:|---:|---:|---:|---:|
| Uniform updates | 280.72 | 139.18 | 50.4% | 968 / 804 | 7.44 / 6.75 |
| Order lifecycle | 214.96 | 118.31 | 45.0% | 818 / 843 | 7.57 / 7.35 |

Across the two runs, measured write CPU fell from 495.68 to 257.49 seconds (48.1%). Each workload ran once per path. These measurements apply to the sustained update phase of the specified prototype. They do not establish the cost of the upstream CDC pipeline.

Run from a Git checkout with Python 3.9 or later. The archived numbers need no Maven build or native libraries.

```sh
git clone --single-branch --branch benchmark/paimon-append-dv-offset-only https://github.com/luoyuxia/fluss.git
cd fluss/design-doc/benchmark/paimon-append-dv/flink-orders
python3 -B report.py
```

[Uniform updates](data/mixed) and [order lifecycle](data/mixed-moving) each include the input hash, schema, per-batch CPU and file traffic, scan samples and reference digests. `rounds.csv` records process CPU seconds and wall timestamps. `batches.csv` records Parquet traffic in MiB, live and deleted row counts, and file counts. The scan CSVs give actual bytes, timings, snapshot ID and a hash of the live data. Two negative pass numbers denote warmup, followed by five measured scans.

## Reproduce a run

The measured environment used an Apple M4 Pro, 24 GiB RAM, macOS 15.1.1, JDK 11.0.26, Flink 1.20, Paimon 2.1.0 and a local filesystem. Use an unmodified checkout and a fresh scratch path with at least 30 GiB of space, without spaces, commas or colons. Allow Maven to resolve the project dependencies or add `--offline` with a warm cache. Each invocation creates new tables on local ephemeral services.

Both paths used the same Java Parquet reader for compaction and the same native writer. The native run requires access to `org.apache.paimon:paimon-ali-format-jdk11:2-ali-6.3` and compatible shared libraries, including Thrift 0.21.0 and LZ4 on macOS arm64. This repository does not redistribute that plugin. The script checks the jar against its measured SHA-256 before use. On macOS set `PAIMON_NATIVE_LIBS` to a colon-separated list of directories containing the corresponding dynamic libraries.

```sh
export JAVA_HOME="$(/usr/libexec/java_home -v 11)"
export PAIMON_NATIVE_JAR=/path/to/paimon-ali-format-jdk11-2-ali-6.3.jar
export PAIMON_NATIVE_LIBS=/path/to/thrift/lib:/path/to/lz4/lib
python3 -B -u run.py all --writer native --work-dir /tmp/fluss-orders
```

Without the native plugin, use the separate Java writer control. Its timings are not comparable to the native results.

```sh
python3 -B -u run.py mixed --writer java --work-dir /tmp/fluss-orders-java
```

Use `mixed` or `mixed-moving` instead of `all` for one workload. A successful run prints `PASSED` and its result directory. Pass that directory to `python3 -B report.py` to summarize it. The runner removes only its generated input and temporary warehouses after successful checks. Use `--keep-tables` to retain them and allocate additional space.

## What the experiment measures

1. Load 819,200 orders in 20 batches into one bucket. Warm up for 24 more batches. Measure the next 384 batches of 1,024 changes. Uniform batches update distinct keys. Lifecycle batches insert 256 orders and update 768. Both workloads report a complete row with 106 BIGINT, 102 DECIMAL and 48 STRING fields. The generators simulate rolling business metrics. The run does not exercise physical deletes or UPDATE_BEFORE.
2. Both inputs have parallelism one and one-second Flink checkpoint intervals. The driver targets one batch a second and waits for the previous snapshot to be readable. If a batch takes longer, later batches can start late. This experiment measures a paced, serialized workload. It does not determine saturated throughput.
3. Sum `cpu_s` over windows 44–427 for B. For C, sum `cpu_s` for the upstream job and Fluss servers sharing a JVM plus `tier_s` for the Tiering JVM. CPU saving is `1 - C / B`. Exclude setup, data generation, warmup, final validation and scans. Elapsed time includes pacing. Parquet write amplification is total Parquet output divided by initial output. Read amplification is compaction plus lookup reads divided by initial output. Both exclude replication, WAL and indexes.
4. Scan snapshots after 192 and 384 measured batches with full projection and key-plus-version projection. Validate row counts, key uniqueness, per-file DV cardinality and content digests. Scan time includes decoding and materialization but excludes digest calculation. File-stream bytes may be served by the filesystem cache.
5. Both paths use ZSTD and 16 MiB target files with 4 MiB Parquet blocks. C uses Arrow WAL and a 64 MiB compaction input budget. Its bucket reclamation starts at 20% deleted rows with a 15% target. Individual files at 50% can be reclaimed early. C holds only pending log positions and deletion status in the transient KV map. The prototype fixes the leader and skips ordinary KV snapshots and position-index checkpoints. It does not measure recovery, cross-host traffic, or object storage.

## How the measurement code relates to the prototype

The branch contains the development version of the prototype. The measured harness was compiled in two steps. To preserve that exact build without checking in binaries, [snapshot.py](snapshot.py) copies the relevant checkout files into scratch space and applies [the build differences](baseline.patch) there. Maven prepares the test classpath. The runner then prepares [the measured runtime classes and instrumentation](probes.patch) on top of the files listed in [overlay-files.txt](overlay-files.txt). This includes the per-batch gate for Tiering and byte counters. It checks the contents of both source sets against [the recorded digests](inputs.sha256). No patches are applied to the checkout. The two copies of the Flink Source must have identical bytecode before a trial starts.

See the [Paimon driver](src/bf/Pilot.java), [Fluss driver](src/cn/Pilot.java), [Tiering process](src/cn/TierChild.java), [input generators](profiles) and [consistency checks](analysis/check.py).
