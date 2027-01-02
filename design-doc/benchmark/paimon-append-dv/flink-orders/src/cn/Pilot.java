// SPDX-License-Identifier: Apache-2.0
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.paimon.testutils.FlinkPaimonTieringTestBase;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.server.replica.Replica;
import org.apache.fluss.server.testutils.FlussClusterExtension;
import org.apache.fluss.types.DataTypes;

import com.sun.management.OperatingSystemMXBean;
import org.apache.flink.core.execution.JobClient;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.CloseableIterator;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.PrintWriter;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.BitSet;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.apache.fluss.lake.paimon.utils.PaimonConversions.toPaimon;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;

/** Runs one path per process using the same Paimon dependencies as the tiering module. */
final class Pilot extends FlinkPaimonTieringTestBase {
    private static final OperatingSystemMXBean OS =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private static final int BUCKETS = 1;
    private static final TablePath PATH = TablePath.of("fluss", "pilot");
    private static final int ROW_BYTES = Input.ROW_BYTES;
    private final Map<TableBucket, Replica> leaders = new LinkedHashMap<>();
    private FlussClusterExtension cluster;
    private FileStoreTable lake;
    private Table table;
    private JobClient upstream;
    private long expectedEnd;
    private TierChild.Meter tier;
    private StreamTableWrite direct;
    private StreamTableCommit commit;
    private org.apache.paimon.disk.IOManager io;
    private static final boolean OFFSET = Boolean.parseBoolean(System.getProperty("offset"));
    private static final long PERIOD = TimeUnit.MILLISECONDS.toNanos(1000);

    private long snapshot;
    private long scheduled, started, sendEnd, sendCpu, ackCpu, preTierCpu, tierRelease, tierReleaseCpu, readyTime,readyCpu;
    private static void waitFor(long target) {
        long ns;
        while ((ns=target-System.nanoTime()) > 0) LockSupport.parkNanos(ns);
    }
    private int keys;
    private final int binary = Integer.getInteger("binary", 0);
    private final int columns = Input.FIELDS;

    @Override
    protected FlussClusterExtension getFlussClusterExtension() {
        return cluster;
    }

    /** Use a separate directory per launch, with input one level above. */
    public static void main(String[] args) {
        try {
            new Pilot().run(args[0], Boolean.getBoolean("smoke"));
        } catch (Throwable e) {
            e.printStackTrace();
            System.exit(1);
        }
        System.exit(0);
    }

    private static String name(int i) {
        return Input.name(i);
    }

    private void setup(String mode) throws Exception {
        if (!"C".equals(mode) || BUCKETS != 1) throw new IllegalArgumentException();
        Configuration config = initConfig();
        config.set(ConfigOptions.KV_SNAPSHOT_INTERVAL, Duration.ofSeconds(120));
        System.out.println("WAREHOUSE " + warehousePath);
        Map<String, String> options = new LinkedHashMap<>();
        options.put("file.format", "parquet");
        options.put("file.compression", "zstd");
        options.put("parquet.block.size", "4194304");
        options.put("file.block-size","4 mb");
        if ("off".equals(System.getProperty("dict"))) options.put("parquet.enable.dictionary","false");
        options.put("target-file-size", "16 mb");
        if (Boolean.parseBoolean(System.getProperty("nativeParquet","true"))) {
            options.put("parquet.use-native", "true");
            options.put("parquet.use-native.read", "false");
        }
        if (mode.equals("C")) {
            cluster = FlussClusterExtension.builder().setNumOfTabletServers(3)
                    .setClusterConf(config).build();
            cluster.start();
            Configuration client = cluster.getClientConfig();
            client.removeConfig(ConfigOptions.CLIENT_WRITER_BATCH_SIZE);
            client.set(ConfigOptions.CLIENT_WRITER_DYNAMIC_BATCH_SIZE_ENABLED, false);
            client.removeConfig(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE);
            client.removeConfig(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE);
            beforeAll(client);
            System.out.println("WRITER batch=" + clientConf.get(ConfigOptions.CLIENT_WRITER_BATCH_SIZE)
                    + " buffer=" + clientConf.get(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE)
                    + " page=" + clientConf.get(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE)
                    + " fsWrite=" + config.get(ConfigOptions.REMOTE_FS_WRITE_BUFFER_SIZE));
            beforeEach();

            Schema.Builder schema = Schema.newBuilder();
            for (int i = 0; i < columns; i++) {
                schema.column(name(i), i >= Input.STRINGS ? DataTypes.STRING().copy(false)
                        : Input.decimal(i) ? DataTypes.DECIMAL(18,2).copy(false)
                        : DataTypes.BIGINT().copy(false));
            }
            TableDescriptor.Builder builder = TableDescriptor.builder()
                    .schema(schema.primaryKey("id").build()).distributedBy(BUCKETS, "id")
                    .property(ConfigOptions.TABLE_REPLICATION_FACTOR, 3)
                    .customProperty("benchmark.paimon.bucket-compaction", "true")
                    .customProperty("benchmark.paimon.offset-only", Boolean.toString(OFFSET))
                    .customProperty("benchmark.paimon.client-arrow",System.getProperty("uplink","false"))
                    .property(ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_TYPE,org.apache.fluss.compression.ArrowCompressionType.valueOf(System.getProperty("wal.codec")))
                    .property(ConfigOptions.TABLE_LOG_FORMAT, org.apache.fluss.metadata.LogFormat.valueOf(System.getProperty("format")))
                    .property(ConfigOptions.TABLE_CHANGELOG_IMAGE, org.apache.fluss.metadata.ChangelogImage.valueOf(System.getProperty("image")))
                    .property(ConfigOptions.TABLE_DATALAKE_ENABLED, true)
                    .property(ConfigOptions.TABLE_DATALAKE_DELETION_VECTORS_ENABLED, true)
                    .property(ConfigOptions.TABLE_DATALAKE_FRESHNESS, Duration.ofMillis(50))
                    .property(ConfigOptions.TABLE_DATALAKE_AUTO_COMPACTION,
                            Boolean.parseBoolean(System.getProperty("autoCompact", "true")))
                    .customProperty("paimon.compaction.min.file-num", System.getProperty("minFiles", "5"));
            options.forEach((key, value) -> builder.customProperty("paimon." + key, value));
            long tableId = createTable(PATH, builder.build());
            cluster.waitUntilTableReady(tableId);
            for (int i = 0; i < BUCKETS; i++) {
                TableBucket bucket = new TableBucket(tableId, i);
                cluster.waitUntilAllReplicaReady(bucket);
                leaders.put(bucket, getLeaderReplica(bucket));
                Replica r = leaders.get(bucket);
                if (!r.getLogTablet().getLogFormat().name().equals(System.getProperty("format"))) throw new IllegalStateException("Wrong log format");
                if (r.getKvTablet().isOffsetOnly()!=OFFSET || (r.getKvSnapshotManager()==null)!=OFFSET) throw new IllegalStateException("Not offset mode");
            }
            table = conn.getTable(PATH);

            lake = (FileStoreTable) paimonCatalog.getTable(toPaimon(PATH));
        } else {
            paimonCatalog = getPaimonCatalog();
            Identifier id = toPaimon(PATH);
            paimonCatalog.createDatabase(PATH.getDatabaseName(), true);
            org.apache.paimon.schema.Schema.Builder schema = org.apache.paimon.schema.Schema.newBuilder();
            for (int i = 0; i < columns; i++) {
                schema.column(name(i), i >= Input.STRINGS ? org.apache.paimon.types.DataTypes.STRING().notNull()
                        : Input.decimal(i) ? org.apache.paimon.types.DataTypes.DECIMAL(18,2).notNull()
                        : org.apache.paimon.types.DataTypes.BIGINT().notNull());
            }
            options.forEach(schema::option);
            schema.primaryKey("id").option("bucket", "1").option("bucket-key", "id")
                    .option("merge-engine", "deduplicate").option("changelog-producer", "none")
                    .option("write-only", "false")
                    .option("deletion-vectors.enabled", Boolean.toString(mode.equals("B")));
            paimonCatalog.createTable(id, schema.build(), false);
            lake = (FileStoreTable) paimonCatalog.getTable(id);
            StreamWriteBuilder stream = lake.newStreamWriteBuilder();
            direct = stream.newWrite();
            io = org.apache.paimon.disk.IOManager.create(System.getProperty("java.io.tmpdir"));
            direct.withIOManager(io);
            commit = stream.newCommit();
        }
        System.out.println("OPTIONS " + lake.options() + " fileIO=" + lake.fileIO().getClass());
        if (lake.coreOptions().deletionVectorsEnabled() == mode.equals("A")
                || lake.primaryKeys().isEmpty() != mode.equals("C")
                || lake.coreOptions().bucket() != BUCKETS) {
            throw new IllegalStateException("Wrong table configuration");
        }
    }

    private long submit(ByteBuffer[] input, int count, int window) throws Exception {
        if (upstream == null) {
            upstream = FlinkInput.start(null, clientConf, PATH);
        }
        long sent = sendEnd = FlinkInput.send(input, upstream);
        ackCpu=OS.getProcessCpuTime();
        expectedEnd += count;
        {
            Map<TableBucket, Long> targets = new LinkedHashMap<>();
            for (Map.Entry<TableBucket, Replica> e : leaders.entrySet()) {
                long last = e.getValue().getLogTablet().localLogEndOffset();
                if (last != expectedEnd) {
                    throw new IllegalStateException("Checkpoint offset " + last + " expected " + expectedEnd);
                }
                targets.put(e.getKey(), last);
            }
            if (tier == null) {
                tier = new TierChild.Meter(clientConf, warehousePath);
            }

            tierRelease=System.nanoTime();
            preTierCpu=OS.getProcessCpuTime();
            tierReleaseCpu=tier.cpu(-10);
            long deadline = sent + TimeUnit.SECONDS.toNanos(240);
            while (true) {
                boolean ready = true;
                for (Map.Entry<TableBucket, Replica> entry : leaders.entrySet()) {
                    if (entry.getValue().getLakeLogEndOffset() < targets.get(entry.getKey())) {
                        ready = false;
                        break;
                    }
                }
                if (ready) {
                    LakeSnapshot readable = admin.getReadableLakeSnapshot(PATH).get(15, TimeUnit.SECONDS);
                    if (readable.getTableBucketsOffset().equals(targets)) {
                        snapshot = readable.getSnapshotId();
                        Replica leader=leaders.values().iterator().next();
                        if (!OFFSET || (leader.getKvTablet().pendingVersionCount()==0 &&
                            leader.getLogTablet().getMinRetainOffset()==leader.getLogTablet().localLogEndOffset())) break;
                    }
                }
                if (System.nanoTime() > deadline) {
                    throw new IllegalStateException("Tiering stalled " + "see tier/log " + targets);
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
            }
        }
        return sent;
    }

    private void run(String mode, boolean smoke) throws Exception {
        keys = smoke ? 32768 : Input.KEYS;
        int rounds = smoke ? 6 : Input.WARM + Input.ROUNDS;
        ByteBuffer[][] batches = new ByteBuffer[rounds + 1][];
        try (java.io.DataInputStream data = new java.io.DataInputStream(
                System.in)) {
            for (int i = 0; i <= rounds; i++) {
                int parts = i == 0 ? 2 : 1;
                batches[i] = new ByteBuffer[parts];
                for (int j = 0; j < parts; j++) {
                    byte[] block = new byte[ROW_BYTES * (Input.count(i) / parts)];
                    data.readFully(block);
                    batches[i][j] = ByteBuffer.wrap(block);
                }
            }
            if (data.read() != -1) {
                throw new IllegalStateException("Unexpected extra input");
            }
        }
        java.security.MessageDigest hash = java.security.MessageDigest.getInstance("SHA-256");
        for (ByteBuffer[] batch : batches) {
            for (ByteBuffer part : batch) { hash.update(part.duplicate()); }
        }
        String inputHash = String.format("%064x",new java.math.BigInteger(1,hash.digest()));
        System.out.println("INPUT " + inputHash);
        if (!inputHash.equals(System.getProperty("inputHash"))) {throw new IllegalStateException("Input mismatch");}
        setup(mode);
        Replica leader=leaders.values().iterator().next();
        try (PrintWriter stats = new PrintWriter("rocks.log","UTF-8")) {

        long epoch=0;
        try (PrintWriter out = new PrintWriter("rounds.csv", "UTF-8")) {
            out.println("window,start_ms,end_ms,events,cpu_s,wall_s,send_s,snapshot,new_snapshots,tier_s,ack_cpu_s,pre_tier_cpu_s,tier_pre_s,release_ms,ready_ms,start_drift_ms,overrun_ms,ready_cpu_s,versions,min_retain_offset,log_end_offset,kv_snapshot_id");
            for (int window=0;window<=rounds;window++) {
                ByteBuffer[] input=batches[window];
                batches[window]=null;
                int count=Input.count(window);
                long previous=snapshot;
                if (window==Input.BASE) epoch=System.nanoTime();
                if (window>=Input.BASE) {
                    scheduled=epoch+(window-Input.BASE)*PERIOD;
                    waitFor(scheduled);
                } else scheduled=System.nanoTime();
                started=System.nanoTime();
                LakeIO.window=window;
                long startMs=System.currentTimeMillis();
                long startCpu=OS.getProcessCpuTime();
                long tierStart=tier==null ? 0 : tier.cpu(window);
                long writeStart=System.nanoTime();
                sendCpu=OS.getProcessCpuTime();
                long clientStart=Meters.now();
                submit(input,count,window);
                Meters.end("pilotUntilReady", clientStart);
                readyTime=System.nanoTime();
                readyCpu=OS.getProcessCpuTime();
                if (snapshot!=previous+1) throw new IllegalStateException("Expected 1 snapshot per batch, got "+(snapshot-previous));
                if(window>=Input.BASE) waitFor(scheduled+PERIOD);
                long childCpu=tier.cpu(window);
                long endCpu=OS.getProcessCpuTime();
                long end=System.nanoTime();
                long kvId=OFFSET?-1:leader.getKvSnapshotManager().currentSnapshotId();
                if (window==3 || window==24 || window==rounds || (window>=25 && (window-24)%16==0)) {
                    stats.println("WINDOW "+window+" KV_SNAPSHOT "+kvId+" RETAIN "+leader.getLogTablet().getMinRetainOffset());
                    stats.println(leader.getKvTablet().getRocksDBKv().getDb().getProperty("rocksdb.cfstats"));
                    stats.flush();
                }
                String record=window+","+startMs+","+System.currentTimeMillis()+","+count+","+
                        (endCpu-startCpu)/1e9+","+(end-started)/1e9+","+(sendEnd-writeStart)/1e9+","+
                        snapshot+","+(snapshot-previous)+","+(childCpu-tierStart)/1e9+","+(ackCpu-sendCpu)/1e9+","+
                        (preTierCpu-startCpu)/1e9+","+(tierReleaseCpu-tierStart)/1e9+","+(tierRelease-scheduled)/1e6+","+
                        (readyTime-scheduled)/1e6+","+(started-scheduled)/1e6+","+Math.max(0L,readyTime-scheduled-PERIOD)/1e6+","+
                        (readyCpu-startCpu)/1e9+","+(OFFSET?leader.getKvTablet().pendingVersionCount():-1)+","+
                        leader.getLogTablet().getMinRetainOffset()+","+leader.getLogTablet().localLogEndOffset()+","+kvId;
                out.println(record);
                out.flush();
                System.out.println("ROUND "+record);
            }
        }
        }
        upstream.cancel().get(60, TimeUnit.SECONDS);
        LakeIO.window = -1;
        if (tier != null) {
            tier.cpu(-1);
        }
        long cpu = OS.getProcessCpuTime();
        TimeUnit.SECONDS.sleep(1);
        System.out.println("TAIL_CPU " + (OS.getProcessCpuTime() - cpu) / 1e9);
        LakeIO.window = -2;
        Meters.dump();
        verify();
        LakeIO.dump();
        if (direct != null) {
            direct.close();
            commit.close();
            io.close();
        } else {
            tier.close();
            table.close();
            admin.close();
            conn.close();
            cluster.close();
        }
        paimonCatalog.close();
        System.out.println("DONE");
    }

    private void verify() throws Exception {
        Snapshot latest = lake.snapshotManager().latestSnapshot();
        if (snapshot != latest.id()) {
            throw new IllegalStateException("Expected readable snapshot " + snapshot + " got " + latest.id());
        }
        long physical = 0;
        long bytes = 0;
        int files = 0;
        try (PrintWriter out = new PrintWriter("active.csv", "UTF-8")) {
            out.println("file,bucket,rows,bytes,source,level");
            for (ManifestEntry e : lake.store().newScan().withSnapshot(latest).plan().files()) {
                physical += e.file().rowCount();
                bytes += e.file().fileSize();
                files++;
                out.println(e.file().fileName() + "," + e.bucket() + "," + e.file().rowCount()
                        + "," + e.file().fileSize() + "," + e.file().fileSource() + "," + e.level());
            }
        }
        long deleted = 0;
        if (lake.coreOptions().deletionVectorsEnabled()) {
            IndexFileHandler handler = lake.store().newIndexFileHandler();
            for (int i = 0; i < BUCKETS; i++) {
                for (DeletionVector dv : handler.readAllDeletionVectors(BinaryRow.EMPTY_ROW, i,
                        handler.scan(latest, DELETION_VECTORS_INDEX, BinaryRow.EMPTY_ROW, i)).values()) {
                    deleted += dv.getCardinality();
                }
            }
        }
        System.out.println("ACTIVE files=" + files + " bytes=" + bytes + " rows=" + physical + " deleted=" + deleted);
        LakeIO.window = -3;
        ByteBuffer[] results = {ByteBuffer.allocate(keys / 2 * ROW_BYTES), ByteBuffer.allocate(keys / 2 * ROW_BYTES)};
        BitSet seen = new BitSet(keys);
        for (Split split : lake.newReadBuilder().newScan().plan().splits()) {
            try (CloseableIterator<InternalRow> rows = lake.newRead().createReader(split).toCloseableIterator()) {
                while (rows.hasNext()) {
                    InternalRow row = rows.next();
                    int id = Math.toIntExact(row.getLong(0));
                    if (id < 0 || id >= keys || seen.get(id)) {
                        throw new IllegalStateException("Unexpected key " + id);
                    }
                    seen.set(id);
                    ByteBuffer result = results[id / (keys / 2)];
                    result.position((id % (keys / 2)) * ROW_BYTES);
                    Input.pack(result, row);
                }
            }
        }
        if (seen.cardinality() != keys) {
            throw new IllegalStateException("Unexpected number of keys " + seen.cardinality());
        }
        java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
        for (ByteBuffer result : results) {digest.update(result.array());}
        String sha = String.format("%064x",new java.math.BigInteger(1,digest.digest()));
        System.out.println("RESULT " + sha);
        if (!sha.equals(System.getProperty("expected"))) {throw new IllegalStateException("Content mismatch");}
        System.out.println("CHECK rows=" + seen.cardinality());
    }
}
