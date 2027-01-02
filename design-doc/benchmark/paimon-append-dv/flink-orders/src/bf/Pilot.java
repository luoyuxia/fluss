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
    private UpsertWriter writer;
    private org.apache.flink.core.execution.JobClient job;
    private long snapshot;
    private int keys;
    private final int binary = Integer.getInteger("binary", 0);
    private final int columns = binary == 0 ? Input.FIELDS : binary + 2;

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
        Configuration config = initConfig();
        System.out.println("WAREHOUSE " + warehousePath);
        Map<String, String> options = new LinkedHashMap<>();
        options.put("file.format", "parquet");
        if (Boolean.parseBoolean(System.getProperty("nativeParquet", "true"))) {
            options.put("parquet.use-native", "true");
            options.put("parquet.use-native.read", "false");
        }
        options.put("file.compression", "zstd");
        options.put("parquet.block.size", "4194304");
        options.put("target-file-size", "16 mb");
        {
            options.put("commit.force-compact", "true");
            options.put("snapshot.ignore-empty-commit", "true");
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
        }
        System.out.println("OPTIONS " + lake.options() + " fileIO=" + lake.fileIO().getClass());
        if (lake.coreOptions().deletionVectorsEnabled() == mode.equals("A")
                || lake.primaryKeys().isEmpty() != mode.equals("C")
                || lake.coreOptions().bucket() != BUCKETS) {
            throw new IllegalStateException("Wrong table configuration");
        }
    }

    private long submit(ByteBuffer[] input, int count, int window) throws Exception {
        if (job == null) {
            job = FlinkInput.start(lake, null, PATH);
        }
        long sent = FlinkInput.send(input, job);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(240);
        long next = snapshot + 1;
        long appended = 0;
        while (true) {
            Long latest = lake.snapshotManager().latestSnapshotId();
            while (latest != null && next <= latest) {
                Snapshot visible = lake.snapshotManager().snapshot(next++);
                if (visible.commitKind() == Snapshot.CommitKind.APPEND) {
                    appended += visible.deltaRecordCount();
                }
                if (visible.commitKind() == Snapshot.CommitKind.COMPACT && appended == count) {
                    snapshot = visible.id();
                    return sent;
                }
            }
            if (job.getJobExecutionResult().isDone()) {
                job.getJobExecutionResult().get();
                throw new IllegalStateException("Paimon job terminated");
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("No readable Paimon snapshot " + latest);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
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
        try (PrintWriter out = new PrintWriter("rounds.csv", "UTF-8")) {
            out.println("window,start_ms,end_ms,events,cpu_s,wall_s,send_s,snapshot,new_snapshots,ready_ms,start_drift_ms");
            long epoch = 0;
            for (int window = 0; window <= rounds; window++) {
                if (window == Input.BASE) {epoch = System.nanoTime();}
                long due = epoch + (window - Input.BASE + 1) * 1000000000L;
                ByteBuffer[] input = batches[window];
                batches[window] = null;
                int count = Input.count(window);
                long previous = snapshot;
                LakeIO.window = window;
                long start = System.currentTimeMillis();
                long cpu = OS.getProcessCpuTime();
                long time = System.nanoTime();
                long sent = submit(input, count, window);
                long ready = System.nanoTime();
                long planned = window >= Input.BASE ? due - 1000000000L : time;
                if (window >= Input.BASE) {
                    long left;
                    while ((left = due - System.nanoTime()) > 0) { LockSupport.parkNanos(left); }
                }
                long end = System.nanoTime();
                double seconds = (OS.getProcessCpuTime() - cpu) / 1e9;
                String record = window + "," + start + "," + System.currentTimeMillis() + ","
                        + count + "," + seconds + "," + (end - time) / 1e9 + ","
                        + (sent - time) / 1e9 + "," + snapshot + "," + (snapshot - previous)
                        + "," + (ready-planned)/1e6 + "," + (time-planned)/1e6;
                out.println(record);
                out.flush();
                System.out.println("ROUND " + record);
            }
        }
        LakeIO.window = -1;
        long cpu = OS.getProcessCpuTime();
        job.cancel().get(60, TimeUnit.SECONDS);
        System.out.println("TAIL_CPU " + (OS.getProcessCpuTime() - cpu) / 1e9);
        LakeIO.window = -2;
        verify();
        Meters.dump(); LakeIO.dump();
        paimonCatalog.close();
        System.out.println("DONE");
    }

    private void verify() throws Exception {
        Snapshot latest = lake.snapshotManager().latestSnapshot();
        // While the job is draining, idle checkpoints may create empty APPEND snapshots.
        if (latest.id() < snapshot) {
            throw new IllegalStateException("Missing final COMPACT snapshot " + snapshot);
        }
        for (long i = snapshot + 1; i <= latest.id(); i++) {
            Snapshot tail = lake.snapshotManager().snapshot(i);
            if (tail.commitKind() != Snapshot.CommitKind.APPEND || tail.deltaRecordCount() != 0) {
                throw new IllegalStateException("Unexpected trailing data in " + i);
            }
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
