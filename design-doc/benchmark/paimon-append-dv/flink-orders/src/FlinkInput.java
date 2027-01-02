// SPDX-License-Identifier: Apache-2.0
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.paimon.flink.sink.FlinkSinkBuilder;
import org.apache.paimon.table.FileStoreTable;

import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.flink.sink.FlussSink;
import org.apache.fluss.flink.sink.serializer.RowDataSerializationSchema;
import org.apache.fluss.metadata.TablePath;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Supply the same pre-generated rows to either production sink in a local Flink cluster. */
public final class FlinkInput implements SourceFunction<RowData>, CheckpointedFunction, CheckpointListener {
    private static final ArrayBlockingQueue<Batch> INPUT = new ArrayBlockingQueue<>(1);
    private volatile boolean running = true;
    private transient volatile Batch current;
    private static int issued;
    static JobClient start(FileStoreTable table, Configuration client, TablePath path) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
        env.enableCheckpointing(1000);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.setRestartStrategy(RestartStrategies.noRestart());
        LogicalType[] types = new LogicalType[Input.FIELDS];
        for (int i=0; i<types.length; i++) {
            types[i] = i >= Input.STRINGS ? new org.apache.flink.table.types.logical.VarCharType(false, Integer.MAX_VALUE)
                    : Input.decimal(i) ? new org.apache.flink.table.types.logical.DecimalType(false,18,2)
                    : new BigIntType(false);
        }
        DataStream<RowData> rows = env.addSource(new FlinkInput(),
                InternalTypeInfo.of(RowType.of(types))).setParallelism(1);
        if (client == null) {
            new FlinkSinkBuilder(table).forRowData(rows).parallelism(1).build();
        } else {
            FlussSink<RowData> sink = FlussSink.<RowData>builder()
                    .setBootstrapServers(String.join(",",client.get(ConfigOptions.BOOTSTRAP_SERVERS)))
                    .setDatabase(path.getDatabaseName())
                    .setTable(path.getTableName())
                    .setOptions(client.toMap())
                    .setSerializationSchema(new RowDataSerializationSchema(false, false))
                    .build();
            rows.sinkTo(sink).setParallelism(1);
        }
        System.out.println("INGRESS parallelism=" + env.getParallelism()
                + " checkpointMs=" + env.getCheckpointConfig().getCheckpointInterval()
                + " sink=" + (client == null ? "PaimonSink" : "FlussSink"));
        System.out.println("PLAN " + env.getExecutionPlan());
        return env.executeAsync(client == null ? "Paimon PK + DV" : "Fluss PK");
    }

    static long send(ByteBuffer[] block, JobClient job) throws Exception {
        Batch batch = new Batch(block);
        INPUT.put(batch);
        for (int i = 0; i < 240; i++) {
            try {
                long checkpoint = batch.completed.get(1, TimeUnit.SECONDS);
                System.out.println("UPSTREAM " + (issued++) + " " + checkpoint + " " + batch.count);
                return batch.sentAt;
            } catch (java.util.concurrent.TimeoutException ignored) {
                if (job.getJobExecutionResult().isDone()) {
                    job.getJobExecutionResult().get();
                    throw new IllegalStateException("Unexpected job exit");
                }
            }
        }
        throw new IllegalStateException("Source did not finish the batch");
    }

    @Override
    public void run(SourceContext<RowData> ctx) throws Exception {
        while (running) {
            Batch batch = INPUT.poll(1, TimeUnit.SECONDS);
            if (batch == null) {
                continue;
            }
            // A checkpoint barrier must not split one input window.
            synchronized (ctx.getCheckpointLock()) {
                for (ByteBuffer part : batch.data) {
                  while (part.hasRemaining()) {
                    GenericRowData row = new GenericRowData(Input.FIELDS);
                    for (int i = 0; i < Input.FIELDS; i++) {
                        if (i >= Input.STRINGS) {
                            int length = part.get() & 255;
                            row.setField(i, org.apache.flink.table.data.StringData.fromBytes(
                                    part.array(), part.arrayOffset()+part.position(), length));
                            part.position(part.position()+Input.SLOT-1);
                        } else if (Input.decimal(i)) {
                            row.setField(i, org.apache.flink.table.data.DecimalData.fromUnscaledLong(part.getLong(),18,2));
                        } else {
                            row.setField(i, part.getLong());
                        }
                    }
                    ctx.collect(row);
                    batch.count++;
                  }
                }
                batch.sentAt = System.nanoTime();
                current = batch;
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

    @Override
    public void initializeState(FunctionInitializationContext context) {
        if (context.isRestored()) throw new IllegalStateException("Unexpected recovery");
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) {
        Batch b = current;
        if (b != null && b.firstCheckpoint < 0) b.firstCheckpoint = context.getCheckpointId();
    }

    @Override
    public void notifyCheckpointComplete(long id) {
        Batch b = current;
        if (b != null && b.firstCheckpoint >= 0 && id >= b.firstCheckpoint) {
            current = null;
            b.completed.complete(id);
        }
    }

    private static final class Batch {
        final ByteBuffer[] data;
        final CompletableFuture<Long> completed = new CompletableFuture<>();
        long sentAt;
        int count;
        volatile long firstCheckpoint = -1;
        Batch(ByteBuffer[] data) {
            this.data = data;
        }
    }
}
