// SPDX-License-Identifier: Apache-2.0
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.io.PrintWriter;
import java.lang.instrument.Instrumentation;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import static net.bytebuddy.matcher.ElementMatchers.isBridge;
import static net.bytebuddy.matcher.ElementMatchers.nameEndsWith;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.namedOneOf;
import static net.bytebuddy.matcher.ElementMatchers.not;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/** Local-only thread CPU measurements. All per-method counters are inclusive. */
public final class Meters {
    private static final ThreadMXBean bean = ManagementFactory.getThreadMXBean();
    private static final ConcurrentHashMap<String,LongAdder> sums=new ConcurrentHashMap<>();
    public static final ThreadLocal<Boolean> rewriting=new ThreadLocal<>();
    public static final ThreadLocal<Boolean> bundling=new ThreadLocal<>();
    public static long now() { return bean.getCurrentThreadCpuTime(); }
    public static void record(String name,long n) {
        sums.computeIfAbsent(LakeIO.window+","+name,k->new LongAdder()).add(n);
    }
    public static void end(String name,long started) { record(name,now()-started); }
    public static void dump() throws Exception {
        try(PrintWriter out=new PrintWriter("meters.csv","UTF-8")) {
            out.println("window,metric,value"); for(int i=0;i<428;i++)out.println(i+",appendedRows,"+rowCounts[i]);
            for(int i=0;i<428;i++)out.println(i+",compactRows,"+compactRows[i]);
            new java.util.TreeMap<>(sums).forEach((k,v)->out.println(k+","+v.sum()));
        }
    }
    static void start(Instrumentation instrumentation) {
        if(now()<0) throw new IllegalStateException("Thread CPU counters unavailable");
        if (!"TierChild".equals(System.getProperty("meter.role"))) {
            new AgentBuilder.Default().with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
                .type(nameEndsWith(".ArrowWalBuilder").or(nameEndsWith(".CompactedWalBuilder")))
                .transform((b,t,c,m)->b.visit(Advice.to(Timing.class).on(not(isBridge()).and(
                     namedOneOf("putAsLeader","processKvRecords","build","createWalBuilder")))))
                .type(nameEndsWith(".OffsetOnlyKv"))
                .transform((b,t,c,m)->b.visit(Advice.to(Timing.class).on(named("processArrowUpserts"))))
                .type(nameEndsWith(".KvWriteProcessor"))
                .transform((b,t,c,m)->b.visit(Advice.to(Wire.class).on(named("putAsLeader")))
                    .visit(Advice.to(Timing.class).on(namedOneOf("putAsLeader","processKvRecords","createWalBuilder","appendWal"))))
                .installOn(instrumentation);
            return;
        }
        new AgentBuilder.Default()
            .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
            .type(nameEndsWith(".PaimonDeletionVectorWriter").or(nameEndsWith(".PaimonLakeCommitter"))
                .or(nameEndsWith(".TieringSplitReader")))
            .transform((b,t,c,m)->b.visit(Advice.to(Timing.class).on(not(isBridge()).and(
                  namedOneOf("handleArrowBatchRecords","writeLogRecords","writeChanges","appendRange","loadDeletionVectors",
                      "compact","rewriteFiles","complete","pollRecordBatch","commit","writePositionDeletes")
                    ))))
            .type(nameEndsWith(".CompletedFetch").or(nameEndsWith(".DefaultLogRecordBatch")).or(nameEndsWith(".UnshadedArrowReadUtils")).or(nameEndsWith(".UnshadedFlussVectorLoader"))).transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(not(isBridge()).and(namedOneOf("fetchArrowBatches","loadArrowBatch","load")))))

            .type(nameEndsWith(".LogFetcher"))
            .transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(named("collectArrowFetch").and(takesArguments(0)))))
            .type(nameEndsWith(".FileIdRequester"))
            .transform((b,t,c,m)->b.visit(Advice.to(RequestLatency.class).on(named("reserve")))
                .visit(Advice.to(Phase.class).on(named("reserve"))))
            .type(nameEndsWith(".FsIndexDeltaWriter").or(nameEndsWith(".StagedSstRewriter"))
                .or(nameEndsWith(".TieringCommitter")).or(nameEndsWith(".FsStagedBucketWriter"))
                .or(nameEndsWith(".BucketedDvMaintainer")))
            .transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(not(isBridge()).and(
                namedOneOf("loadPositionIndexDeltaBase","reserve","publish","rewrite","publishPositionIndexDelta","finish","commitSnapshot",
                    "writeDeletionVectorsIndex","commitWriteResults")))))
            .type(named("org.apache.paimon.format.parquet.ParquetReaderFactory")
                .or(named("org.apache.paimon.format.parquet.AliParquetReaderFactory")))
            .transform((b,t,c,m)->b.visit(Advice.to(Reader.class).on(named("createReader").and(not(isBridge())))))
            .type(named("org.apache.paimon.format.parquet.writer.ParquetBulkWriter"))
            .transform((b,t,c,m)->b.visit(Advice.to(Add.class).on(named("addElement"))))
            .type(named("org.apache.paimon.format.parquet.writer.ParquetMetadataBulkWriter"))
            .transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(named("close"))))
            .type(named("org.apache.paimon.format.parquet.ParquetWriterFactory")
                .or(named("org.apache.paimon.format.parquet.AliParquetWriterFactory")))
            .transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(named("create").and(takesArguments(2)))))
            .type(named("org.apache.paimon.io.StatsCollectingSingleFileWriter"))
            .transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(named("fieldStats"))))
            .type(named("org.apache.paimon.io.SingleFileWriter"))
            .transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(named("close"))))
            .type(nameEndsWith(".PositionIndexBuffer"))
            .transform((b,t,c,m)->b.visit(Advice.to(Phase.class).on(namedOneOf("writeTo","sortedInMemoryEntries","writeIndex"))))
            .type(named("org.apache.paimon.arrow.writer.ArrowBundleWriter"))
            .transform((b,t,c,m)->b.visit(Advice.to(Bundle.class).on(named("writeBundle")))
                             .visit(Advice.to(Filtered.class).on(named("add").and(takesArguments(2))))
                             .visit(Advice.to(Direct.class).on(named("add").and(takesArguments(1))))
                             .visit(Advice.to(Phase.class).on(named("close")))
                             .visit(Advice.to(CompactRow.class).on(named("addElement").and(not(isBridge()))))
                             .visit(Advice.to(CompactFlush.class).on(named("flush"))))
            .installOn(instrumentation);
    }
    public static class Reader {
        @Advice.OnMethodExit public static void end(@Advice.Origin("#t") String t) {
            if(Meters.rewriting.get()!=null) Meters.record(t.endsWith(".ParquetReaderFactory")?"javaReader":"nativeReader",1);
        }
    }
    public static class CompactRow {
        @Advice.OnMethodExit public static void end() {
            if(Meters.rewriting.get()==null) throw new IllegalStateException("Unexpected row write");
            int w=LakeIO.window;
            if(w>=0 && w<428) Meters.compactRows[w]++;
        }
    }
    public static class CompactFlush {
        @Advice.OnMethodEnter public static boolean enter(
                @Advice.FieldValue("arrowFormatWriter") org.apache.paimon.arrow.vector.ArrowFormatCWriter arrow,
                @Advice.FieldValue("nativeWriter") Object nativeWriter) {
            return Meters.rewriting.get()!=null && !arrow.empty() && nativeWriter.getClass().getName().equals("org.apache.paimon.format.parquet.jni.AliParquetNativeWriter");
        }
        @Advice.OnMethodExit public static void end(@Advice.Enter boolean nonempty) {
            if(nonempty) Meters.record("compactFlush",1);
        }
    }
    public static final long[] compactRows=new long[428];
    public static class Wire {
        @Advice.OnMethodEnter public static void start(@Advice.Argument(0) org.apache.fluss.record.KvRecordBatch group) {
            org.apache.fluss.record.DefaultKvRecordBatch b=(org.apache.fluss.record.DefaultKvRecordBatch)group;
            boolean arrow=b.isArrowUpsert();
            if (Boolean.parseBoolean(System.getProperty("uplink"))!=arrow) throw new IllegalStateException("Wrong wire format");
            Meters.record("wireBytes",b.sizeInBytes());
            Meters.record("wireRows",b.getRecordCount());
            Meters.record("wireBatches",1);
            if(arrow) Meters.record("arrowRows",b.getRecordCount());
        }
    }
    public static class Timing {
        @Advice.OnMethodEnter public static long begin(@Advice.Origin("#m") String m) {
            if(m.equals("rewriteFiles")) Meters.rewriting.set(true);
            return Meters.now();
        }
        @Advice.OnMethodExit public static void finish(@Advice.Enter long start,@Advice.Origin("#m") String m) {
            Meters.end(m,start);
            if(m.equals("rewriteFiles")) Meters.rewriting.remove();
        }
    }
    public static class Bundle {
        @Advice.OnMethodEnter public static void begin() { Meters.bundling.set(true); }
        @Advice.OnMethodExit public static void end() { Meters.record("bundles",1); Meters.bundling.remove(); }
    }
    public static class Filtered {
        @Advice.OnMethodEnter public static void begin(@Advice.Argument(0) org.apache.paimon.data.columnar.VectorizedColumnBatch batch, @Advice.Argument(1) int[] selected,@Advice.FieldValue("nativeWriter") Object writer){
            if(!writer.getClass().getName().equals("org.apache.paimon.format.parquet.jni.AliParquetNativeWriter") ||
                 Meters.bundling.get()==null || Meters.rewriting.get()==null)throw new IllegalStateException("Not a native rewrite");
            Meters.record("compactSelected",selected==null?batch.getNumRows():selected.length);
        }
    }
    public static class Direct {
        @Advice.OnMethodEnter public static long begin() { return Meters.now(); }
        @Advice.OnMethodExit public static void end(@Advice.Enter long start, @Advice.Argument(0) org.apache.arrow.vector.VectorSchemaRoot root,
                @Advice.FieldValue("nativeWriter") Object writer) {
            Meters.end("directCpu",start);
            if(!writer.getClass().getName().equals("org.apache.paimon.format.parquet.jni.AliParquetNativeWriter") ||
                    Meters.bundling.get()==null ) throw new IllegalStateException("Wrong direct path");
            if(Meters.rewriting.get()!=null){Meters.record("compactDirect",root.getRowCount()); return;}
            Meters.record("directBatches",1);
            Meters.record("directRows",root.getRowCount());
        }
    }
    public static class RequestLatency {
        @Advice.OnMethodEnter public static long start() {return System.nanoTime();}
        @Advice.OnMethodExit public static void end(@Advice.Enter long t) {
            Meters.record("reservationWall",System.nanoTime()-t);
        }
    }
    public static class Phase {
        @Advice.OnMethodEnter public static long start() { return Meters.now(); }
        @Advice.OnMethodExit public static void end(@Advice.Enter long start,@Advice.Origin("#t.#m") String name) {
            Meters.end(name,start);
            Meters.record(name+".calls",1);
        }
    }
    // Count rows without querying the thread CPU clock on every row.
    public static final long[] rowCounts=new long[428];
    public static class Add {
        @Advice.OnMethodExit public static void end() {
            int w=LakeIO.window;
            if(w>=0 && w<428) Meters.rowCounts[w]++;
        }
    }
}
