// SPDX-License-Identifier: Apache-2.0
import java.io.PrintWriter;
import java.lang.instrument.Instrumentation;
import java.util.concurrent.atomic.AtomicLongArray;
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;
import static net.bytebuddy.matcher.ElementMatchers.isBridge;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.not;

/** Count completions of actual row appends and nonempty row-to-native flush calls. */
public final class Meters {
    public static final AtomicLongArray rows = new AtomicLongArray(Input.WARM + Input.ROUNDS + 1);
    public static final AtomicLongArray flushes = new AtomicLongArray(Input.WARM + Input.ROUNDS + 1);
    public static final AtomicLongArray bundles = new AtomicLongArray(Input.WARM + Input.ROUNDS + 1);
    public static final AtomicLongArray javaRows = new AtomicLongArray(Input.WARM + Input.ROUNDS + 1);
    public static final AtomicLongArray compact = new AtomicLongArray(Input.WARM + Input.ROUNDS + 1);
    public static void start(Instrumentation instrumentation) {
        new AgentBuilder.Default().with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
            .type(named("org.apache.paimon.arrow.writer.ArrowBundleWriter"))
            .transform((b,t,c,m)->b.visit(Advice.to(TrackRow.class).on(named("addElement").and(not(isBridge()))))
                .visit(Advice.to(TrackBundle.class).on(named("writeBundle").and(not(isBridge()))))
                .visit(Advice.to(TrackFlush.class).on(named("flush"))))
            .type(named("org.apache.paimon.format.parquet.writer.ParquetBulkWriter"))
            .transform((b,t,c,m)->b.visit(Advice.to(TrackJava.class).on(named("addElement").and(not(isBridge())))))
            .type(named("org.apache.paimon.format.parquet.ParquetReaderFactory"))
            .transform((b,t,c,m)->b.visit(Advice.to(JavaFactory.class).on(named("createReader").and(not(isBridge())))))
            .type(named("org.apache.paimon.format.parquet.AliParquetReaderFactory"))
            .transform((b,t,c,m)->b.visit(Advice.to(NativeFactory.class).on(named("createReader").and(not(isBridge())))))
            .installOn(instrumentation);
    }
    public static int window() { return Math.max(0,LakeIO.window); }
    public static class TrackRow {
        @Advice.OnMethodExit public static void end() { Meters.rows.incrementAndGet(Meters.window()); }
    }
    public static class TrackBundle {
        @Advice.OnMethodExit public static void end() { Meters.bundles.incrementAndGet(Meters.window()); }
    }
    public static class TrackJava {
        @Advice.OnMethodExit public static void end() { Meters.javaRows.incrementAndGet(Meters.window()); }
    }
    public static class TrackFlush {
        @Advice.OnMethodEnter public static boolean enter(
                @Advice.FieldValue("arrowFormatWriter") org.apache.paimon.arrow.vector.ArrowFormatCWriter arrow,
                @Advice.FieldValue("nativeWriter") Object nativeWriter) {
            return !arrow.empty() && nativeWriter.getClass().getName().equals("org.apache.paimon.format.parquet.jni.AliParquetNativeWriter");
        }
        @Advice.OnMethodExit public static void end(@Advice.Enter boolean nonempty) {
            if(nonempty) { Meters.record(); }
        }
    }
    public static void record() {
        int w=window();
        if (flushes.incrementAndGet(w)==1) System.out.println("NATIVE_FLUSH "+w);
        for (StackTraceElement f : Thread.currentThread().getStackTrace()) {
            if (f.getClassName().contains("CompactTask") || f.getClassName().contains("CompactRewriter")) {
                compact.incrementAndGet(w);
                break;
            }
        }
    }
    public static final java.util.concurrent.ConcurrentHashMap<String,java.util.concurrent.atomic.LongAdder> reads=new java.util.concurrent.ConcurrentHashMap<>();
    public static class NativeFactory {
        @Advice.OnMethodExit public static void end(@Advice.FieldValue("projectedRowType") org.apache.paimon.types.RowType projected) { Meters.read("native_reader",projected.getFieldCount()); }
    }
    public static class JavaFactory {
        @Advice.OnMethodExit public static void end(@Advice.FieldValue("readType") org.apache.paimon.types.RowType projected) { Meters.read("java_reader",projected.getFieldCount()); }
    }
    public static void read(String name,int cols) {
        int w = LakeIO.window;
        if(w<0){return;}
        String stage="other";
        for (StackTraceElement frame:Thread.currentThread().getStackTrace()) {
            String type=frame.getClassName();
            if (type.endsWith("LookupLevels")||type.contains("LookupStore")){stage="lookup";break;}
            if (type.contains("CompactTask")||type.contains("CompactRewriter")){stage="merge";}
        }
        String k=w+","+stage+","+name+","+cols;
        java.util.concurrent.atomic.LongAdder v=reads.computeIfAbsent(k,ignored->new java.util.concurrent.atomic.LongAdder());
        v.increment();
        if(v.sum()==1 && w<7){System.out.println("READER "+k);}
    }
    public static void dump() throws Exception {
        try(PrintWriter out=new PrintWriter("readers.csv","UTF-8")) {
            out.println("window,stage,kind,cols,count");
            new java.util.TreeMap<>(reads).forEach((k,v)->out.println(k+","+v.sum()));
        }
        try(PrintWriter out=new PrintWriter("native.csv","UTF-8")) {
            out.println("window,addElement,nonempty_native_flush,compaction_flush,writeBundle,java_rows");
            for(int i=0;i<=Input.WARM+Input.ROUNDS;i++) out.println(i+","+rows.get(i)+","+flushes.get(i)+","+compact.get(i)+","+bundles.get(i)+","+javaRows.get(i));
        }
    }
}
