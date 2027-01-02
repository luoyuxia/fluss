// SPDX-License-Identifier: Apache-2.0
import net.bytebuddy.agent.builder.AgentBuilder;
import net.bytebuddy.asm.Advice;

import java.io.File;
import java.io.PrintWriter;
import java.lang.instrument.Instrumentation;
import java.lang.reflect.Modifier;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

import static net.bytebuddy.matcher.ElementMatchers.isConstructor;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/** Per-stream counters for the local Paimon 2.1 FileIO, using the test classpath's Byte Buddy. */
public final class LakeIO {
    public static volatile int window;
    static final Queue<LakeIO> files = new ConcurrentLinkedQueue<>();
    private final String name;
    private final String operation;
    private final int opened;
    public long bytes;

    /** Classify at open rather than walking a stack on every read. */
    public LakeIO(File file, boolean write) {
        opened = window;
        name = file.getPath();
        String op = "other";
        if (name.endsWith(".parquet")) {
            op = write ? "append" : "scan";
            for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                String type = frame.getClassName();
                if (type.endsWith("LookupLevels") || type.contains("LookupStore")) {
                    op = "lookup";
                    break;
                }
                if (type.contains("CompactTask") || type.contains("CompactRewriter")
                        || frame.getMethodName().equals("rewriteFiles")) {
                    op = "compact";
                }
            }
        }
        operation = (write ? "write," : "read,") + op;
        files.add(this);
    }

    static void dump() throws Exception {
        try (PrintWriter out = new PrintWriter("io.csv", "UTF-8")) {
            out.println("window,direction,operation,bytes,file");
            for (LakeIO file : files) {
                out.println(file.opened + "," + file.operation + "," + file.bytes + "," + file.name);
            }
        }
    }

    /** Attach only to the two local stream implementations used by this pilot. */
    public static void premain(String args, Instrumentation instrumentation) {
        if (System.getProperty("sun.java.command","").startsWith("Pilot ") || "TierChild".equals(System.getProperty("meter.role"))) Meters.start(instrumentation);
        String prefix = "org.apache.paimon.fs.local.LocalFileIO$Local";
        new AgentBuilder.Default()
                .with(AgentBuilder.Listener.StreamWriting.toSystemError().withErrorsOnly())
                .type(named(prefix + "SeekableInputStream").or(named(prefix + "PositionOutputStream")))
                .transform((builder, type, loader, module) -> builder
                        .defineField("pilotMeter", LakeIO.class, Modifier.PRIVATE)
                        .visit(Advice.to(Open.class).on(isConstructor()))
                        .visit(Advice.to(Read.class).on(named("read").or(named("pread"))))
                        .visit(Advice.to(WriteBuffer.class).on(named("write").and(takesArguments(3))))
                        .visit(Advice.to(WriteArray.class).on(named("write").and(takesArguments(byte[].class))))
                        .visit(Advice.to(WriteByte.class).on(named("write").and(takesArguments(int.class)))))
                .installOn(instrumentation);
    }

    static final class Open {
        @Advice.OnMethodExit
        static void after(@Advice.Argument(0) File path, @Advice.This Object stream,
                @Advice.FieldValue(value = "pilotMeter", readOnly = false) LakeIO meter) {
            meter = new LakeIO(path, stream.getClass().getName().endsWith("OutputStream"));
        }
    }
    static final class Read {
        @Advice.OnMethodExit
        static void after(@Advice.FieldValue("pilotMeter") LakeIO meter, @Advice.Return int count,
                @Advice.Origin("#d") String descriptor) {
            if (count >= 0) {
                meter.bytes += descriptor.equals("()I") ? 1 : count;
            }
        }
    }
    static final class WriteBuffer {
        @Advice.OnMethodExit
        static void after(@Advice.FieldValue("pilotMeter") LakeIO meter, @Advice.Argument(2) int length) {
            meter.bytes += length;
        }
    }
    static final class WriteArray {
        @Advice.OnMethodExit
        static void after(@Advice.FieldValue("pilotMeter") LakeIO meter, @Advice.Argument(0) byte[] data) {
            meter.bytes += data.length;
        }
    }
    static final class WriteByte {
        @Advice.OnMethodExit
        static void after(@Advice.FieldValue("pilotMeter") LakeIO meter) {
            meter.bytes++;
        }
    }
}
