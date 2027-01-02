// SPDX-License-Identifier: Apache-2.0
import org.apache.fluss.config.Configuration;
import org.apache.fluss.lake.paimon.testutils.FlinkPaimonTieringTestBase;
import org.apache.fluss.server.testutils.FlussClusterExtension;

import com.sun.management.OperatingSystemMXBean;
import org.apache.flink.core.execution.JobClient;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Run only the Flink Tiering job in a second process and read its CPU at window boundaries. */
final class TierChild extends FlinkPaimonTieringTestBase {
    private static final String MARK = "@cpu ";

    @Override
    protected FlussClusterExtension getFlussClusterExtension() {
        throw new UnsupportedOperationException();
    }

    /** Child entry point. The parent owns the client writer and all Fluss servers. */
    public static void main(String[] args) {
        try {
            clientConf = new Configuration();
            warehousePath = args[0];
            for (int i = 1; i < args.length; i += 2) {
                clientConf.setString(args[i], args[i + 1]);
            }
            TierChild worker = new TierChild();
            worker.beforeEach();
            worker.execEnv.enableCheckpointing(1000);
            JobClient job = worker.buildTieringJob(worker.execEnv);
            OperatingSystemMXBean os =
                    (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
            BufferedReader requests = new BufferedReader(new InputStreamReader(System.in, UTF_8));
            String line;
            while ((line = requests.readLine()) != null) {
                if (line.equals("go")) {
                    org.apache.fluss.flink.tiering.source.enumerator.TieringSourceEnumerator.allowOneRound();
                } else {
                    LakeIO.window = Integer.parseInt(line);
                    System.setProperty("probe.window",line);
                }
                System.out.println(MARK + os.getProcessCpuTime());
                System.out.flush();
            }
            job.cancel().get(30, TimeUnit.SECONDS);
            Meters.dump();
            LakeIO.dump();
        } catch (Throwable e) {
            e.printStackTrace();
            System.exit(1);
        }
        System.exit(0);
    }

    static final class Meter implements AutoCloseable {
        private final Process process;
        private final PrintWriter requests;
        private final BufferedReader replies;

        Meter(Configuration conf, String warehouse) throws Exception {
            Path dir = Files.createDirectory(Paths.get("tier"));
            List<String> cmd = new ArrayList<>();
            cmd.add(System.getProperty("java.home") + "/bin/java");
            for (String arg : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
                cmd.add(arg.startsWith("-agentpath:") ? arg.replaceFirst("file=.*", "file=cpu.jfr") : arg);
            }
            cmd.add("-Dmeter.role=TierChild");
            cmd.add("-cp");
            cmd.add(System.getProperty("java.class.path"));
            cmd.add("TierChild");
            cmd.add(warehouse);
            conf.toMap().forEach((k, v) -> { cmd.add(k); cmd.add(v); });
            process = new ProcessBuilder(cmd).directory(dir.toFile())
                    .redirectError(dir.resolve("log").toFile()).start();
            new ProcessBuilder(new File("../threads").getAbsolutePath(), Long.toString(process.pid()))
                    .redirectOutput(dir.resolve("threads.tsv").toFile()).start();
            requests = new PrintWriter(process.getOutputStream(), true);
            replies = new BufferedReader(new InputStreamReader(process.getInputStream(), UTF_8));
            cpu(0);
        }

        long cpu(int window) throws Exception {
            requests.println(window == -10 ? "go" : Integer.toString(window));
            String line;
            while ((line = replies.readLine()) != null) {
                if (line.startsWith(MARK)) {
                    return Long.parseLong(line.substring(MARK.length()));
                }
                System.out.println("Tiering " + line);
            }
            throw new IllegalStateException("Tiering process exited, see tier/log");
        }

        @Override
        public void close() throws Exception {
            requests.close();
            while (replies.readLine() != null) {
                // Drain any profiler output.
            }
            if (!process.waitFor(45, TimeUnit.SECONDS) || process.exitValue() != 0) {
                throw new IllegalStateException("Tiering shutdown failed");
            }
        }
    }
}
