package org.apache.paimon.bench;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class PkUpsertBenchmark {

    private static final class SamplingState {
        volatile String phase = "write";
        volatile int batchIndex = -1;
        volatile long rowsCompleted = 0L;
        volatile long writeStartNanos = 0L;
        volatile double completedWriteSeconds = 0.0d;
        volatile long compactionStartNanos = 0L;
        volatile boolean writeComplete = false;
        volatile boolean compactionStarted = false;
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> parsedArgs = parseArgs(args);
        Path workloadDir = Paths.get(requireArg(parsedArgs, "--workload-dir"));
        Path warehouseDir = Paths.get(requireArg(parsedArgs, "--warehouse-dir"));
        Path metricsOutput = Paths.get(requireArg(parsedArgs, "--metrics-output"));
        String runId = parsedArgs.containsKey("--run-id") ? parsedArgs.get("--run-id") : "manual";
        String pushgatewayUrl = parsedArgs.get("--pushgateway-url");

        PkBenchmarkSupport.deleteRecursively(warehouseDir);
        Files.createDirectories(warehouseDir);
        if (metricsOutput.getParent() != null) {
            Files.createDirectories(metricsOutput.getParent());
        }
        PkBenchmarkSupport.WorkloadConfig config = PkBenchmarkSupport.loadWorkload(workloadDir);

        try (Catalog catalog = PkBenchmarkSupport.createCatalog(warehouseDir, config.catalogOptions)) {
            Identifier identifier = PkBenchmarkSupport.createTable(catalog, config);
            Table table = PkBenchmarkSupport.getTable(catalog, identifier);
            String commitUser =
                    PkBenchmarkSupport.getOption(config.javaOptions, "commit-user", "pk-bench-user");
            int compactBucket =
                    PkBenchmarkSupport.getIntOption(config.javaOptions, "compaction.bucket", config.bucket - 1);
            boolean fullCompaction =
                    PkBenchmarkSupport.getBooleanOption(config.javaOptions, "compaction.full", true);
            PaimonMetricRegistry writeRegistry = new PaimonMetricRegistry();
            PaimonMetricRegistry writeCommitRegistry = new PaimonMetricRegistry();
            PaimonMetricRegistry compactionRegistry = new PaimonMetricRegistry();
            PaimonMetricRegistry compactionCommitRegistry = new PaimonMetricRegistry();
            SamplingState samplingState = new SamplingState();
            samplingState.writeStartNanos = System.nanoTime();
            PushGatewayMetricPusher metricPusher =
                    pushgatewayUrl == null || pushgatewayUrl.isEmpty()
                            ? null
                            : new PushGatewayMetricPusher(pushgatewayUrl);
            ScheduledExecutorService sampler =
                    startPeriodicSampler(
                            runId,
                            config,
                            "java",
                            samplingState,
                            metricPusher,
                            writeRegistry,
                            writeCommitRegistry,
                            compactionRegistry,
                            compactionCommitRegistry);

            try {
                long commitIdentifier = 0L;
                long rowsCompleted = 0L;
                long writeStart = samplingState.writeStartNanos;
                for (int batchIndex = 0; batchIndex < config.batchFiles.size(); batchIndex++) {
                    Path batchFile = config.batchFiles.get(batchIndex);
                    rowsCompleted += writeBatch(
                            table,
                            batchFile,
                            commitIdentifier,
                            commitUser,
                            writeRegistry,
                            writeCommitRegistry);
                    samplingState.batchIndex = batchIndex;
                    samplingState.rowsCompleted = rowsCompleted;
                    commitIdentifier++;
                }
                double writeSeconds = (System.nanoTime() - writeStart) / 1_000_000_000.0d;
                samplingState.completedWriteSeconds = writeSeconds;
                samplingState.writeComplete = true;
                samplingState.phase = "compaction";
                samplingState.batchIndex = config.batchFiles.size();
                samplingState.compactionStarted = true;
                samplingState.compactionStartNanos = System.nanoTime();

                long compactStart = samplingState.compactionStartNanos;
                compactTable(
                        table,
                        compactBucket,
                        fullCompaction,
                        commitIdentifier,
                        commitUser,
                        compactionRegistry,
                        compactionCommitRegistry);
                double compactionSeconds = (System.nanoTime() - compactStart) / 1_000_000_000.0d;
                Table refreshed = PkBenchmarkSupport.getTable(catalog, identifier);
                Optional<Snapshot> latestSnapshot = refreshed.latestSnapshot();
                Map<String, Object> paimonMetrics = new LinkedHashMap<String, Object>();
                paimonMetrics.put("write", writeRegistry.snapshot());
                paimonMetrics.put("write_commit", writeCommitRegistry.snapshot());
                paimonMetrics.put("compaction", compactionRegistry.snapshot());
                paimonMetrics.put("compaction_commit", compactionCommitRegistry.snapshot());

                Map<String, Object> values = new HashMap<String, Object>();
                values.put("engine", "java");
                values.put("run_id", runId);
                values.put("workload_name", config.workloadName);
                values.put("database", config.database);
                values.put("table", config.table);
                values.put("rows", Long.valueOf(config.totalRows));
                values.put("batch_count", Integer.valueOf(config.batchFiles.size()));
                values.put("write_seconds", Double.valueOf(writeSeconds));
                values.put("compaction_seconds", Double.valueOf(compactionSeconds));
                values.put(
                        "write_throughput_rows_per_second",
                        Double.valueOf(writeSeconds > 0.0d ? config.totalRows / writeSeconds : 0.0d));
                values.put("latest_snapshot_id",
                        Long.valueOf(latestSnapshot.isPresent() ? latestSnapshot.get().id() : -1L));
                values.put("paimon_metrics", paimonMetrics);

                Files.write(metricsOutput,
                        PkBenchmarkSupport.toJson(values).getBytes(StandardCharsets.UTF_8));
            } finally {
                stopPeriodicSampler(sampler);
            }
        }
    }

    private static int writeBatch(
            Table table,
            Path batchFile,
            long commitIdentifier,
            String commitUser,
            PaimonMetricRegistry writeRegistry,
            PaimonMetricRegistry commitRegistry)
            throws Exception {
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder().withCommitUser(commitUser);
        try (StreamTableWrite write =
                        (StreamTableWrite) writeBuilder.newWrite().withMetricRegistry(writeRegistry);
                StreamTableCommit commit =
                        (StreamTableCommit) writeBuilder.newCommit().withMetricRegistry(commitRegistry)) {
            List<PkBenchmarkSupport.WorkloadRow> rows = PkBenchmarkSupport.loadBatch(batchFile);
            for (PkBenchmarkSupport.WorkloadRow row : rows) {
                write.write(row.toGenericRow());
            }
            List<CommitMessage> messages = write.prepareCommit(false, commitIdentifier);
            commit.commit(commitIdentifier, messages);
            return rows.size();
        }
    }

    private static void compactTable(
            Table table,
            int bucket,
            boolean fullCompaction,
            long commitIdentifier,
            String commitUser,
            PaimonMetricRegistry writeRegistry,
            PaimonMetricRegistry commitRegistry)
            throws Exception {
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder().withCommitUser(commitUser);
        try (StreamTableWrite write =
                        (StreamTableWrite) writeBuilder.newWrite().withMetricRegistry(writeRegistry);
                StreamTableCommit commit =
                        (StreamTableCommit) writeBuilder.newCommit().withMetricRegistry(commitRegistry)) {
            write.compact(BinaryRow.EMPTY_ROW, bucket, fullCompaction);
            List<CommitMessage> messages = write.prepareCommit(true, commitIdentifier);
            commit.commit(commitIdentifier, messages);
        }
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> parsed = new HashMap<String, String>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            parsed.put(args[i], args[i + 1]);
        }
        return parsed;
    }

    private static String requireArg(Map<String, String> args, String key) {
        String value = args.get(key);
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException("Missing required argument: " + key);
        }
        return value;
    }

    private static ScheduledExecutorService startPeriodicSampler(
            final String runId,
            final PkBenchmarkSupport.WorkloadConfig config,
            final String engine,
            final SamplingState state,
            final PushGatewayMetricPusher metricPusher,
            final PaimonMetricRegistry writeRegistry,
            final PaimonMetricRegistry writeCommitRegistry,
            final PaimonMetricRegistry compactionRegistry,
            final PaimonMetricRegistry compactionCommitRegistry) {
        if (metricPusher == null) {
            return null;
        }
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        executor.scheduleAtFixedRate(
                new Runnable() {
                    @Override
                    public void run() {
                        try {
                            String phase = state.phase;
                            double writeSeconds =
                                    state.writeComplete
                                            ? state.completedWriteSeconds
                                            : (System.nanoTime() - state.writeStartNanos) / 1_000_000_000.0d;
                            double compactionSeconds =
                                    state.compactionStarted
                                            ? (System.nanoTime() - state.compactionStartNanos)
                                                    / 1_000_000_000.0d
                                            : 0.0d;
                            Map<String, Object> metrics = new LinkedHashMap<String, Object>();
                            metrics.put(
                                    "compaction".equals(phase) ? "compaction" : "write",
                                    "compaction".equals(phase)
                                            ? compactionRegistry.snapshot()
                                            : writeRegistry.snapshot());
                            metrics.put(
                                    "compaction".equals(phase) ? "compaction_commit" : "write_commit",
                                    "compaction".equals(phase)
                                            ? compactionCommitRegistry.snapshot()
                                            : writeCommitRegistry.snapshot());
                            metricPusher.push(
                                    runId,
                                    engine,
                                    config,
                                    phase,
                                    state.rowsCompleted,
                                    state.batchIndex,
                                    writeSeconds,
                                    compactionSeconds,
                                    metrics);
                        } catch (Exception e) {
                            // Keep benchmark execution alive if PushGateway is temporarily unavailable.
                        }
                    }
                },
                1L,
                1L,
                TimeUnit.SECONDS);
        return executor;
    }

    private static void stopPeriodicSampler(ScheduledExecutorService sampler) throws InterruptedException {
        if (sampler == null) {
            return;
        }
        sampler.shutdownNow();
        sampler.awaitTermination(5L, TimeUnit.SECONDS);
    }

    private PkUpsertBenchmark() {
    }
}
