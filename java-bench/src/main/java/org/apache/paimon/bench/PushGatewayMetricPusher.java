package org.apache.paimon.bench;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.util.Map;
import java.util.TreeMap;

final class PushGatewayMetricPusher {

    private final String pushgatewayUrl;

    PushGatewayMetricPusher(String pushgatewayUrl) {
        this.pushgatewayUrl = pushgatewayUrl;
    }

    void push(
            String runId,
            String engine,
            PkBenchmarkSupport.WorkloadConfig config,
            String phase,
            long rowsCompleted,
            int batchIndex,
            double writeSeconds,
            double compactionSeconds,
            Map<String, Object> paimonMetrics)
            throws Exception {
        String labels =
                labels(
                        runId,
                        engine,
                        config.workloadName,
                        config.database,
                        config.table,
                        phase);
        StringBuilder payload = new StringBuilder();
        appendGauge(payload, "paimon_bench_rows_completed", labels, rowsCompleted);
        appendGauge(payload, "paimon_bench_rows_total", labels, config.totalRows);
        appendGauge(payload, "paimon_bench_batch_index", labels, batchIndex);
        appendGauge(payload, "paimon_bench_batch_count", labels, config.batchFiles.size());
        appendGauge(payload, "paimon_bench_write_seconds", labels, writeSeconds);
        appendGauge(payload, "paimon_bench_compaction_seconds", labels, compactionSeconds);

        for (Map.Entry<String, Object> entry : new TreeMap<String, Object>(paimonMetrics).entrySet()) {
            flatten(payload, labels, entry.getKey(), entry.getValue());
        }

        String target =
                pushgatewayUrl
                        + "/metrics/job/paimon_bench/engine/"
                        + encode(engine)
                        + "/run_id/"
                        + encode(runId);
        HttpURLConnection connection = (HttpURLConnection) new URL(target).openConnection();
        connection.setRequestMethod("PUT");
        connection.setDoOutput(true);
        connection.setConnectTimeout(5000);
        connection.setReadTimeout(5000);
        connection.setRequestProperty("Content-Type", "text/plain; version=0.0.4");
        byte[] bytes = payload.toString().getBytes("UTF-8");
        connection.setFixedLengthStreamingMode(bytes.length);
        try (OutputStream out = connection.getOutputStream()) {
            out.write(bytes);
        }
        int status = connection.getResponseCode();
        if (status >= 300) {
            throw new RuntimeException("PushGateway returned HTTP " + status);
        }
    }

    private static void flatten(StringBuilder payload, String labels, String prefix, Object value) {
        if (value instanceof Map<?, ?>) {
            Map<String, Object> sorted = new TreeMap<String, Object>();
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                sorted.put(String.valueOf(entry.getKey()), entry.getValue());
            }
            for (Map.Entry<String, Object> entry : sorted.entrySet()) {
                String nested = prefix.isEmpty() ? entry.getKey() : prefix + "." + entry.getKey();
                flatten(payload, labels, nested, entry.getValue());
            }
            return;
        }
        if (value instanceof Number) {
            String metricName = "paimon_bench_" + sanitizeMetricName(prefix);
            appendGauge(payload, metricName, labels, value);
            appendGauge(
                    payload,
                    "paimon_bench_metric_value",
                    labels + ",metric_key=\"" + escape(prefix) + "\"",
                    value);
        }
    }

    private static void appendGauge(StringBuilder payload, String metricName, String labels, Object value) {
        payload.append(metricName).append('{').append(labels).append("} ").append(String.valueOf(value)).append('\n');
    }

    private static String labels(
            String runId, String engine, String workloadName, String database, String table, String phase) {
        return "run_id=\""
                + escape(runId)
                + "\",engine=\""
                + escape(engine)
                + "\",workload_name=\""
                + escape(workloadName)
                + "\",database=\""
                + escape(database)
                + "\",table=\""
                + escape(table)
                + "\",phase=\""
                + escape(phase)
                + "\"";
    }

    private static String sanitizeMetricName(String metricName) {
        return metricName.replaceAll("[^A-Za-z0-9_]", "_").replaceAll("_+", "_").toLowerCase();
    }

    private static String encode(String value) throws Exception {
        return URLEncoder.encode(value, "UTF-8");
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
