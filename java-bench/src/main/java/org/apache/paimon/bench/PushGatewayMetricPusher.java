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
            Map<String, Object> paimonMetrics)
            throws Exception {
        String labels = runLabels(runId, engine, config.workloadName, config.database, config.table);
        StringBuilder payload = new StringBuilder();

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
            String metricName = "paimon_" + normalizeMetricName(prefix);
            appendGauge(payload, metricName, labels, value);
        }
    }

    private static void appendGauge(StringBuilder payload, String metricName, String labels, Object value) {
        payload.append(metricName).append('{').append(labels).append("} ").append(String.valueOf(value)).append('\n');
    }

    private static String runLabels(
            String runId, String engine, String workloadName, String database, String table) {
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
                + "\"";
    }

    private static String normalizeMetricName(String metricName) {
        String normalized = metricName.replaceAll("\\{[^}]*\\}", "");
        normalized = normalized.replaceAll("\\.commit\\.", ".");
        normalized = normalized.replaceAll("\\.compaction\\.", ".");
        normalized = normalized.replaceAll("[^A-Za-z0-9_]", "_").replaceAll("_+", "_").toLowerCase();
        normalized = normalized.replaceAll("^_+", "").replaceAll("_+$", "");
        return normalized;
    }

    private static String encode(String value) throws Exception {
        return URLEncoder.encode(value, "UTF-8");
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
