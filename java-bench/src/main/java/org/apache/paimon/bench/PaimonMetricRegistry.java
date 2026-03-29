package org.apache.paimon.bench;

import org.apache.paimon.metrics.Counter;
import org.apache.paimon.metrics.Gauge;
import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.HistogramStatistics;
import org.apache.paimon.metrics.Metric;
import org.apache.paimon.metrics.MetricGroup;
import org.apache.paimon.metrics.MetricGroupImpl;
import org.apache.paimon.metrics.MetricRegistry;

import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

final class PaimonMetricRegistry implements MetricRegistry {

    private final Map<String, MetricGroupImpl> groups = new LinkedHashMap<String, MetricGroupImpl>();

    @Override
    public synchronized MetricGroup createMetricGroup(String groupName, Map<String, String> variables) {
        Map<String, String> safeVariables =
                variables == null ? new HashMap<String, String>() : variables;
        String groupKey = groupKey(groupName, safeVariables);
        MetricGroupImpl group = groups.get(groupKey);
        if (group == null) {
            Map<String, String> copiedVariables = new TreeMap<String, String>(safeVariables);
            group = new MetricGroupImpl(groupName, copiedVariables);
            groups.put(groupKey, group);
        }
        return group;
    }

    synchronized Map<String, Object> snapshot() {
        Map<String, Object> snapshot = new TreeMap<String, Object>();
        for (Map.Entry<String, MetricGroupImpl> groupEntry : groups.entrySet()) {
            String prefix = groupEntry.getKey();
            Map<String, Metric> metrics = new TreeMap<String, Metric>(groupEntry.getValue().getMetrics());
            for (Map.Entry<String, Metric> metricEntry : metrics.entrySet()) {
                flattenMetric(snapshot, prefix, metricEntry.getKey(), metricEntry.getValue());
            }
        }
        return snapshot;
    }

    private static void flattenMetric(
            Map<String, Object> values, String prefix, String metricName, Metric metric) {
        String baseKey = prefix + "." + metricName;
        if (metric instanceof Counter) {
            values.put(baseKey, Long.valueOf(((Counter) metric).getCount()));
            return;
        }
        if (metric instanceof Histogram) {
            Histogram histogram = (Histogram) metric;
            values.put(baseKey + ".count", Long.valueOf(histogram.getCount()));
            try {
                HistogramStatistics statistics = histogram.getStatistics();
                values.put(baseKey + ".min", Long.valueOf(statistics.getMin()));
                values.put(baseKey + ".max", Long.valueOf(statistics.getMax()));
                values.put(baseKey + ".mean", Double.valueOf(statistics.getMean()));
                values.put(baseKey + ".p50", Double.valueOf(statistics.getQuantile(0.50d)));
                values.put(baseKey + ".p90", Double.valueOf(statistics.getQuantile(0.90d)));
                values.put(baseKey + ".p95", Double.valueOf(statistics.getQuantile(0.95d)));
                values.put(baseKey + ".p99", Double.valueOf(statistics.getQuantile(0.99d)));
                values.put(baseKey + ".stddev", Double.valueOf(statistics.getStdDev()));
            } catch (RuntimeException error) {
                values.put(baseKey + ".statistics_error", error.getClass().getName());
            } catch (LinkageError error) {
                values.put(baseKey + ".statistics_error", error.getClass().getName());
            }
            return;
        }
        if (metric instanceof Gauge) {
            Object gaugeValue = ((Gauge<?>) metric).getValue();
            if (gaugeValue == null
                    || gaugeValue instanceof Number
                    || gaugeValue instanceof Boolean
                    || gaugeValue instanceof String) {
                values.put(baseKey, gaugeValue);
            } else {
                values.put(baseKey, String.valueOf(gaugeValue));
            }
        }
    }

    private static String groupKey(String groupName, Map<String, String> variables) {
        if (variables.isEmpty()) {
            return groupName;
        }
        Map<String, String> sorted = new TreeMap<String, String>(variables);
        StringBuilder builder = new StringBuilder(groupName);
        builder.append('{');
        int index = 0;
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            if (index > 0) {
                builder.append(',');
            }
            builder.append(entry.getKey()).append('=').append(entry.getValue());
            index++;
        }
        builder.append('}');
        return builder.toString();
    }
}
