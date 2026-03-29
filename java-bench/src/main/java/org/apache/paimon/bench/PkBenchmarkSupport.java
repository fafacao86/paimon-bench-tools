package org.apache.paimon.bench;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.types.DataTypes;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.StandardOpenOption;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.PathMatcher;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

final class PkBenchmarkSupport {

    static final class WorkloadRow {
        final long pk;
        final long seq;
        final int v1;
        final double v2;
        final String payload;

        WorkloadRow(long pk, long seq, int v1, double v2, String payload) {
            this.pk = pk;
            this.seq = seq;
            this.v1 = v1;
            this.v2 = v2;
            this.payload = payload;
        }

        GenericRow toGenericRow() {
            return GenericRow.of(
                    Long.valueOf(pk),
                    Long.valueOf(seq),
                    Integer.valueOf(v1),
                    Double.valueOf(v2),
                    BinaryString.fromString(payload));
        }
    }

    static final class WorkloadConfig {
        String workloadName = "pk_upsert_l0_compaction";
        String database = "bench";
        String table = "pk_table";
        String fileFormat = "parquet";
        int bucket = 1;
        long totalRows = 0L;
        java.nio.file.Path workloadDir;
        List<java.nio.file.Path> batchFiles = Collections.emptyList();
        Map<String, String> catalogOptions = new HashMap<String, String>();
        Map<String, String> tableOptions = new HashMap<String, String>();
        Map<String, String> javaOptions = new HashMap<String, String>();
        Map<String, String> cppOptions = new HashMap<String, String>();
    }

    static WorkloadConfig loadWorkload(java.nio.file.Path workloadDir) throws IOException {
        Properties properties = new Properties();
        try (BufferedReader reader =
                Files.newBufferedReader(workloadDir.resolve("workload.properties"), StandardCharsets.UTF_8)) {
            properties.load(reader);
        }

        WorkloadConfig config = new WorkloadConfig();
        config.workloadDir = workloadDir;
        config.workloadName = properties.getProperty("workload.name", config.workloadName);
        config.database = properties.getProperty("database", config.database);
        config.table = properties.getProperty("table", config.table);
        config.fileFormat = properties.getProperty("file.format", config.fileFormat);
        config.bucket = Integer.parseInt(properties.getProperty("bucket", "1"));
        config.totalRows = Long.parseLong(properties.getProperty("total.rows", "0"));

        for (String name : properties.stringPropertyNames()) {
            if (name.startsWith("catalog.option.")) {
                config.catalogOptions.put(
                        name.substring("catalog.option.".length()),
                        properties.getProperty(name));
            }
            if (name.startsWith("table.option.")) {
                config.tableOptions.put(name.substring("table.option.".length()), properties.getProperty(name));
            }
            if (name.startsWith("java.option.")) {
                config.javaOptions.put(name.substring("java.option.".length()), properties.getProperty(name));
            }
            if (name.startsWith("cpp.option.")) {
                config.cppOptions.put(name.substring("cpp.option.".length()), properties.getProperty(name));
            }
        }
        putIfAbsent(config.tableOptions, "bucket", Integer.toString(config.bucket));
        putIfAbsent(config.tableOptions, "file.format", config.fileFormat);

        final java.nio.file.Path dataDir = workloadDir.resolve("data");
        List<java.nio.file.Path> batchFiles = new ArrayList<java.nio.file.Path>();
        final PathMatcher matcher = workloadDir.getFileSystem().getPathMatcher("glob:batch-*.parquet");
        if (!Files.exists(dataDir)) {
            throw new IOException("Missing generated data directory: " + dataDir);
        }
        Files.walkFileTree(
                dataDir,
                new SimpleFileVisitor<java.nio.file.Path>() {
                    @Override
                    public FileVisitResult visitFile(java.nio.file.Path file, BasicFileAttributes attrs) {
                        if (matcher.matches(file.getFileName())) {
                            batchFiles.add(file);
                        }
                        return FileVisitResult.CONTINUE;
                    }
                });
        Collections.sort(batchFiles, Comparator.comparing(java.nio.file.Path::toString));
        if (batchFiles.isEmpty()) {
            throw new IOException("No batch-*.parquet files found in " + workloadDir);
        }
        config.batchFiles = batchFiles;
        return config;
    }

    static List<WorkloadRow> loadBatch(java.nio.file.Path file) throws IOException {
        List<WorkloadRow> rows = new ArrayList<WorkloadRow>();
        org.apache.hadoop.fs.Path parquetPath = new org.apache.hadoop.fs.Path(file.toUri());
        try (ParquetReader<Group> reader =
                ParquetReader.builder(new GroupReadSupport(), parquetPath)
                        .withConf(new Configuration(false))
                        .build()) {
            Group group;
            while ((group = reader.read()) != null) {
                rows.add(new WorkloadRow(
                        group.getLong("pk", 0),
                        group.getLong("seq", 0),
                        group.getInteger("v1", 0),
                        group.getDouble("v2", 0),
                        group.getString("payload", 0)));
            }
        }
        return rows;
    }

    static Catalog createCatalog(java.nio.file.Path warehouseDir) {
        return CatalogFactory.createCatalog(CatalogContext.create(new Path(warehouseDir.toUri())));
    }

    static Catalog createCatalog(java.nio.file.Path warehouseDir, Map<String, String> catalogOptions) {
        Options options = Options.fromMap(catalogOptions);
        if (!options.contains(CatalogOptions.WAREHOUSE)) {
            options.set(CatalogOptions.WAREHOUSE, warehouseDir.toUri().toString());
        }
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    static Identifier createTable(Catalog catalog, WorkloadConfig config) throws Exception {
        catalog.createDatabase(config.database, true);

        Schema.Builder builder = Schema.newBuilder();
        builder.column("pk", DataTypes.BIGINT());
        builder.column("seq", DataTypes.BIGINT());
        builder.column("v1", DataTypes.INT());
        builder.column("v2", DataTypes.DOUBLE());
        builder.column("payload", DataTypes.STRING());
        builder.primaryKey("pk");
        builder.options(config.tableOptions);

        Identifier identifier = Identifier.create(config.database, config.table);
        catalog.createTable(identifier, builder.build(), false);
        return identifier;
    }

    static Table getTable(Catalog catalog, Identifier identifier) throws Exception {
        return catalog.getTable(identifier);
    }

    static String getOption(Map<String, String> options, String key, String defaultValue) {
        String value = options.get(key);
        return value == null || value.isEmpty() ? defaultValue : value;
    }

    static boolean getBooleanOption(Map<String, String> options, String key, boolean defaultValue) {
        return Boolean.parseBoolean(getOption(options, key, Boolean.toString(defaultValue)));
    }

    static int getIntOption(Map<String, String> options, String key, int defaultValue) {
        return Integer.parseInt(getOption(options, key, Integer.toString(defaultValue)));
    }

    static void deleteRecursively(java.nio.file.Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        Files.walkFileTree(
                path,
                new SimpleFileVisitor<java.nio.file.Path>() {
                    @Override
                    public FileVisitResult visitFile(java.nio.file.Path file, BasicFileAttributes attrs)
                            throws IOException {
                        Files.deleteIfExists(file);
                        return FileVisitResult.CONTINUE;
                    }

                    @Override
                    public FileVisitResult postVisitDirectory(java.nio.file.Path dir, IOException exc)
                            throws IOException {
                        Files.deleteIfExists(dir);
                        return FileVisitResult.CONTINUE;
                    }
                });
    }

    static String toJson(Map<String, Object> values) {
        return renderJson(values, 0) + '\n';
    }

    static void appendJsonLine(java.nio.file.Path path, Map<String, Object> values) throws IOException {
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        Files.write(
                path,
                toJson(values).getBytes(StandardCharsets.UTF_8),
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND);
    }

    private static String renderJson(Object value, int indent) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Number || value instanceof Boolean) {
            return String.valueOf(value);
        }
        if (value instanceof Map<?, ?>) {
            StringBuilder builder = new StringBuilder();
            builder.append("{\n");
            List<String> keys = new ArrayList<String>();
            for (Object key : ((Map<?, ?>) value).keySet()) {
                keys.add(String.valueOf(key));
            }
            Collections.sort(keys);
            for (int i = 0; i < keys.size(); i++) {
                String key = keys.get(i);
                Object nestedValue = ((Map<?, ?>) value).get(key);
                builder.append(indent(indent + 1))
                        .append('"')
                        .append(escapeJson(key))
                        .append("\": ")
                        .append(renderJson(nestedValue, indent + 1));
                if (i + 1 < keys.size()) {
                    builder.append(',');
                }
                builder.append('\n');
            }
            builder.append(indent(indent)).append('}');
            return builder.toString();
        }
        if (value instanceof List<?>) {
            StringBuilder builder = new StringBuilder();
            builder.append("[\n");
            List<?> values = (List<?>) value;
            for (int i = 0; i < values.size(); i++) {
                builder.append(indent(indent + 1)).append(renderJson(values.get(i), indent + 1));
                if (i + 1 < values.size()) {
                    builder.append(',');
                }
                builder.append('\n');
            }
            builder.append(indent(indent)).append(']');
            return builder.toString();
        }
        return '"' + escapeJson(String.valueOf(value)) + '"';
    }

    private static String indent(int indent) {
        StringBuilder builder = new StringBuilder();
        for (int i = 0; i < indent; i++) {
            builder.append("  ");
        }
        return builder.toString();
    }

    private static String escapeJson(String value) {
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    private static void putIfAbsent(Map<String, String> map, String key, String value) {
        if (!map.containsKey(key)) {
            map.put(key, value);
        }
    }

    private PkBenchmarkSupport() {
    }
}
