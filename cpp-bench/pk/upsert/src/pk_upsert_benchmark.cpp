#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <atomic>
#include <map>
#include <memory>
#include <netdb.h>
#include <regex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <mutex>
#include <unistd.h>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/io/api.h"
#include "parquet/arrow/reader.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/common/metrics/metrics_impl.h"
#include "paimon/commit_context.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/disk/io_manager.h"
#include "paimon/file_store_commit.h"
#include "paimon/file_store_write.h"
#include "paimon/record_batch.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/write_context.h"

namespace fs = std::filesystem;

namespace {

struct WorkloadConfig {
    std::string workload_name = "pk_upsert_l0_compaction";
    std::string database = "bench";
    std::string table = "pk_table";
    std::string file_format = "parquet";
    int32_t bucket = 1;
    std::vector<fs::path> batches;
    std::map<std::string, std::string> catalog_options;
    std::map<std::string, std::string> table_options;
    std::map<std::string, std::string> java_options;
    std::map<std::string, std::string> cpp_options;
    int64_t total_rows = 0;
};

struct WriteResult {
    std::vector<std::shared_ptr<paimon::CommitMessage>> messages;
    std::shared_ptr<paimon::Metrics> metrics;
    int64_t rows = 0;
};

struct CommitResult {
    std::shared_ptr<paimon::Metrics> metrics;
};

struct SamplingState {
    std::mutex mutex;
    std::string phase = "write";
    int64_t batch_index = -1;
    int64_t rows_completed = 0;
    std::chrono::steady_clock::time_point write_start;
    std::chrono::steady_clock::time_point compaction_start;
    double completed_write_seconds = 0.0;
    bool write_complete = false;
    bool compaction_started = false;
};

struct PushGatewayTarget {
    std::string host;
    int port = 9091;
};

std::string Trim(const std::string& value) {
    const auto first = value.find_first_not_of(" \t\r\n");
    if (first == std::string::npos) {
        return "";
    }
    const auto last = value.find_last_not_of(" \t\r\n");
    return value.substr(first, last - first + 1);
}

std::string EscapeJson(const std::string& input) {
    std::ostringstream out;
    for (char ch : input) {
        switch (ch) {
            case '\\':
                out << "\\\\";
                break;
            case '"':
                out << "\\\"";
                break;
            case '\n':
                out << "\\n";
                break;
            case '\r':
                out << "\\r";
                break;
            case '\t':
                out << "\\t";
                break;
            default:
                out << ch;
                break;
        }
    }
    return out.str();
}

std::map<std::string, std::string> ReadProperties(const fs::path& file_path) {
    std::ifstream in(file_path);
    if (!in) {
        throw std::runtime_error("Unable to open properties file: " + file_path.string());
    }

    std::map<std::string, std::string> properties;
    std::string line;
    while (std::getline(in, line)) {
        const std::string trimmed = Trim(line);
        if (trimmed.empty() || trimmed[0] == '#') {
            continue;
        }
        const auto pos = trimmed.find('=');
        if (pos == std::string::npos) {
            continue;
        }
        properties[Trim(trimmed.substr(0, pos))] = Trim(trimmed.substr(pos + 1));
    }
    return properties;
}

std::string GetOption(const std::map<std::string, std::string>& options, const std::string& key,
                      const std::string& default_value) {
    const auto iter = options.find(key);
    if (iter == options.end() || iter->second.empty()) {
        return default_value;
    }
    return iter->second;
}

bool GetBoolOption(const std::map<std::string, std::string>& options, const std::string& key,
                   bool default_value) {
    const std::string value = GetOption(options, key, default_value ? "true" : "false");
    return value == "true" || value == "1" || value == "yes";
}

int32_t GetIntOption(const std::map<std::string, std::string>& options, const std::string& key,
                     int32_t default_value) {
    return static_cast<int32_t>(std::stoi(GetOption(options, key, std::to_string(default_value))));
}

WorkloadConfig LoadWorkload(const fs::path& workload_dir) {
    const auto properties = ReadProperties(workload_dir / "workload.properties");

    WorkloadConfig config;
    auto get = [&](const std::string& key, const std::string& default_value) {
        const auto iter = properties.find(key);
        return iter == properties.end() ? default_value : iter->second;
    };

    config.workload_name = get("workload.name", config.workload_name);
    config.database = get("database", config.database);
    config.table = get("table", config.table);
    config.file_format = get("file.format", config.file_format);
    config.bucket = std::stoi(get("bucket", "1"));
    config.total_rows = std::stoll(get("total.rows", "0"));

    for (const auto& entry : properties) {
        if (entry.first.rfind("catalog.option.", 0) == 0) {
            config.catalog_options[entry.first.substr(std::string("catalog.option.").size())] =
                entry.second;
        }
        const std::string prefix = "table.option.";
        if (entry.first.compare(0, prefix.size(), prefix) == 0) {
            config.table_options[entry.first.substr(prefix.size())] = entry.second;
        }
        if (entry.first.rfind("java.option.", 0) == 0) {
            config.java_options[entry.first.substr(std::string("java.option.").size())] = entry.second;
        }
        if (entry.first.rfind("cpp.option.", 0) == 0) {
            config.cpp_options[entry.first.substr(std::string("cpp.option.").size())] = entry.second;
        }
    }
    config.table_options.emplace("bucket", std::to_string(config.bucket));
    config.table_options.emplace("file.format", config.file_format);

    const fs::path data_dir = workload_dir / "data";
    if (!fs::exists(data_dir)) {
        throw std::runtime_error("Missing generated data directory: " + data_dir.string());
    }

    for (const auto& entry : fs::directory_iterator(data_dir)) {
        if (!entry.is_regular_file()) {
            continue;
        }
        const std::string file_name = entry.path().filename().string();
        if (file_name.rfind("batch-", 0) == 0 && entry.path().extension() == ".parquet") {
            config.batches.push_back(entry.path());
        }
    }

    std::sort(config.batches.begin(), config.batches.end());
    if (config.batches.empty()) {
        throw std::runtime_error("No batch-*.parquet files found in " + workload_dir.string());
    }
    return config;
}

std::shared_ptr<arrow::StructArray> LoadBatchArray(const fs::path& parquet_path) {
    auto input = arrow::io::ReadableFile::Open(parquet_path.string());
    if (!input.ok()) {
        throw std::runtime_error("Unable to open parquet batch: " + input.status().ToString());
    }

    std::unique_ptr<parquet::arrow::FileReader> file_reader;
    auto open_status =
        parquet::arrow::OpenFile(input.ValueOrDie(), arrow::default_memory_pool(), &file_reader);
    if (!open_status.ok()) {
        throw std::runtime_error("Unable to create parquet reader: " + open_status.ToString());
    }

    std::shared_ptr<arrow::Table> table;
    auto read_status = file_reader->ReadTable(&table);
    if (!read_status.ok()) {
        throw std::runtime_error("Unable to read parquet batch: " + read_status.ToString());
    }

    auto combined_result = table->CombineChunks(arrow::default_memory_pool());
    if (!combined_result.ok()) {
        throw std::runtime_error("Unable to combine parquet chunks: " +
                                 combined_result.status().ToString());
    }
    std::shared_ptr<arrow::Table> combined = combined_result.ValueOrDie();

    if (combined->num_columns() != 5) {
        throw std::runtime_error("Unexpected parquet schema in " + parquet_path.string());
    }

    std::vector<std::shared_ptr<arrow::Array>> fields;
    fields.reserve(static_cast<size_t>(combined->num_columns()));
    for (int column_index = 0; column_index < combined->num_columns(); ++column_index) {
        if (combined->column(column_index)->num_chunks() != 1) {
            throw std::runtime_error("Combined parquet table still has multiple chunks");
        }
        fields.push_back(combined->column(column_index)->chunk(0));
    }

    auto struct_result = arrow::StructArray::Make(fields, combined->schema()->fields());
    if (!struct_result.ok()) {
        throw std::runtime_error("Unable to build Arrow struct array: " +
                                 struct_result.status().ToString());
    }
    return struct_result.ValueOrDie();
}

std::unique_ptr<paimon::RecordBatch> BuildRecordBatch(const std::shared_ptr<arrow::StructArray>& array) {
    auto c_array = std::make_unique<ArrowArray>();
    if (!arrow::ExportArray(*array, c_array.get()).ok()) {
        throw std::runtime_error("Unable to export Arrow array");
    }

    paimon::RecordBatchBuilder batch_builder(c_array.get());
    paimon::Result<std::unique_ptr<paimon::RecordBatch>> result =
        batch_builder.SetPartition({}).SetBucket(0).Finish();
    if (!result.ok()) {
        throw std::runtime_error(result.status().ToString());
    }
    c_array.release();
    return std::move(result).value();
}

std::shared_ptr<paimon::Metrics> CreateMetricsAccumulator() {
    return std::make_shared<paimon::MetricsImpl>();
}

void MergeMetrics(const std::shared_ptr<paimon::Metrics>& aggregate,
                  const std::shared_ptr<paimon::Metrics>& metrics) {
    if (aggregate && metrics) {
        aggregate->Merge(metrics);
    }
}

void OverwriteMetrics(const std::shared_ptr<paimon::Metrics>& aggregate,
                      const std::shared_ptr<paimon::Metrics>& metrics) {
    if (!aggregate || !metrics) {
        return;
    }
    auto aggregate_impl = std::dynamic_pointer_cast<paimon::MetricsImpl>(aggregate);
    if (aggregate_impl) {
        aggregate_impl->Overwrite(metrics);
        return;
    }
    aggregate->Merge(metrics);
}

std::string PercentEncode(const std::string& value) {
    static const char* hex = "0123456789ABCDEF";
    std::string encoded;
    for (unsigned char ch : value) {
        if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') ||
            ch == '-' || ch == '_' || ch == '.' || ch == '~') {
            encoded.push_back(static_cast<char>(ch));
        } else {
            encoded.push_back('%');
            encoded.push_back(hex[(ch >> 4) & 0x0F]);
            encoded.push_back(hex[ch & 0x0F]);
        }
    }
    return encoded;
}

PushGatewayTarget ParsePushGatewayUrl(const std::string& url) {
    const std::string prefix = "http://";
    if (url.compare(0, prefix.size(), prefix) != 0) {
        throw std::runtime_error("Only http:// PushGateway URLs are supported");
    }
    const std::string rest = url.substr(prefix.size());
    const size_t slash = rest.find('/');
    const std::string host_port = slash == std::string::npos ? rest : rest.substr(0, slash);
    const size_t colon = host_port.find(':');
    PushGatewayTarget target;
    target.host = colon == std::string::npos ? host_port : host_port.substr(0, colon);
    target.port = colon == std::string::npos ? 9091 : std::stoi(host_port.substr(colon + 1));
    return target;
}

void AppendGauge(std::ostringstream& payload, const std::string& name, const std::string& labels,
                 double value) {
    payload << name << '{' << labels << "} " << value << '\n';
}

std::string NormalizeMetricName(std::string metric_name) {
    metric_name = std::regex_replace(metric_name, std::regex("\\{[^}]*\\}"), "");
    while (metric_name.find(".commit.") != std::string::npos) {
        metric_name.replace(metric_name.find(".commit."), 8, ".");
    }
    while (metric_name.find(".compaction.") != std::string::npos) {
        metric_name.replace(metric_name.find(".compaction."), 12, ".");
    }
    std::string normalized;
    normalized.reserve(metric_name.size());
    bool previous_was_underscore = false;
    for (unsigned char ch : metric_name) {
        const bool is_alnum = (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
                              (ch >= '0' && ch <= '9');
        if (is_alnum) {
            normalized.push_back(static_cast<char>(std::tolower(ch)));
            previous_was_underscore = false;
        } else if (!previous_was_underscore) {
            normalized.push_back('_');
            previous_was_underscore = true;
        }
    }
    while (!normalized.empty() && normalized.front() == '_') {
        normalized.erase(normalized.begin());
    }
    while (!normalized.empty() && normalized.back() == '_') {
        normalized.pop_back();
    }
    return normalized;
}

std::string RunLabels(const std::string& run_id, const WorkloadConfig& config,
                      const std::string& engine) {
    return "run_id=\"" + EscapeJson(run_id) + "\",engine=\"" + EscapeJson(engine) +
           "\",workload_name=\"" + EscapeJson(config.workload_name) + "\",database=\"" +
           EscapeJson(config.database) + "\",table=\"" + EscapeJson(config.table) + "\"";
}

void AppendFlatMetrics(std::ostringstream& payload, const std::string& labels,
                       const std::string& prefix,
                       const std::shared_ptr<paimon::Metrics>& metrics) {
    if (!metrics) {
        return;
    }
    for (const auto& entry : metrics->GetAllCounters()) {
        AppendGauge(payload, "paimon_" + NormalizeMetricName(prefix + entry.first), labels,
                    static_cast<double>(entry.second));
    }
    for (const auto& entry : metrics->GetAllGauges()) {
        AppendGauge(payload, "paimon_" + NormalizeMetricName(prefix + entry.first), labels, entry.second);
    }
    for (const auto& entry : metrics->GetAllHistogramStats()) {
        AppendGauge(payload, "paimon_" + NormalizeMetricName(prefix + entry.first + ".count"), labels,
                    static_cast<double>(entry.second.count));
        AppendGauge(payload, "paimon_" + NormalizeMetricName(prefix + entry.first + ".p95"), labels,
                    entry.second.p95);
        AppendGauge(payload, "paimon_" + NormalizeMetricName(prefix + entry.first + ".p99"), labels,
                    entry.second.p99);
    }
}

void PushMetricsToGateway(const PushGatewayTarget& target, const std::string& run_id,
                          const WorkloadConfig& config, const std::string& engine,
                          const std::shared_ptr<paimon::Metrics>& phase_metrics,
                          const std::shared_ptr<paimon::Metrics>& commit_metrics,
                          const std::string& phase_prefix,
                          const std::string& commit_prefix) {
    const std::string labels = RunLabels(run_id, config, engine);
    std::ostringstream payload;
    AppendFlatMetrics(payload, labels, phase_prefix, phase_metrics);
    AppendFlatMetrics(payload, labels, commit_prefix, commit_metrics);

    addrinfo hints {};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* result = nullptr;
    if (getaddrinfo(target.host.c_str(), std::to_string(target.port).c_str(), &hints, &result) != 0) {
        throw std::runtime_error("getaddrinfo failed");
    }
    int socket_fd = -1;
    for (addrinfo* current = result; current != nullptr; current = current->ai_next) {
        socket_fd = socket(current->ai_family, current->ai_socktype, current->ai_protocol);
        if (socket_fd == -1) {
            continue;
        }
        if (connect(socket_fd, current->ai_addr, current->ai_addrlen) == 0) {
            break;
        }
        close(socket_fd);
        socket_fd = -1;
    }
    freeaddrinfo(result);
    if (socket_fd == -1) {
        throw std::runtime_error("Unable to connect to PushGateway");
    }

    const std::string body = payload.str();
    const std::string path = "/metrics/job/paimon_bench/engine/" + PercentEncode(engine) +
                             "/run_id/" + PercentEncode(run_id);
    std::ostringstream request;
    request << "PUT " << path << " HTTP/1.1\r\n";
    request << "Host: " << target.host << ":" << target.port << "\r\n";
    request << "Content-Type: text/plain; version=0.0.4\r\n";
    request << "Content-Length: " << body.size() << "\r\n";
    request << "Connection: close\r\n\r\n";
    request << body;
    const std::string request_text = request.str();
    send(socket_fd, request_text.data(), request_text.size(), 0);
    char response[128];
    const ssize_t received = recv(socket_fd, response, sizeof(response) - 1, 0);
    close(socket_fd);
    if (received <= 0) {
        throw std::runtime_error("No response from PushGateway");
    }
    response[received] = '\0';
    if (std::string(response).find(" 2") == std::string::npos) {
        throw std::runtime_error("PushGateway rejected metrics");
    }
}

std::unique_ptr<std::thread> StartPeriodicSampler(
    const std::string& pushgateway_url, const std::string& run_id, const WorkloadConfig& config,
    const std::string& engine, SamplingState* state,
    const std::shared_ptr<paimon::Metrics>& write_metrics,
    const std::shared_ptr<paimon::Metrics>& write_commit_metrics,
    const std::shared_ptr<paimon::Metrics>& compaction_metrics,
    const std::shared_ptr<paimon::Metrics>& compaction_commit_metrics, std::atomic<bool>* stop) {
    if (pushgateway_url.empty()) {
        return nullptr;
    }
    const PushGatewayTarget target = ParsePushGatewayUrl(pushgateway_url);
    return std::make_unique<std::thread>(
        [target, run_id, config, engine, state, write_metrics, write_commit_metrics,
         compaction_metrics, compaction_commit_metrics, stop]() {
            while (!stop->load()) {
                std::this_thread::sleep_for(std::chrono::seconds(1));
                if (stop->load()) {
                    break;
                }

                try {
                    const std::string labels = RunLabels(run_id, config, engine);
                    std::ostringstream payload;
                    AppendFlatMetrics(payload, labels, "write.", write_metrics);
                    AppendFlatMetrics(payload, labels, "write_commit.", write_commit_metrics);
                    AppendFlatMetrics(payload, labels, "compaction.", compaction_metrics);
                    AppendFlatMetrics(payload, labels, "compaction_commit.", compaction_commit_metrics);

                    addrinfo hints {};
                    hints.ai_family = AF_UNSPEC;
                    hints.ai_socktype = SOCK_STREAM;
                    addrinfo* result = nullptr;
                    if (getaddrinfo(target.host.c_str(), std::to_string(target.port).c_str(), &hints,
                                    &result) != 0) {
                        throw std::runtime_error("getaddrinfo failed");
                    }
                    int socket_fd = -1;
                    for (addrinfo* current = result; current != nullptr; current = current->ai_next) {
                        socket_fd =
                            socket(current->ai_family, current->ai_socktype, current->ai_protocol);
                        if (socket_fd == -1) {
                            continue;
                        }
                        if (connect(socket_fd, current->ai_addr, current->ai_addrlen) == 0) {
                            break;
                        }
                        close(socket_fd);
                        socket_fd = -1;
                    }
                    freeaddrinfo(result);
                    if (socket_fd == -1) {
                        throw std::runtime_error("Unable to connect to PushGateway");
                    }

                    const std::string body = payload.str();
                    const std::string path = "/metrics/job/paimon_bench/engine/" +
                                             PercentEncode(engine) + "/run_id/" +
                                             PercentEncode(run_id);
                    std::ostringstream request;
                    request << "PUT " << path << " HTTP/1.1\r\n";
                    request << "Host: " << target.host << ":" << target.port << "\r\n";
                    request << "Content-Type: text/plain; version=0.0.4\r\n";
                    request << "Content-Length: " << body.size() << "\r\n";
                    request << "Connection: close\r\n\r\n";
                    request << body;
                    const std::string request_text = request.str();
                    send(socket_fd, request_text.data(), request_text.size(), 0);
                    char response[128];
                    const ssize_t received = recv(socket_fd, response, sizeof(response) - 1, 0);
                    close(socket_fd);
                    if (received <= 0) {
                        throw std::runtime_error("No response from PushGateway");
                    }
                    response[received] = '\0';
                    if (std::string(response).find(" 2") == std::string::npos) {
                        throw std::runtime_error("PushGateway rejected metrics");
                    }
                } catch (...) {
                }
            }
        });
}

void CheckStatus(const paimon::Status& status, const std::string& message) {
    if (!status.ok()) {
        throw std::runtime_error(message + ": " + status.ToString());
    }
}

template <typename T>
T Unwrap(paimon::Result<T> result, const std::string& message) {
    if (!result.ok()) {
        throw std::runtime_error(message + ": " + result.status().ToString());
    }
    return std::move(result).value();
}

WriteResult WriteBatch(
    const std::string& table_path, const std::map<std::string, std::string>& table_options,
    const fs::path& batch_path, int64_t commit_identifier, const std::shared_ptr<paimon::IOManager>& io_manager,
    const std::string& commit_user, bool streaming_mode) {
    paimon::WriteContextBuilder builder(table_path, commit_user);
    auto write_context = Unwrap(
        builder.SetOptions(table_options).WithStreamingMode(streaming_mode).WithIOManager(io_manager).Finish(),
        "Unable to create write context");
    auto write = Unwrap(paimon::FileStoreWrite::Create(std::move(write_context)),
                        "Unable to create file store write");

    std::shared_ptr<arrow::StructArray> batch_array = LoadBatchArray(batch_path);
    const int64_t row_count = batch_array->length();
    auto record_batch = BuildRecordBatch(batch_array);
    CheckStatus(write->Write(std::move(record_batch)), "Unable to write batch");
    auto messages = Unwrap(write->PrepareCommit(false, commit_identifier),
                           "Unable to prepare batch commit");
    auto metrics = write->GetMetrics();
    CheckStatus(write->Close(), "Unable to close writer");
    return {std::move(messages), metrics, row_count};
}

WriteResult CompactTable(
    const std::string& table_path, const std::map<std::string, std::string>& table_options,
    int64_t commit_identifier, const std::shared_ptr<paimon::IOManager>& io_manager,
    const std::string& commit_user, bool streaming_mode, int32_t compact_bucket, bool full_compaction) {
    paimon::WriteContextBuilder builder(table_path, commit_user);
    auto write_context = Unwrap(
        builder.SetOptions(table_options).WithStreamingMode(streaming_mode).WithIOManager(io_manager).Finish(),
        "Unable to create compaction write context");
    auto write = Unwrap(paimon::FileStoreWrite::Create(std::move(write_context)),
                        "Unable to create compaction writer");
    CheckStatus(write->Compact({}, compact_bucket, full_compaction), "Unable to start compaction");
    auto messages = Unwrap(write->PrepareCommit(true, commit_identifier),
                           "Unable to prepare compaction commit");
    auto metrics = write->GetMetrics();
    CheckStatus(write->Close(), "Unable to close compaction writer");
    return {std::move(messages), metrics};
}

CommitResult CommitMessages(const std::string& table_path,
                            const std::map<std::string, std::string>& table_options,
                            const std::vector<std::shared_ptr<paimon::CommitMessage>>& messages,
                            const std::string& commit_user, bool enable_pk_commit,
                            bool enable_object_store_commit) {
    std::map<std::string, std::string> commit_options = table_options;
    if (enable_pk_commit) {
        commit_options["enable-pk-commit-in-inte-test"] = "";
    }
    if (enable_object_store_commit) {
        commit_options["enable-object-store-commit-in-inte-test"] = "";
    }

    paimon::CommitContextBuilder builder(table_path, commit_user);
    auto commit_context =
        Unwrap(builder.SetOptions(commit_options).IgnoreEmptyCommit(false).Finish(),
               "Unable to create commit context");
    auto commit = Unwrap(paimon::FileStoreCommit::Create(std::move(commit_context)),
                         "Unable to create file store commit");
    CheckStatus(commit->Commit(messages), "Unable to commit messages");
    return {commit->GetCommitMetrics()};
}

void CreateTable(const fs::path& warehouse_root, const WorkloadConfig& config) {
    arrow::FieldVector fields = {
        arrow::field("pk", arrow::int64()),
        arrow::field("seq", arrow::int64()),
        arrow::field("v1", arrow::int32()),
        arrow::field("v2", arrow::float64()),
        arrow::field("payload", arrow::utf8())};
    auto schema = arrow::schema(fields);
    ArrowSchema c_schema;
    if (!arrow::ExportSchema(*schema, &c_schema).ok()) {
        throw std::runtime_error("Unable to export Arrow schema");
    }

    auto catalog =
        Unwrap(paimon::Catalog::Create(warehouse_root.string(), config.catalog_options),
               "Unable to create catalog");
    CheckStatus(catalog->CreateDatabase(config.database, {}, true), "Unable to create database");
    CheckStatus(catalog->CreateTable(paimon::Identifier(config.database, config.table), &c_schema, {},
                                     {"pk"}, config.table_options, false),
                "Unable to create table");
}

std::map<std::string, std::string> ParseArgs(int argc, char** argv) {
    std::map<std::string, std::string> args;
    for (int i = 1; i + 1 < argc; i += 2) {
        args[argv[i]] = argv[i + 1];
    }
    return args;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::map<std::string, std::string> args = ParseArgs(argc, argv);
        const fs::path workload_dir = args.at("--workload-dir");
        const fs::path warehouse_dir = args.at("--warehouse-dir");
        const fs::path metrics_output = args.at("--metrics-output");
        const std::string run_id = args.count("--run-id") == 0 ? "manual" : args.at("--run-id");
        const std::string pushgateway_url =
            args.count("--pushgateway-url") == 0 ? "" : args.at("--pushgateway-url");

        if (fs::exists(warehouse_dir)) {
            fs::remove_all(warehouse_dir);
        }
        fs::create_directories(warehouse_dir);
        fs::create_directories(metrics_output.parent_path());

        const WorkloadConfig config = LoadWorkload(workload_dir);
        const std::string commit_user =
            GetOption(config.cpp_options, "commit-user", "pk_bench_user");
        const bool streaming_mode =
            GetBoolOption(config.cpp_options, "streaming-mode", true);
        const int32_t compact_bucket =
            GetIntOption(config.cpp_options, "compaction.bucket", config.bucket - 1);
        const bool full_compaction =
            GetBoolOption(config.cpp_options, "compaction.full", true);
        const bool enable_pk_commit =
            GetBoolOption(config.cpp_options, "enable-pk-commit-in-inte-test", true);
        const bool enable_object_store_commit =
            GetBoolOption(config.cpp_options, "enable-object-store-commit-in-inte-test", true);
        CreateTable(warehouse_dir, config);

        const std::string table_path =
            paimon::PathUtil::JoinPath(warehouse_dir.string(), config.database + ".db/" + config.table);
        auto io_manager = std::shared_ptr<paimon::IOManager>(
            paimon::IOManager::Create((warehouse_dir / "_tmp").string()).release());
        auto write_metrics = CreateMetricsAccumulator();
        auto write_commit_metrics = CreateMetricsAccumulator();
        auto compaction_metrics = CreateMetricsAccumulator();
        auto compaction_commit_metrics = CreateMetricsAccumulator();
        int64_t rows_completed = 0;
        SamplingState sampling_state;
        sampling_state.write_start = std::chrono::steady_clock::now();
        std::atomic<bool> stop_sampler(false);
        auto sampler = StartPeriodicSampler(pushgateway_url, run_id, config, "cpp", &sampling_state,
                                            write_metrics, write_commit_metrics, compaction_metrics,
                                            compaction_commit_metrics, &stop_sampler);

        try {
            int64_t commit_identifier = 0;
            const auto write_start = sampling_state.write_start;
            for (size_t batch_index = 0; batch_index < config.batches.size(); ++batch_index) {
                const fs::path& batch = config.batches[batch_index];
                WriteResult write_result =
                    WriteBatch(table_path, config.table_options, batch, commit_identifier, io_manager,
                               commit_user, streaming_mode);
                MergeMetrics(write_metrics, write_result.metrics);
                CommitResult commit_result =
                    CommitMessages(table_path, config.table_options, write_result.messages, commit_user,
                                   enable_pk_commit, enable_object_store_commit);
                OverwriteMetrics(write_commit_metrics, commit_result.metrics);
                rows_completed += write_result.rows;
                {
                    std::lock_guard<std::mutex> guard(sampling_state.mutex);
                    sampling_state.batch_index = static_cast<int64_t>(batch_index);
                    sampling_state.rows_completed = rows_completed;
                }
                commit_identifier++;
            }
            const auto write_end = std::chrono::steady_clock::now();

            {
                std::lock_guard<std::mutex> guard(sampling_state.mutex);
                sampling_state.phase = "compaction";
                sampling_state.batch_index = static_cast<int64_t>(config.batches.size());
                sampling_state.rows_completed = rows_completed;
                sampling_state.completed_write_seconds =
                    std::chrono::duration<double>(write_end - write_start).count();
                sampling_state.write_complete = true;
                sampling_state.compaction_started = true;
                sampling_state.compaction_start = std::chrono::steady_clock::now();
            }

            std::chrono::steady_clock::time_point compact_start;
            {
                std::lock_guard<std::mutex> guard(sampling_state.mutex);
                compact_start = sampling_state.compaction_start;
            }
            WriteResult compact_result =
                CompactTable(table_path, config.table_options, commit_identifier, io_manager, commit_user,
                             streaming_mode, compact_bucket, full_compaction);
            MergeMetrics(compaction_metrics, compact_result.metrics);
            CommitResult compaction_commit_result =
                CommitMessages(table_path, config.table_options, compact_result.messages, commit_user,
                               enable_pk_commit, enable_object_store_commit);
            OverwriteMetrics(compaction_commit_metrics, compaction_commit_result.metrics);
            const auto compact_end = std::chrono::steady_clock::now();

            const double write_seconds =
                std::chrono::duration<double>(write_end - write_start).count();
            const double compact_seconds =
                std::chrono::duration<double>(compact_end - compact_start).count();

            std::ofstream out(metrics_output);
            out << "{\n";
            out << "  \"engine\": \"cpp\",\n";
            out << "  \"run_id\": \"" << EscapeJson(run_id) << "\",\n";
            out << "  \"workload_name\": \"" << EscapeJson(config.workload_name) << "\",\n";
            out << "  \"database\": \"" << EscapeJson(config.database) << "\",\n";
            out << "  \"table\": \"" << EscapeJson(config.table) << "\",\n";
            out << "  \"rows\": " << config.total_rows << ",\n";
            out << "  \"batch_count\": " << config.batches.size() << ",\n";
            out << "  \"write_seconds\": " << std::fixed << std::setprecision(6) << write_seconds << ",\n";
            out << "  \"compaction_seconds\": " << std::fixed << std::setprecision(6) << compact_seconds
                << ",\n";
            out << "  \"write_throughput_rows_per_second\": "
                << std::fixed << std::setprecision(6)
                << (write_seconds > 0.0 ? static_cast<double>(config.total_rows) / write_seconds : 0.0)
                << ",\n";
            out << "  \"paimon_metrics\": {\n";
            out << "    \"write\": " << write_metrics->ToString() << ",\n";
            out << "    \"write_commit\": " << write_commit_metrics->ToString() << ",\n";
            out << "    \"compaction\": " << compaction_metrics->ToString() << ",\n";
            out << "    \"compaction_commit\": " << compaction_commit_metrics->ToString() << "\n";
            out << "  }\n";
            out << "}\n";

            std::cout << "C++ benchmark completed. Metrics: " << metrics_output << std::endl;
            stop_sampler.store(true);
            if (sampler && sampler->joinable()) {
                sampler->join();
            }
            return 0;
        } catch (...) {
            stop_sampler.store(true);
            if (sampler && sampler->joinable()) {
                sampler->join();
            }
            throw;
        }
    } catch (const std::exception& ex) {
        std::cerr << "Benchmark failed: " << ex.what() << std::endl;
        return 1;
    }
}
