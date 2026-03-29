#!/usr/bin/env python3

import argparse
import csv
import json
import platform
import pathlib
import re
import shutil
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone


ROOT = pathlib.Path(__file__).resolve().parents[4]
SCENARIO_GROUP = "pk"
SCENARIO_NAME = "upsert"
SCENARIO_PATH = pathlib.Path(SCENARIO_GROUP) / SCENARIO_NAME
SCENARIO_LABEL = "%s/%s" % (SCENARIO_GROUP, SCENARIO_NAME)
JAVA_ROOT = ROOT / "java-bench"
DEFAULT_FLAMEGRAPH_TOOLS_DIR = ROOT / ".tools" / "FlameGraph"
DEFAULT_ASYNC_PROFILER_DIR = ROOT / ".tools" / "async-profiler"
ASYNC_PROFILER_VERSION = "4.3"


def run(command, cwd=None):
    print("+", " ".join(command))
    subprocess.run(command, cwd=cwd or ROOT, check=True)


def start_process(command, cwd=None):
    print("+", " ".join(command))
    return subprocess.Popen(command, cwd=cwd or ROOT)


def async_profiler_asset_name():
    system = platform.system().lower()
    machine = platform.machine().lower()
    if system != "linux":
        raise RuntimeError("async-profiler auto-download is only implemented for Linux")
    if machine in ("x86_64", "amd64"):
        return "async-profiler-%s-linux-x64.tar.gz" % ASYNC_PROFILER_VERSION
    if machine in ("aarch64", "arm64"):
        return "async-profiler-%s-linux-arm64.tar.gz" % ASYNC_PROFILER_VERSION
    raise RuntimeError("Unsupported architecture for async-profiler: %s" % machine)


def ensure_async_profiler(tools_dir: pathlib.Path):
    asprof = tools_dir / "bin" / "asprof"
    lib_path = tools_dir / "lib" / "libasyncProfiler.so"
    if asprof.exists() and lib_path.exists():
        return asprof, lib_path
    if tools_dir.exists():
        raise RuntimeError("Incomplete async-profiler installation under %s" % tools_dir)

    tools_dir.parent.mkdir(parents=True, exist_ok=True)
    asset_name = async_profiler_asset_name()
    archive_path = tools_dir.parent / asset_name
    download_url = (
        "https://github.com/async-profiler/async-profiler/releases/download/v%s/%s"
        % (ASYNC_PROFILER_VERSION, asset_name)
    )
    print("+", "download", download_url)
    urllib.request.urlretrieve(download_url, archive_path)
    try:
        with tarfile.open(archive_path, "r:gz") as handle:
            handle.extractall(tools_dir.parent)
        extracted_dir = tools_dir.parent / asset_name.replace(".tar.gz", "")
        if extracted_dir.exists():
            extracted_dir.rename(tools_dir)
    finally:
        if archive_path.exists():
            archive_path.unlink()

    if not asprof.exists() or not lib_path.exists():
        raise RuntimeError("async-profiler files not found after download")
    return asprof, lib_path


def build_java_classpath(output_file: pathlib.Path):
    output_file.parent.mkdir(parents=True, exist_ok=True)
    run(
        [
            "mvn",
            "-q",
            "-f",
            str(JAVA_ROOT / "pom.xml"),
            "-DskipTests",
            "dependency:build-classpath",
            "-Dmdep.outputFile=%s" % output_file,
        ]
    )
    dependency_classpath = output_file.read_text(encoding="utf-8").strip()
    entries = [str(JAVA_ROOT / "target" / "classes")]
    if dependency_classpath:
        entries.append(dependency_classpath)
    return ":".join(entries)


def build_java_command(
    run_id,
    workload_dir,
    warehouse_root,
    java_metrics,
    live_monitoring,
    pushgateway_url,
    flamegraph,
    flamegraph_dir,
    async_profiler_dir,
):
    java_args = [
        "--run-id",
        str(run_id),
        "--workload-dir",
        str(workload_dir),
        "--warehouse-dir",
        str(warehouse_root / "java"),
        "--metrics-output",
        str(java_metrics),
    ]
    if live_monitoring:
        java_args.extend(["--pushgateway-url", pushgateway_url])

    if not flamegraph:
        return [
            "mvn",
            "-q",
            "-f",
            str(JAVA_ROOT / "pom.xml"),
            "-DskipTests",
            "-Dexec.mainClass=org.apache.paimon.bench.PkUpsertBenchmark",
            "exec:java",
            "-Dexec.args=%s" % " ".join(java_args),
        ], None

    _, async_profiler_lib = ensure_async_profiler(async_profiler_dir)
    classpath = build_java_classpath(flamegraph_dir / "java.classpath.txt")
    java_flamegraph_html = flamegraph_dir / "java.flamegraph.html"
    java_command = [
        "java",
        "-XX:+UnlockDiagnosticVMOptions",
        "-XX:+DebugNonSafepoints",
        "-agentpath:%s=start,event=cpu,file=%s"
        % (async_profiler_lib, java_flamegraph_html),
        "-cp",
        classpath,
        "org.apache.paimon.bench.PkUpsertBenchmark",
    ] + java_args
    return java_command, java_flamegraph_html


def ensure_flamegraph_tools(tools_dir: pathlib.Path):
    flamegraph = tools_dir / "flamegraph.pl"
    stackcollapse = tools_dir / "stackcollapse-perf.pl"
    if flamegraph.exists() and stackcollapse.exists():
        return flamegraph, stackcollapse
    if tools_dir.exists():
        missing = []
        if not flamegraph.exists():
            missing.append(str(flamegraph))
        if not stackcollapse.exists():
            missing.append(str(stackcollapse))
        raise RuntimeError("Missing FlameGraph tools: %s" % ", ".join(missing))
    tools_dir.parent.mkdir(parents=True, exist_ok=True)
    run(
        [
            "git",
            "clone",
            "--depth",
            "1",
            "https://github.com/brendangregg/FlameGraph.git",
            str(tools_dir),
        ]
    )
    return flamegraph, stackcollapse


def wrap_with_perf(command, perf_data_path: pathlib.Path, frequency: int):
    return [
        "perf",
        "record",
        "-F",
        str(frequency),
        "-g",
        "--call-graph",
        "dwarf",
        "-o",
        str(perf_data_path),
        "--",
    ] + command


def verify_perf_recording(frequency: int, results_dir: pathlib.Path):
    probe_path = results_dir / "flamegraph" / "perf-access-check.data"
    probe_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        completed = subprocess.run(
            [
                "perf",
                "record",
                "-F",
                str(frequency),
                "-g",
                "--call-graph",
                "dwarf",
                "-o",
                str(probe_path),
                "--",
                "sleep",
                "0.01",
            ],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
    finally:
        if probe_path.exists():
            probe_path.unlink()
    if completed.returncode != 0:
        stderr = completed.stderr.strip()
        raise RuntimeError(
            "perf recording is not permitted on this host. "
            "If you want flamegraphs, lower kernel.perf_event_paranoid or run with the needed Linux capabilities.\n"
            + stderr
        )


def generate_flamegraph_artifacts(
    engine: str,
    perf_data_path: pathlib.Path,
    flamegraph_dir: pathlib.Path,
    run_id: str,
    flamegraph_path: pathlib.Path,
    flamegraph_tools_dir: pathlib.Path,
):
    if not perf_data_path.exists():
        return
    flamegraph, stackcollapse = ensure_flamegraph_tools(flamegraph_tools_dir)
    perf_script_path = flamegraph_dir / ("%s.perf.script" % engine)
    folded_path = flamegraph_dir / ("%s.stacks.folded" % engine)
    with perf_script_path.open("w", encoding="utf-8") as handle:
        print("+", "perf", "script", "-i", str(perf_data_path))
        subprocess.run(
            ["perf", "script", "-i", str(perf_data_path)],
            cwd=ROOT,
            check=True,
            stdout=handle,
        )
    with folded_path.open("w", encoding="utf-8") as handle:
        print("+", str(stackcollapse), str(perf_script_path))
        subprocess.run(
            [str(stackcollapse), str(perf_script_path)],
            cwd=ROOT,
            check=True,
            stdout=handle,
        )
    with flamegraph_path.open("w", encoding="utf-8") as handle:
        title = "Paimon Bench %s %s" % (engine, run_id)
        print("+", str(flamegraph), "--title", title, str(folded_path))
        subprocess.run(
            [str(flamegraph), "--title", title, str(folded_path)],
            cwd=ROOT,
            check=True,
            stdout=handle,
        )


def write_flamegraph_html(engine: str, run_id: str, flamegraph_svg_path: pathlib.Path):
    html_path = flamegraph_svg_path.with_suffix(".html")
    title = "Paimon Bench %s %s" % (engine, run_id)
    html_path.write_text(
        """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{title}</title>
  <style>
    html, body {{ margin: 0; padding: 0; background: #f7f4ec; color: #1d1a16; font-family: Georgia, "Times New Roman", serif; height: 100%; }}
    .bar {{ position: sticky; top: 0; z-index: 10; display: flex; gap: 12px; align-items: center; justify-content: space-between; padding: 14px 18px; border-bottom: 1px solid #d5cfc4; background: rgba(247,244,236,0.96); }}
    .title {{ font-size: 18px; font-weight: 700; }}
    .meta {{ font-size: 13px; color: #6e6559; }}
    .frame {{ width: 100%; height: calc(100vh - 56px); border: 0; display: block; background: white; }}
    a {{ color: #0d5c63; text-decoration: none; }}
  </style>
</head>
<body>
  <div class="bar">
    <div>
      <div class="title">{title}</div>
      <div class="meta">Interactive SVG flamegraph embedded for browser viewing.</div>
    </div>
    <div class="meta"><a href="{svg_name}">Open raw SVG</a></div>
  </div>
  <iframe class="frame" src="{svg_name}" title="{title}"></iframe>
</body>
</html>
""".format(title=title, svg_name=flamegraph_svg_path.name),
        encoding="utf-8",
    )
    return html_path


def wipe_pushgateway(pushgateway_url):
    metric_body = fetch_pushgateway_metrics(pushgateway_url)
    groupings = extract_pushgateway_groupings(metric_body)
    if not groupings:
        return
    for engine, run_id in sorted(groupings):
        target = (
            pushgateway_url.rstrip("/")
            + "/metrics/job/paimon_bench/engine/%s/run_id/%s"
            % (urllib.parse.quote(engine, safe=""), urllib.parse.quote(run_id, safe=""))
        )
        request = urllib.request.Request(target, method="DELETE")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                status_code = getattr(response, "status", response.getcode())
        except urllib.error.URLError as exc:
            raise RuntimeError("Unable to wipe PushGateway group %s: %s" % (target, exc)) from exc
        if status_code >= 300:
            raise RuntimeError("PushGateway wipe failed for %s with HTTP %s" % (target, status_code))


def fetch_pushgateway_metrics(pushgateway_url):
    target = pushgateway_url.rstrip("/") + "/metrics"
    try:
        with urllib.request.urlopen(target, timeout=5) as response:
            return response.read().decode("utf-8")
    except urllib.error.URLError as exc:
        raise RuntimeError("Unable to read PushGateway metrics from %s: %s" % (target, exc)) from exc


def extract_pushgateway_groupings(metric_body):
    groupings = set()
    for line in metric_body.splitlines():
        if not line.startswith("paimon_bench_"):
            continue
        engine = re.search(r'engine="([^"]+)"', line)
        run_id = re.search(r'run_id="([^"]+)"', line)
        if engine and run_id:
            groupings.add((engine.group(1), run_id.group(1)))
    return groupings


def pushgateway_is_empty(pushgateway_url):
    body = fetch_pushgateway_metrics(pushgateway_url)
    return "paimon_bench_" not in body


def ensure_empty_pushgateway(pushgateway_url):
    wipe_pushgateway(pushgateway_url)
    deadline = time.time() + 10.0
    while time.time() < deadline:
        if pushgateway_is_empty(pushgateway_url):
            return
        time.sleep(0.2)
    raise RuntimeError("PushGateway still contains paimon_bench metrics after cleanup")


def wait_for_processes(processes):
    active = list(processes)
    while active:
        for index, (name, process) in enumerate(active):
            return_code = process.poll()
            if return_code is None:
                continue
            if return_code != 0:
                for other_name, other_process in active:
                    if other_process is process:
                        continue
                    if other_process.poll() is None:
                        other_process.terminate()
                for other_name, other_process in active:
                    if other_process is process:
                        continue
                    try:
                        other_process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        other_process.kill()
                raise subprocess.CalledProcessError(return_code, process.args)
            active.pop(index)
            break
        else:
            time.sleep(0.2)


def load_json(path: pathlib.Path):
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def load_properties(path: pathlib.Path):
    properties = {}
    with path.open("r", encoding="utf-8") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            properties[key.strip()] = value.strip()
    return properties


def collect_rows(scenario_name, workload_dir, results_dir, properties, java_metrics, cpp_metrics):
    collected_at = datetime.now(timezone.utc).isoformat()
    rows = []
    for metrics_path in (java_metrics, cpp_metrics):
        if not metrics_path.exists():
            continue
        metrics = load_json(metrics_path)
        row = {
            "run_id": metrics.get("run_id", datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")),
            "collected_at_utc": collected_at,
            "scenario_name": scenario_name,
            "workload_dir": str(workload_dir),
            "results_dir": str(results_dir),
            "engine": metrics["engine"],
            "workload_name": metrics["workload_name"],
            "database": metrics["database"],
            "table": metrics["table"],
            "file_format": properties.get("file.format", ""),
            "bucket": properties.get("bucket", ""),
            "rows": metrics["rows"],
            "batch_count": metrics["batch_count"],
            "write_seconds": metrics["write_seconds"],
            "compaction_seconds": metrics["compaction_seconds"],
            "write_throughput_rows_per_second": metrics["write_throughput_rows_per_second"],
            "latest_snapshot_id": metrics.get("latest_snapshot_id", ""),
            "paimon_metrics_json": json.dumps(metrics.get("paimon_metrics", {}), sort_keys=True),
            "config_json": json.dumps(properties, sort_keys=True),
        }
        rows.append(row)
    return rows


def write_metrics_csv(path: pathlib.Path, rows):
    fieldnames = [
        "run_id",
        "collected_at_utc",
        "scenario_name",
        "workload_dir",
        "results_dir",
        "engine",
        "workload_name",
        "database",
        "table",
        "file_format",
        "bucket",
        "rows",
        "batch_count",
        "write_seconds",
        "compaction_seconds",
        "write_throughput_rows_per_second",
        "latest_snapshot_id",
        "paimon_metrics_json",
        "config_json",
    ]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the pk/upsert scenario on Java and C++.")
    parser.add_argument("--workload-dir", required=True)
    parser.add_argument("--results-dir", default=str(ROOT / "results" / SCENARIO_PATH))
    parser.add_argument("--build-dir", default=str(ROOT / "build"))
    parser.add_argument("--skip-java", action="store_true")
    parser.add_argument("--skip-cpp", action="store_true")
    parser.add_argument("--live-monitoring", action="store_true")
    parser.add_argument("--pushgateway-url", default="http://127.0.0.1:9091")
    parser.add_argument("--flamegraph", action="store_true")
    parser.add_argument("--flamegraph-frequency", type=int, default=99)
    parser.add_argument(
        "--flamegraph-tools-dir", default=str(DEFAULT_FLAMEGRAPH_TOOLS_DIR)
    )
    parser.add_argument(
        "--async-profiler-dir", default=str(DEFAULT_ASYNC_PROFILER_DIR)
    )
    args = parser.parse_args()

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    workload_dir = pathlib.Path(args.workload_dir).resolve()
    results_dir = pathlib.Path(args.results_dir).resolve()
    build_dir = pathlib.Path(args.build_dir).resolve()
    cpp_binary = build_dir / "cpp-bench" / SCENARIO_PATH / "paimon_cpp_pk_upsert_bench"
    warehouse_root = results_dir / "warehouse"
    raw_root = results_dir / "raw"
    flamegraph_dir = results_dir / "flamegraph"
    java_metrics = raw_root / "java-metrics.json"
    cpp_metrics = raw_root / "cpp-metrics.json"
    cpp_perf_data = flamegraph_dir / "cpp.perf.data"

    if results_dir.exists():
        shutil.rmtree(results_dir)
    raw_root.mkdir(parents=True)
    warehouse_root.mkdir(parents=True)
    if args.flamegraph:
        flamegraph_dir.mkdir(parents=True)

    if args.live_monitoring:
        ensure_empty_pushgateway(args.pushgateway_url)
    if args.flamegraph and not args.skip_cpp:
        verify_perf_recording(args.flamegraph_frequency, results_dir)

    if not args.skip_java:
        run(["mvn", "-q", "-f", str(JAVA_ROOT / "pom.xml"), "-DskipTests", "compile"])

    cpp_command = None
    java_flamegraph_html = None
    if not args.skip_java:
        java_command, java_flamegraph_html = build_java_command(
            run_id,
            workload_dir,
            warehouse_root,
            java_metrics,
            args.live_monitoring,
            args.pushgateway_url,
            args.flamegraph,
            flamegraph_dir,
            pathlib.Path(args.async_profiler_dir).resolve(),
        )

    if not args.skip_cpp:
        run(["cmake", "-S", str(ROOT), "-B", str(build_dir), "-DCMAKE_BUILD_TYPE=Release"])
        run(["cmake", "--build", str(build_dir), "--target", "paimon_cpp_pk_upsert_bench", "-j4"])
        cpp_command = [
            str(cpp_binary),
            "--run-id",
            run_id,
            "--workload-dir",
            str(workload_dir),
            "--warehouse-dir",
            str(warehouse_root / "cpp"),
            "--metrics-output",
            str(cpp_metrics),
        ]
        if args.live_monitoring:
            cpp_command.extend(["--pushgateway-url", args.pushgateway_url])
        if args.flamegraph:
            cpp_command = wrap_with_perf(
                cpp_command, cpp_perf_data, args.flamegraph_frequency
            )

    processes = []
    if not args.skip_java:
        processes.append(("java", start_process(java_command)))
    if cpp_command is not None:
        processes.append(("cpp", start_process(cpp_command)))

    wait_for_processes(processes)

    properties = load_properties(workload_dir / "workload.properties")
    rows = collect_rows(SCENARIO_LABEL, workload_dir, results_dir, properties, java_metrics, cpp_metrics)
    metrics_csv = results_dir / "benchmark_metrics.csv"
    write_metrics_csv(metrics_csv, rows)

    if args.flamegraph:
        flamegraph_tools_dir = pathlib.Path(args.flamegraph_tools_dir).resolve()
        if not args.skip_java and java_flamegraph_html is not None and not java_flamegraph_html.exists():
            raise RuntimeError(
                "Java async-profiler flamegraph was requested but %s was not produced"
                % java_flamegraph_html
            )
        if not args.skip_cpp:
            generate_flamegraph_artifacts(
                "cpp",
                cpp_perf_data,
                flamegraph_dir,
                run_id,
                flamegraph_dir / "cpp.flamegraph.svg",
                flamegraph_tools_dir,
            )
            write_flamegraph_html("cpp", run_id, flamegraph_dir / "cpp.flamegraph.svg")

    print("Results written to", results_dir)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as exc:
        print("Command failed with exit code %s" % exc.returncode, file=sys.stderr)
        sys.exit(exc.returncode)
