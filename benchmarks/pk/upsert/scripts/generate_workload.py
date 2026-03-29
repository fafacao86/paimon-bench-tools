#!/usr/bin/env python3

import argparse
import concurrent.futures
import math
import os
import pathlib
import random
import sys


def make_payload(rng: random.Random, size: int) -> str:
    alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
    return "".join(rng.choice(alphabet) for _ in range(size))


def load_properties(path: pathlib.Path) -> dict:
    properties = {}
    with path.open("r", encoding="utf-8") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if "=" not in line:
                continue
            key, value = line.split("=", 1)
            properties[key.strip()] = value.strip()
    return properties


def require(properties: dict, key: str) -> str:
    value = properties.get(key)
    if value is None or value == "":
        raise ValueError("Missing required property: %s" % key)
    return value


def build_batch(batch_idx, batch_size, total_rows, unique_keys, payload_size, seed, data_dir):
    import pyarrow as pa
    import pyarrow.parquet as pq

    batch_start = batch_idx * batch_size
    batch_end = min(total_rows, batch_start + batch_size)
    rows = {"pk": [], "seq": [], "v1": [], "v2": [], "payload": []}
    rng = random.Random(seed + batch_idx)

    for row_idx in range(batch_start, batch_end):
        key = rng.randrange(unique_keys)
        seq = row_idx
        v1 = rng.randrange(100000)
        v2 = rng.randrange(1000000) / 100.0
        payload = make_payload(rng, payload_size)
        rows["pk"].append(key)
        rows["seq"].append(seq)
        rows["v1"].append(v1)
        rows["v2"].append(v2)
        rows["payload"].append(payload)

    batch_path = data_dir / ("batch-%03d.parquet" % batch_idx)
    table = pa.table(
        {
            "pk": pa.array(rows["pk"], type=pa.int64()),
            "seq": pa.array(rows["seq"], type=pa.int64()),
            "v1": pa.array(rows["v1"], type=pa.int32()),
            "v2": pa.array(rows["v2"], type=pa.float64()),
            "payload": pa.array(rows["payload"], type=pa.string()),
        }
    )
    pq.write_table(table, batch_path)
    return batch_idx


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate Parquet files for a scenario-specific PK upsert workload with L0 compaction."
    )
    parser.add_argument(
        "--scenario-dir",
        required=True,
        help="Scenario directory containing workload.properties, for example workloads/pk/upsert",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=0,
        help="Number of worker threads used to generate batches. Default uses available CPUs.",
    )
    args = parser.parse_args()

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        print("pyarrow is required to generate parquet workloads.", file=sys.stderr)
        sys.exit(1)

    scenario_dir = pathlib.Path(args.scenario_dir)
    properties_path = scenario_dir / "workload.properties"
    if not properties_path.exists():
        print("Missing workload.properties in %s" % scenario_dir, file=sys.stderr)
        sys.exit(1)

    properties = load_properties(properties_path)
    workload_name = require(properties, "workload.name")
    file_format = require(properties, "file.format")
    total_rows = int(require(properties, "total.rows"))
    batch_size = int(require(properties, "batch.size"))
    unique_keys = int(require(properties, "unique.keys"))
    payload_size = int(require(properties, "payload.size"))
    seed = int(require(properties, "seed"))

    if file_format != "parquet":
        print("Only parquet file.format is supported, got %s" % file_format, file=sys.stderr)
        sys.exit(1)

    batch_count = int(math.ceil(float(total_rows) / float(batch_size)))
    data_dir = scenario_dir / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    for existing in data_dir.glob("batch-*.parquet"):
        existing.unlink()

    workers = args.workers if args.workers and args.workers > 0 else (os.cpu_count() or 1)
    workers = max(1, min(workers, batch_count))

    with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as executor:
        futures = []
        for batch_idx in range(batch_count):
            futures.append(
                executor.submit(
                    build_batch,
                    batch_idx,
                    batch_size,
                    total_rows,
                    unique_keys,
                    payload_size,
                    seed,
                    data_dir,
                )
            )
        for future in concurrent.futures.as_completed(futures):
            future.result()

    print(
        "Generated %d parquet batches for scenario %s in %s using %d workers"
        % (batch_count, workload_name, data_dir, workers)
    )


if __name__ == "__main__":
    main()
