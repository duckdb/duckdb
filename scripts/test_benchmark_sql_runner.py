import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import subprocess
import sys
import tempfile
from pathlib import Path

if __package__:
    from .regression.local_extensions import extension_loading_args
    from .regression.sql_benchmarks import BENCHMARKS, convert_to_parquet
else:
    from regression.local_extensions import extension_loading_args
    from regression.sql_benchmarks import BENCHMARKS, convert_to_parquet


def run_sql_file(cli: str, db_path: str, sql_path: str, benchmark_name: str, extensions=()) -> None:
    print(f"[{benchmark_name}] RUNNING {sql_path}")
    with open(sql_path, "rb") as sql_file:
        subprocess.run(
            [cli, "-init", os.devnull, "-csv", "-bail", *extension_loading_args(cli, extensions), db_path],
            stdin=sql_file,
            check=True,
            stdout=subprocess.DEVNULL,
        )


def run_benchmark(cli: str, benchmark_name: str, storages=("duckdb",)) -> None:
    benchmark = BENCHMARKS[benchmark_name]
    query_files = benchmark.query_files()
    with tempfile.TemporaryDirectory(prefix=f"duckdb-benchmark-{benchmark_name}-") as directory:
        directory = Path(directory)
        db_path = str(directory / "benchmark.duckdb")
        benchmark.initialize(cli, db_path, check=True, stdout=subprocess.DEVNULL)
        for storage in ("duckdb", "parquet"):
            if storage not in storages:
                continue
            extensions = ()
            if storage == "parquet":
                convert_to_parquet(cli, db_path, directory / "parquet")
                extensions = ("parquet",)
            for query_file in query_files:
                run_sql_file(cli, db_path, query_file, f"{benchmark_name}/{storage}", extensions)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run benchmark SQL files with DuckDB CLI to detect crashes.")
    parser.add_argument("--shell", type=str, required=True, help="Path to DuckDB CLI")
    parser.add_argument(
        "--benchmark",
        action="append",
        choices=BENCHMARKS,
        default=[],
        help="Benchmark workload to run (can be passed multiple times; defaults to all)",
    )
    parser.add_argument(
        "--storage",
        action="append",
        choices=("duckdb", "parquet"),
        default=[],
        help="Storage format to run (can be passed multiple times; defaults to duckdb)",
    )
    args = parser.parse_args()

    benchmarks = list(dict.fromkeys(args.benchmark or BENCHMARKS))
    workers = min(len(benchmarks), os.cpu_count() or 1)
    print(f"RUNNING {len(benchmarks)} BENCHMARKS WITH {workers} THREADS")

    try:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {}
            for benchmark_name in benchmarks:
                print(f"START BENCHMARK {benchmark_name}")
                futures[executor.submit(run_benchmark, args.shell, benchmark_name, args.storage or ["duckdb"])] = (
                    benchmark_name
                )

            for future in as_completed(futures):
                benchmark_name = futures[future]
                try:
                    future.result()
                    print(f"[{benchmark_name}] DONE")
                except subprocess.CalledProcessError as exc:
                    print(
                        f"[{benchmark_name}] FAILED: command '{exc.cmd}' returned exit code {exc.returncode}",
                        file=sys.stderr,
                    )
                    for pending_future in futures:
                        if pending_future is not future:
                            pending_future.cancel()
                    return exc.returncode
    except subprocess.CalledProcessError as exc:
        print(f"FAILED: command '{exc.cmd}' returned exit code {exc.returncode}", file=sys.stderr)
        return exc.returncode
    except (OSError, ValueError) as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
