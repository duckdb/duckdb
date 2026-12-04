import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import os
import subprocess
import sys

if __package__:
    from .regression.sql_benchmarks import BENCHMARKS
else:
    from regression.sql_benchmarks import BENCHMARKS


def run_sql_file(cli: str, db_path: str, sql_path: str, benchmark_name: str) -> None:
    print(f"[{benchmark_name}] RUNNING {sql_path}")
    with open(sql_path, "rb") as sql_file:
        subprocess.run([cli, "-bail", db_path], stdin=sql_file, check=True, stdout=subprocess.DEVNULL)


def run_benchmark(cli: str, benchmark_name: str) -> None:
    benchmark = BENCHMARKS[benchmark_name]
    query_files = benchmark.query_files()
    build_dir = "build"
    os.makedirs(build_dir, exist_ok=True)
    db_path = os.path.join(build_dir, f"{benchmark_name}_plan_cost.duckdb")
    wal_path = f"{db_path}.wal"

    try:
        benchmark.initialize(cli, db_path, check=True, stdout=subprocess.DEVNULL)

        for query_file in query_files:
            run_sql_file(cli, db_path, query_file, benchmark_name)
    finally:
        if os.path.exists(db_path):
            os.remove(db_path)
        if os.path.exists(wal_path):
            os.remove(wal_path)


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
    args = parser.parse_args()

    benchmarks = list(dict.fromkeys(args.benchmark or BENCHMARKS))
    workers = min(len(benchmarks), os.cpu_count() or 1)
    print(f"RUNNING {len(benchmarks)} BENCHMARKS WITH {workers} THREADS")

    try:
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {}
            for benchmark_name in benchmarks:
                print(f"START BENCHMARK {benchmark_name}")
                futures[executor.submit(run_benchmark, args.shell, benchmark_name)] = benchmark_name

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
