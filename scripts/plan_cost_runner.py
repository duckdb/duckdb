import argparse
import json
import os
import re
import statistics
import subprocess
import tempfile
import traceback
from pathlib import Path

if __package__:
    from .regression.comparison import benchmark_measurement, confirmation_run_count, sampling_batch_sizes
    from .regression.local_extensions import extension_loading_args
    from .regression.sql_benchmarks import BENCHMARKS, convert_to_parquet, sql_string
else:
    from regression.comparison import benchmark_measurement, confirmation_run_count, sampling_batch_sizes
    from regression.local_extensions import extension_loading_args
    from regression.sql_benchmarks import BENCHMARKS, convert_to_parquet, sql_string


DB_NAME = "plan_cost.duckdb"
PROFILE_FILENAME = "duckdb_profile.json"

ENABLE_PROFILING = "PRAGMA enable_profiling=json"

BANNER_SIZE = 52
RETRIES = 2
PROFILE_RUNS = 10
# Overlapping cost samples whose medians differ by more than this are compared, unless SHIFT_LIMIT applies.
MEDIAN_TOLERANCE = 0.05
# Samples with matching ranges count as one distribution while neither binary dominates the other this often.
SHIFT_LIMIT = 2 / 3
# Each median must lie in a mode holding at least this share of the other binary's samples.
MODE_SHARE = 0.3


def run_command(command, **kwargs):
    return subprocess.run(
        command,
        check=False,
        **kwargs,
    )


def init_db(cli, dbname, benchmark):
    print(f"INITIALIZING {dbname} ...")
    attempts = RETRIES + 1
    if os.path.exists(dbname):
        os.remove(dbname)

    for attempt in range(1, attempts + 1):
        completed = benchmark.initialize(
            cli,
            dbname,
            check=False,
            stdout=subprocess.DEVNULL,
        )
        if completed.returncode == 0:
            print("INITIALIZATION DONE")
            return

        if attempt < attempts:
            if os.path.exists(dbname):
                os.remove(dbname)
            print(
                f"Retrying failure in init db ({dbname}) "
                f"(attempt {attempt + 1}/{attempts}, return code {completed.returncode})"
            )
            continue

        raise subprocess.CalledProcessError(
            completed.returncode,
            completed.args,
            output=completed.stdout,
            stderr=completed.stderr,
        )


class PlanCost:
    def __init__(self):
        self.total = 0
        self.build_side = 0
        self.probe_side = 0
        self.time = 0

    def __add__(self, other):
        self.total += other.total
        self.build_side += other.build_side
        self.probe_side += other.probe_side
        return self

    def more_output_and_build_work(self, other):
        dominates = (
            self.total > other.total and self.build_side > other.build_side and self.probe_side >= other.probe_side
        )
        # Small work increases still need the hot timing comparison before they count as a regression.
        return dominates and any(new > old * 1.03 for new, old in zip(cost_components(self), cost_components(other)))

    def needs_timing(self, other):
        return (
            self != other and not self.more_output_and_build_work(other) and not other.more_output_and_build_work(self)
        )

    def __gt__(self, other):
        if self == other:
            return False
        total_card_increased = self.total > other.total
        build_card_increased = self.build_side > other.build_side
        probe_card_increased = self.probe_side > other.probe_side
        if not (total_card_increased or build_card_increased or probe_card_increased):
            return False
        if self.more_output_and_build_work(other):
            return True
        # Use timings for small work changes and tradeoffs between output rows and build/probe work.
        return self.time > other.time * 1.03

    def __lt__(self, other):
        return other > self

    def __eq__(self, other):
        return self.total == other.total and self.build_side == other.build_side and self.probe_side == other.probe_side


def get_physical_operator_type(op) -> str:
    # New format uses 'type' for the physical operator type (e.g. "HASH_JOIN")
    if 'type' in op:
        return op['type']
    # Legacy format (legacy_metrics_format=true) uses 'operator_name'
    if 'operator_name' in op:
        return op['operator_name']
    # Old format (pre-metricsrefactor) stored the physical type in 'name'
    return op.get('name', '')


def get_operator_cardinality(op) -> int:
    # New format uses 'intermediate_rows', old format uses 'operator_cardinality'
    if 'intermediate_rows' in op:
        return op['intermediate_rows']
    return op.get('operator_cardinality', 0)


def has_operator_cardinality(op) -> bool:
    return 'intermediate_rows' in op or 'operator_cardinality' in op


def get_root_operator(data) -> dict:
    if 'operator' in data:
        return data['operator'][0]
    # main branch (pre-rename) uses 'operator_info'
    if 'operator_info' in data:
        return data['operator_info'][0]
    return data['children'][0]


def get_query_time(data) -> float:
    if isinstance(data.get('query'), dict):
        return data['query']['total_time']
    if 'latency' in data:
        return data['latency']
    return data['timing']


def is_measured_join(op) -> bool:
    if get_physical_operator_type(op) != 'HASH_JOIN':
        return False
    extra_info = op.get('extra_info', {})
    if 'Join Type' not in extra_info:
        return False
    return True


def op_inspect(op) -> PlanCost:
    cost = PlanCost()
    if is_measured_join(op):
        cost.total = get_operator_cardinality(op)
        if has_operator_cardinality(op['children'][0]):
            cost.probe_side += get_operator_cardinality(op['children'][0])
        if has_operator_cardinality(op['children'][1]):
            cost.build_side += get_operator_cardinality(op['children'][1])

        left_cost = op_inspect(op['children'][0])
        right_cost = op_inspect(op['children'][1])
        cost.probe_side += left_cost.probe_side + right_cost.probe_side
        cost.build_side += left_cost.build_side + right_cost.build_side
        cost.total += left_cost.total + right_cost.total
        return cost

    for child_op in op.get('children', []):
        cost += op_inspect(child_op)

    return cost


def query_plan_cost(cli, dbname, query, extensions=()):
    profile_filename = Path(dbname).parent / PROFILE_FILENAME
    profile_output = f"PRAGMA profile_output={sql_string(str(profile_filename))}"
    try:
        command = [
            cli,
            '-init',
            os.devnull,
            '-csv',
            *extension_loading_args(cli, extensions),
            '--readonly',
            dbname,
            '-c',
            f"{ENABLE_PROFILING};{profile_output};{query}",
        ]
        attempts = RETRIES + 1
        for attempt in range(1, attempts + 1):
            completed = run_command(
                command,
                capture_output=True,
            )
            if completed.returncode == 0:
                break
            if attempt < attempts:
                print(
                    f"Retrying failure in query profiling ({dbname}) "
                    f"(attempt {attempt + 1}/{attempts}, return code {completed.returncode})"
                )
                continue
            raise subprocess.CalledProcessError(
                completed.returncode,
                completed.args,
                output=completed.stdout,
                stderr=completed.stderr,
            )
    except subprocess.CalledProcessError as e:
        print("-------------------------")
        print("--------Failure----------")
        print("-------------------------")
        print(e.stderr.decode('utf8'))
        print("-------------------------")
        print("--------Output----------")
        print("-------------------------")
        print(e.output.decode('utf8'))
        print("-------------------------")
        raise e
    with open(profile_filename, 'r') as file:
        data = json.load(file)
        cost = op_inspect(get_root_operator(data))
        cost.time = get_query_time(data)
        return cost


def cost_components(cost):
    return (cost.total, cost.build_side, cost.probe_side)


def median_cost(costs):
    result = PlanCost()
    result.total, result.build_side, result.probe_side = (
        statistics.median_low(values) for values in zip(*(cost_components(cost) for cost in costs))
    )
    return result


def within_run_variation(old_costs, new_costs):
    for old_values, new_values in zip(
        zip(*(cost_components(cost) for cost in old_costs)), zip(*(cost_components(cost) for cost in new_costs))
    ):
        if max(old_values) < min(new_values) or max(new_values) < min(old_values):
            return False
        old_median, new_median = statistics.median_low(old_values), statistics.median_low(new_values)
        if abs(old_median - new_median) <= MEDIAN_TOLERANCE * max(old_median, new_median):
            continue
        # Multimodal costs can put the two medians in different modes of the same distribution.
        if not same_range(old_values, new_values):
            return False
        if not (median_supported(old_median, new_values) and median_supported(new_median, old_values)):
            return False
        if not (1 - SHIFT_LIMIT <= sample_superiority(old_values, new_values) <= SHIFT_LIMIT):
            return False
    return True


def same_range(old_values, new_values):
    # A shift of every sample moves the range ends, while mode flips within one distribution do not.
    for old, new in ((min(old_values), min(new_values)), (max(old_values), max(new_values))):
        if abs(old - new) > MEDIAN_TOLERANCE * max(old, new):
            return False
    return True


def median_supported(median, values):
    # A moved middle mode leaves the other binary with few samples near this median.
    close = sum(abs(value - median) <= MEDIAN_TOLERANCE * max(value, median) for value in values)
    return close >= MODE_SHARE * len(values)


def sample_superiority(old_values, new_values):
    # Probability that a new sample exceeds an old one, counting ties as half.
    greater = sum((new > old) + 0.5 * (new == old) for new in new_values for old in old_values)
    return greater / (len(old_values) * len(new_values))


def query_plan_costs(old, new, dbname, query, query_name="query", extensions=()):
    old_costs = [query_plan_cost(old, dbname, query, extensions)]
    new_costs = [query_plan_cost(new, dbname, query, extensions)]
    if old_costs[0] == new_costs[0]:
        return old_costs[0], new_costs[0]
    # Selectivity-paused optional join filters make scan cardinalities vary between runs of one binary.
    for _ in range(PROFILE_RUNS - 1):
        old_costs.append(query_plan_cost(old, dbname, query, extensions))
        new_costs.append(query_plan_cost(new, dbname, query, extensions))
    if within_run_variation(old_costs, new_costs):
        # The difference is within the run-to-run variation of both binaries.
        return old_costs[0], old_costs[0]
    print(f"{query_name}: comparing plan cost samples")
    for component, old_values, new_values in zip(
        ("total", "build", "probe"),
        zip(*(cost_components(cost) for cost in old_costs)),
        zip(*(cost_components(cost) for cost in new_costs)),
    ):
        print(
            f"  {component}: old range=[{min(old_values)}, {max(old_values)}], "
            f"median={statistics.median_low(old_values)}; "
            f"new range=[{min(new_values)}, {max(new_values)}], median={statistics.median_low(new_values)}; "
            f"superiority={sample_superiority(old_values, new_values):.2f}"
        )
        print(f"    old samples={sorted(old_values)}")
        print(f"    new samples={sorted(new_values)}")
    return median_cost(old_costs), median_cost(new_costs)


def query_timings(cli, dbname, query, runs, extensions=()):
    # Warm up in the same process before enabling the timer.
    command = [
        cli,
        '-init',
        os.devnull,
        '-csv',
        *extension_loading_args(cli, extensions),
        '--readonly',
        dbname,
        '-c',
        query,
        '-c',
        '.timer on 6',
    ]
    for _ in range(runs):
        command.extend(['-c', query])
    completed = run_command(command, capture_output=True, text=True, timeout=600)
    if completed.returncode:
        raise RuntimeError(f"Query timing failed for {cli}:\n{completed.stderr}")
    timings = re.findall(r'^Run Time \(s\): real ([0-9.]+)', completed.stdout, re.MULTILINE)
    if len(timings) != runs:
        raise RuntimeError(f"Expected {runs} query timings from {cli}, got {len(timings)}:\n{completed.stderr}")
    return [float(timing) for timing in timings]


def measure_query_timings(old, new, dbname, query, extensions=()):
    def measure(runs):
        old_timings = []
        new_timings = []
        for index, batch_size in enumerate(sampling_batch_sizes(runs)):
            variants = [(old, old_timings), (new, new_timings)]
            if index % 2:
                variants.reverse()
            for cli, timings in variants:
                timings.extend(query_timings(cli, dbname, query, batch_size, extensions))
            print(
                f"  batch {index + 1} ({'new/old' if index % 2 else 'old/new'}): "
                f"median old={statistics.median(old_timings[-batch_size:]):.6f}s, "
                f"new={statistics.median(new_timings[-batch_size:]):.6f}s"
            )
        return benchmark_measurement(old_timings, new_timings)

    measurement = measure(10)
    if measurement.ratio < 0.97 or measurement.ratio > 1.03:
        measurement = measure(confirmation_run_count(measurement))
    return measurement


def print_banner(text):
    text_len = len(text)
    rest = BANNER_SIZE - text_len - 10
    l_width = int(rest / 2)
    r_width = l_width
    if rest % 2 != 0:
        l_width += 1
    print("")
    print("=" * BANNER_SIZE)
    print("=" * l_width + " " * 5 + text + " " * 5 + "=" * r_width)
    print("=" * BANNER_SIZE)


def print_diffs(diffs):
    for query_name, old_cost, new_cost in diffs:
        print("")
        print("Query:", query_name)
        print("Old total cost:", old_cost.total)
        print("Old build cost:", old_cost.build_side)
        print("Old probe cost:", old_cost.probe_side)
        print("New total cost:", new_cost.total)
        print("New build cost:", new_cost.build_side)
        print("New probe cost:", new_cost.probe_side)


def run_queries(old, new, dbname, files, extensions):
    improvements = []
    regressions = []

    print("")
    print("RUNNING BENCHMARK QUERIES")
    for f in files:
        query_name = f.stem
        query = f.read_text(encoding="utf-8")

        old_cost, new_cost = query_plan_costs(old, new, dbname, query, query_name, extensions)

        if old_cost.needs_timing(new_cost):
            print(f"{query_name}: comparing hot query timings")
            measurement = measure_query_timings(old, new, dbname, query, extensions)
            old_cost.time = measurement.old_timing
            new_cost.time = measurement.new_timing
            print(
                f"{query_name}: {measurement.runs} hot samples per binary, "
                f"median {old_cost.time:.6f}s -> {new_cost.time:.6f}s"
            )

        if old_cost > new_cost:
            improvements.append((query_name, old_cost, new_cost))
        elif new_cost > old_cost:
            regressions.append((query_name, old_cost, new_cost))

    exit_code = 0
    if improvements:
        print_banner("IMPROVEMENTS DETECTED")
        print_diffs(improvements)
    if regressions:
        exit_code = 1
        print_banner("REGRESSIONS DETECTED")
        print_diffs(regressions)
    if not improvements and not regressions:
        print_banner("NO DIFFERENCES DETECTED")

    return exit_code


def run_benchmark(old, new, benchmark, files, storages, directory):
    dbname = str(directory / DB_NAME)
    # Compare both readers and storage formats using one old-generated fixture.
    init_db(old, dbname, benchmark)
    exit_code = 0
    for storage in ("duckdb", "parquet"):
        if storage not in storages:
            continue
        print_banner(f"{storage.upper()} PLAN COST")
        try:
            extensions = ()
            if storage == "parquet":
                convert_to_parquet(old, dbname, directory / "parquet")
                extensions = ("parquet",)
            if run_queries(old, new, dbname, files, extensions):
                exit_code = 1
        except Exception:
            traceback.print_exc()
            exit_code = 1
    return exit_code


def main():
    parser = argparse.ArgumentParser(description="Plan cost regression test script with old and new versions.")
    parser.add_argument("--old", type=str, help="Path to the old runner.", required=True)
    parser.add_argument("--new", type=str, help="Path to the new runner.", required=True)
    parser.add_argument("--benchmark", choices=BENCHMARKS, help="Benchmark workload to compare.", required=True)
    parser.add_argument(
        "--storage",
        action="append",
        choices=("duckdb", "parquet"),
        default=[],
        help="Storage format to compare (can be passed multiple times; defaults to duckdb).",
    )
    args = parser.parse_args()

    benchmark = BENCHMARKS[args.benchmark]
    try:
        files = benchmark.query_files()
    except ValueError as exc:
        parser.error(str(exc))

    with tempfile.TemporaryDirectory(prefix=f"duckdb-plan-cost-{args.benchmark}-") as directory:
        exit_code = run_benchmark(args.old, args.new, benchmark, files, args.storage or ["duckdb"], Path(directory))
    raise SystemExit(exit_code)


if __name__ == "__main__":
    main()
