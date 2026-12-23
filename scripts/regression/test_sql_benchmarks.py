import contextlib
import io
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import call, patch

from scripts import plan_cost_runner, test_benchmark_sql_runner
from scripts.plan_cost_runner import RETRIES, init_db
from scripts.regression.sql_benchmarks import BENCHMARKS, REPOSITORY_ROOT, SQLBenchmark, convert_to_parquet


class TestSQLBenchmarks(unittest.TestCase):
    def test_canonical_query_sets(self):
        workloads = (
            ("tpch", "extension/tpch/dbgen/queries", 22),
            ("tpcds", "extension/tpcds/dsdgen/queries", 99),
            ("imdb", "benchmark/imdb_plan_cost/queries", 113),
        )
        for name, directory, count in workloads:
            with self.subTest(benchmark=name):
                files = BENCHMARKS[name].query_files()
                self.assertEqual(len(files), count)
                self.assertTrue(all(path.parent == REPOSITORY_ROOT / directory for path in files))

    def test_query_discovery_is_sorted_and_sql_only(self):
        with tempfile.TemporaryDirectory() as directory:
            query_dir = Path(directory)
            for name in ("02.sql", "01.sql", "README.md"):
                (query_dir / name).touch()
            benchmark = SQLBenchmark(query_dir=query_dir, extensions=())

            self.assertEqual([path.name for path in benchmark.query_files()], ["01.sql", "02.sql"])

    def test_missing_or_empty_query_directory_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            for query_dir in (Path(directory), Path(directory) / "missing"):
                with self.subTest(directory=query_dir):
                    benchmark = SQLBenchmark(query_dir=query_dir, extensions=())
                    with self.assertRaisesRegex(ValueError, "No SQL queries found"):
                        benchmark.query_files()

    def test_initialization_reads_files_in_order(self):
        with tempfile.TemporaryDirectory() as directory:
            schema = Path(directory) / "schema.sql"
            load = Path(directory) / "load.sql"
            schema.write_text("CREATE TABLE t(i INTEGER);", encoding="utf-8")
            load.write_text("INSERT INTO t VALUES (42);", encoding="utf-8")
            benchmark = SQLBenchmark(query_dir=Path(directory), extensions=(), init_files=(schema, load))

            with patch("scripts.regression.sql_benchmarks.subprocess.run") as run:
                benchmark.initialize("duckdb", "test.db", check=True)

            self.assertEqual(
                run.call_args.kwargs["input"].strip(),
                "CREATE TABLE t(i INTEGER);\nINSERT INTO t VALUES (42);",
            )
            self.assertIn("-bail", run.call_args.args[0])
            self.assertTrue(run.call_args.kwargs["check"])

    def test_generated_workloads_use_scale_factor_one(self):
        for name, generator in (("tpch", "dbgen"), ("tpcds", "dsdgen")):
            with self.subTest(benchmark=name):
                with patch("scripts.regression.sql_benchmarks.subprocess.run") as run:
                    BENCHMARKS[name].initialize("duckdb", "test.db", check=True)

                self.assertEqual(run.call_args.kwargs["input"], f"CALL {generator}(sf=1);")

    def test_plan_cost_initialization_retries_with_a_fresh_database(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = Path(directory) / "test.duckdb"
            db_path.write_text("old database")
            attempts = []

            def initialize(cli, dbname, **kwargs):
                self.assertFalse(Path(dbname).exists())
                attempts.append(dbname)
                Path(dbname).write_text("partial database")
                return subprocess.CompletedProcess([cli, dbname], 0 if len(attempts) == 2 else 1)

            with patch.object(SQLBenchmark, "initialize", side_effect=initialize):
                init_db("duckdb", str(db_path), BENCHMARKS["tpcds"])

            self.assertEqual(len(attempts), 2)

    def test_plan_cost_initialization_propagates_failure_after_retries(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = str(Path(directory) / "test.duckdb")
            failure = subprocess.CompletedProcess(["duckdb", db_path], 1)
            with patch.object(SQLBenchmark, "initialize", return_value=failure) as initialize:
                with self.assertRaises(subprocess.CalledProcessError):
                    init_db("duckdb", db_path, BENCHMARKS["tpcds"])

            self.assertEqual(initialize.call_count, RETRIES + 1)

    def test_parquet_conversion_quotes_names_and_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            parquet_dir = Path(directory) / "parquet's files"
            metadata = subprocess.CompletedProcess(
                [], 0, stdout='schema_name,table_name\n"schema""name","table\nname"\n'
            )
            with patch("scripts.regression.sql_benchmarks.run_sql", return_value=metadata) as run:
                convert_to_parquet("old", "database", parquet_dir)

            export = run.call_args
            filename = str((parquet_dir / "0.parquet").resolve()).replace("'", "''")
            name = '"schema""name"."table\nname"'
            self.assertEqual(
                export.args,
                (
                    "old",
                    "database",
                    f"COPY {name} TO '{filename}' (FORMAT PARQUET);\n"
                    f"DROP TABLE {name};\n"
                    f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{filename}');",
                ),
            )
            self.assertEqual(export.kwargs["extensions"], ("parquet",))
            self.assertTrue(export.kwargs["check"])

    def test_parquet_conversion_rejects_empty_database(self):
        with tempfile.TemporaryDirectory() as directory:
            parquet_dir = Path(directory) / "parquet"
            metadata = subprocess.CompletedProcess([], 0, stdout="schema_name,table_name\n")
            with patch("scripts.regression.sql_benchmarks.run_sql", return_value=metadata) as run:
                with self.assertRaisesRegex(ValueError, "No benchmark tables"):
                    convert_to_parquet("old", "database", parquet_dir)

            run.assert_called_once()
            self.assertFalse(parquet_dir.exists())

    def test_plan_cost_comparison_shares_data_between_readers_and_formats(self):
        cases = (
            ((), ("duckdb",)),
            (("duckdb",), ("duckdb",)),
            (("parquet",), ("parquet",)),
            (("parquet", "duckdb", "parquet"), ("duckdb", "parquet")),
        )
        for requested, expected in cases:
            with self.subTest(storages=requested), tempfile.TemporaryDirectory() as directory:
                with contextlib.ExitStack() as stack:
                    query = Path(directory) / "query.sql"
                    query.write_text("SELECT 42;", encoding="utf-8")
                    benchmark = SQLBenchmark(query_dir=Path(directory), extensions=())
                    stack.enter_context(patch.dict(plan_cost_runner.BENCHMARKS, {"tpch": benchmark}))
                    events = []
                    initialize = stack.enter_context(
                        patch.object(plan_cost_runner, "init_db", side_effect=lambda *args: events.append("load"))
                    )
                    convert = stack.enter_context(
                        patch.object(
                            plan_cost_runner, "convert_to_parquet", side_effect=lambda *args: events.append("convert")
                        )
                    )

                    def compare(old, new, dbname, sql, name, extensions):
                        events.append("parquet" if extensions else "duckdb")
                        return plan_cost_runner.PlanCost(), plan_cost_runner.PlanCost()

                    profiles = stack.enter_context(
                        patch.object(plan_cost_runner, "query_plan_costs", side_effect=compare)
                    )
                    argv = ["runner", "--old", "old", "--new", "new", "--benchmark", "tpch"]
                    argv.extend(f"--storage={storage}" for storage in requested)
                    stack.enter_context(patch("sys.argv", argv))
                    stack.enter_context(contextlib.redirect_stdout(io.StringIO()))

                    with self.assertRaises(SystemExit) as result:
                        plan_cost_runner.main()

                    self.assertEqual(result.exception.code, 0)
                    dbname = initialize.call_args.args[1]
                    initialize.assert_called_once_with("old", dbname, benchmark)
                    self.assertEqual(
                        profiles.call_args_list,
                        [
                            call(
                                "old",
                                "new",
                                dbname,
                                "SELECT 42;",
                                "query",
                                ("parquet",) if storage == "parquet" else (),
                            )
                            for storage in expected
                        ],
                    )
                    expected_events = ["load"]
                    for storage in expected:
                        if storage == "parquet":
                            expected_events.append("convert")
                        expected_events.append(storage)
                    self.assertEqual(events, expected_events)
                    if "parquet" in expected:
                        convert.assert_called_once_with("old", dbname, Path(dbname).parent / "parquet")
                    else:
                        convert.assert_not_called()
                    self.assertFalse(Path(dbname).parent.exists())

    def test_plan_cost_format_failures_are_reported_without_skipping_other_formats(self):
        cases = ("native regression", "native query", "parquet query", "parquet conversion")
        for failure in cases:
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                with contextlib.ExitStack() as stack:
                    query = Path(directory) / "query.sql"
                    query.write_text("SELECT 42;", encoding="utf-8")
                    benchmark = SQLBenchmark(query_dir=Path(directory), extensions=())
                    stack.enter_context(patch.dict(plan_cost_runner.BENCHMARKS, {"tpch": benchmark}))
                    initialize = stack.enter_context(patch.object(plan_cost_runner, "init_db"))
                    convert = stack.enter_context(patch.object(plan_cost_runner, "convert_to_parquet"))
                    if failure == "parquet conversion":
                        convert.side_effect = subprocess.CalledProcessError(1, ["old", "COPY"])

                    def compare(old, new, dbname, sql, name, extensions):
                        storage = "parquet" if extensions else "native"
                        if failure == f"{storage} query":
                            raise subprocess.CalledProcessError(1, ["new", sql])
                        old_cost, new_cost = plan_cost_runner.PlanCost(), plan_cost_runner.PlanCost()
                        if failure == "native regression" and not extensions:
                            new_cost.total = new_cost.build_side = 100
                        return old_cost, new_cost

                    profiles = stack.enter_context(
                        patch.object(plan_cost_runner, "query_plan_costs", side_effect=compare)
                    )
                    stack.enter_context(
                        patch(
                            "sys.argv",
                            [
                                "runner",
                                "--old",
                                "old",
                                "--new",
                                "new",
                                "--benchmark",
                                "tpch",
                                "--storage=duckdb",
                                "--storage=parquet",
                            ],
                        )
                    )
                    stdout = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
                    stderr = stack.enter_context(contextlib.redirect_stderr(io.StringIO()))

                    with self.assertRaises(SystemExit) as result:
                        plan_cost_runner.main()

                    self.assertEqual(result.exception.code, 1)
                    dbname = initialize.call_args.args[1]
                    initialize.assert_called_once_with("old", dbname, benchmark)
                    convert.assert_called_once_with("old", dbname, Path(dbname).parent / "parquet")
                    expected_extensions = [()] if failure == "parquet conversion" else [(), ("parquet",)]
                    self.assertEqual([call.args[-1] for call in profiles.call_args_list], expected_extensions)
                    if failure == "native regression":
                        self.assertIn("REGRESSIONS DETECTED", stdout.getvalue())
                    else:
                        self.assertIn("CalledProcessError", stderr.getvalue())
                    self.assertFalse(Path(dbname).parent.exists())

    def test_crash_runner_loads_once_and_checks_both_storage_formats(self):
        with tempfile.TemporaryDirectory() as directory, contextlib.ExitStack() as stack:
            query = Path(directory) / "query.sql"
            query.write_text("SELECT 42;", encoding="utf-8")
            benchmark = SQLBenchmark(query_dir=Path(directory), extensions=())
            stack.enter_context(patch.dict(test_benchmark_sql_runner.BENCHMARKS, {"tpch": benchmark}))
            events = []
            initialize = stack.enter_context(
                patch.object(SQLBenchmark, "initialize", side_effect=lambda *args, **kwargs: events.append("load"))
            )
            stack.enter_context(
                patch.object(
                    test_benchmark_sql_runner, "convert_to_parquet", side_effect=lambda *args: events.append("convert")
                )
            )
            queries = stack.enter_context(
                patch.object(
                    test_benchmark_sql_runner,
                    "run_sql_file",
                    side_effect=lambda cli, db, file, label, extensions: events.append(label),
                )
            )

            test_benchmark_sql_runner.run_benchmark("cli", "tpch", ("parquet", "duckdb", "parquet"))

            self.assertEqual(events, ["load", "tpch/duckdb", "convert", "tpch/parquet"])
            self.assertEqual(initialize.call_count, 1)
            self.assertEqual(queries.call_args.args[-1], ("parquet",))
            self.assertFalse(Path(initialize.call_args.args[1]).parent.exists())

    def test_parquet_readers_load_their_own_extension(self):
        with tempfile.TemporaryDirectory() as directory:
            dbname = str(Path(directory) / "shared.duckdb")
            profile = {"latency": 0.1, "children": [{"name": "EMPTY_RESULT", "children": []}]}
            (Path(directory) / plan_cost_runner.PROFILE_FILENAME).write_text(json.dumps(profile), encoding="utf-8")
            for variant in ("old", "new"):
                with self.subTest(variant=variant):
                    executable = Path(directory) / variant / "duckdb"
                    (executable.parent / "repository").mkdir(parents=True)
                    completed = subprocess.CompletedProcess([], 0, stdout="Run Time (s): real 0.100000\n")
                    with patch.object(plan_cost_runner, "run_command", return_value=completed) as run:
                        plan_cost_runner.query_plan_cost(str(executable), dbname, "SELECT 42;", ("parquet",))
                        plan_cost_runner.query_timings(str(executable), dbname, "SELECT 42;", 1, ("parquet",))

                    for call in run.call_args_list:
                        command = call.args[0]
                        setup = command[command.index("-cmd") + 1]
                        self.assertIn(str(executable.parent / "repository"), setup)
                        self.assertIn("LOAD parquet", setup)
                        self.assertIn("-csv", command)
                        self.assertEqual(command[command.index("-init") + 1], os.devnull)


if __name__ == "__main__":
    unittest.main()
