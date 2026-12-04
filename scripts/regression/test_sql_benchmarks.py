import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.plan_cost_runner import RETRIES, init_db
from scripts.regression.sql_benchmarks import BENCHMARKS, REPOSITORY_ROOT, SQLBenchmark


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


if __name__ == "__main__":
    unittest.main()
