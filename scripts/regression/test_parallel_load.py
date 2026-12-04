from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

from scripts.regression.sql_benchmarks import SQLBenchmark, run_sql, sql_string


class TestParallelLoadRouting(unittest.TestCase):
    def test_parallel_initialization_and_standalone_cli_fallback(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            schema = root / "schema.sql"
            load = root / "load.sql"
            schema.write_text("CREATE TABLE t(i INTEGER);")
            load.write_text("INSERT INTO t VALUES (42);")
            benchmark = SQLBenchmark(
                query_dir=root, extensions=("parquet",), init_files=(schema,), parallel_load_file=load
            )
            cli = root / "duckdb"
            library = root / "src/libduckdb.so"
            library.parent.mkdir()
            library.touch()
            with patch("scripts.regression.sql_benchmarks.subprocess.run") as run:
                benchmark.initialize(str(cli), "test.db", check=True)
            command = run.call_args.args[0]
            self.assertEqual(command[command.index("--shell") + 1], str(cli))
            self.assertEqual(command[command.index("--load") + 1], str(load))
            self.assertEqual(run.call_args.kwargs["input"].strip(), schema.read_text())
            self.assertTrue(run.call_args.kwargs["check"])

            library.unlink()
            with patch("scripts.regression.sql_benchmarks.subprocess.run") as run:
                benchmark.initialize(str(cli), "test.db", check=True)
            self.assertEqual(run.call_args.args[0][0], str(cli))
            self.assertEqual(run.call_args.kwargs["input"].strip(), schema.read_text() + "\n" + load.read_text())


@unittest.skipUnless(os.environ.get("DUCKDB_TEST_BINARY"), "requires a build with httpfs and the benchmark runner")
class TestParallelLoadNative(unittest.TestCase):
    def setUp(self):
        self.cli = str(Path(os.environ["DUCKDB_TEST_BINARY"]).resolve())
        self.build = Path(self.cli).parent
        self.directory = tempfile.TemporaryDirectory(prefix="duckdb-parallel-load-")
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)

    @contextmanager
    def parquet_server(self, required_imports):
        parquet = self.root / "input.parquet"
        run_sql(
            self.cli,
            ":memory:",
            f"COPY (SELECT 42 AS i) TO {sql_string(str(parquet))} (FORMAT PARQUET);",
            extensions=("parquet",),
            check=True,
            capture_output=True,
        )
        data = parquet.read_bytes()
        seen, lock, concurrent = set(), threading.Lock(), threading.Event()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def wait_for_other_import(self):
                with lock:
                    seen.add(self.path)
                    if len(seen) >= required_imports:
                        concurrent.set()
                # Fill the available workers before allowing any import to finish.
                if not concurrent.wait(10):
                    self.send_error(503, "imports did not overlap")
                    return False
                return True

            def do_HEAD(self):
                if not self.wait_for_other_import():
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Accept-Ranges", "bytes")
                self.end_headers()

            def do_GET(self):
                if not self.wait_for_other_import():
                    return
                start, end = 0, len(data) - 1
                if "Range" in self.headers:
                    bounds = self.headers["Range"].split("=", 1)[1].split("-")
                    start = int(bounds[0])
                    if bounds[1]:
                        end = int(bounds[1])
                    self.send_response(206)
                    self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                else:
                    self.send_response(200)
                self.send_header("Content-Length", str(end - start + 1))
                self.end_headers()
                self.wfile.write(data[start : end + 1])

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", seen, concurrent
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def benchmark_load(self, schema, load, cache=True, threads=2):
        benchmarks = self.root / "benchmark"
        benchmarks.mkdir()
        cache_directive = "cache fixture.duckdb\n\n" if cache else ""
        (benchmarks / "load.benchmark").write_text(
            f"require httpfs\n\nrequire parquet\n\n{cache_directive}"
            f"init\n{schema}\n\nload {load.name} parallel\n\nrun\nSELECT 1;\n"
        )
        extensions = self.root / "extensions"
        extensions.mkdir()
        for name in ("core_functions", "httpfs", "parquet"):
            source = self.build / "extension" / name / f"{name}.duckdb_extension"
            if source.exists():
                (extensions / source.name).symlink_to(source)
        completed = subprocess.run(
            [
                str(self.build / "benchmark/benchmark_runner"),
                "--root-dir",
                str(self.root),
                "benchmark/load.benchmark",
                f"--threads={threads}",
            ],
            env={**os.environ, "DUCKDB_BENCHMARK_EXTENSION_DIRECTORY": str(extensions)},
            capture_output=True,
            text=True,
            timeout=40,
        )
        return completed, self.root / "duckdb_benchmark_data/fixture.duckdb"

    def check_parallel_load(self, benchmark_runner, threads=2):
        with self.parquet_server(threads if benchmark_runner else 21) as (url, seen, concurrent):
            load = self.root / "load.sql"
            load.write_text(
                "\n".join(
                    f"-- independent import {index}\nCREATE TABLE imported.t{index} AS\n"
                    f"SELECT *, 'literal;semicolon' AS text FROM read_parquet('{url}/{index}.parquet');"
                    for index in range(21)
                )
            )
            schema = "CREATE SCHEMA imported;"
            if benchmark_runner:
                completed, db = self.benchmark_load(schema, load, threads=threads)
                self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
            else:
                db = self.root / "fixture.duckdb"
                workload = SQLBenchmark(
                    query_dir=self.root,
                    extensions=("httpfs", "parquet"),
                    init_sql=schema,
                    parallel_load_file=load,
                )
                completed = workload.initialize(self.cli, str(db), capture_output=True, timeout=40)
                self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertTrue(concurrent.is_set())
            self.assertEqual(len(seen), 21)
            tables = " UNION ALL ".join(f"SELECT * FROM imported.t{index}" for index in range(21))
            result = run_sql(
                self.cli,
                str(db),
                f"SELECT count(*), sum(i), min(text) FROM ({tables});",
                capture_output=True,
                check=True,
            )
            self.assertEqual(result.stdout.splitlines()[-1], "21,882,literal;semicolon")

    def test_python_imports_overlap_and_preserve_all_statements(self):
        self.check_parallel_load(False)

    def test_benchmark_imports_overlap_and_preserve_all_statements(self):
        self.check_parallel_load(True)

    def test_single_thread_benchmark_load_does_not_deadlock(self):
        self.check_parallel_load(True, threads=1)

    def test_benchmark_failure_removes_partial_cache(self):
        load = self.root / "failure.sql"
        load.write_text(
            "CREATE TABLE good AS SELECT 42; CREATE TABLE bad AS SELECT missing_column;\n"
            + "\n".join(f"CREATE TABLE t{index} AS SELECT 42;" for index in range(19))
        )
        completed, db = self.benchmark_load("SELECT 1;", load)
        self.assertIn("missing_column", completed.stdout + completed.stderr)
        self.assertFalse(db.exists())
        self.assertFalse(Path(str(db) + ".wal").exists())

    def test_single_benchmark_import_uses_its_own_connection(self):
        load = self.root / "single.sql"
        load.write_text("CREATE TABLE output AS SELECT * FROM session_table;")
        completed, _ = self.benchmark_load("CREATE TEMP TABLE session_table AS SELECT 42 AS i;", load, cache=False)
        self.assertIn("Table with name session_table does not exist", completed.stdout + completed.stderr)

    def test_python_setup_failure_does_not_start_imports(self):
        marker = self.root / "should_not_exist.csv"
        load = self.root / "load.sql"
        load.write_text(f"COPY (SELECT 42) TO {sql_string(str(marker))};")
        workload = SQLBenchmark(
            query_dir=self.root,
            extensions=(),
            init_sql="SELECT missing_column;",
            parallel_load_file=load,
        )
        result = workload.initialize(self.cli, str(self.root / "fixture.duckdb"), capture_output=True, timeout=20)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing_column", result.stderr)
        self.assertFalse(marker.exists())


if __name__ == "__main__":
    unittest.main()
