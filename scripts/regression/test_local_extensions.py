import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.regression.local_extensions import extension_loading_args
from scripts.regression.sql_benchmarks import BENCHMARKS


class TestLocalExtensions(unittest.TestCase):
    def test_benchmark_runners_can_run_directly_outside_checkout(self):
        for script in ("plan_cost_runner.py", "test_benchmark_sql_runner.py"):
            with self.subTest(script=script), tempfile.TemporaryDirectory() as directory:
                runner = Path(__file__).resolve().parents[1] / script
                completed = subprocess.run(
                    [sys.executable, str(runner), "--help"],
                    cwd=directory,
                    capture_output=True,
                    check=False,
                    text=True,
                )

                self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_storage_size_runner_can_run_directly(self):
        runner = Path(__file__).resolve().parents[1] / "regression_test_storage_size.py"

        with tempfile.TemporaryDirectory() as temp_directory:
            missing_executable = str(Path(temp_directory) / "duckdb")
            completed = subprocess.run(
                [sys.executable, str(runner), "--old", missing_executable, "--new", missing_executable],
                capture_output=True,
                check=False,
                text=True,
            )

        self.assertEqual(completed.returncode, 1, completed.stderr)
        self.assertIn("Failed to find old runner", completed.stdout)

    def test_uses_artifact_local_repository(self):
        with tempfile.TemporaryDirectory() as temp_directory:
            release_directory = Path(temp_directory) / "release's"
            executable = release_directory / "duckdb"
            executable.parent.mkdir(parents=True)
            executable.touch()
            (release_directory / "repository").mkdir()

            args = extension_loading_args(str(executable), ["tpch", "httpfs"])

            self.assertEqual(args[:2], ["-unsigned", "-cmd"])
            self.assertIn("release''s/repository'", args[2])
            self.assertIn("LOAD tpch", args[2])
            self.assertIn("LOAD httpfs", args[2])

    def test_loads_static_extension_without_repository(self):
        with tempfile.TemporaryDirectory() as temp_directory:
            executable = Path(temp_directory) / "duckdb"
            executable.touch()

            args = extension_loading_args(str(executable), ["tpch"])

            self.assertEqual(args, ["-unsigned", "-cmd", "LOAD tpch;"])

    def test_rejects_invalid_extension_name(self):
        with self.assertRaisesRegex(ValueError, "Invalid extension name"):
            extension_loading_args("duckdb", ["tpch; SELECT 42"])

    def test_benchmark_initialization_uses_artifact_local_extension(self):
        with tempfile.TemporaryDirectory() as temp_directory:
            release_directory = Path(temp_directory) / "release"
            executable = release_directory / "duckdb"
            executable.parent.mkdir(parents=True)
            executable.touch()
            (release_directory / "repository").mkdir()
            completed = subprocess.CompletedProcess([], 0)

            for name in ("tpch", "tpcds", "imdb"):
                with self.subTest(benchmark=name):
                    with patch("scripts.regression.sql_benchmarks.subprocess.run", return_value=completed) as run:
                        result = BENCHMARKS[name].initialize(str(executable), "database.db", check=True)

                    self.assertEqual(result.returncode, 0)
                    command = run.call_args.args[0]
                    setup = command[command.index("-cmd") + 1]
                    self.assertIn("release/repository'", setup)
                    self.assertIn(f"LOAD {BENCHMARKS[name].extensions[0]}", setup)
                    self.assertIn("-bail", command)
                    self.assertEqual(command[command.index("-init") + 1], os.devnull)
                    self.assertEqual(command[-1], "database.db")
                    self.assertTrue(run.call_args.kwargs["check"])


if __name__ == "__main__":
    unittest.main()
