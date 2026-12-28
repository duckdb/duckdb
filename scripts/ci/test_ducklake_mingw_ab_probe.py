"""Exercise the probe's fixture replay, result validation and artifact staging."""

import io
import json
import os
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

from scripts.ci import ducklake_mingw_ab_probe as probe


SMALL_FIXTURE = """statement ok
CREATE TABLE example AS SELECT * FROM range(10);

query I
SELECT count(*) FROM example
----
10

query I
SELECT count(*) > 1 FROM example
----
true

query II
EXPLAIN ANALYZE SELECT count(*) FROM example
----
analyzed_plan\t<REGEX>:.*Total Time:.*
"""


class FixtureTest(unittest.TestCase):
    def test_replay_preserves_statements_and_expectations(self):
        fixture = probe.parse_fixture(SMALL_FIXTURE)
        self.assertEqual(len(fixture.steps), 4)
        slt = probe.build_slt(fixture.steps, [])
        replayed = probe.parse_fixture(slt)
        self.assertEqual(replayed.steps, fixture.steps)
        direct = probe.build_direct_sql(fixture.steps, [])
        for step in fixture.steps:
            self.assertIn(step.sql + "\n;", direct)
        self.assertNotIn("CASE", direct)

    def test_unknown_directives_fail(self):
        for directive in ("mode skip", "require-env SECRET", "statement error", "query I rowsort"):
            with self.subTest(directive=directive), self.assertRaises(ValueError):
                probe.parse_fixture(directive + "\nSELECT 1\n")

    def test_path_expansion(self):
        fixture = probe.parse_fixture(
            "test-env DUCKLAKE_CONNECTION {TEST_DIR}/{UUID}.db\n"
            "statement ok\nATTACH 'ducklake:{DUCKLAKE_CONNECTION}' AS ducklake\n"
        )
        steps = probe.concrete_steps(fixture, Path("/example"))
        self.assertRegex(steps[0].sql, r"ATTACH 'ducklake:/example/[a-f0-9-]+\.db' AS ducklake")
        with self.assertRaises(KeyError):
            probe.expand("{UNKNOWN}", {})

    @unittest.skipUnless(os.environ.get("PROBE_FIXTURE"), "Original fixture not supplied")
    def test_original_fixture_round_trip(self):
        fixture = probe.parse_fixture(Path(os.environ["PROBE_FIXTURE"]).read_text())
        self.assertEqual(fixture.requires, ["ducklake", "parquet"])
        steps = probe.concrete_steps(fixture, Path("/example"))
        self.assertEqual(probe.parse_fixture(probe.build_slt(steps, [])).steps, steps)
        self.assertEqual(sum("EXCEPT ALL" in step.sql for step in steps), 26)


class ResultTest(unittest.TestCase):
    def setUp(self):
        self.steps = probe.parse_fixture(SMALL_FIXTURE).steps
        self.output = (
            probe.MARKER
            + "0\n"
            + probe.MARKER
            + '1\n[{"count_star()":10}]\n'
            + probe.MARKER
            + '2\n[{"value":true}]\n'
            + probe.MARKER
            + "3\nline one\nTotal Time: 0.01s\n"
            + probe.COMPLETE
            + "\n"
        )

    def test_cli_result_shapes(self):
        self.assertEqual(probe.classify(0, self.output, steps=self.steps), probe.PASSED)

    def test_wrong_or_incomplete_output_fails(self):
        for output in (
            self.output.replace(":10", ":9"),
            self.output.replace("Total Time:", "Unknown property:"),
            self.output.replace(probe.COMPLETE, ""),
            "",
        ):
            with self.subTest(output=output):
                self.assertEqual(probe.classify(0, output, steps=self.steps), probe.ERROR)

    def test_runner_uses_generated_test_name_and_final_event(self):
        event = {"event": "end", "name": "C:/work/runner-1.test", "status": "ok", "passes": 48, "fails": 0}
        output = "[TEST_EVENT] " + json.dumps(event)
        self.assertEqual(probe.classify(0, output, test_name="runner-1.test"), probe.PASSED)
        self.assertEqual(probe.classify(0, output, test_name="runner-2.test"), probe.ERROR)
        self.assertEqual(probe.classify(1, output, test_name="runner-1.test"), probe.ERROR)
        event["status"] = "skip-requirement"
        self.assertEqual(probe.classify(0, "[TEST_EVENT] " + json.dumps(event), test_name="runner-1.test"), probe.ERROR)

    def test_target_assertion_is_not_any_nonzero_exit(self):
        assertion = "Assertion failed: busy > 0 and LIFE_RWLOCK, winpthreads/src/rwlock.c, line 40"
        self.assertEqual(probe.classify(1, assertion), probe.RWLOCK)
        self.assertEqual(probe.classify(1, "Binder Error: missing table"), probe.ERROR)
        self.assertEqual(probe.classify(124, ""), probe.TIMEOUT)


class ArtifactTest(unittest.TestCase):
    def test_extracts_raw_tar_artifact(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            download = root / "download"
            download.mkdir()
            with tarfile.open(download / "duckdb-test.tar.gz", "w:gz") as archive:
                for name in ("duckdb.exe", "extension/test/test.duckdb_extension"):
                    content = name.encode()
                    entry = tarfile.TarInfo(name)
                    entry.size = len(content)
                    archive.addfile(entry, io.BytesIO(content))
            binary, extension = probe.stage_test_archive(download, root / "extracted")
            self.assertEqual(binary.read_bytes(), b"duckdb.exe")
            self.assertEqual(extension.read_bytes(), b"extension/test/test.duckdb_extension")

    def test_ambiguous_inputs_fail(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name in ("one", "two"):
                (root / name).mkdir()
                (root / name / "duckdb.exe").touch()
            with self.assertRaises(ValueError):
                probe.find_one(root, "duckdb.exe")


@unittest.skipUnless(
    os.environ.get("PROBE_CLI") or os.environ.get("PROBE_TEST_DOWNLOAD"), "CLI or saved test artifact not supplied"
)
class CLIProtocolTest(unittest.TestCase):
    def test_executes_original_sql_and_validates_output(self):
        fixture = probe.parse_fixture(SMALL_FIXTURE)
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            if os.environ.get("PROBE_CLI"):
                binary = Path(os.environ["PROBE_CLI"])
            else:
                binary, _ = probe.stage_test_archive(Path(os.environ["PROBE_TEST_DOWNLOAD"]), directory / "staging")
            script = directory / "script with spaces.sql"
            script.write_text(probe.build_direct_sql(fixture.steps, []))
            result = subprocess.run(
                probe.cli_command(binary, script),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                timeout=20,
            )
            self.assertEqual(result.returncode, 0, result.stdout)
            self.assertEqual(probe.classify(result.returncode, result.stdout, steps=fixture.steps), probe.PASSED)


if __name__ == "__main__":
    unittest.main()
