#!/usr/bin/env python3

import importlib.util
import json
import re
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
RUNNER_PATH = REPO_ROOT / "scripts" / "run-clang-tidy.py"
SPEC = importlib.util.spec_from_file_location("run_clang_tidy", RUNNER_PATH)
RUN_CLANG_TIDY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUN_CLANG_TIDY)


class RunClangTidyTest(unittest.TestCase):
    def test_shards_are_deterministic_disjoint_and_complete(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            source_root = Path(temp_dir)
            files = [source_root / "src" / f"file_{index}.cpp" for index in range(100)]
            third_party_path = source_root / "third_party"
            file_name_re = re.compile(".*")

            shards = []
            for shard_index in range(4):
                selected, eligible_count = RUN_CLANG_TIDY.select_files_for_shard(
                    [str(path) for path in files],
                    str(source_root),
                    str(third_party_path),
                    file_name_re,
                    shard_index,
                    4,
                )
                self.assertEqual(eligible_count, len(files))
                self.assertEqual(
                    selected,
                    RUN_CLANG_TIDY.select_files_for_shard(
                        [str(path) for path in files],
                        str(source_root),
                        str(third_party_path),
                        file_name_re,
                        shard_index,
                        4,
                    )[0],
                )
                shards.append(set(selected))

            for left_index, left_shard in enumerate(shards):
                for right_shard in shards[left_index + 1 :]:
                    self.assertFalse(left_shard & right_shard)
            self.assertEqual(set().union(*shards), {str(path) for path in files})

    def test_filters_third_party_and_non_matching_files_before_sharding(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            source_root = Path(temp_dir)
            files = [
                source_root / "src" / "included.cpp",
                source_root / "src" / "excluded.c",
                source_root / "third_party" / "dependency.cpp",
            ]

            selected, eligible_count = RUN_CLANG_TIDY.select_files_for_shard(
                [str(path) for path in files],
                str(source_root),
                str(source_root / "third_party"),
                re.compile(r"\.cpp$"),
                0,
                1,
            )

            self.assertEqual(selected, [str(files[0])])
            self.assertEqual(eligible_count, 1)

    def test_validates_shard_bounds(self):
        RUN_CLANG_TIDY.validate_shard(0, 1)
        RUN_CLANG_TIDY.validate_shard(3, 4)
        with self.assertRaisesRegex(ValueError, "at least 1"):
            RUN_CLANG_TIDY.validate_shard(0, 0)
        with self.assertRaisesRegex(ValueError, "between 0"):
            RUN_CLANG_TIDY.validate_shard(-1, 4)
        with self.assertRaisesRegex(ValueError, "between 0"):
            RUN_CLANG_TIDY.validate_shard(4, 4)

    @unittest.skipIf(sys.platform == "win32", "requires executable Python scripts")
    def test_runs_32_concurrent_workers_and_preserves_failures(self):
        for exit_code in (0, 1):
            with self.subTest(exit_code=exit_code), tempfile.TemporaryDirectory() as temp_dir:
                build_path = Path(temp_dir)
                files = [build_path / f"file_{index}.cpp" for index in range(64)]
                database = [{"file": str(path), "directory": temp_dir} for path in files]
                (build_path / "compile_commands.json").write_text(json.dumps(database))
                fake_tidy = build_path / "clang-tidy"
                fake_tidy.write_text(
                    f"""#!{sys.executable}
import sys
import time
from pathlib import Path

if '-list-checks' in sys.argv:
    sys.exit(0)
source = Path(sys.argv[-1])
source.with_suffix('.started').touch()
deadline = time.monotonic() + 15
while len(list(source.parent.glob('*.started'))) < 32:
    if time.monotonic() > deadline:
        sys.exit(2)
    time.sleep(0.01)
sys.exit({exit_code} if source.stem == 'file_63' else 0)
"""
                )
                fake_tidy.chmod(0o755)

                result = subprocess.run(
                    [
                        sys.executable,
                        str(RUNNER_PATH),
                        "-p",
                        temp_dir,
                        "-clang-tidy-binary",
                        str(fake_tidy),
                        "-quiet",
                        "-j",
                        "32",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )

                self.assertEqual(result.returncode, exit_code, result.stdout + result.stderr)
                self.assertIn("on 64 of 64 files with 32 parallel workers", result.stdout)
                self.assertEqual(len(list(build_path.glob("*.started"))), len(files))


class AffectedFilesTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.database = []
        self.files = []

    def write(self, relative, contents=""):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents)
        return str(path)

    def source(self, relative, contents="", includes=()):
        path = self.write(relative, contents)
        self.files.append(path)
        self.database.append(
            {
                "directory": str(self.root),
                "file": path,
                "arguments": ["c++", *[f"-I{self.root / directory}" for directory in includes], "-c", path],
            }
        )
        return path

    def affected(self, *changes):
        return RUN_CLANG_TIDY.select_affected_files(
            self.database, self.files, {str(self.root / change) for change in changes}, str(self.root)
        )

    def test_direct_sources_transitive_shared_headers_and_cycles(self):
        self.write("include/outer.hpp", '#include "leaf.hpp"\n')
        self.write("include/leaf.hpp", '#include "outer.hpp"\n')
        first = self.source("src/first.cpp", '#include "outer.hpp"\n', ["include"])
        second = self.source("src/second.cpp", '#include <leaf.hpp>\n', ["include"])
        self.source("src/unrelated.cpp")

        self.assertEqual(self.affected("src/first.cpp"), [first])
        self.assertEqual(self.affected("include/outer.hpp"), [first, second])
        self.assertEqual(self.affected("include/leaf.hpp"), [first, second])
        self.assertEqual(self.affected("README.md"), [])
        self.assertEqual(self.affected(), [])

    def test_local_includes_and_ambiguous_include_roots(self):
        self.write("src/shared.hpp")
        self.write("left/shared.hpp")
        self.write("right/shared.hpp")
        source = self.source("src/main.cpp", '#include "shared.hpp"\n', ["left", "right"])

        for header in ("src/shared.hpp", "left/shared.hpp", "right/shared.hpp"):
            with self.subTest(header=header):
                self.assertEqual(self.affected(header), [source])

    def test_third_party_headers_propagate_dependencies(self):
        self.write("third_party/vendor/api.hpp", '#include "../../include/leaf.inc"\n')
        self.write("include/leaf.inc")
        source = self.source("src/main.cpp", '#include <api.hpp>\n', ["third_party/vendor"])

        self.assertEqual(self.affected("third_party/vendor/api.hpp"), [source])
        self.assertEqual(self.affected("include/leaf.inc"), [source])

    def test_deleted_and_renamed_paths(self):
        deleted_include = self.source("src/deleted.cpp", '#include "gone.hpp"\n', ["include"])
        self.write("include/new.hpp")
        renamed_include = self.source("src/renamed.cpp", '#include "new.hpp"\n', ["include"])

        self.assertEqual(self.affected("include/gone.hpp"), [deleted_include])
        self.assertEqual(self.affected("include/old.hpp", "include/new.hpp"), [renamed_include])
        self.assertEqual(self.affected("src/removed.cpp"), [])

    def test_relative_commands_and_include_flag_forms(self):
        self.write("build/.keep")
        self.write("include with spaces/first.hpp", '#include <second.hpp>\n')
        self.write("system/second.hpp", '#include "third.hpp"\n')
        self.write("quotes/third.hpp")
        source = self.source("src/main.cpp", '#include <first.hpp>\n')
        arguments = ["c++", "-I", "../include with spaces", "-isystem../system", "-iquote", "../quotes"]
        self.database = [
            {"directory": str(self.root / "build"), "file": "../src/main.cpp", "command": shlex.join(arguments)}
        ]

        self.assertEqual(self.affected("quotes/third.hpp"), [source])
        self.assertEqual(
            set(RUN_CLANG_TIDY.get_include_directories(self.database, str(self.root))),
            {str(self.root / directory) for directory in ("include with spaces", "system", "quotes")},
        )

    def test_configuration_changes_require_full_scan(self):
        for relative in (
            ".clang-tidy",
            "src/.clang-tidy",
            "Makefile",
            "CMakeLists.txt",
            "src/CMakeLists.txt",
            "extension/config.cmake",
            "scripts/run-clang-tidy.py",
            "scripts/ci/run_clang_tidy_check.py",
            ".github/workflows/Main.yml",
        ):
            with self.subTest(relative=relative):
                self.assertTrue(RUN_CLANG_TIDY.requires_full_scan({str(self.root / relative)}, str(self.root)))
        self.assertFalse(RUN_CLANG_TIDY.requires_full_scan({str(self.root / "src/main.cpp")}, str(self.root)))

    @unittest.skipIf(sys.platform == "win32", "requires executable Python scripts")
    def test_runner_selection_sharding_empty_inputs_and_failures(self):
        self.write("include/shared.hpp")
        first = self.source("src/first.cpp", '#include <shared.hpp>\n', ["include"])
        failed = self.source("src/failed.cpp", '#include <shared.hpp>\n', ["include"])
        unrelated = self.source("src/unrelated.cpp")
        self.source("third_party/vendor.cpp")
        self.database.append(self.database[0])
        self.write("compile_commands.json", json.dumps(self.database))
        log = self.root / "invocations.txt"
        fake_tidy = Path(
            self.write(
                "clang-tidy",
                f"""#!{sys.executable}
import sys
from pathlib import Path

with Path({str(log)!r}).open('a') as output:
    output.write(sys.argv[-1] + '\\n')
sys.exit(1 if Path(sys.argv[-1]).stem == 'failed' else 0)
""",
            )
        )
        fake_tidy.chmod(0o755)
        command = [
            sys.executable,
            str(RUNNER_PATH),
            "-p",
            str(self.root),
            "--source-root",
            str(self.root),
            "-clang-tidy-binary",
            str(fake_tidy),
            "-quiet",
            "-j",
            "2",
        ]

        def run(changes, extra=()):
            log.unlink(missing_ok=True)
            arguments = command.copy()
            if changes is not None:
                manifest = self.write("changed files.txt", changes)
                arguments.extend(["--changed-files", manifest])
            result = subprocess.run([*arguments, *extra], capture_output=True, text=True, timeout=15)
            calls = log.read_text().splitlines() if log.exists() else []
            return result, calls

        for changes, expected in (
            (None, [first, failed, unrelated]),
            ("include/shared.hpp\n", [first, failed]),
            ("src/./first.cpp\nsrc/first.cpp\n", [first]),
            ("Makefile\n", [first, failed, unrelated]),
            ("", []),
            ("README.md\n", []),
            ("src/deleted.cpp\n", []),
        ):
            with self.subTest(changes=changes):
                result, calls = run(changes)
                self.assertEqual(result.returncode, int(failed in expected), result.stdout + result.stderr)
                self.assertEqual(set(calls) - {"-"}, set(expected))
                self.assertEqual(len(calls), len(expected) + int(bool(expected)))
                if not expected:
                    self.assertEqual(calls, [])

        result, calls = run("include/shared.hpp\n", [r"first\.cpp$"])
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(calls, ["-", first])

        shards = []
        for index in range(3):
            result, calls = run("include/shared.hpp\n", ["--shard-count", "3", "--shard-index", str(index)])
            shards.append(set(calls) - {"-"})
            self.assertEqual(result.returncode, int(failed in shards[-1]), result.stdout + result.stderr)
        self.assertEqual(set().union(*shards), {first, failed})
        self.assertEqual(sum(map(len, shards)), 2)

        log.unlink(missing_ok=True)
        result = subprocess.run(
            [*command, "--changed-files", str(self.root / "missing.txt")], capture_output=True, text=True, timeout=15
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing.txt", result.stderr)
        self.assertFalse(log.exists())


if __name__ == "__main__":
    unittest.main()
