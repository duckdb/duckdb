#!/usr/bin/env python3
"""Reproduce the DuckLake filter stress crash with the original MinGW artifacts."""

import os
from pathlib import Path
import subprocess
import sys


def record(command, destination, timeout=300, echo=True):
    print(subprocess.list2cmdline(list(map(str, command))), flush=True)
    with destination.open("w", encoding="utf8") as log:
        with subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT) as process:
            try:
                code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                if os.name == "nt":
                    subprocess.run(
                        ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        check=False,
                    )
                process.kill()
                process.wait()
                code = 124
                log.write("\nProbe command timed out\n")
    if echo:
        print(destination.read_text(encoding="utf8", errors="replace"), flush=True)
    print(f"Exit code: {code}, log: {destination}", flush=True)
    return code


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def main():
    root = Path.cwd()
    results = root / "probe-results"
    results.mkdir(exist_ok=True)
    sys.path.insert(0, str(root / "extension-ci-tools/scripts"))
    from ci_phase import PhaseRunner

    repository = PhaseRunner().prepare_test_repository()
    os.environ["LOCAL_EXTENSION_REPO"] = str(repository)
    binary = root / "build/release/duckdb.exe"
    extension = root / "build/release/extension/test/test.duckdb_extension"
    ducklake = root / "build/release/extension/ducklake/ducklake.duckdb_extension"
    test_root = Path("build/release/_deps/ducklake_extension_fc-src/test/sql")
    test = test_root / "stats/filter_stress.test"
    for path in (binary, extension, ducklake, test):
        if not path.is_file():
            raise FileNotFoundError(path)

    print(f"Logical CPUs: {os.cpu_count()}", flush=True)
    record([binary, "-version"], results / "version.log")
    record([binary, "-c", "SELECT current_setting('threads');"], results / "threads.log")
    objdump = Path("C:/rtools42/x86_64-w64-mingw32.static.posix/bin/objdump.exe")
    for path in (binary, extension, ducklake):
        if objdump.is_file():
            imports = results / f"{path.name}-imports.log"
            symbols = results / f"{path.name}-symbols.log"
            record([objdump, "-p", path], imports, echo=False)
            record([objdump, "-t", path], symbols, echo=False)
            for log in (imports, symbols):
                with log.open(encoding="utf8", errors="replace") as lines:
                    for line in lines:
                        if "DLL Name:" in line or "rwl_global" in line or "rwl_unref" in line:
                            print(f"{path.name}: {line.rstrip()}")

    command = [
        sys.executable,
        str(root / "duckdb/scripts/ci/run_tests.py"),
        str(binary),
        "--test-extension",
        str(extension),
        "--test-root",
        str(test_root),
        "--working-directory",
        str(root),
        "--workers",
        "1",
        "--batch-size",
        "1",
        "--batch-timeout",
        "180",
        "--retry",
        "0",
        "--max-retries",
        "0",
        "--fail-require-skip",
        "--test-flags=--autoloading available --skip-compiled",
        f"sql:{test.as_posix()}",
    ]
    failed = False
    for attempt in range(1, 6):
        if record(command, results / f"baseline-{attempt}.log") != 0:
            failed = True
            break
    if not failed:
        print("Isolated runs passed, trying the stats suite with the original worker count and batch size.")
        suite_command = command.copy()
        suite_command[suite_command.index("--workers") + 1] = "12"
        suite_command[suite_command.index("--batch-size") + 1] = "10"
        suite_command[suite_command.index("--batch-timeout") + 1] = "300"
        suite_command.remove("--fail-require-skip")
        suite_command[-1] = f"sql:{test_root.as_posix()}/stats/*"
        failed = record(suite_command, results / "stats-suite.log", timeout=900) != 0
    if not failed:
        print("No failure in isolated runs or the concurrent stats suite. The full CI workload may still differ.")
        return 0

    record([*command, "--single-threaded"], results / "single-threaded.log")

    # Trace the original test only after trying the unmodified workload.
    original = test.read_text(encoding="utf8")
    test.write_text("mode debug\n\n" + original, encoding="utf8")
    sql = (
        f"LOAD {sql_string(extension.as_posix())};\n"
        "SELECT * FROM run_tests("
        f"[{sql_string('sql:' + test.as_posix())}], "
        f"test_roots = [{sql_string(test_root.as_posix())}], "
        "test_flags = ['--autoloading', 'available', '--skip-compiled', '--emit-test-events']);\n"
    )
    (results / "trace.sql").write_text(sql, encoding="utf8")
    record([binary, "-unsigned", "-bail", "-c", sql], results / "sql-trace.log")

    debuggers = list(Path("C:/rtools42").glob("**/gdb.exe"))
    if debuggers:
        # winpthreads assertions exit directly, so stop before process teardown.
        record(
            [
                debuggers[0],
                "--batch",
                "-ex",
                "set pagination off",
                "-ex",
                "set breakpoint pending on",
                "-ex",
                "break exit",
                "-ex",
                "break abort",
                "-ex",
                "run",
                "-ex",
                "thread apply all bt",
                "-ex",
                "info sharedlibrary",
                "--args",
                binary,
                "-unsigned",
                "-bail",
                "-c",
                sql,
            ],
            results / "gdb.log",
        )
    else:
        print("Rtools has no GDB installed, no stack trace collected.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
