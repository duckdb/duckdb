#!/usr/bin/env python3
"""Exercise DuckLake dynamic filters across matching MinGW core and extension builds."""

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
    record(["git", "-C", str(root / "duckdb"), "rev-parse", "HEAD"], results / "core-revision.log")
    record([binary, "-c", "SELECT current_setting('threads');"], results / "threads.log")
    check_extensions = (
        f"LOAD {sql_string(extension.as_posix())}; "
        f"LOAD {sql_string(ducklake.as_posix())}; "
        "SELECT extension_name, loaded, install_mode, install_path FROM duckdb_extensions() "
        "WHERE extension_name IN ('test', 'ducklake'); "
        "SELECT CASE WHEN count(*) = 2 AND bool_and(loaded AND install_mode IS DISTINCT FROM 'STATICALLY_LINKED') "
        "THEN true ELSE error('Probe requires dynamically loaded test and DuckLake extensions') END "
        "FROM duckdb_extensions() WHERE extension_name IN ('test', 'ducklake');"
    )
    if record([binary, "-unsigned", "-bail", "-c", check_extensions], results / "extension-loading.log") != 0:
        raise RuntimeError("Dynamic extension loading check failed")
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
    attempts = int(os.environ.get("PROBE_ATTEMPTS", "100"))
    if attempts < 1:
        raise ValueError("PROBE_ATTEMPTS must be positive")
    failed = False
    for attempt in range(1, attempts + 1):
        if record(command, results / f"stress-{attempt}.log") != 0:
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
        core_command = command.copy()
        core_command[core_command.index("--test-root") + 1] = str(root / "duckdb/test/sql/topn")
        core_command[core_command.index("--working-directory") + 1] = str(root / "duckdb")
        core_command[core_command.index("--workers") + 1] = "75%"
        core_command[core_command.index("--batch-size") + 1] = "10"
        core_command[core_command.index("--batch-timeout") + 1] = "300"
        core_command.remove("--fail-require-skip")
        core_command[-1] = "sql:*topn/*.test"
        if record(core_command, results / "core-topn.log", timeout=900) != 0:
            return 1
        print(f"Passed {attempts} isolated runs, the concurrent stats suite and the core Top-N tests.")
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

    test.write_text(original, encoding="utf8")
    debugger = Path(os.environ["PROBE_GDB"])
    if not debugger.is_file():
        raise FileNotFoundError(debugger)
    record([debugger, "--version"], results / "gdb-version.log")

    # winpthreads assertions exit directly. Windows x64 passes the exit status in ECX.
    commands = results / "capture.gdb"
    commands.write_text(
        """set pagination off
set confirm off
set print thread-events off
set breakpoint pending on
set debuginfod enabled off
break exit
condition $bpnum $ecx != 0
break abort
run
python
if gdb.selected_inferior().threads():
    print("PROBE_STOPPED")
    gdb.execute("bt 40")
    gdb.execute("thread apply all bt 20")
    gdb.execute("info registers")
    gdb.execute("info sharedlibrary")
    stopped_frame = gdb.selected_frame()
    frame = gdb.newest_frame()
    while frame and frame.name() != "rwl_unref":
        frame = frame.older()
    if frame:
        frame.select()
        for expression in ("rwl", "*rwl", "*(rwlock_t *)*rwl", "&rwl_global", "&cond_locked"):
            try:
                print("PROBE_LOCK_STATE", expression, "=", gdb.parse_and_eval(expression))
            except gdb.error as error:
                print("PROBE_LOCK_STATE unavailable:", expression, error)
        if frame.older():
            frame.older().select()
            gdb.execute("info symbol $pc")
            gdb.execute("x/8i $pc")
    stopped_frame.select()
    for name in ("rwl_global", "cond_locked"):
        for symbol in gdb.lookup_static_symbols(name):
            try:
                print("PROBE_RUNTIME_GLOBAL", symbol.symtab.objfile.filename, symbol.symtab.filename,
                      name, "address=", symbol.value().address, "value=", symbol.value())
            except gdb.error as error:
                print("PROBE_RUNTIME_GLOBAL unavailable:", name, error)
else:
    print("PROBE_EXITED")
end
quit
""",
        encoding="utf8",
    )
    for attempt in range(1, 21):
        log = results / f"gdb-{attempt}.log"
        code = record(
            [debugger, "--batch", "-x", str(commands), "--args", binary, "-unsigned", "-bail", "-c", sql],
            log,
            timeout=120,
        )
        output = log.read_text(encoding="utf8", errors="replace")
        if "PROBE_STOPPED" in output:
            print("GDB captured a stopped process, inspect the stack and stderr to identify the failure.")
            return 1
        if code != 0 or "PROBE_EXITED" not in output:
            raise RuntimeError(f"GDB did not complete normally, see {log}")
    print("No failing stack captured in twenty debugger runs.")
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
