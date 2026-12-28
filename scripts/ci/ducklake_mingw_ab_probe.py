#!/usr/bin/env python3
"""Compare direct CLI and test-runner execution using the original MinGW artifacts.

Replay the same statements without changing their query plans. Expected rwlock
assertions are diagnostic outcomes, other failures make the probe fail. Passing
runs do not establish that an intermittent race is absent.
"""

import csv
import hashlib
import json
import os
import re
import subprocess
import sys
import tarfile
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

EXPECTED_REVISION = "7bf2ad9c65b3a9075f3baa92df9ddee98c4c6035"
SQL_THREADS = 16
RWLOCK = "rwlock-assertion"
PASSED = "passed"
ERROR = "unexpected-error"
TIMEOUT = "timeout"
MARKER = "DUCKLAKE_AB_STEP "
COMPLETE = "DUCKLAKE_AB_COMPLETE"


@dataclass
class Step:
    kind: str
    sql: str
    expected: list = field(default_factory=list)
    query_type: str = ""


@dataclass
class Fixture:
    steps: list = field(default_factory=list)
    requires: list = field(default_factory=list)
    test_env: list = field(default_factory=list)


def parse_fixture(text):
    """Accept only the directives used by the saved filter_stress fixture."""
    lines = text.splitlines()
    fixture = Fixture()
    i = 0
    while i < len(lines):
        line = lines[i].strip()
        i += 1
        if not line or line.startswith("#") or line == "mode debug":
            continue
        if line in ("require ducklake", "require parquet"):
            fixture.requires.append(line.split()[1])
            continue
        if line.startswith("test-env "):
            _, name, value = line.split(None, 2)
            fixture.test_env.append((name, value))
            continue
        if line not in ("statement ok", "query I", "query II"):
            raise ValueError(f"Unexpected fixture directive at line {i}: {line}")
        query = line.startswith("query ")
        sql = []
        while i < len(lines) and lines[i].strip() and lines[i].strip() != "----":
            sql.append(lines[i])
            i += 1
        if not sql:
            raise ValueError(f"Empty SQL at line {i}")
        expected = []
        if query:
            if i == len(lines) or lines[i].strip() != "----":
                raise ValueError(f"Missing query separator at line {i}")
            i += 1
            while i < len(lines) and lines[i].strip():
                expected.append(lines[i])
                i += 1
            if not expected:
                raise ValueError(f"Missing query expectation at line {i}")
        fixture.steps.append(
            Step("query" if query else "statement", "\n".join(sql), expected, line[6:] if query else "")
        )
    return fixture


def expand(text, substitutions):
    return re.sub(r"\{([A-Za-z_][A-Za-z0-9_]*)\}", lambda match: substitutions[match[1]], text)


def concrete_steps(fixture, directory):
    substitutions = {"TEST_DIR": directory.as_posix(), "UUID": str(uuid.uuid4())}
    for name, value in fixture.test_env:
        substitutions[name] = expand(value, substitutions)
    return [Step(s.kind, expand(s.sql, substitutions), s.expected, s.query_type) for s in fixture.steps]


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def preamble(ducklake, context_path, direct):
    # Both saved hosts contain Parquet. A separate Parquet DLL would change the
    # module topology, and an explicit path can conflict with the linked copy.
    statements = [
        "SET autoinstall_known_extensions=false",
        "SET autoload_known_extensions=false",
        f"SET threads={SQL_THREADS}",
        "SELECT CASE WHEN count(*)=0 THEN true ELSE error('DuckLake already loaded') END "
        "FROM duckdb_extensions() WHERE extension_name='ducklake' AND loaded",
        "LOAD parquet",
        f"LOAD {literal(ducklake.as_posix())}",
        f"SELECT CASE WHEN current_setting('threads')={SQL_THREADS} THEN true "
        "ELSE error('Unexpected query thread count') END",
        "SELECT CASE WHEN count(*) FILTER (WHERE extension_name='ducklake' AND loaded "
        "AND install_mode='NOT_INSTALLED')=1 "
        "AND count(*) FILTER (WHERE extension_name='parquet' AND loaded "
        "AND install_mode='STATICALLY_LINKED')=1 THEN true "
        "ELSE error('Unexpected extension topology') END FROM duckdb_extensions()",
    ]
    if direct:
        statements.append(
            "SELECT CASE WHEN count(*)=0 THEN true ELSE error('Test extension loaded in direct arm') END "
            "FROM duckdb_extensions() WHERE extension_name='test' AND loaded"
        )
    # install_path can be empty for direct, non-installed LOADs. Record it, but
    # establish provenance through the explicit LOAD above and the debugger.
    statements.append(
        "COPY (SELECT current_setting('threads') AS threads, extension_name, loaded, install_mode, install_path "
        "FROM duckdb_extensions() WHERE extension_name IN ('ducklake','parquet','test') ORDER BY extension_name) "
        f"TO {literal(context_path.as_posix())} (FORMAT CSV, HEADER)"
    )
    return statements


def build_direct_sql(steps, setup):
    output = [".mode json"]
    output.extend(sql + "\n;" for sql in setup)
    for index, step in enumerate(steps):
        output.extend([f".print {MARKER}{index}", step.sql + "\n;"])
    output.append(f".print {COMPLETE}")
    return "\n".join(output) + "\n"


def build_slt(steps, setup):
    output = []
    for sql in setup:
        output.extend(["statement ok", sql, ""])
    for step in steps:
        output.extend(["query " + step.query_type if step.kind == "query" else "statement ok", step.sql])
        if step.kind == "query":
            output.extend(["----", *step.expected])
        output.append("")
    return "\n".join(output) + "\n"


def is_rwlock_assertion(output):
    return "Assertion failed" in output and all(s in output for s in ("rwlock.c", "LIFE_RWLOCK", "busy > 0"))


def result_text(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


def validate_direct(output, steps):
    """Validate CLI results without wrapping or rewriting the SQL queries."""
    sections = {}
    current = None
    complete = False
    for line in output.splitlines():
        if line.startswith(MARKER):
            current = int(line[len(MARKER) :])
            if current in sections:
                raise ValueError(f"Duplicate output marker {current}")
            sections[current] = []
        elif line == COMPLETE:
            complete = True
            current = None
        elif current is not None:
            sections[current].append(line)
    if not complete or set(sections) != set(range(len(steps))):
        raise ValueError("Incomplete direct replay")
    for index, step in enumerate(steps):
        if step.kind != "query":
            continue
        text = "\n".join(sections[index])
        expected = [line.split("\t") for line in step.expected]
        if re.match(r"EXPLAIN\s+ANALYZE\b", step.sql.lstrip(), flags=re.IGNORECASE):
            # The shell prints only the plan value, even in JSON mode.
            if len(expected) != 1 or len(expected[0]) != 2 or expected[0][0] != "analyzed_plan":
                raise ValueError(f"Step {index}: unsupported EXPLAIN expectation")
            expected = [expected[0][1:]]
            actual = [[text]]
        else:
            try:
                rows = json.loads(text)
            except json.JSONDecodeError as error:
                raise ValueError(f"Step {index}: expected a JSON result, {error}") from error
            actual = [[result_text(value) for value in row.values()] for row in rows]
        if len(actual) != len(expected):
            raise ValueError(f"Step {index}: row count mismatch")
        for got, want in zip(actual, expected):
            if len(got) != len(want):
                raise ValueError(f"Step {index}: column count mismatch")
            for value, expectation in zip(got, want):
                if expectation.startswith("<REGEX>:"):
                    matches = re.fullmatch(expectation[8:], value, flags=re.DOTALL) is not None
                else:
                    matches = value == expectation
                if not matches:
                    raise ValueError(f"Step {index}: expected {expectation!r}, got {value!r}")


def classify(code, output, steps=None, test_name=None):
    if is_rwlock_assertion(output):
        return RWLOCK
    if code == 124:
        return TIMEOUT
    if code != 0:
        return ERROR
    if steps is not None:
        try:
            validate_direct(output, steps)
        except (ValueError, TypeError, KeyError, AttributeError) as error:
            print(f"Direct validation failed: {error}", flush=True)
            return ERROR
        return PASSED
    # Require the final event, not an earlier success followed by cleanup failure.
    for line in reversed(output.splitlines()):
        if not line.startswith("[TEST_EVENT] "):
            continue
        event = json.loads(line[len("[TEST_EVENT] ") :])
        if event.get("event") == "end" and event.get("name", "").replace("\\", "/").endswith("/" + test_name):
            return (
                PASSED
                if event.get("status") == "ok" and event.get("passes", 0) > 0 and not event.get("fails")
                else ERROR
            )
    return ERROR


def run(command, log, timeout=120):
    print(f"Running {log.name}", flush=True)
    with log.open("w", encoding="utf8") as handle:
        with subprocess.Popen(
            [str(c) for c in command], stdin=subprocess.DEVNULL, stdout=handle, stderr=subprocess.STDOUT
        ) as process:
            try:
                code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                if os.name == "nt":
                    subprocess.run(
                        ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                        stdout=handle,
                        stderr=subprocess.STDOUT,
                        check=False,
                    )
                process.kill()
                process.wait()
                code = 124
    return code, log.read_text(encoding="utf8", errors="replace")


def find_one(directory, name):
    matches = sorted(directory.rglob(name))
    if len(matches) != 1:
        raise ValueError(f"Expected one {name} under {directory}, found {matches}")
    return matches[0].resolve()


def stage_test_archive(download, destination):
    if not list(download.rglob("duckdb.exe")):
        archive = find_one(download, "*.tar.gz")
        destination.mkdir(parents=True, exist_ok=True)
        with tarfile.open(archive, "r:gz") as source:
            source.extractall(destination, filter="data")
        download = destination
    return find_one(download, "duckdb.exe"), find_one(download, "test.duckdb_extension")


def file_hash(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def cli_command(binary, script):
    return [
        binary,
        "-no-agent",
        "-unsigned",
        "-bail",
        "-batch",
        "-init",
        os.devnull,
        "-c",
        f'.read "{script.as_posix()}"',
    ]


def prepare_arm(root, results, arm, label, fixture, binary, test_extension, ducklake):
    directory = root / "work" / f"{arm}-{label}-{uuid.uuid4()}"
    directory.mkdir(parents=True)
    steps = concrete_steps(fixture, directory)
    context = results / f"{arm}-{label}-context.csv"
    setup = preamble(ducklake, context, arm == "direct")
    script = results / f"{arm}-{label}.sql"
    slt = None
    if arm == "direct":
        script.write_text(build_direct_sql(steps, setup), encoding="utf8")
    else:
        slt = results / f"{arm}-{label}.test"
        slt.write_text(build_slt(steps, setup), encoding="utf8")
        script.write_text(
            f"LOAD {literal(test_extension.as_posix())};\n"
            "SELECT * FROM run_tests("
            f"[{literal('sql:' + slt.as_posix())}], test_roots=[{literal(results.as_posix())}], "
            "test_flags=['--autoloading','available','--skip-compiled','--emit-test-events']);\n",
            encoding="utf8",
        )
    return cli_command(binary, script), steps, slt, context


def read_context(path):
    if not path.is_file():
        return []
    with path.open(newline="", encoding="utf8") as handle:
        rows = list(csv.DictReader(handle))
    if not rows or any(int(row["threads"]) != SQL_THREADS for row in rows):
        raise ValueError(f"Invalid query context in {path}")
    return rows


def debug_arm(gdb, helper, root, results, arm, fixture, binary, test_extension, ducklake, attempts):
    captures = []
    for mode in ("sample", "failure"):
        for attempt in range(1, (1 if mode == "sample" else attempts) + 1):
            label = f"gdb-{mode}-{attempt}"
            command, _, _, _ = prepare_arm(root, results, arm, label, fixture, binary, test_extension, ducklake)
            commands = results / f"{arm}-{label}.gdb"
            commands.write_text(
                "set pagination off\nset confirm off\nset print thread-events off\n"
                "set breakpoint pending on\nset debuginfod enabled off\n"
                f"python\nPROBE_SAMPLE = {mode == 'sample'}\n"
                f"exec(compile(open({str(helper)!r}, encoding='utf8').read(), {str(helper)!r}, 'exec'))\nend\n"
                "run\npython\nreport_stop()\nend\nquit\n",
                encoding="utf8",
            )
            log = results / f"{arm}-{label}.log"
            code, output = run([gdb, "-q", "-nx", "--batch", "-x", commands, "--args", *command], log, timeout=90)
            capture = {
                "mode": mode,
                "exit_code": code,
                "log": log.name,
                "target_assertion": is_rwlock_assertion(output),
                "cross_runtime_sample": "PROBE_CROSS_RUNTIME " in output,
                "lock_frame": "PROBE_LOCK_FRAME " in output,
            }
            captures.append(capture)
            print(json.dumps(capture), flush=True)
            if mode == "failure" and capture["target_assertion"] and capture["lock_frame"]:
                break
    return captures


def main():
    root = Path.cwd().resolve()
    results = root / "probe-results"
    results.mkdir(exist_ok=True)
    test_download = Path(os.environ.get("PROBE_TEST_DOWNLOAD", root / "download-test"))
    old_probe = Path(os.environ.get("PROBE_PROBE_DOWNLOAD", root / "download-probe"))
    binary, test_extension = stage_test_archive(test_download, root / "staging")
    ducklake = find_one(old_probe, "ducklake.duckdb_extension")
    fixture_path = find_one(old_probe, "filter_stress.test")
    inputs = [binary, test_extension, ducklake, fixture_path]
    summary = {
        "source_runs": {"core": os.environ.get("PROBE_CORE_RUN_ID"), "ducklake": os.environ.get("PROBE_PROBE_RUN_ID")},
        "expected_revision": EXPECTED_REVISION,
        "cpu_count": os.cpu_count(),
        "sql_threads": SQL_THREADS,
        "inputs": {p.name: {"path": str(p), "sha256": file_hash(p)} for p in inputs},
        "outcomes": {"direct": [], "runner": []},
    }
    try:
        code, version = run([binary, "-version"], results / "version.log")
        summary["version"] = version.strip()
        if code or EXPECTED_REVISION[:10] not in version:
            raise ValueError(f"Unexpected executable version: {version}")
        fixture = parse_fixture(fixture_path.read_text(encoding="utf8"))
        if fixture.requires != ["ducklake", "parquet"] or not fixture.steps:
            raise ValueError("Unexpected original fixture")
        attempts = int(os.environ.get("PROBE_ATTEMPTS", "24"))
        if not 1 <= attempts <= 100:
            raise ValueError("PROBE_ATTEMPTS must be between 1 and 100 per arm")
        stopped = set()
        deadline = time.monotonic() + 240
        budget_reached = False
        for attempt in range(1, attempts + 1):
            for arm in ("direct", "runner"):
                if arm in stopped:
                    continue
                # Reserve a complete process timeout and leave time for diagnostics.
                if time.monotonic() + 120 > deadline:
                    budget_reached = True
                    break
                command, steps, slt, context = prepare_arm(
                    root, results, arm, str(attempt), fixture, binary, test_extension, ducklake
                )
                log = results / f"{arm}-{attempt}.log"
                code, output = run(command, log)
                outcome = classify(
                    code, output, steps=steps if arm == "direct" else None, test_name=slt.name if slt else None
                )
                context_rows = read_context(context)
                if outcome in (PASSED, RWLOCK) and not context_rows:
                    outcome = ERROR
                record = {
                    "attempt": attempt,
                    "outcome": outcome,
                    "exit_code": code,
                    "log": log.name,
                    "context": context_rows,
                }
                summary["outcomes"][arm].append(record)
                print(json.dumps({"arm": arm, **record}), flush=True)
                if outcome != PASSED:
                    stopped.add(arm)
            if len(stopped) == 2 or budget_reached:
                break
        summary["stress_budget_reached"] = budget_reached
        gdb = os.environ.get("PROBE_GDB")
        if gdb:
            run([gdb, "--version"], results / "gdb-version.log")
            helper = Path(__file__).with_name("ducklake_mingw_ab_gdb.py").resolve()
            summary["gdb"] = {}
            gdb_attempts = int(os.environ.get("PROBE_GDB_ATTEMPTS", "3"))
            if not 1 <= gdb_attempts <= 3:
                raise ValueError("PROBE_GDB_ATTEMPTS must be between 1 and 3")
            for arm, outcomes in summary["outcomes"].items():
                if outcomes and all(r["outcome"] in (PASSED, RWLOCK) for r in outcomes):
                    summary["gdb"][arm] = debug_arm(
                        gdb, helper, root, results, arm, fixture, binary, test_extension, ducklake, gdb_attempts
                    )
        return int(
            any(
                not arm or any(r["outcome"] not in (PASSED, RWLOCK) for r in arm)
                for arm in summary["outcomes"].values()
            )
        )
    except Exception as error:
        summary["error"] = str(error)
        raise
    finally:
        (results / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf8")
        print("AB_SUMMARY " + json.dumps(summary), flush=True)


if __name__ == "__main__":
    sys.exit(main())
