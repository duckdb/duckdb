# fmt: off

import pytest
import subprocess
import sys
import os
from typing import List
from conftest import ShellTest

def test_logging(shell):
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging('QueryLog', sink='stdout')")
        .statement('SELECT 1 as a')
    )
    result = test.run()

    newline = "\r\n" if os.name == "nt" else "\n"
    result.check_stdout(f"QueryLog\tINFO\tSELECT 1 as a;{newline}┌───────┐")


def test_logging_custom_delim(shell):
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging('QueryLog', sink='stdout', sink_config={'delim':','})")
        .statement('SELECT 1 as a')
    )
    result = test.run()
    newline = "\r\n" if os.name == "nt" else "\n"
    result.check_stdout(f"QueryLog,INFO,SELECT 1 as a;{newline}┌───────┐")

def test_logging_shell_pretty(shell):
    # INFO/TRACE logs render as a compact single line "LEVEL:type   <elapsed>  <message>" via
    # the shell log sink. '.highlight off' makes the output deterministic (no ANSI). The elapsed
    # value is measured from CLI launch, so assert on the prefix + message, not the timing.
    test = (
        ShellTest(shell)
        .statement(".highlight off")
        .statement("CALL enable_logging('QueryLog')")
        .statement('SELECT 1 as a')
    )
    result = test.run()
    lines = result.stdout.splitlines()
    assert any(ln.startswith("INFO:QueryLog") and ln.endswith("SELECT 1 as a;") for ln in lines)


def test_logging_shell_pretty_multiline(shell):
    # A multi-line statement must be sanitized onto a single log line - no prefix-less
    # continuation lines. Regression test for the multi-line message handling.
    test = (
        ShellTest(shell)
        .statement(".highlight off")
        .statement("CALL enable_logging('QueryLog')")
        .statement("SELECT\n  1,\n  2")
    )
    result = test.run()
    lines = result.stdout.splitlines()
    assert any(ln.startswith("INFO:QueryLog") and ln.endswith("SELECT 1, 2;") for ln in lines)


def test_logging_warning_dedup(shell):
    # Repeated identical WARNINGs are de-duplicated: printed only once.
    test = (
        ShellTest(shell)
        .statement(".highlight off")
        .statement("SELECT write_log('dup', level := 'WARNING')")
        .statement("SELECT write_log('dup', level := 'WARNING')")
    )
    result = test.run()
    # The message 'dup' appears on its own line only once (result-box headers also echo the SQL,
    # so filter to standalone lines).
    lines = [ln.strip() for ln in result.stdout.splitlines()]
    assert lines.count("dup") == 1


def test_logging_error_no_dedup(shell):
    # Repeated identical ERRORs are NOT de-duplicated: every occurrence is printed.
    test = (
        ShellTest(shell)
        .statement(".highlight off")
        .statement("SELECT write_log('dup', level := 'ERROR')")
        .statement("SELECT write_log('dup', level := 'ERROR')")
    )
    result = test.run()
    lines = [ln.strip() for ln in result.stdout.splitlines()]
    assert lines.count("dup") == 2


# By default stdoutlogging has buffer size of 1, but we can increase it if we want. We use `only_flush_on_full_buffer` to ensure we can test this
def test_logging_buffering(shell):
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging('QueryLog', sink='stdout', sink_buffer_size=1000, sink_config={'only_flush_on_full_buffer': true})")
        .statement('SELECT 1 as a')
        .statement('SELECT 2 as b')
    )
    result = test.run()
    # no log entry is printed, the hint of the warning about the CLI's sink names the log type
    result.check_not_exist("QueryLog\tINFO")


def test_logs_are_queryable_in_a_memory_sink_in_the_cli(shell):
    # the CLI's default log sink prints the warnings, a memory sink of its own keeps them queryable
    test = (
        ShellTest(shell)
        .statement("CALL enable_log_sink('my_logs', type := 'memory')")
        .statement("SELECT write_log('cli warning', level := 'WARNING')")
        .statement("SELECT 'stored-' || count(*) AS stored FROM duckdb_logs('my_logs') WHERE message = 'cli warning'")
    )
    result = test.run()
    result.check_stdout("stored-1")


def test_default_sink_cannot_be_read_in_the_cli(shell):
    test = ShellTest(shell).statement("FROM duckdb_logs")
    result = test.run()
    result.check_stderr("Log sink 'default' is a 'shell_log_sink' log sink, which cannot be read")
    result.check_stderr("CALL enable_log_sink('my_logs', type := 'memory')")


def test_logging_storage_shows_the_old_shell_name(shell):
    # the deprecated setting shows the name the CLI's sink had in 2.0.0
    test = ShellTest(shell).statement("SELECT 'storage-' || current_setting('logging_storage') AS storage")
    result = test.run()
    result.check_stdout("storage-shell_log_storage")


def test_stdout_sink_in_the_cli_warns_about_printing_twice(shell):
    # a stdout sink next to the CLI's default log sink prints the log entries twice
    test = ShellTest(shell).statement("CALL enable_log_sink('stdout')")
    result = test.run()
    result.check_stdout("both print the log entries to the console")
    result.check_stdout("To print them once, run CALL disable_logging().")

    # a stdout default log sink replaces the CLI's sink, and prints the warnings to the console instead
    test = ShellTest(shell).statement("CALL enable_logging(sink='stdout')")
    result = test.run()
    result.check_not_exist("both print the log entries to the console")
    result.check_not_exist("The logging settings have been changed")

    # unless it leaves them out: the hint keeps the CLI's sink, and logs the errors to a stdout sink of its own
    test = ShellTest(shell).statement("CALL enable_logging(sink='stdout', level := 'error')")
    result = test.run()
    result.check_stdout("The logging settings have been changed")
    result.check_stdout("CALL enable_log_sink('my_logs', type := 'stdout', level := 'error')")

    # the CLI's sink next to a stdout default log sink prints the warnings twice
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging(sink='stdout')")
        .statement("CALL enable_log_sink('shell_log_sink', level := 'warning')")
    )
    result = test.run()
    result.check_stdout("The 'shell_log_sink' log sink and the default log sink, which is 'stdout', both print some of the log entries to the console")

    # two stdout sinks print the log entries twice as well
    test = (
        ShellTest(shell)
        .statement("CALL disable_logging()")
        .statement("CALL enable_log_sink('stdout')")
        .statement("CALL enable_log_sink('console', type := 'stdout')")
    )
    result = test.run()
    result.check_stdout("The 'console' log sink and the 'stdout' log sink both print the log entries to the console")
    result.check_stdout("To print them once, run CALL disable_log_sink('stdout').")

    # a call that fails does not warn
    test = ShellTest(shell).statement("CALL enable_log_sink('stdout', config := {path: 'x'})")
    result = test.run()
    result.check_stderr("has no option 'path'")
    assert "log entries to the console" not in result.stdout

    # nor when the sink itself refuses the config
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging(type := 'stdout')")
        .statement("CALL enable_log_sink('shell_log_sink', config := {a: 1})")
    )
    result = test.run()
    result.check_stderr("Log sink 'shell_log_sink' has no config options")
    assert "log entries to the console" not in result.stdout

    # the CLI's sink that moves from its own name to the default log sink is one sink, it does not print twice
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging(type := 'memory')")
        .statement("CALL enable_log_sink('shell_log_sink', level := 'warning')")
        .statement("CALL enable_logging(type := 'shell_log_sink', level := 'warning')")
    )
    result = test.run()
    result.check_not_exist("log entries to the console")

    # a shell sink of its own next to a stdout default log sink prints them twice as well
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging(sink='memory')")
        .statement("CALL enable_log_sink('shell_log_sink', level := 'warning')")
        .statement("CALL enable_logging(sink='stdout')")
    )
    result = test.run()
    result.check_stdout("To print them once, run CALL disable_log_sink('shell_log_sink').")

    # without the CLI's sink, stdout is the only sink that prints
    test = (
        ShellTest(shell)
        .statement("CALL disable_logging()")
        .statement("CALL enable_log_sink('stdout')")
    )
    result = test.run()
    result.check_not_exist("both print the log entries to the console")

    # the queries are not the warnings that the CLI's sink prints
    test = ShellTest(shell).statement("CALL enable_log_sink('stdout', log_types := ['QueryLog'])")
    result = test.run()
    result.check_not_exist("log entries to the console")

    # until the stdout sink takes every log type
    test = (
        ShellTest(shell)
        .statement("CALL enable_log_sink('stdout', log_types := ['QueryLog'])")
        .statement("CALL enable_log_sink('stdout', log_types := [])")
    )
    result = test.run()
    result.check_stdout("both print the log entries to the console")

    # a stdout sink for the errors prints them twice, but not the warnings, which the CLI's sink still has to print
    test = ShellTest(shell).statement("CALL enable_log_sink('stdout', level := 'error')")
    result = test.run()
    result.check_stdout("both print some of the log entries to the console")
    result.check_stdout("To print them once, give the 'stdout' log sink log types that the default log sink does not print.")


def test_failing_calls_do_not_warn(shell):
    # the file sink refuses a csv path with normalize, before the warning about the CLI's sink
    test = ShellTest(shell).statement("CALL enable_logging(type := 'file', config := {path: 'bad.csv', normalize: true})")
    result = test.run()
    result.check_stderr("Can not set path to 'bad.csv' while normalize is true")
    assert "The logging settings have been changed" not in result.stdout

    # a type that is not registered is refused before the warning about the deprecated setting
    test = ShellTest(shell).statement("SET logging_storage = 'does_not_exist'")
    result = test.run()
    result.check_stderr("Log sink 'does_not_exist' is not yet registered")
    assert "deprecated" not in result.stdout


def test_log_types_of_the_default_sink_in_the_cli(shell):
    # the CLI's level is not a level the user gave: the log types decide it, and the warning says the CLI loses warnings
    test = (
        ShellTest(shell)
        .statement("CALL enable_log_sink('default', log_types := ['QueryLog'])")
        .statement("SELECT 'level-' || level AS level FROM duckdb_log_sinks() WHERE name = 'default'")
    )
    result = test.run()
    result.check_stdout("The logging settings have been changed")
    result.check_stdout("level-INFO")

    # without log types the CLI's sink keeps its own level, which prints the warnings only
    test = (
        ShellTest(shell)
        .statement("CALL enable_log_sink('default', log_types := [])")
        .statement("SELECT 'level-' || level AS level FROM duckdb_log_sinks() WHERE name = 'default'")
    )
    result = test.run()
    result.check_stdout("level-WARNING")
    assert "QueryLog" not in result.stdout
    assert "The logging settings have been changed" not in result.stdout


    # the warnings are logged under the default log type, a sink for it keeps printing them
    test = (
        ShellTest(shell)
        .statement("SET warnings_as_errors = true")
        .statement("CALL enable_log_sink('default', log_types := [''])")
        .statement("SELECT 'level-' || level AS level FROM duckdb_log_sinks() WHERE name = 'default'")
    )
    result = test.run()
    result.check_stdout("level-INFO")
    assert "lose warnings" not in result.stderr

def test_levels_of_the_default_sink_in_the_cli_are_the_ones_of_2_0_0(shell):
    # enable_logging goes back to the default level, which prints the log entries at INFO as well
    test = (
        ShellTest(shell)
        .statement(".highlight off")
        .statement("CALL enable_logging()")
        .statement("SELECT 'level-' || current_setting('logging_level') AS level")
        .statement("SELECT write_log('visible at info') IS NULL AS logged")
    )
    result = test.run()
    result.check_stdout("level-INFO")
    lines = [ln.strip() for ln in result.stdout.splitlines()]
    assert any(ln.startswith("INFO:") and ln.endswith("visible at info") for ln in lines)

    # and so does its empty list of log types
    test = (
        ShellTest(shell)
        .statement("CALL enable_logging([])")
        .statement("SELECT 'level-' || current_setting('logging_level') AS level")
    )
    result = test.run()
    result.check_stdout("level-INFO")

    # a reset level is the default level
    test = (
        ShellTest(shell)
        .statement("SET logging_level = 'error'")
        .statement("RESET logging_level")
        .statement("SELECT 'level-' || current_setting('logging_level') AS level")
    )
    result = test.run()
    result.check_stdout("level-INFO")

    # another type of default log sink keeps the level of the CLI's sink
    test = (
        ShellTest(shell)
        .statement("SET logging_storage = 'memory'")
        .statement("SELECT 'level-' || current_setting('logging_level') AS level")
    )
    result = test.run()
    result.check_stdout("level-WARNING")

    # so a stdout default log sink does not print the queries that a stdout sink of its own prints
    test = (
        ShellTest(shell)
        .statement("CALL enable_log_sink('stdout', log_types := ['QueryLog'])")
        .statement("SET logging_storage = 'stdout'")
        .statement("SELECT 1 AS one")
    )
    result = test.run()
    assert result.stdout.count("SELECT 1 AS one;") == 1
    assert "both print" not in result.stdout

# fmt: on


def test_reopening_a_file_sink_checks_access_to_its_directory(shell, tmp_path):
    # the file is allowed and its directory '.' is not: the delimiter, which opens the file again, is refused
    sql = "\n".join(
        [
            ".bail off",
            "CALL enable_log_sink('audit', type := 'file', log_types := [''], config := {path: './audit.csv'});",
            "SELECT write_log('before');",
            "SET allowed_paths = ['audit.csv'];",
            "SET enable_external_access = false;",
            "CALL enable_log_sink('audit', config := {delim: ','});",
            "SELECT 'still running';",
            "CALL disable_log_sink('audit');",
            "SELECT 'disabled';",
        ]
    )
    res = subprocess.run(
        [os.path.abspath(shell), "-no-init", "-batch"],
        input=sql.encode(),
        cwd=tmp_path,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    stdout, stderr = res.stdout.decode(), res.stderr.decode()
    assert stderr.count("Cannot access directory") == 1, stderr
    assert "still running" in stdout and "disabled" in stdout, stdout + stderr
