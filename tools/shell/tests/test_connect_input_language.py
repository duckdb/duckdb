# fmt: off
# Line handling while CONNECT-ed to a catalog whose grammar takes input whole (natural text):
# Enter submits the line, quotes and ';' are ordinary characters, '#' is text, '..' escapes a
# leading '.', and SQL formatting is off. The agent_demo test extension provides such a catalog.

import os

import pytest
from conftest import ShellTest


def agent_extension(shell_binary):
    build_dir = os.path.dirname(shell_binary)
    path = os.path.join(build_dir, "test", "extension", "agent_demo.duckdb_extension")
    if not os.path.exists(path):
        pytest.skip("agent_demo extension is not built")
    return path


def agent_shell(shell):
    test = ShellTest(shell).add_argument("-unsigned")
    test.statement(".highlight off")
    test.statement(f"LOAD '{agent_extension(shell)}'")
    return test


CONNECT = "CONNECT 'agent:demo';"


def test_enter_submits_line_whole(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\nstatus\n")
    result.check_stdout("agent received: status")


def test_each_line_is_its_own_message(shell):
    # two plain lines are two separate messages; without per-line submission the EOF flush
    # would join them into one
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\nhello\nworld\n")
    result.check_stdout("agent received: hello")
    result.check_stdout("agent received: world")
    assert result.stdout.count("agent received:") == 2


def test_quotes_are_characters(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\nwhat's the time?\n")
    result.check_stdout("agent received: what's the time?")


def test_semicolon_is_not_a_boundary(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\none; two\n")
    result.check_stdout("agent received: one; two")


def test_hash_is_text(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\n#hashtag\n")
    result.check_stdout("agent received: #hashtag")


def test_bang_is_text(shell):
    # a line starting with '!' is routed to the agent instead of running in the system shell
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\n!echo ran locally\n")
    result.check_stdout("agent received: !echo ran locally")
    assert "\nran locally" not in result.stdout


def test_bang_runs_system_command_after_disconnect(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\nDISCONNECT\n!echo ran locally\n")
    result.check_stdout("ran locally")
    assert "agent received" not in result.stdout


def test_sql_comment_line_is_text(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\n-- not a comment\n")
    result.check_stdout("agent received: -- not a comment")


def test_dot_dot_escapes_leading_dot(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\n..hidden file\n")
    result.check_stdout("agent received: .hidden file")


def test_dot_command_still_runs(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\n.print meta command ran\nstatus\n")
    result.check_stdout("meta command ran")
    result.check_stdout("agent received: status")


def test_leading_whitespace_is_preserved(shell):
    # an indented message keeps its indentation end to end
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\n    indented line\n")
    result.check_stdout("agent received:     indented line")


def test_blank_line_is_not_sent(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\n\n\nstatus\n")
    result.check_stdout("agent received: status")
    assert "agent received: \n" not in result.stdout


def test_disconnect_prefixed_message_is_text(shell):
    # only a bare DISCONNECT disconnects: with trailing words the line is routed like any other
    test = agent_shell(shell)
    result = test.run_raw(
        test.get_statements() + f"\n{CONNECT}\ndisconnect the printer\nDISCONNECT\nSELECT 'local' || 'sql';\n"
    )
    result.check_stdout("agent received: disconnect the printer")
    result.check_stdout("localsql")


def test_disconnect_restores_sql_rules(shell):
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + f"\n{CONNECT}\nDISCONNECT\nSELECT 'local' || 'sql';\n")
    result.check_stdout("localsql")


def test_default_rules_before_connect(shell):
    # without CONNECT, a line without ';' is not submitted on its own
    test = agent_shell(shell)
    result = test.run_raw(test.get_statements() + "\nSELECT 41\n+1;\n")
    result.check_stdout("42")
