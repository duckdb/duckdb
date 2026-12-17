# fmt: off

import pytest
import subprocess
import sys
import os
from typing import List
from conftest import ShellTest

# the .history dot command prints the command history
def test_history_command(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT 42 AS a")
        .statement("SELECT 'hello' AS b")
        .statement(".history")
    )
    result = test.run()
    result.check_stdout("SELECT 42 AS a")
    result.check_stdout("SELECT 'hello' AS b")

# .history N only shows the last N entries (the .history command itself counts as an entry)
def test_history_command_limit(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT 111")
        .statement("SELECT 222")
        .statement("SELECT 333")
        .statement(".history 2")
    )
    result = test.run()
    # the last two entries are "SELECT 333" and ".history 2" - "SELECT 333" should be shown
    result.check_stdout("SELECT 333")
    # earlier entries should not be shown
    result.check_not_exist("SELECT 111")

# multi-line statements are printed with continuation lines aligned under the SQL
def test_history_multiline_alignment(shell):
    test = (
        ShellTest(shell)
        .statement("SELECT\n2,\n3")
        .statement(".history")
    )
    result = test.run()
    # the prefix "    1  " is 7 characters wide - continuation lines are padded to match
    result.check_stdout("    1  SELECT\n       2,\n       3;")

# .history rejects too many arguments
def test_history_command_usage(shell):
    test = (
        ShellTest(shell)
        .statement(".history a b c")
    )
    result = test.run()
    result.check_stderr("Usage")

# fmt: on
