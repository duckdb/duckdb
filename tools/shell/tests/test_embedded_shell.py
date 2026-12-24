import os
import subprocess

import pytest


def test_embedded_shell(shell):
    # runs the shell inside a host program, on a pseudo-terminal: see tests/embed/shell_embed_test.cpp
    host = os.path.join(os.path.dirname(os.path.abspath(shell)), "shell_embed_test")
    if not os.path.exists(host):
        pytest.skip("shell_embed_test is not built (cmake --build --target shell_embed_test)")
    result = subprocess.run([host], capture_output=True, text=True, timeout=300)
    assert result.returncode == 0, result.stdout + result.stderr
