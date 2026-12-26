"""End-to-end test of the whitespace_delimiter CSV option through read_csv.

Run from the repository root after a release build:

    python3 test/sql/copy/csv/whitespace_delimiter.py
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
DUCKDB = Path(os.environ.get("DUCKDB_BIN", ROOT / "build" / "release" / "duckdb"))


def query(sql: str):
    output = subprocess.check_output([str(DUCKDB), "-json", "-c", sql], cwd=ROOT, text=True)
    return json.loads(output)


def main() -> None:
    rows = query(
        "SELECT * FROM read_csv('data/csv/whitespace_space.txt', whitespace_delimiter = true) ORDER BY name"
    )
    assert rows == [
        {"name": "alice", "year": 2021, "score": 3.5},
        {"name": "bob", "year": 2022, "score": 4.25},
    ], rows

    rows = query("SELECT * FROM read_csv('data/csv/whitespace_quoted.txt', whitespace_delimiter = true) ORDER BY id")
    assert rows == [
        {"id": 1, "label": "hello world", "value": 10},
        {"id": 2, "label": "two  spaces", "value": 20},
    ], rows

    rows = query("SELECT * FROM read_csv('data/csv/whitespace_space.txt') ORDER BY name")
    assert rows == [
        {"name": "alice", "year": 2021, "score": 3.5},
        {"name": "bob", "year": 2022, "score": 4.25},
    ], rows

    print("whitespace_delimiter python test passed")


if __name__ == "__main__":
    main()
