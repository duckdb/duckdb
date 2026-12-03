"""Verify physical opens and closes for a cold local Parquet scan on Linux.

Run with: python3 scripts/test_parquet_scan_fds.py build/release/duckdb
Requires strace with -yy support.
"""

import argparse
import re
import subprocess
import tempfile
from collections import Counter
from pathlib import Path


def verify_trace(lines, directory, names):
    directory = str(directory)
    directory_opens = 0
    opened = Counter()
    active = set()
    for line in lines:
        result = re.search(r" = (\d+)<([^>]+)>$", line)
        if line.startswith(("open(", "openat(", "openat2(")) and result:
            target = result.group(2)
            if target == directory:
                directory_opens += 1
            if target not in names:
                continue
            relative = re.match(r'openat\d*\(\d+<([^>]+)>, "([^"]+)"', line)
            if not relative or relative.group(1) != directory or relative.group(2) != Path(target).name:
                raise AssertionError(f"expected openat(dirfd, basename): {line}")
            if active:
                raise AssertionError(f"opened {target} while still holding {active}")
            opened[target] += 1
            active.add((result.group(1), target))
        close = re.match(r"close\((\d+)<([^>]+)>\)\s+= 0$", line)
        if close and close.group(2) in names:
            active.remove(close.groups())
    if directory_opens != 1 or opened != Counter(names) or active:
        raise AssertionError(f"directory opens={directory_opens}, data opens={opened}, live={active}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("duckdb", type=Path)
    binary = str(parser.parse_args().duckdb.resolve())
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        directory = root / "parts"
        directory.mkdir()
        names = [str(directory / f"part-{i}.parquet") for i in range(8)]
        subprocess.run(
            [binary, "-batch", "-init", "/dev/null"],
            input="".join(f"COPY (SELECT i FROM range(8192) t(i)) TO '{name}' (ROW_GROUP_SIZE 2048);\n" for name in names),
            text=True,
            check=True,
        )
        # No background opens: this makes early close observable between consecutive files.
        query = f"""
            SET threads=1;
            SET async_threads=0;
            SET read_ahead_depth=0;
            SET enable_external_file_cache=false;
            SELECT sum(i) FROM read_parquet('{directory}/*.parquet');
        """
        trace = root / "trace"
        run = subprocess.run(
            ["strace", "-ff", "-ttt", "-yy", "-s", "4096", "-o", str(trace),
             "-e", "trace=open,openat,openat2,close", binary, "-batch", "-csv", "-noheader", "-init", "/dev/null"],
            input=query, text=True, capture_output=True, check=True,
        )
        assert run.stdout.strip() == str(8 * 8192 * 8191 // 2), run.stdout
        events = sorted(line for path in root.glob("trace.*") for line in path.read_text().splitlines())
        verify_trace((line.partition(" ")[2].lstrip() for line in events), directory, names)
        print("One directory open, eight relative file opens, peak one live Parquet file.")


if __name__ == "__main__":
    main()
