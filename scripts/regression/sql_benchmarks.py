import csv
import io
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import List, Optional, Tuple

from .local_extensions import extension_loading_args
from .parallel_load import find_library


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def run_sql(cli: str, dbname: str, sql: str, extensions=(), **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(
        [cli, "-init", os.devnull, "-csv", "-header", "-bail", *extension_loading_args(cli, extensions), dbname],
        input=sql,
        text=True,
        **kwargs,
    )


def convert_to_parquet(cli: str, dbname: str, directory: Path) -> None:
    tables = run_sql(
        cli,
        dbname,
        """
        SELECT schema_name, table_name FROM duckdb_tables()
        WHERE database_name = current_database() AND NOT internal AND NOT temporary
        ORDER BY schema_name, table_name;
        """,
        capture_output=True,
        check=True,
    )
    tables = list(csv.DictReader(io.StringIO(tables.stdout)))
    if not tables:
        raise ValueError("No benchmark tables found to export to Parquet")

    directory.mkdir()
    statements = []
    for index, table in enumerate(tables):
        name = ".".join('"' + table[key].replace('"', '""') + '"' for key in ("schema_name", "table_name"))
        filename = sql_string(str((directory / f"{index}.parquet").resolve()))
        statements.extend(
            [
                f"COPY {name} TO {filename} (FORMAT PARQUET);",
                f"DROP TABLE {name};",
                f"CREATE VIEW {name} AS SELECT * FROM read_parquet({filename});",
            ]
        )
    run_sql(cli, dbname, "\n".join(statements), extensions=("parquet",), check=True, stdout=subprocess.DEVNULL)


@dataclass(frozen=True)
class SQLBenchmark:
    query_dir: Path
    extensions: Tuple[str, ...]
    init_sql: str = ""
    init_files: Tuple[Path, ...] = ()
    parallel_load_file: Optional[Path] = None

    def query_files(self) -> List[Path]:
        files = sorted(self.query_dir.glob("*.sql"))
        if not files:
            raise ValueError(f"No SQL queries found in {self.query_dir}")
        return files

    def initialize(self, cli: str, dbname: str, **kwargs) -> subprocess.CompletedProcess:
        sql = "\n".join([self.init_sql, *(path.read_text(encoding="utf-8") for path in self.init_files)])
        if self.parallel_load_file is not None:
            if find_library(cli) is not None:
                command = [
                    sys.executable,
                    str(Path(__file__).with_name("parallel_load.py")),
                    "--shell",
                    cli,
                    "--database",
                    dbname,
                    "--load",
                    str(self.parallel_load_file),
                ]
                for extension in self.extensions:
                    command.extend(["--extension", extension])
                return subprocess.run(command, input=sql, text=True, **kwargs)
            sql += "\n" + self.parallel_load_file.read_text(encoding="utf-8")
        return run_sql(cli, dbname, sql, extensions=self.extensions, **kwargs)


BENCHMARKS = {
    "imdb": SQLBenchmark(
        query_dir=REPOSITORY_ROOT / "benchmark/imdb_plan_cost/queries",
        extensions=("httpfs", "parquet"),
        init_files=(REPOSITORY_ROOT / "benchmark/imdb_plan_cost/init/schema.sql",),
        parallel_load_file=REPOSITORY_ROOT / "benchmark/imdb_plan_cost/init/load.sql",
    ),
    "tpch": SQLBenchmark(
        query_dir=REPOSITORY_ROOT / "extension/tpch/dbgen/queries",
        extensions=("tpch",),
        init_sql="CALL dbgen(sf=1);",
    ),
    "tpcds": SQLBenchmark(
        query_dir=REPOSITORY_ROOT / "extension/tpcds/dsdgen/queries",
        extensions=("tpcds",),
        init_sql="CALL dsdgen(sf=1);",
    ),
}
