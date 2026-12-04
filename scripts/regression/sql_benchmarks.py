import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import List, Tuple

from .local_extensions import extension_loading_args


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class SQLBenchmark:
    query_dir: Path
    extensions: Tuple[str, ...]
    init_sql: str = ""
    init_files: Tuple[Path, ...] = ()

    def query_files(self) -> List[Path]:
        files = sorted(self.query_dir.glob("*.sql"))
        if not files:
            raise ValueError(f"No SQL queries found in {self.query_dir}")
        return files

    def initialize(self, cli: str, dbname: str, **kwargs) -> subprocess.CompletedProcess:
        sql = "\n".join([self.init_sql, *(path.read_text(encoding="utf-8") for path in self.init_files)])
        return subprocess.run(
            [cli, "-bail", *extension_loading_args(cli, self.extensions), dbname],
            input=sql,
            text=True,
            **kwargs,
        )


BENCHMARKS = {
    "imdb": SQLBenchmark(
        query_dir=REPOSITORY_ROOT / "benchmark/imdb_plan_cost/queries",
        extensions=("httpfs",),
        init_files=(
            REPOSITORY_ROOT / "benchmark/imdb_plan_cost/init/schema.sql",
            REPOSITORY_ROOT / "benchmark/imdb_plan_cost/init/load.sql",
        ),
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
