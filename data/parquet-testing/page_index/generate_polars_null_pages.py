#!/usr/bin/env python3
"""Writes the polars_*.parquet files of page_index_null_pages.test, requires `pip install polars==1.36.1`.

Polars before 2.1.0 flags every page without min/max as a null page in the ColumnIndex, even if the page has values.
"""
import os

import polars as pl

HERE = os.path.dirname(os.path.abspath(__file__))
NAN = float("nan")

pl.DataFrame({"x": [1.0, NAN, 3.0, 4.0, 5.0, 6.0]}).write_parquet(
    os.path.join(HERE, "polars_nan.parquet"), row_group_size=3
)
pl.DataFrame({"x": [1.0, NAN, None, 4.0, 5.0, 6.0]}).write_parquet(
    os.path.join(HERE, "polars_nan_null.parquet"), row_group_size=3
)
pl.DataFrame({"i": [1, None, 3], "s": ["a", None, "c"]}).write_parquet(
    os.path.join(HERE, "polars_no_min_max.parquet"), statistics={"min": False, "max": False, "null_count": True}
)
