from datetime import timedelta

import polars as pl
import pyarrow as pa

from feast.infra.compute_engines.backends.base import DataFrameBackend


class PolarsBackend(DataFrameBackend):
    _POLARS_FUNC_MAP = {"nunique": "n_unique"}

    def columns(self, df: pl.DataFrame) -> list[str]:
        return df.columns

    def from_arrow(self, table: pa.Table) -> pl.DataFrame:
        return pl.from_arrow(table)

    def to_arrow(self, df: pl.DataFrame) -> pa.Table:
        return df.to_arrow()

    def join(self, left: pl.DataFrame, right: pl.DataFrame, on, how) -> pl.DataFrame:
        return left.join(right, on=on, how=how)

    def groupby_agg(self, df: pl.DataFrame, group_keys, agg_ops) -> pl.DataFrame:
        agg_exprs = [
            getattr(pl.col(col), self._POLARS_FUNC_MAP.get(func, func))().alias(alias)
            for alias, (func, col) in agg_ops.items()
        ]
        return df.group_by(group_keys).agg(agg_exprs)

    def filter(self, df: pl.DataFrame, expr: str) -> pl.DataFrame:
        return df.filter(pl.sql_expr(expr))

    def filter_by_mask(self, df: pl.DataFrame, mask) -> pl.DataFrame:
        return df.filter(mask)

    def to_timedelta_value(self, delta: timedelta):
        return pl.duration(milliseconds=delta.total_seconds() * 1000)

    def drop_duplicates(
        self,
        df: pl.DataFrame,
        keys: list[str],
        sort_by: list[str],
        ascending: bool = False,
        keep: int = 1,
    ) -> pl.DataFrame:
        df = df.sort(by=sort_by, descending=not ascending)
        if keep == 1:
            return df.unique(subset=keys, keep="first")
        # Dense-rank by event timestamp so duplicate rows of the same event
        # share a rank instead of each consuming a slot of ``keep``.
        return df.filter(
            pl.col(sort_by[0]).rank(method="dense", descending=not ascending).over(keys)
            <= keep
        )

    def rename_columns(self, df: pl.DataFrame, columns: dict[str, str]) -> pl.DataFrame:
        return df.rename(columns)
