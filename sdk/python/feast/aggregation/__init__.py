"""
Aggregation module for Feast.
"""

from datetime import timedelta
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from google.protobuf.duration_pb2 import Duration
from typeguard import typechecked

from feast.protos.feast.core.Aggregation_pb2 import Aggregation as AggregationProto


class Aggregation:
    """
    NOTE: Feast-handled aggregations are not yet supported. This class provides a way to register user-defined aggregations.

    Attributes:
        column: str  # Column name of the feature we are aggregating.
        function: str  # Provided built in aggregations sum, max, min, count, mean, count_distinct
        time_window: timedelta  # The time window for this aggregation.
        slide_interval: timedelta # The sliding window for these aggregations
        name: str  # Optional override for the output feature name (defaults to {function}_{column})
    """

    column: str
    function: str
    time_window: Optional[timedelta]
    slide_interval: Optional[timedelta]
    name: str

    @typechecked
    def __init__(
        self,
        column: Optional[str] = "",
        function: Optional[str] = "",
        time_window: Optional[timedelta] = None,
        slide_interval: Optional[timedelta] = None,
        name: Optional[str] = None,
    ):
        self.column = column or ""
        self.function = function or ""
        self.time_window = time_window
        if not slide_interval:
            self.slide_interval = self.time_window
        else:
            self.slide_interval = slide_interval
        self.name = name or ""

    def to_proto(self) -> AggregationProto:
        window_duration = None
        if self.time_window is not None:
            window_duration = Duration()
            window_duration.FromTimedelta(self.time_window)

        slide_interval_duration = None
        if self.slide_interval is not None:
            slide_interval_duration = Duration()
            slide_interval_duration.FromTimedelta(self.slide_interval)

        return AggregationProto(
            column=self.column,
            function=self.function,
            time_window=window_duration,
            slide_interval=slide_interval_duration,
            name=self.name,
        )

    @classmethod
    def from_proto(cls, agg_proto: AggregationProto):
        time_window = (
            agg_proto.time_window.ToTimedelta()
            if agg_proto.HasField("time_window")
            else None
        )

        slide_interval = (
            agg_proto.slide_interval.ToTimedelta()
            if agg_proto.HasField("slide_interval")
            else None
        )
        aggregation = cls(
            column=agg_proto.column,
            function=agg_proto.function,
            time_window=time_window,
            slide_interval=slide_interval,
            name=agg_proto.name or None,
        )
        return aggregation

    def __eq__(self, other):
        if not isinstance(other, Aggregation):
            return False

        if (
            self.column != other.column
            or self.function != other.function
            or self.time_window != other.time_window
            or self.slide_interval != other.slide_interval
            or self.name != other.name
        ):
            return False

        return True

    def resolved_name(self, time_window: Optional[timedelta] = None) -> str:
        """Return the output feature name for this aggregation.

        If ``name`` is set it is returned as-is.  Otherwise the name is
        derived as ``{function}_{column}``, with ``_{seconds}s`` appended
        when *time_window* is provided.
        """
        if self.name:
            return self.name
        base = f"{self.function}_{self.column}"
        if time_window is not None and time_window.total_seconds() > 0:
            return f"{base}_{int(time_window.total_seconds())}s"
        return base


_FUNCTION_ALIASES: Dict[str, str] = {
    "count_distinct": "nunique",
    "avg": "mean",
}


def aggregation_specs_to_agg_ops(
    agg_specs: Iterable[Any],
    *,
    time_window_unsupported_error_message: str,
) -> Dict[str, Tuple[str, str]]:
    agg_ops: Dict[str, Tuple[str, str]] = {}
    for agg in agg_specs:
        if getattr(agg, "time_window", None) is not None:
            raise ValueError(time_window_unsupported_error_message)
        alias = getattr(agg, "name", None) or f"{agg.function}_{agg.column}"
        func_name = _FUNCTION_ALIASES.get(agg.function, agg.function)
        agg_ops[alias] = (func_name, agg.column)
    return agg_ops


def resolve_shared_time_window(
    aggregations: Sequence[Aggregation],
    *,
    engine: str,
    supports_tiling: bool = False,
) -> Optional[timedelta]:
    """Return the single ``time_window`` used to bucket windowed aggregations.

    Engines that group all aggregations into one set of time buckets can only
    honour one window size. Aggregations without a ``time_window`` are allowed
    alongside windowed ones and use the same buckets. Raises ``ValueError``
    when windowed aggregations use different windows, instead of silently
    computing them over the first aggregation's window.
    """
    aggs_by_window: Dict[timedelta, List[Aggregation]] = {}
    for agg in aggregations:
        if agg.time_window is not None:
            aggs_by_window.setdefault(agg.time_window, []).append(agg)

    if len(aggs_by_window) > 1:
        conflicts = "; ".join(
            f"{int(window.total_seconds())}s: "
            + ", ".join(f"{agg.function}({agg.column})" for agg in window_aggs)
            for window, window_aggs in aggs_by_window.items()
        )
        message = (
            f"{engine} aggregation requires all windowed aggregations to use the "
            f"same time_window, but got different time_windows ({conflicts})."
        )
        missing_window = [agg for agg in aggregations if agg.time_window is None]
        if supports_tiling and not missing_window:
            message += " Enable tiling to compute multiple time_windows."
        else:
            if missing_window:
                missing = ", ".join(
                    f"{agg.function}({agg.column})" for agg in missing_window
                )
                message += f" Aggregations without a time_window: {missing}."
            message += " Use a separate feature view per time_window."
        raise ValueError(message)

    return next(iter(aggs_by_window), None)


__all__ = [
    "Aggregation",
    "aggregation_specs_to_agg_ops",
    "resolve_shared_time_window",
]
