"""Online/offline consistency measurement for Feast feature services.

This module measures training/serving skew by *replaying* logged online
feature fetches through the offline store (point-in-time correct) and
comparing the recomputed offline values against the values that were
actually served online.

Rather than *promising* that online and offline feature values agree, this
*measures* the agreement and produces a quantitative consistency score,
surfacing silent divergences (e.g. the TTL "online served null while offline
had a value" failure mode) that otherwise degrade models unnoticed.

Three stages:

1. **Log capture** -- already produced by
   :class:`feast.feature_logging.FeatureServiceLoggingSource` when a
   feature service has ``logging_config`` set. Each served request is
   logged with entity keys, the served value, a ``__status`` field and a
   ``__log_timestamp``.
2. **Replay** -- :meth:`feast.FeatureStore.get_historical_features` is run
   on the logged keys and timestamps, recomputing point-in-time-correct
   offline values.
3. **Comparison** -- online vs offline values are joined one-to-one on a
   per-row id (a request id identifies a whole batched request, not one entity
   row) and classified per feature, yielding per-feature match rates and an
   overall consistency score.

The whole computation is bound to the caller's authorized project, so service
resolution, log reads and the offline replay never fall back to the server's
default project.

The comparison helpers (:func:`classify_cell`, :func:`compare_feature_column`)
are pure functions with no store dependency, so they can be unit tested in
isolation.
"""

import logging
import math
import time
from collections import deque
from collections.abc import Mapping
from collections.abc import Set as AbstractSet
from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

from feast.feature_logging import (
    LOG_DATE_FIELD,
    LOG_TIMESTAMP_FIELD,
    REQUEST_ID_FIELD,
    FeatureServiceLoggingSource,
)
from feast.protos.feast.serving.ServingService_pb2 import FieldStatus

if TYPE_CHECKING:
    from feast.feature_store import FeatureStore

logger = logging.getLogger(__name__)

# A per-row identifier assigned to each online log row and carried through the
# offline replay so online and offline rows join one-to-one. A request id is
# NOT unique per row -- a batched serving request logs one id across all its
# entity rows -- so joining on it would cross-join entities and report false
# skew.
_ROW_ID_FIELD = "__consistency_row_id"

# ---------------------------------------------------------------------------
# Comparison outcome categories
# ---------------------------------------------------------------------------

MATCH = "match"
MISMATCH = "mismatch"
ONLINE_NULL_OFFLINE_PRESENT = "online_null_offline_present"
ONLINE_PRESENT_OFFLINE_NULL = "online_present_offline_null"
BOTH_NULL = "both_null"

#: Online field statuses that mean "no usable value was served". ``NULL_VALUE``
#: and ``NOT_FOUND`` are missing keys; ``OUTSIDE_MAX_AGE`` is the TTL
#: silent-staleness case; ``INVALID`` is a serving error. ``PRESENT`` is the
#: only status that counts as a served value.
ONLINE_NULL_STATUSES = frozenset(
    {
        int(FieldStatus.NULL_VALUE),
        int(FieldStatus.NOT_FOUND),
        int(FieldStatus.OUTSIDE_MAX_AGE),
        int(FieldStatus.INVALID),
    }
)

_CATEGORIES = (
    MATCH,
    MISMATCH,
    ONLINE_NULL_OFFLINE_PRESENT,
    ONLINE_PRESENT_OFFLINE_NULL,
    BOTH_NULL,
)


# ---------------------------------------------------------------------------
# Pure comparison helpers (no store dependency -- unit-testable)
# ---------------------------------------------------------------------------


def _is_bool(value: Any) -> bool:
    """True for Python bool and NumPy bool scalars."""
    return isinstance(value, (bool, np.bool_))


def _is_real_number(value: Any) -> bool:
    """True for non-bool Python and NumPy integer/floating scalars."""
    return isinstance(value, (int, float, np.integer, np.floating)) and not _is_bool(
        value
    )


def _is_sequence(value: Any) -> bool:
    """True for ordered list/tuple/ndarray-like values, not strings, bytes, mappings, or sets."""
    if isinstance(value, (str, bytes, bytearray, memoryview, Mapping, AbstractSet)):
        return False
    if isinstance(value, (list, tuple)):
        return True
    if isinstance(value, np.ndarray):
        return value.ndim > 0
    # Other sequence-likes expose __len__ + __iter__
    return hasattr(value, "__len__") and hasattr(value, "__iter__")


def _is_null_value(value: Any) -> bool:
    """True if ``value`` represents a missing scalar.

    Container values (e.g. embeddings, maps, sets) are never considered null
    here; an empty list, dict, or set is a real value, not a missing one.
    """
    if value is None:
        return True
    if isinstance(value, (float, np.floating)) and math.isnan(float(value)):
        return True
    if isinstance(value, (Mapping, AbstractSet)) or _is_sequence(value):
        return False
    # Catch pandas/numpy NA/NaT scalars without importing pandas eagerly.
    try:
        import pandas as pd

        result = pd.isna(value)
        if isinstance(result, (bool, np.bool_)):
            return bool(result)
    except Exception:
        pass
    return False


def _online_is_null(value: Any, status: Optional[int]) -> bool:
    """Whether the online side served no usable value.

    The logged ``__status`` field is authoritative when it signals a
    non-present status; otherwise fall back to inspecting the value.
    """
    if status is not None:
        try:
            if int(status) in ONLINE_NULL_STATUSES:
                return True
            if int(status) == int(FieldStatus.PRESENT):
                return _is_null_value(value)
        except (TypeError, ValueError):
            pass
    return _is_null_value(value)


def _sets_match(
    online: AbstractSet[Any],
    offline: AbstractSet[Any],
    rel_tol: float,
    abs_tol: float,
) -> bool:
    """Order-independent equality check for sets with float tolerance."""
    if len(online) != len(offline):
        return False
    if not online:
        return True
    # Fast path for homogeneous string/bytes or non-bool integer sets.
    if all(isinstance(v, (str, bytes)) for v in online) and all(
        isinstance(v, (str, bytes)) for v in offline
    ):
        return online == offline
    if (
        all(isinstance(v, (int, np.integer)) and not _is_bool(v) for v in online)
        and all(isinstance(v, (int, np.integer)) and not _is_bool(v) for v in offline)
        and {int(v) for v in online} == {int(v) for v in offline}
    ):
        return True
    online_items = list(online)
    offline_items = list(offline)
    n = len(online_items)

    adj: List[List[int]] = []
    for item in online_items:
        neighbors = [
            j
            for j, candidate in enumerate(offline_items)
            if _values_match(item, candidate, rel_tol, abs_tol)
        ]
        if not neighbors:
            return False
        adj.append(neighbors)

    # Find a complete one-to-one matching via shortest augmenting paths (BFS)
    # so overlapping tolerance windows never depend on set iteration order.
    match_right: List[int] = [-1] * n
    for left in range(n):
        parent_right: List[int] = [-1] * n
        prev_right: List[int] = [-1] * n
        queue: deque[Tuple[int, int]] = deque([(left, -1)])
        found_right = -1
        while queue and found_right == -1:
            cur_left, from_right = queue.popleft()
            for right in adj[cur_left]:
                if parent_right[right] != -1:
                    continue
                parent_right[right] = cur_left
                prev_right[right] = from_right
                if match_right[right] == -1:
                    found_right = right
                    break
                queue.append((match_right[right], right))
        if found_right == -1:
            return False
        cur_right = found_right
        while cur_right != -1:
            match_right[cur_right] = parent_right[cur_right]
            cur_right = prev_right[cur_right]
    return True


def _values_match(online: Any, offline: Any, rel_tol: float, abs_tol: float) -> bool:
    """Equality check with float tolerance and container (sequence/mapping/set) support."""
    # bool must be checked before int/float (bool is a subclass of int)
    if _is_bool(online) or _is_bool(offline):
        return _is_bool(online) and _is_bool(offline) and bool(online) == bool(offline)
    if _is_real_number(online) and _is_real_number(offline):
        return math.isclose(
            float(online), float(offline), rel_tol=rel_tol, abs_tol=abs_tol
        )
    online_is_mapping = isinstance(online, Mapping)
    offline_is_mapping = isinstance(offline, Mapping)
    if online_is_mapping or offline_is_mapping:
        if not (online_is_mapping and offline_is_mapping):
            return False
        if online.keys() != offline.keys():
            return False
        return all(
            _values_match(online[k], offline[k], rel_tol, abs_tol) for k in online
        )
    online_is_set = isinstance(online, AbstractSet)
    offline_is_set = isinstance(offline, AbstractSet)
    if online_is_set or offline_is_set:
        if not (online_is_set and offline_is_set):
            return False
        return _sets_match(online, offline, rel_tol, abs_tol)
    online_is_seq = _is_sequence(online)
    offline_is_seq = _is_sequence(offline)
    if online_is_seq or offline_is_seq:
        if not (online_is_seq and offline_is_seq):
            return False
        left = list(online)
        right = list(offline)
        if len(left) != len(right):
            return False
        return all(_values_match(a, b, rel_tol, abs_tol) for a, b in zip(left, right))
    return bool(online == offline)


def classify_cell(
    online_value: Any,
    online_status: Optional[int],
    offline_value: Any,
    rel_tol: float,
    abs_tol: float,
) -> str:
    """Classify a single (online, offline) feature value pair.

    Returns one of :data:`MATCH`, :data:`MISMATCH`,
    :data:`ONLINE_NULL_OFFLINE_PRESENT`, :data:`ONLINE_PRESENT_OFFLINE_NULL`
    or :data:`BOTH_NULL`.
    """
    online_null = _online_is_null(online_value, online_status)
    offline_null = _is_null_value(offline_value)

    if online_null and offline_null:
        return BOTH_NULL
    if online_null:
        return ONLINE_NULL_OFFLINE_PRESENT
    if offline_null:
        return ONLINE_PRESENT_OFFLINE_NULL
    return (
        MATCH
        if _values_match(online_value, offline_value, rel_tol, abs_tol)
        else MISMATCH
    )


def compare_feature_column(
    online_values: Sequence[Any],
    online_statuses: Optional[Sequence[Any]],
    offline_values: Sequence[Any],
    rel_tol: float = 1e-6,
    abs_tol: float = 1e-6,
) -> Dict[str, Any]:
    """Compare one feature column across all rows and summarize the outcome.

    ``online_statuses`` may be ``None`` (when the log has no status column),
    in which case nullness is inferred from the values alone.
    """
    if len(online_values) != len(offline_values):
        raise ValueError(
            "online and offline value columns must have equal length "
            f"({len(online_values)} != {len(offline_values)})"
        )

    counts = {category: 0 for category in _CATEGORIES}
    statuses: Sequence[Any] = (
        online_statuses if online_statuses is not None else [None] * len(online_values)
    )

    for online_value, status, offline_value in zip(
        online_values, statuses, offline_values
    ):
        counts[
            classify_cell(online_value, status, offline_value, rel_tol, abs_tol)
        ] += 1

    comparable = counts[MATCH] + counts[MISMATCH]
    null_divergence = (
        counts[ONLINE_NULL_OFFLINE_PRESENT] + counts[ONLINE_PRESENT_OFFLINE_NULL]
    )
    return {
        "total": len(online_values),
        "matches": counts[MATCH],
        "mismatches": counts[MISMATCH],
        "online_null_offline_present": counts[ONLINE_NULL_OFFLINE_PRESENT],
        "online_present_offline_null": counts[ONLINE_PRESENT_OFFLINE_NULL],
        "both_null": counts[BOTH_NULL],
        "comparable": comparable,
        "null_divergence": null_divergence,
        "match_rate": (counts[MATCH] / comparable) if comparable else None,
    }


def summarize_overall(features: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """Aggregate per-feature results into an overall consistency score.

    The overall score is the fraction of *comparable* (both-present) cells
    that matched, across every feature. Null divergences are reported
    separately so the TTL silent-null failure mode stays visible rather
    than being averaged away.
    """
    total_matches = sum(f["matches"] for f in features.values())
    total_comparable = sum(f["comparable"] for f in features.values())
    total_null_divergence = sum(f["null_divergence"] for f in features.values())
    total_cells = sum(f["total"] for f in features.values())
    return {
        "overall_consistency_score": (
            total_matches / total_comparable if total_comparable else None
        ),
        "total_comparable": total_comparable,
        "total_matches": total_matches,
        "total_null_divergence": total_null_divergence,
        "total_cells": total_cells,
    }


# ---------------------------------------------------------------------------
# Divergence drill-down (why a value diverged, with examples)
# ---------------------------------------------------------------------------

#: Default cap on the number of example divergent rows returned per feature.
SAMPLE_LIMIT = 25

#: Human-readable labels for the logged online ``__status`` codes.
_STATUS_LABELS = {
    int(FieldStatus.INVALID): "serving_error",
    int(FieldStatus.PRESENT): "present",
    int(FieldStatus.NULL_VALUE): "null_value",
    int(FieldStatus.NOT_FOUND): "missing_key",
    int(FieldStatus.OUTSIDE_MAX_AGE): "ttl_expired",
}


def status_label(status: Optional[int]) -> str:
    """Human label for a logged online ``__status`` code."""
    try:
        return _STATUS_LABELS.get(int(status), "unknown")  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return "unknown"


def _to_jsonable(value: Any) -> Any:
    """Coerce numpy/pandas scalars and containers to plain JSON-friendly Python values."""
    if _is_null_value(value):
        return None
    if isinstance(value, Mapping):
        return {
            k if isinstance(k, str) else str(_to_jsonable(k)): _to_jsonable(v)
            for k, v in value.items()
        }
    if isinstance(value, AbstractSet):
        return [_to_jsonable(v) for v in value]
    if _is_sequence(value):
        return [_to_jsonable(v) for v in value]
    item = getattr(value, "item", None)
    if callable(item):
        try:
            return value.item()
        except (ValueError, TypeError):
            pass
    return value


def _numeric_delta(online: Any, offline: Any) -> Optional[float]:
    """``online - offline`` when both are plain numbers, else ``None``."""
    if _is_null_value(online) or _is_null_value(offline):
        return None
    if _is_real_number(online) and _is_real_number(offline):
        return float(online) - float(offline)
    return None


def _reason_for(category: str, status: Optional[int]) -> str:
    """Map a cell category + online status to a debugging reason label.

    Mismatches read as ``value_mismatch``; online-null cells are split by the
    logged status so the TTL case (``ttl_expired``) is distinct from a missing
    key (``missing_key``) or a serving error (``serving_error``).
    """
    if category == MISMATCH:
        return "value_mismatch"
    if category == ONLINE_PRESENT_OFFLINE_NULL:
        return "offline_null"
    if category == ONLINE_NULL_OFFLINE_PRESENT:
        label = status_label(status)
        if label in ("ttl_expired", "missing_key", "null_value", "serving_error"):
            return label
        return "online_null"
    return category


def collect_divergences(
    online_values: Sequence[Any],
    online_statuses: Optional[Sequence[Any]],
    offline_values: Sequence[Any],
    contexts: Sequence[Dict[str, Any]],
    rel_tol: float = 1e-6,
    abs_tol: float = 1e-6,
    limit: int = SAMPLE_LIMIT,
) -> Dict[str, Any]:
    """Collect example divergent rows and a cause breakdown for one feature.

    ``contexts[i]`` carries the identifying columns for row ``i`` (request id,
    entity keys, event timestamp) and is attached verbatim to each sample.
    Samples are prioritized mismatches first, then online-null, then
    offline-null, and capped at ``limit``. ``cause_breakdown`` counts *all*
    divergent rows by reason, not only the sampled ones.
    """
    statuses: Sequence[Any] = (
        online_statuses if online_statuses is not None else [None] * len(online_values)
    )
    cause_breakdown: Dict[str, int] = {}
    mismatch_samples: List[Dict[str, Any]] = []
    online_null_samples: List[Dict[str, Any]] = []
    offline_null_samples: List[Dict[str, Any]] = []

    for online_value, status, offline_value, context in zip(
        online_values, statuses, offline_values, contexts
    ):
        category = classify_cell(online_value, status, offline_value, rel_tol, abs_tol)
        if category in (MATCH, BOTH_NULL):
            continue
        reason = _reason_for(category, status)
        cause_breakdown[reason] = cause_breakdown.get(reason, 0) + 1
        sample = {
            **{k: _to_jsonable(v) for k, v in context.items()},
            "online": _to_jsonable(online_value),
            "offline": _to_jsonable(offline_value),
            "delta": _numeric_delta(online_value, offline_value),
            "status": status_label(status),
            "reason": reason,
        }
        if category == MISMATCH:
            mismatch_samples.append(sample)
        elif category == ONLINE_NULL_OFFLINE_PRESENT:
            online_null_samples.append(sample)
        else:
            offline_null_samples.append(sample)

    samples = (mismatch_samples + online_null_samples + offline_null_samples)[:limit]
    return {"samples": samples, "cause_breakdown": cause_breakdown}


# ---------------------------------------------------------------------------
# Consistency service (orchestrates log read -> replay -> compare)
# ---------------------------------------------------------------------------


class ConsistencyService:
    """Measures online/offline consistency for a logged feature service."""

    def __init__(self, store: "FeatureStore"):
        self._store = store

    def _get_offline_store(self):
        return self._store._get_provider().offline_store

    def _feature_column_names(self, feature_service) -> List[str]:
        """Full feature-name columns (``<view>__<feature>``) for the service.

        This matches both the log column naming and the output of
        ``get_historical_features(full_feature_names=True)``.
        """
        names: List[str] = []
        for projection in feature_service.feature_view_projections:
            alias = projection.name_to_use()
            for feature in projection.features:
                names.append(f"{alias}__{feature.name}")
        return names

    def compute_consistency(
        self,
        feature_service_name: str,
        project: Optional[str] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        sample_rate: float = 1.0,
        rel_tol: float = 1e-6,
        abs_tol: float = 1e-6,
        random_state: int = 0,
    ) -> Dict[str, Any]:
        """Measure online/offline consistency for one feature service.

        Returns a result dict with ``status`` of ``"success"`` (with per
        feature metrics and an overall score), or ``"skipped"`` (with a
        ``reason``) when there is nothing to compare.
        """
        project = project or self._store.config.project
        # Bind the store to the authorized project for the whole computation:
        # ``FeatureStore.project`` is a context var that ``get_feature_service``
        # and ``get_historical_features`` read, so without this they would run
        # against the server's default project and a caller authorized for one
        # project could read another's logs and feature values.
        token = self._store.set_current_project(project)
        try:
            return self._compute_consistency(
                feature_service_name=feature_service_name,
                project=project,
                start_date=start_date,
                end_date=end_date,
                sample_rate=sample_rate,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
                random_state=random_state,
            )
        finally:
            self._store.reset_current_project(token)

    def _compute_consistency(
        self,
        feature_service_name: str,
        project: str,
        start_date: Optional[datetime],
        end_date: Optional[datetime],
        sample_rate: float,
        rel_tol: float,
        abs_tol: float,
        random_state: int,
    ) -> Dict[str, Any]:
        started = time.perf_counter()

        feature_service = self._store.get_feature_service(feature_service_name)

        if not feature_service.logging_config:
            return {
                "status": "skipped",
                "feature_service": feature_service_name,
                "reason": (
                    "feature service has no logging_config; online serving "
                    "logs are required to measure consistency"
                ),
            }

        destination = feature_service.logging_config.destination
        try:
            data_source = destination.to_data_source()
        except NotImplementedError:
            return {
                "status": "skipped",
                "feature_service": feature_service_name,
                "reason": (
                    "logging destination does not support to_data_source(); "
                    "cannot read serving logs"
                ),
            }

        # Identify log columns.
        schema = FeatureServiceLoggingSource(feature_service, project).get_schema(
            self._store.registry
        )
        value_cols = self._feature_column_names(feature_service)
        value_col_set = set(value_cols)
        status_cols = {f"{c}__status" for c in value_cols}
        ts_cols = {f"{c}__timestamp" for c in value_cols}
        system_cols = {LOG_TIMESTAMP_FIELD, LOG_DATE_FIELD, REQUEST_ID_FIELD}
        non_input = value_col_set | status_cols | ts_cols | system_cols
        # Everything else in the log is an input: entity join keys and request
        # source fields. Both are needed to replay get_historical_features.
        input_cols = [name for name in schema.names if name not in non_input]

        # Read serving logs for the window. Not every offline store implements
        # log reading (``pull_all_from_table_or_query``); treat that as a clean
        # skip rather than a hard error, mirroring the ``to_data_source`` guard
        # above.
        offline_store = self._get_offline_store()
        try:
            log_job = offline_store.pull_all_from_table_or_query(
                config=self._store.config,
                data_source=data_source,
                join_key_columns=input_cols,
                feature_name_columns=list(value_cols)
                + sorted(status_cols)
                + [REQUEST_ID_FIELD],
                timestamp_field=LOG_TIMESTAMP_FIELD,
                start_date=start_date,
                end_date=end_date,
            )
            online_df = log_job.to_arrow().to_pandas()
        except NotImplementedError:
            return {
                "status": "skipped",
                "feature_service": feature_service_name,
                "reason": (
                    "offline store does not support reading serving logs "
                    "(pull_all_from_table_or_query); cannot measure consistency"
                ),
            }

        if online_df.empty:
            return {
                "status": "skipped",
                "feature_service": feature_service_name,
                "reason": "no serving logs found in the requested window",
            }

        # Sample to bound the offline replay cost.
        if sample_rate < 1.0:
            online_df = online_df.sample(
                frac=sample_rate, random_state=random_state
            ).reset_index(drop=True)

        # Assign a unique per-row id so online and offline rows align one-to-one
        # (a request id is shared across the rows of a batched request).
        online_df = online_df.reset_index(drop=True)
        online_df[_ROW_ID_FIELD] = range(len(online_df))

        # Build the entity dataframe for the offline replay: all input columns
        # plus the per-row id, with the log timestamp as the event timestamp so
        # the point-in-time join reproduces what serving saw. The row id is a
        # passthrough column (like the request id) and survives the retrieval.
        entity_df = online_df[
            input_cols + [_ROW_ID_FIELD, REQUEST_ID_FIELD, LOG_TIMESTAMP_FIELD]
        ].copy()
        entity_df = entity_df.rename(columns={LOG_TIMESTAMP_FIELD: "event_timestamp"})

        # Aggregation (stream) feature views compute their windowed features
        # through the compute engine, not the point-in-time offline path, so
        # get_historical_features cannot reproduce them -- and asking for them
        # makes the whole replay raise. Replay only the reproducible
        # projections; the rest are reported as uncompared below.
        from feast.feature_view_utils import get_feature_view_from_registry

        replay_refs: List[str] = []
        excluded_any = False
        for projection in feature_service.feature_view_projections:
            try:
                feature_view = get_feature_view_from_registry(
                    self._store.registry, projection.name, project
                )
            except Exception:
                feature_view = None
            aggregations = getattr(feature_view, "aggregations", None)
            if isinstance(aggregations, (list, tuple)) and len(aggregations) > 0:
                excluded_any = True
                continue
            for feature in projection.features:
                replay_refs.append(f"{projection.name}:{feature.name}")

        if excluded_any and not replay_refs:
            # Every feature is non-reproducible offline; nothing to replay.
            offline_df = entity_df[[_ROW_ID_FIELD]].copy()
        else:
            offline_df = self._store.get_historical_features(
                entity_df=entity_df,
                features=replay_refs if excluded_any else feature_service,
                full_feature_names=True,
            ).to_df()

        if _ROW_ID_FIELD not in offline_df.columns:
            raise RuntimeError(
                "offline replay did not preserve the row id column "
                f"'{_ROW_ID_FIELD}'; cannot align online and offline rows"
            )

        # Compare only columns present on both sides.
        comparable_cols = [c for c in value_cols if c in offline_df.columns]
        uncompared = [c for c in value_cols if c not in offline_df.columns]
        uncompared_reason = (
            "served online but not reproduced by the offline replay "
            "(get_historical_features), so they could not be measured; this "
            "usually means the feature is not point-in-time reproducible "
            "offline (e.g. a windowed/streaming aggregation) or its offline "
            "column name differs"
        )
        if uncompared:
            # A silently-dropped feature means a whole view may go unmeasured,
            # so surface it rather than only listing it in the result.
            logger.warning(
                "Consistency for feature service '%s': %d of %d feature "
                "column(s) could not be measured because they were %s: %s",
                feature_service_name,
                len(uncompared),
                len(value_cols),
                uncompared_reason,
                uncompared,
            )

        offline_subset = offline_df[[_ROW_ID_FIELD] + comparable_cols].rename(
            columns={c: f"{c}__offline" for c in comparable_cols}
        )
        # Join one-to-one on the per-row id. ``validate`` turns any accidental
        # row duplication (e.g. a replay that fans out) into a hard error rather
        # than silently multiplying comparisons across entities.
        merged = online_df.merge(
            offline_subset,
            on=_ROW_ID_FIELD,
            how="inner",
            validate="one_to_one",
        )

        # Per-row identifying context, attached to each drill-down sample so a
        # user can trace a divergence back to the exact request / entity.
        context_cols = [REQUEST_ID_FIELD, LOG_TIMESTAMP_FIELD] + input_cols
        context_frame = merged[[c for c in context_cols if c in merged.columns]].copy()
        if LOG_TIMESTAMP_FIELD in context_frame.columns:
            context_frame[LOG_TIMESTAMP_FIELD] = context_frame[
                LOG_TIMESTAMP_FIELD
            ].astype(str)
        contexts = context_frame.to_dict("records")

        features: Dict[str, Any] = {}
        for col in comparable_cols:
            status_col = f"{col}__status"
            statuses = (
                merged[status_col].tolist() if status_col in merged.columns else None
            )
            online_vals = merged[col].tolist()
            offline_vals = merged[f"{col}__offline"].tolist()
            summary = compare_feature_column(
                online_values=online_vals,
                online_statuses=statuses,
                offline_values=offline_vals,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
            )
            drill = collect_divergences(
                online_values=online_vals,
                online_statuses=statuses,
                offline_values=offline_vals,
                contexts=contexts,
                rel_tol=rel_tol,
                abs_tol=abs_tol,
            )
            summary["samples"] = drill["samples"]
            summary["cause_breakdown"] = drill["cause_breakdown"]
            features[col] = summary

        result: Dict[str, Any] = {
            "status": "success",
            "feature_service": feature_service_name,
            "project": project,
            "rows_compared": int(len(merged)),
            "sample_rate": sample_rate,
            "features": features,
            "uncompared_features": uncompared,
            "uncompared_reason": uncompared_reason if uncompared else None,
        }
        result.update(summarize_overall(features))
        result["duration_ms"] = int((time.perf_counter() - started) * 1000)
        return result
