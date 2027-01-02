# Copyright 2026 The Feast Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Materializing a time range in chunks (``chunk_size``)."""

from concurrent.futures import Future
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
import pytest
import yaml
from click.testing import CliRunner
from fastapi.testclient import TestClient
from pydantic import ValidationError

from feast import (
    BatchFeatureView,
    Entity,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    RepoConfig,
    ValueType,
)
from feast.aggregation import Aggregation
from feast.cli.cli import materialize_command, materialize_incremental_command
from feast.feature_server import get_app
from feast.feature_view import FeatureViewState
from feast.repo_config import MaterializationConfig
from feast.types import Float64
from feast.utils import split_time_range

DAY = timedelta(days=1)
START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _days(*numbers):
    return [START + DAY * n for n in numbers]


@pytest.fixture(params=["file", "sql"])
def make_store(tmp_path, request):
    """A local store with one row per driver and day, for ten days."""
    registry = {
        "file": str(tmp_path / "registry.db"),
        "sql": {
            "registry_type": "sql",
            "path": f"sqlite:///{tmp_path / 'registry.sqlite'}",
        },
    }[request.param]
    path = str(tmp_path / "stats.parquet")
    pd.DataFrame(
        [
            {
                "driver_id": driver,
                "event_timestamp": START + DAY * day + timedelta(hours=12),
                "trips": float(100 * driver + day),
            }
            for driver in (1, 2)
            for day in range(10)
        ]
    ).to_parquet(path)

    def make(**materialization):
        store = FeatureStore(
            config=RepoConfig(
                project="chunks",
                provider="local",
                registry=registry,
                online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
                entity_key_serialization_version=3,
                materialization=materialization,
            )
        )
        driver = Entity(
            name="driver_id", join_keys=["driver_id"], value_type=ValueType.INT64
        )
        source = FileSource(path=path, timestamp_field="event_timestamp")
        store.apply(
            [
                driver,
                FeatureView(
                    name="stats",
                    entities=[driver],
                    ttl=timedelta(days=3650),
                    schema=[Field(name="trips", dtype=Float64)],
                    source=source,
                ),
            ]
        )
        return store

    return make


class _Recorder:
    """Wraps the provider: notes each window and the view's state, and fails on demand."""

    def __init__(self, store, fail_on_call=None, before_load=None, load=None):
        self.windows, self.states = [], []
        load = load or store.provider.materialize_single_feature_view

        def materialize_single_feature_view(**kwargs):
            self.windows.append((kwargs["start_date"], kwargs["end_date"]))
            self.states.append(_view(store, kwargs["feature_view"].name).state)
            if len(self.windows) == fail_on_call:
                raise MemoryError("out of memory")
            if before_load:
                before_load()
            load(**kwargs)

        self.patch = patch.object(
            store.provider,
            "materialize_single_feature_view",
            materialize_single_feature_view,
        )


def _run_inline(loop, executor, func, *args):
    future = Future()
    future.set_result(func(*args))
    return future


def _view(store, name="stats"):
    return store.registry.get_any_feature_view(name, store.project)


def _trips(store):
    return store.get_online_features(
        features=["stats:trips"], entity_rows=[{"driver_id": 1}, {"driver_id": 2}]
    ).to_dict()["trips"]


@pytest.mark.parametrize(
    "start, end, chunk_size, edges",
    [
        (0, 3, DAY, (0, 1, 2, 3)),
        (0, 3, DAY * 2, (0, 2, 3)),
        (0, 3, DAY * 9, (0, 3)),
        (0, 3, None, (0, 3)),
        (3, 3, DAY, (3, 3)),
        (3, 0, DAY, (3, 0)),
    ],
)
def test_split_time_range(start, end, chunk_size, edges):
    start, end, edges = *_days(start, end), _days(*edges)
    assert list(split_time_range(start, end, chunk_size)) == list(zip(edges, edges[1:]))


def test_chunks_give_the_same_online_values(make_store):
    store = make_store()
    recorder = _Recorder(store)
    with recorder.patch:
        store.materialize(*_days(0, 10), chunk_size=DAY * 4)

    edges = _days(0, 4, 8, 10)
    assert recorder.windows == list(zip(edges, edges[1:]))
    assert _view(store).materialization_intervals == recorder.windows
    assert _trips(store) == [109.0, 209.0]


def test_incremental_continues_after_the_last_good_chunk(make_store):
    store = make_store()
    store.materialize(*_days(0, 2))
    before = _view(store).state

    failing = _Recorder(store, fail_on_call=3)
    with failing.patch, pytest.raises(MemoryError):
        store.materialize_incremental(START + DAY * 10, chunk_size=DAY * 2)

    assert _view(store).most_recent_end_time == START + DAY * 6
    assert _view(store).state == before
    assert _trips(store) == [105.0, 205.0]

    recorder = _Recorder(store)
    with recorder.patch:
        store.materialize_incremental(START + DAY * 10)
    assert recorder.windows == [tuple(_days(6, 10))]
    assert _trips(store) == [109.0, 209.0]


def test_view_stays_materializing_until_the_last_chunk(make_store):
    store = make_store()
    store.materialize(*_days(0, 1))
    recorder = _Recorder(store)
    with recorder.patch:
        store.materialize(*_days(1, 4), chunk_size=DAY)

    # The SQL registry does not store a change of only the state, so there the view stays
    # AVAILABLE_ONLINE during any run, in chunks or not.
    sql = store.config.registry.registry_type == "sql"
    during = (
        FeatureViewState.AVAILABLE_ONLINE if sql else FeatureViewState.MATERIALIZING
    )
    assert recorder.states == [during] * 3
    assert _view(store).state == FeatureViewState.AVAILABLE_ONLINE


def test_view_changed_during_the_run_keeps_the_change(make_store):
    store = make_store()
    store.materialize(*_days(0, 1))

    def tag():
        if len(recorder.windows) == 1:
            view = store.registry.get_feature_view("stats", store.project)
            view.tags = {"owner": "someone"}
            store.registry.apply_feature_view(view, store.project)

    recorder = _Recorder(store, before_load=tag)
    with recorder.patch:
        store.materialize(*_days(1, 4), chunk_size=DAY)

    assert _view(store).tags == {"owner": "someone"}
    assert _view(store).materialization_intervals == [
        tuple(_days(0, 1)),
        *recorder.windows,
    ]


@pytest.mark.parametrize("reason", ["aggregations", "source views", "offline"])
def test_view_that_needs_the_whole_range_is_not_split(make_store, caplog, reason):
    store = make_store()
    stats = store.get_feature_view("stats")
    kwargs = {"source": stats.batch_source}
    if reason == "aggregations":
        kwargs["aggregations"] = [Aggregation(column="trips", function="sum")]
    elif reason == "source views":
        kwargs = {"source": [stats], "sink_source": stats.batch_source}
    else:
        kwargs["offline"] = True
    store.apply(
        BatchFeatureView(
            name="totals",
            entities=[store.get_entity("driver_id")],
            ttl=timedelta(days=3650),
            schema=[Field(name="sum_trips", dtype=Float64)],
            online=True,
            **kwargs,
        )
    )
    recorder = _Recorder(store, load=lambda **kwargs: None)
    with recorder.patch:
        store.materialize(*_days(0, 10), feature_views=["totals"], chunk_size=DAY)

    assert recorder.windows == [tuple(_days(0, 10))]
    assert "chunk_size is not applied to feature view totals" in caplog.text


def test_chunk_size_from_config_and_override(make_store):
    store = make_store(chunk_size="5d")
    for kwargs, count in (({}, 2), ({"chunk_size": DAY * 2}, 5)):
        recorder = _Recorder(store)
        with recorder.patch:
            store.materialize(*_days(0, 10), **kwargs)
        assert len(recorder.windows) == count


def test_disable_event_timestamp_loads_in_one_go(make_store):
    store = make_store(chunk_size="1d")
    recorder = _Recorder(store)
    with recorder.patch:
        store.materialize(*_days(0, 10), disable_event_timestamp=True)
    assert len(recorder.windows) == 1

    with pytest.raises(ValueError, match="disable_event_timestamp"):
        store.materialize(*_days(0, 10), disable_event_timestamp=True, chunk_size=DAY)


@pytest.mark.parametrize("query", ["", "?async=true"])
@pytest.mark.parametrize(
    "method, args",
    [("materialize", (0, 10)), ("materialize_incremental", (10,))],
)
def test_remote_store_sends_chunk_size_to_the_server(make_store, query, method, args):
    store = make_store()
    store.materialize(*_days(0, 1))
    recorder = _Recorder(store)
    client = TestClient(get_app(store))

    def post(endpoint, payload, query_params):
        response = client.post(f"{endpoint}{query}", json=payload)
        assert response.is_success, response.text

    remote = FeatureStore(
        config=RepoConfig(
            project="chunks",
            provider="local",
            registry=store.config.registry,
            online_store={"type": "remote", "path": "http://localhost:6566"},
            entity_key_serialization_version=3,
        )
    )
    with (
        recorder.patch,
        patch.object(remote, "_post_to_feature_server", post),
        patch("asyncio.BaseEventLoop.run_in_executor", _run_inline),
    ):
        getattr(remote, method)(*_days(*args), chunk_size=DAY * 3)

    first = 0 if len(args) == 2 else 1
    assert [start for start, _ in recorder.windows] == _days(*range(first, 10, 3))
    assert _trips(store) == [109.0, 209.0]


@pytest.mark.parametrize("value", ["6h", "360m", "PT6H", "06:00:00", 21600])
def test_chunk_size_formats(value):
    config = MaterializationConfig(chunk_size=value)
    assert config.chunk_size == timedelta(hours=6)
    # The Kubernetes engine hands the config to its workers as YAML.
    dumped = yaml.safe_load(yaml.dump(config.model_dump()))
    assert MaterializationConfig(**dumped) == config


@pytest.mark.parametrize("value", ["0h", 0, -1, "soon"])
def test_chunk_size_must_be_a_positive_duration(value):
    with pytest.raises(ValidationError):
        MaterializationConfig(chunk_size=value)


@pytest.mark.parametrize(
    "command, args, method",
    [
        (materialize_command, ["2026-01-01", "2026-01-11"], "materialize"),
        (materialize_incremental_command, ["2026-01-11"], "materialize_incremental"),
    ],
)
def test_cli_chunk_size(command, args, method):
    # The commands are run without the ``feast`` group, which sets the level of all
    # Feast loggers for the rest of the process.
    with patch("feast.cli.cli.create_feature_store") as create:
        result = CliRunner().invoke(command, [*args, "--chunk-size", "6h"])
    assert result.exit_code == 0, result.output
    call = getattr(create.return_value, method).call_args
    assert call.kwargs["chunk_size"] == timedelta(hours=6)

    result = CliRunner().invoke(command, [*args, "--chunk-size", "soon"])
    assert result.exit_code == 2
    assert "not a positive duration" in result.output
