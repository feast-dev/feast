import json
import os
import subprocess
import sys
import textwrap
from datetime import datetime, timedelta, timezone
from typing import Optional
from unittest.mock import MagicMock, mock_open, patch

import assertpy
import pandas as pd
import pyarrow as pa
import pyarrow.flight as fl
import pytest

from feast import (
    Entity,
    FeatureService,
    FeatureStore,
    FeatureView,
    Field,
    FileSource,
    PushSource,
    StreamFeatureView,
)
from feast import offline_server as offline_server_module
from feast.errors import DataSourceObjectNotFoundException, FeastPermissionError
from feast.infra.offline_stores.file_source import SavedDatasetFileStorage
from feast.infra.offline_stores.remote import (
    RemoteOfflineStore,
    RemoteOfflineStoreConfig,
    _call_exchange,
    _call_put,
    _create_retrieval_metadata,
)
from feast.labeling import LabelView
from feast.offline_server import (
    OfflineServer,
    _configure_grpc_fips,
    _init_auth_manager,
    _is_fips_enabled,
    _resolve_authorized_data_source,
)
from feast.permissions.action import AuthzedAction
from feast.repo_config import RepoConfig
from feast.types import Float64, Int64, String
from feast.value_type import ValueType


def test_create_retrieval_metadata_with_sql_string():
    """SQL string entity_df should produce a stub with empty keys and no timestamps."""
    sql = "SELECT driver_id, event_timestamp FROM driver_stats"
    metadata = _create_retrieval_metadata(
        feature_refs=["driver_hourly_stats:conv_rate"], entity_df=sql
    )
    assertpy.assert_that(metadata.features).is_equal_to(
        ["driver_hourly_stats:conv_rate"]
    )
    assertpy.assert_that(list(metadata.keys)).is_empty()
    assertpy.assert_that(metadata.min_event_timestamp).is_none()
    assertpy.assert_that(metadata.max_event_timestamp).is_none()


def test_remote_offline_store_sql_entity_df_routing():
    """RemoteOfflineStore.get_historical_features moves SQL into api_parameters."""
    sql = "SELECT driver_id, event_timestamp FROM driver_stats"

    mock_client = MagicMock()
    with patch(
        "feast.infra.offline_stores.remote.build_arrow_flight_client",
        return_value=mock_client,
    ):
        job = RemoteOfflineStore.get_historical_features(
            config=MagicMock(
                offline_store=RemoteOfflineStoreConfig(
                    type="remote", host="localhost", port=8815
                ),
                auth_config=MagicMock(type="no_auth"),
            ),
            feature_views=[],
            feature_refs=["driver_hourly_stats:conv_rate"],
            entity_df=sql,
            registry=MagicMock(),
            project="test",
            full_feature_names=False,
        )

    assertpy.assert_that(job.entity_df).is_none()
    assertpy.assert_that(job.api_parameters).contains_key("entity_df_sql")
    assertpy.assert_that(job.api_parameters["entity_df_sql"]).is_equal_to(sql)


def _make_get_historical_features_server(feature_views, enable_sql_entity_df=False):
    mock_job = MagicMock()
    mock_offline_store = MagicMock()
    mock_offline_store.get_historical_features.return_value = mock_job

    mock_store = MagicMock()
    mock_store.config.project = "test"
    mock_store.config.offline_server.enable_sql_entity_df = enable_sql_entity_df

    server = MagicMock(spec=OfflineServer)
    server.offline_store = mock_offline_store
    server.store = mock_store
    server.flights = {}
    server.list_feature_views_by_name.return_value = feature_views
    return server, mock_offline_store, mock_job


def _sql_command(feature_view_names, sql):
    return {
        "api": "get_historical_features",
        "command_id": "abc",
        "feature_view_names": feature_view_names,
        "name_aliases": [None] * len(feature_view_names),
        "feature_refs": [f"{name}:value" for name in feature_view_names],
        "project": "test",
        "full_feature_names": False,
        "entity_df_sql": sql,
    }


def test_offline_server_get_historical_features_rejects_sql_when_disabled():
    """A SQL entity_df is rejected when enable_sql_entity_df is off (the default)."""
    server, mock_offline_store, _ = _make_get_historical_features_server(
        [], enable_sql_entity_df=False
    )
    command = _sql_command([], "SELECT 1 AS entity_id")

    with pytest.raises(FeastPermissionError):
        OfflineServer.get_historical_features(server, command, key=None)

    # The SQL must never reach the offline store.
    mock_offline_store.get_historical_features.assert_not_called()


def test_offline_server_get_historical_features_rejects_sql_for_non_admin():
    """When enabled, a SQL entity_df still requires the admin-level permission."""
    server, mock_offline_store, _ = _make_get_historical_features_server(
        [], enable_sql_entity_df=True
    )
    command = _sql_command([], "SELECT 1 AS entity_id")

    # The admin (project UPDATE) permission check denies this caller.
    with patch(
        "feast.offline_server.assert_permissions",
        side_effect=FeastPermissionError("denied"),
    ):
        with pytest.raises(FeastPermissionError):
            OfflineServer.get_historical_features(server, command, key=None)

    mock_offline_store.get_historical_features.assert_not_called()


def test_offline_server_get_historical_features_allows_sql_when_enabled_for_admin():
    """A SQL entity_df runs once it is enabled and the caller passes authorization.

    Beyond the happy path, this asserts the exact authorization contract: every
    requested feature view is checked for READ_OFFLINE, and the privileged SQL
    capability is gated on the project object (not a feature view) with the
    admin-level UPDATE action.
    """
    sql = "SELECT 1 AS entity_id"
    feature_view = MagicMock()
    server, mock_offline_store, mock_job = _make_get_historical_features_server(
        [feature_view], enable_sql_entity_df=True
    )
    project_obj = server.store.registry.get_project.return_value
    command = _sql_command(["example_view"], sql)

    # Both the READ_OFFLINE loop and the admin (project UPDATE) check pass.
    with patch("feast.offline_server.assert_permissions") as mock_assert:
        result = OfflineServer.get_historical_features(server, command, key=None)

    assertpy.assert_that(result).is_equal_to(mock_job)
    _, kwargs = mock_offline_store.get_historical_features.call_args
    assertpy.assert_that(kwargs["entity_df"]).is_equal_to(sql)

    # The requested feature view is authorized for READ_OFFLINE.
    mock_assert.assert_any_call(
        resource=feature_view, actions=[AuthzedAction.READ_OFFLINE]
    )
    # The privileged SQL check is made exactly once, against the project object
    # resolved from the registry, with the admin-level UPDATE action -- never
    # against a feature view.
    update_calls = [
        call
        for call in mock_assert.call_args_list
        if call.kwargs.get("actions") == [AuthzedAction.UPDATE]
    ]
    assertpy.assert_that(update_calls).is_length(1)
    assertpy.assert_that(update_calls[0].kwargs["resource"]).is_equal_to(project_obj)


def test_get_historical_features_direct_rejects_sql_when_disabled():
    """The direct (do_exchange) entry point gates SQL entity_df too.

    get_historical_features and _get_historical_features_direct are separate entry
    points that both run _assert_historical_features_authorized. This guards the
    direct path independently so a future change to its request parsing or
    authorization flow cannot silently reopen the SQL capability.
    """
    sql = "SELECT 1 AS entity_id"
    server, mock_offline_store, _ = _make_get_historical_features_server(
        [], enable_sql_entity_df=False
    )
    command = _sql_command([], sql)

    with pytest.raises(FeastPermissionError):
        OfflineServer._get_historical_features_direct(server, command, sql)

    # The SQL must never reach the offline store on the direct path either.
    mock_offline_store.get_historical_features.assert_not_called()


def test_resolve_authorized_data_source_prefers_registry():
    """A registered data source is resolved from the registry, not the client proto.

    Authorization and execution bind to the registry's stored definition rather
    than the object parsed from the client-supplied proto.
    """
    client_proto = MagicMock(name="client_proto_data_source")
    client_proto.name = "example_source"
    registered = MagicMock(name="registered_data_source")

    store = MagicMock()
    store.get_data_source.return_value = registered

    command = {"data_source_proto": "{}"}

    with (
        patch.object(
            OfflineServer,
            "_extract_data_source_from_command",
            return_value=client_proto,
        ),
        patch("feast.offline_server.assert_permissions") as mock_assert,
    ):
        resolved = _resolve_authorized_data_source(store, command)

    store.get_data_source.assert_called_once_with("example_source")
    assertpy.assert_that(resolved).is_equal_to(registered)
    # The registry object is what gets authorized, never the client's proto.
    assertpy.assert_that(mock_assert.call_args.args[0]).is_equal_to(registered)
    assert client_proto not in mock_assert.call_args.args


def test_resolve_authorized_data_source_falls_back_when_unregistered():
    """An unregistered data source falls back to the client proto, still authorized."""
    client_proto = MagicMock(name="client_proto_data_source")
    client_proto.name = "unregistered_source"

    store = MagicMock()
    store.get_data_source.side_effect = DataSourceObjectNotFoundException(
        "unregistered_source"
    )

    command = {"data_source_proto": "{}"}

    with (
        patch.object(
            OfflineServer,
            "_extract_data_source_from_command",
            return_value=client_proto,
        ),
        patch("feast.offline_server.assert_permissions") as mock_assert,
    ):
        resolved = _resolve_authorized_data_source(store, command)

    assertpy.assert_that(resolved).is_equal_to(client_proto)
    assertpy.assert_that(mock_assert.call_args.args[0]).is_equal_to(client_proto)


def test_is_fips_enabled_returns_true():
    with patch("builtins.open", mock_open(read_data="1\n")):
        assert _is_fips_enabled() is True


def test_is_fips_enabled_returns_false():
    with patch("builtins.open", mock_open(read_data="0\n")):
        assert _is_fips_enabled() is False


def test_is_fips_enabled_missing_file():
    with patch("builtins.open", side_effect=FileNotFoundError):
        assert _is_fips_enabled() is False


def test_configure_grpc_fips_sets_cipher_suites():
    with (
        patch("feast.offline_server._is_fips_enabled", return_value=True),
        patch.dict(os.environ, {}, clear=False),
    ):
        os.environ.pop("GRPC_SSL_CIPHER_SUITES", None)
        _configure_grpc_fips()
        assert "GRPC_SSL_CIPHER_SUITES" in os.environ
        assert "AES128-GCM-SHA256" in os.environ["GRPC_SSL_CIPHER_SUITES"]
        del os.environ["GRPC_SSL_CIPHER_SUITES"]


def test_configure_grpc_fips_respects_existing_env():
    with (
        patch("feast.offline_server._is_fips_enabled", return_value=True),
        patch.dict(os.environ, {"GRPC_SSL_CIPHER_SUITES": "custom"}, clear=False),
    ):
        _configure_grpc_fips()
        assert os.environ["GRPC_SSL_CIPHER_SUITES"] == "custom"


def test_configure_grpc_fips_noop_without_fips():
    with (
        patch("feast.offline_server._is_fips_enabled", return_value=False),
        patch.dict(os.environ, {}, clear=False),
    ):
        os.environ.pop("GRPC_SSL_CIPHER_SUITES", None)
        _configure_grpc_fips()
        assert "GRPC_SSL_CIPHER_SUITES" not in os.environ


def test_module_level_fips_sets_env_before_pyarrow_import() -> None:
    """GRPC_SSL_CIPHER_SUITES must be set at module load time,
    before pyarrow.flight (which bundles gRPC) is imported.

    Uses a subprocess so pyarrow.flight is not already cached in
    sys.modules, which lets us verify the true import ordering.
    """
    script = textwrap.dedent("""\
        import faulthandler, io, os, sys

        # Capture a stalled import before the parent terminates this process.
        faulthandler.dump_traceback_later(120)

        # Intercept only /proc/sys/crypto/fips_enabled to simulate FIPS
        _real_open = open
        def _fips_open(file, *args, **kwargs):
            if str(file) == "/proc/sys/crypto/fips_enabled":
                return io.StringIO("1\\n")
            return _real_open(file, *args, **kwargs)

        import builtins
        builtins.open = _fips_open

        # Track import order to verify env var is set before pyarrow.flight
        original_import = builtins.__import__
        def tracking_import(name, *args, **kwargs):
            if name == "pyarrow.flight":
                assert "GRPC_SSL_CIPHER_SUITES" in os.environ, (
                    "GRPC_SSL_CIPHER_SUITES not set before pyarrow.flight import"
                )
            return original_import(name, *args, **kwargs)

        builtins.__import__ = tracking_import
        try:
            import feast.offline_server
            assert "GRPC_SSL_CIPHER_SUITES" in os.environ
            assert "AES128-GCM-SHA256" in os.environ["GRPC_SSL_CIPHER_SUITES"]
        finally:
            faulthandler.cancel_dump_traceback_later()
            builtins.__import__ = original_import
            builtins.open = _real_open
    """)
    env = os.environ.copy()
    env.pop("GRPC_SSL_CIPHER_SUITES", None)
    try:
        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            env=env,
            # A cold subprocess importing feast.offline_server pulls in pyarrow and
            # gRPC, which can take well over a minute on contended CI runners
            # (notably macOS). Allow generous headroom so this does not flake while
            # still catching a genuine import hang.
            timeout=300,
        )
    except subprocess.TimeoutExpired as exc:
        # TimeoutExpired captures bytes even when subprocess.run uses text=True.
        stdout = (exc.stdout or b"").decode(errors="replace")
        stderr = (exc.stderr or b"").decode(errors="replace")
        pytest.fail(
            f"Subprocess timed out after {exc.timeout}s:\n"
            f"stdout: {stdout}\nstderr: {stderr}",
            pytrace=False,
        )
    assert result.returncode == 0, (
        f"Subprocess failed:\nstdout: {result.stdout}\nstderr: {result.stderr}"
    )


# ---------------------------------------------------------------------------
# do_exchange tests — HPA-safe single-stream read path
# ---------------------------------------------------------------------------


def test_do_exchange_get_historical_features():
    """do_exchange delegates to _get_historical_features_direct for
    get_historical_features and writes the result table back."""
    import pyarrow.flight as fl

    result_table = pa.table({"col": [1, 2, 3]})
    mock_job = MagicMock()
    mock_job.to_arrow.return_value = result_table
    mock_offline_store = MagicMock()
    mock_offline_store.get_historical_features.return_value = mock_job

    mock_store = MagicMock()
    mock_store.config.project = "test"

    server = MagicMock(spec=OfflineServer)
    server.offline_store = mock_offline_store
    server.store = mock_store
    server.flights = {}
    server.list_feature_views_by_name.return_value = []
    server._validate_do_get_parameters = (
        OfflineServer._validate_do_get_parameters.__get__(server)
    )
    server._execute_read_api = OfflineServer._execute_read_api.__get__(server)
    server._get_historical_features_direct = (
        OfflineServer._get_historical_features_direct.__get__(server)
    )
    server._validate_get_historical_features_parameters = (
        OfflineServer._validate_get_historical_features_parameters.__get__(server)
    )
    server.get_historical_features = OfflineServer.get_historical_features.__get__(
        server
    )

    command = {
        "api": "get_historical_features",
        "command_id": "test-123",
        "feature_view_names": [],
        "name_aliases": [],
        "feature_refs": ["driver_hourly_stats:conv_rate"],
        "project": "test",
        "full_feature_names": False,
    }
    descriptor = fl.FlightDescriptor.for_command(json.dumps(command))

    entity_table = pa.table({"key": ["mock_key"]})
    mock_reader = MagicMock()
    mock_reader.read_all.return_value = entity_table

    mock_writer = MagicMock()

    OfflineServer.do_exchange.__wrapped__.__wrapped__(
        server, MagicMock(), descriptor, mock_reader, mock_writer
    )

    mock_writer.begin.assert_called_once_with(result_table.schema)
    mock_writer.write_table.assert_not_called()
    written = [c.args[0] for c in mock_writer.write_batch.call_args_list]
    assert pa.Table.from_batches(written).equals(result_table)


def test_do_exchange_pull_all_from_table_or_query():
    """do_exchange delegates to pull_all_from_table_or_query correctly."""
    import pyarrow.flight as fl

    result_table = pa.table({"feature": [10, 20]})
    mock_job = MagicMock()
    mock_job.to_arrow.return_value = result_table

    server = MagicMock(spec=OfflineServer)
    server.flights = {}
    server._validate_do_get_parameters = (
        OfflineServer._validate_do_get_parameters.__get__(server)
    )
    server._execute_read_api = OfflineServer._execute_read_api.__get__(server)
    server.pull_all_from_table_or_query.return_value = mock_job

    command = {
        "api": "pull_all_from_table_or_query",
        "command_id": "test-456",
        "data_source_name": "ds",
        "join_key_columns": [],
        "feature_name_columns": [],
        "timestamp_field": "ts",
        "created_timestamp_column": "",
        "start_date": "2021-01-01T00:00:00",
        "end_date": "2021-12-31T00:00:00",
    }
    descriptor = fl.FlightDescriptor.for_command(json.dumps(command))

    mock_reader = MagicMock()
    mock_reader.read_all.return_value = pa.table({"key": ["mock_key"]})
    mock_writer = MagicMock()

    OfflineServer.do_exchange.__wrapped__.__wrapped__(
        server, MagicMock(), descriptor, mock_reader, mock_writer
    )

    server.pull_all_from_table_or_query.assert_called_once()
    mock_writer.begin.assert_called_once_with(result_table.schema)
    mock_writer.write_table.assert_not_called()
    written = [c.args[0] for c in mock_writer.write_batch.call_args_list]
    assert pa.Table.from_batches(written).equals(result_table)


def test_call_exchange_sends_entity_df_and_reads_result():
    """_call_exchange sends entity data via do_exchange and reads the result."""
    import pandas as pd

    result_table = pa.table({"result": [1, 2, 3]})

    mock_writer = MagicMock()
    mock_reader = MagicMock()
    mock_reader._connection_retries = 0
    mock_reader.read_all.return_value = result_table

    mock_client = MagicMock()
    mock_client.do_exchange.return_value = (mock_writer, mock_reader)

    entity_df = pd.DataFrame(
        {"driver_id": [1, 2], "event_timestamp": ["2021-01-01", "2021-01-02"]}
    )

    table = _call_exchange(
        api="get_historical_features",
        api_parameters={
            "feature_refs": ["f1"],
            "project": "test",
            "full_feature_names": False,
            "feature_view_names": [],
            "name_aliases": [],
        },
        client=mock_client,
        entity_df=entity_df,
        table=None,
    )

    mock_client.do_exchange.assert_called_once()
    mock_writer.begin.assert_called_once()
    mock_writer.write_table.assert_called_once()
    mock_writer.done_writing.assert_called_once()
    assertpy.assert_that(table).is_equal_to(result_table)


def test_call_exchange_sends_empty_table_when_no_entity_df():
    """_call_exchange sends a stub table when entity_df and table are both None."""
    result_table = pa.table({"result": [42]})

    mock_writer = MagicMock()
    mock_reader = MagicMock()
    mock_reader._connection_retries = 0
    mock_reader.read_all.return_value = result_table

    mock_client = MagicMock()
    mock_client.do_exchange.return_value = (mock_writer, mock_reader)

    table = _call_exchange(
        api="pull_all_from_table_or_query",
        api_parameters={"data_source_name": "ds"},
        client=mock_client,
        entity_df=None,
        table=None,
    )

    mock_client.do_exchange.assert_called_once()
    mock_writer.begin.assert_called_once()
    call_args = mock_writer.write_table.call_args[0][0]
    assertpy.assert_that(call_args.column_names).contains("key")
    assertpy.assert_that(table).is_equal_to(result_table)


# ---------------------------------------------------------------------------
# Bounded Flight batches — do_get / do_exchange stay under the IPC 2GiB cap
# ---------------------------------------------------------------------------


def _encoded_size(batch: pa.RecordBatch) -> int:
    return pa.ipc.get_record_batch_size(batch)


def test_bounded_reader_splits_oversized_batches(monkeypatch):
    table = pa.table({"x": list(range(10_000)), "s": ["v" * 20] * 10_000})
    assert table.to_batches()[0].num_rows == 10_000  # one big batch
    monkeypatch.setattr(offline_server_module, "_MAX_BATCH_BYTES", 50_000)

    batches = list(offline_server_module._bounded_reader(table))

    assert len(batches) > 1
    assert all(_encoded_size(b) <= 50_000 for b in batches)
    assert pa.Table.from_batches(batches).equals(table)


def test_bounded_reader_accepts_record_batch_reader(monkeypatch):
    table = pa.table({"x": list(range(1_000))})
    monkeypatch.setattr(offline_server_module, "_MAX_BATCH_BYTES", 2_000)
    reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())

    out = offline_server_module._bounded_reader(reader)

    assert out.schema == table.schema
    assert out.read_all().equals(table)


def test_bounded_reader_is_noop_for_small_results():
    table = pa.table({"x": [1, 2, 3]})
    batches = list(offline_server_module._bounded_reader(table))
    assert len(batches) == 1 and batches[0].num_rows == 3


def test_bounded_reader_yields_single_oversized_row(monkeypatch):
    table = pa.table({"s": ["x" * 1_000]})
    monkeypatch.setattr(offline_server_module, "_MAX_BATCH_BYTES", 10)
    batches = list(offline_server_module._bounded_reader(table))
    assert [b.num_rows for b in batches] == [1]


def test_do_get_streams_through_bounded_reader():
    table = pa.table({"x": [1, 2, 3]})
    key = ("cmd", json.dumps({"api": "pull_all_from_table_or_query"}), ())
    server = MagicMock(spec=OfflineServer)
    server.flights = {key: object()}
    server._execute_read_api.return_value = table
    raw_do_get = OfflineServer.do_get.__wrapped__.__wrapped__

    with patch(
        "feast.offline_server._bounded_reader",
        wraps=offline_server_module._bounded_reader,
    ) as bounded:
        stream = raw_do_get(server, None, fl.Ticket(str(key).encode()))

    bounded.assert_called_once_with(table)
    assert isinstance(stream, fl.RecordBatchStream)
    assert key not in server.flights


def test_do_exchange_writes_bounded_batches(monkeypatch):
    table = pa.table({"x": list(range(1_000))})
    monkeypatch.setattr(offline_server_module, "_MAX_BATCH_BYTES", 2_000)
    server = MagicMock(spec=OfflineServer)
    server._execute_read_api.return_value = table
    descriptor = fl.FlightDescriptor.for_command(
        json.dumps({"api": "pull_all_from_table_or_query"})
    )
    reader = MagicMock()
    reader.read_all.return_value = pa.table({"key": [1]})
    writer = MagicMock()
    raw_do_exchange = OfflineServer.do_exchange.__wrapped__.__wrapped__

    raw_do_exchange(server, None, descriptor, reader, writer)

    writer.begin.assert_called_once_with(table.schema)
    writer.write_table.assert_not_called()
    written = [c.args[0] for c in writer.write_batch.call_args_list]
    assert len(written) > 1
    assert pa.Table.from_batches(written).equals(table)


def test_split_oversized_recurses_on_two_row_batch(monkeypatch):
    """A 2-row oversized batch must still terminate: // 2 gives 1 + 1, not an
    infinite loop under a mutated divisor."""
    monkeypatch.setattr(offline_server_module, "_MAX_BATCH_BYTES", 10)
    batch = pa.record_batch({"s": pa.array(["x" * 1_000] * 2)})

    batches = list(offline_server_module._split_oversized(batch))

    assert [b.num_rows for b in batches] == [1, 1]


def test_split_oversized_passes_through_empty_batch(monkeypatch):
    """A 0-row batch must short-circuit on num_rows <= 1, not fall through to
    the size check (which would recurse forever on slice(0, 0))."""
    batch = pa.record_batch({"x": pa.array([], type=pa.int64())})
    monkeypatch.setattr(offline_server_module, "_MAX_BATCH_BYTES", 0)
    assert pa.ipc.get_record_batch_size(batch) > 0

    batches = list(offline_server_module._split_oversized(batch))

    assert len(batches) == 1
    assert batches[0].num_rows == 0


def test_split_oversized_computes_integer_half(monkeypatch):
    """half = batch.num_rows // 2 must stay integer division: a real pyarrow
    RecordBatch.slice() silently truncates a float length/offset to the same
    value, so that path can't distinguish `//` from `/` here. Use a
    duck-typed fake that records the exact slice() arguments instead."""

    class _RecordingBatch:
        def __init__(self, num_rows):
            self.num_rows = num_rows
            self.slice_calls = []

        def slice(self, offset, length=None):
            self.slice_calls.append((offset, length))
            return _RecordingBatch(1)  # terminate recursion on the next call

    monkeypatch.setattr(
        offline_server_module.pa.ipc, "get_record_batch_size", lambda b: 2**31
    )
    batch = _RecordingBatch(2)

    list(offline_server_module._split_oversized(batch))

    assert batch.slice_calls == [(0, 1), (1, None)]
    assert all(
        isinstance(v, int) for call in batch.slice_calls for v in call if v is not None
    )


def test_split_oversized_respects_exact_cap_boundary(monkeypatch):
    """A batch encoded at exactly _MAX_BATCH_BYTES must not be split (<=, not <)."""
    batch = pa.record_batch({"x": pa.array([1, 2])})
    monkeypatch.setattr(
        offline_server_module.pa.ipc,
        "get_record_batch_size",
        lambda b: 1_500_000_000,
    )

    batches = list(offline_server_module._split_oversized(batch))

    assert len(batches) == 1
    assert batches[0].num_rows == 2


def test_split_oversized_splits_one_byte_over_cap(monkeypatch):
    """A batch encoded one byte over the real cap must be split."""
    batch = pa.record_batch({"x": pa.array([1, 2])})
    monkeypatch.setattr(
        offline_server_module.pa.ipc,
        "get_record_batch_size",
        lambda b: 1_500_000_001,
    )

    batches = list(offline_server_module._split_oversized(batch))

    assert [b.num_rows for b in batches] == [1, 1]


# ---------------------------------------------------------------------------
# Join key maps of feature service projections over the remote offline store
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name_alias",
    [
        # The projection remaps the join key without an alias.
        None,
        # Another feature service uses the same alias for a different view.
        "origin",
    ],
)
def test_remote_historical_features_use_the_projection_join_key_map(
    tmp_path, name_alias: Optional[str]
) -> None:
    now = datetime.now(tz=timezone.utc).replace(microsecond=0)
    location_path = str(tmp_path / "location.parquet")
    pd.DataFrame(
        {
            "location_id": [1, 2],
            "temperature": [10.0, 20.0],
            "event_timestamp": [now - timedelta(hours=1)] * 2,
        }
    ).to_parquet(location_path)
    zone_path = str(tmp_path / "zone.parquet")
    pd.DataFrame(
        {
            "zone_id": [1],
            "demand": [5.0],
            "event_timestamp": [now - timedelta(hours=1)],
        }
    ).to_parquet(zone_path)

    location = Entity(
        name="location", join_keys=["location_id"], value_type=ValueType.INT64
    )
    zone = Entity(name="zone", join_keys=["zone_id"], value_type=ValueType.INT64)
    location_stats = FeatureView(
        name="location_stats",
        entities=[location],
        ttl=timedelta(days=1),
        schema=[
            Field(name="location_id", dtype=Int64),
            Field(name="temperature", dtype=Float64),
        ],
        source=FileSource(
            name="location_source",
            path=location_path,
            timestamp_field="event_timestamp",
        ),
    )
    zone_stats = FeatureView(
        name="zone_stats",
        entities=[zone],
        ttl=timedelta(days=1),
        schema=[
            Field(name="zone_id", dtype=Int64),
            Field(name="demand", dtype=Float64),
        ],
        source=FileSource(
            name="zone_source", path=zone_path, timestamp_field="event_timestamp"
        ),
    )
    trip_view = location_stats.with_name(name_alias) if name_alias else location_stats
    trips = FeatureService(
        name="trips",
        features=[trip_view.with_join_key_map({"location_id": "origin_id"})],
    )
    zones = FeatureService(
        name="zones",
        features=[
            zone_stats.with_name("origin").with_join_key_map({"zone_id": "origin_id"})
        ],
    )

    def repo_config(offline_store) -> RepoConfig:
        return RepoConfig(
            project="remote_join_key_map",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
            offline_store=offline_store,
            entity_key_serialization_version=3,
            repo_path=str(tmp_path),
        )

    store = FeatureStore(config=repo_config({"type": "file"}))
    store.apply([location, zone, location_stats, zone_stats, trips, zones])
    entity_df = pd.DataFrame({"origin_id": [1, 2], "event_timestamp": [now, now]})
    local_df = store.get_historical_features(
        entity_df=entity_df, features=store.get_feature_service("trips")
    ).to_df()

    _init_auth_manager(store=store)
    server = OfflineServer(store=store, location="grpc+tcp://localhost:0")
    try:
        remote_store = FeatureStore(
            config=repo_config(
                RemoteOfflineStoreConfig(
                    type="remote", host="localhost", port=server.port
                )
            )
        )
        remote_df = remote_store.get_historical_features(
            entity_df=entity_df, features=remote_store.get_feature_service("trips")
        ).to_df()
    finally:
        server.shutdown()

    expected = [(1, 10.0), (2, 20.0)]
    assert sorted(zip(local_df["origin_id"], local_df["temperature"])) == expected
    assert sorted(zip(remote_df["origin_id"], remote_df["temperature"])) == expected


@pytest.fixture
def stores_with_every_view_type(tmp_path):
    """The same repo, read directly and through an offline server."""
    event_timestamp = datetime.now(tz=timezone.utc).replace(microsecond=0)

    def push_source(name: str, **columns) -> PushSource:
        path = str(tmp_path / f"{name}.parquet")
        pd.DataFrame(
            {
                "driver_id": [1, 2],
                "event_timestamp": [event_timestamp - timedelta(hours=1)] * 2,
                **columns,
            }
        ).to_parquet(path)
        return PushSource(
            name=name,
            batch_source=FileSource(
                name=f"{name}_batch", path=path, timestamp_field="event_timestamp"
            ),
        )

    driver = Entity(name="driver", join_keys=["driver_id"], value_type=ValueType.INT64)
    clicks = StreamFeatureView(
        name="driver_clicks",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[Field(name="clicks", dtype=Int64)],
        source=push_source("clicks", clicks=[5, 6]),
    )
    labels = LabelView(
        name="driver_labels",
        entities=[driver],
        ttl=timedelta(days=1),
        schema=[
            Field(name="driver_id", dtype=Int64),
            Field(name="reward", dtype=String),
            Field(name="labeler", dtype=String),
        ],
        source=push_source("labels", reward=["good", "bad"], labeler=["a", "a"]),
    )
    services = [
        FeatureService(name="aliased_stream_view", features=[clicks.with_name("web")]),
        FeatureService(name="label_view", features=[labels]),
    ]

    def repo_config(offline_store) -> RepoConfig:
        return RepoConfig(
            project="remote_view_types",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
            offline_store=offline_store,
            entity_key_serialization_version=3,
            repo_path=str(tmp_path),
        )

    store = FeatureStore(config=repo_config({"type": "file"}))
    store.apply([driver, clicks, labels, *services])
    _init_auth_manager(store=store)
    server = OfflineServer(store=store, location="grpc+tcp://localhost:0")
    remote_store = FeatureStore(
        config=repo_config(
            RemoteOfflineStoreConfig(type="remote", host="localhost", port=server.port)
        )
    )
    try:
        yield store, remote_store, event_timestamp
    finally:
        server.shutdown()


@pytest.mark.parametrize(
    "service_name, column, expected",
    [
        ("aliased_stream_view", "web__clicks", [(1, 5), (2, 6)]),
        ("label_view", "driver_labels__reward", [(1, "good"), (2, "bad")]),
    ],
)
def test_remote_historical_features_find_every_view_type(
    stores_with_every_view_type, service_name, column, expected
) -> None:
    store, remote_store, event_timestamp = stores_with_every_view_type
    entity_df = pd.DataFrame(
        {"driver_id": [1, 2], "event_timestamp": [event_timestamp] * 2}
    )

    for fs in (store, remote_store):
        df = fs.get_historical_features(
            entity_df=entity_df,
            features=fs.get_feature_service(service_name),
            full_feature_names=True,
        ).to_df()
        assert sorted(zip(df["driver_id"], df[column])) == expected


def test_remote_write_to_a_label_view(stores_with_every_view_type) -> None:
    store, remote_store, event_timestamp = stores_with_every_view_type

    remote_store.write_to_offline_store(
        "driver_labels",
        pd.DataFrame(
            {
                "driver_id": [1],
                "event_timestamp": [event_timestamp],
                "reward": ["bad"],
                "labeler": ["b"],
            }
        ),
    )

    labels = pd.read_parquet(store.get_label_view("driver_labels").batch_source.path)
    assert sorted(zip(labels["driver_id"], labels["reward"], labels["labeler"])) == [
        (1, "bad", "b"),
        (1, "good", "a"),
        (2, "bad", "a"),
    ]


@pytest.fixture
def pull_persist_stores(tmp_path):
    """A repo with a source and a persist destination, and a remote client for it."""
    now = datetime.now(tz=timezone.utc).replace(microsecond=0)

    def file_source(filename: str, driver_ids: list) -> FileSource:
        path = str(tmp_path / filename)
        pd.DataFrame(
            {
                "driver_id": driver_ids,
                "rate": [0.5] * len(driver_ids),
                "event_timestamp": [now - timedelta(hours=1)] * len(driver_ids),
            }
        ).to_parquet(path)
        # Named after its path, like the data source of a SavedDatasetFileStorage.
        return FileSource(path=path, timestamp_field="event_timestamp")

    def repo_config(offline_store) -> RepoConfig:
        return RepoConfig(
            project="remote_persist",
            registry=str(tmp_path / "registry.db"),
            provider="local",
            online_store={"type": "sqlite", "path": str(tmp_path / "online.db")},
            offline_store=offline_store,
            entity_key_serialization_version=3,
            repo_path=str(tmp_path),
        )

    source = file_source("source.parquet", [1, 2])
    destination = file_source("destination.parquet", [9])
    store = FeatureStore(config=repo_config({"type": "file"}))
    store.apply([source, destination])
    _init_auth_manager(store=store)
    server = OfflineServer(store=store, location="grpc+tcp://localhost:0")
    config = repo_config(
        RemoteOfflineStoreConfig(type="remote", host="localhost", port=server.port)
    )
    try:
        yield config, source, destination, now
    finally:
        server.shutdown()


def _remote_pull(api: str, config: RepoConfig, source: FileSource, now: datetime):
    return getattr(RemoteOfflineStore, api)(
        config=config,
        data_source=source,
        join_key_columns=["driver_id"],
        feature_name_columns=["rate"],
        timestamp_field="event_timestamp",
        created_timestamp_column=None,
        start_date=now - timedelta(days=1),
        end_date=now,
    )


_PULL_APIS = ["pull_latest_from_table_or_query", "pull_all_from_table_or_query"]


@pytest.mark.parametrize("api", _PULL_APIS)
def test_remote_persist_of_a_pull_writes_to_the_destination(
    pull_persist_stores, api
) -> None:
    config, source, destination, now = pull_persist_stores
    with open(source.path, "rb") as f:
        source_before = f.read()

    _remote_pull(api, config, source, now).persist(
        SavedDatasetFileStorage(path=destination.path), allow_overwrite=True
    )

    with open(source.path, "rb") as f:
        assert f.read() == source_before
    assert sorted(pd.read_parquet(destination.path)["driver_id"]) == [1, 2]


@pytest.mark.parametrize("api", _PULL_APIS)
def test_persist_rejects_a_pull_without_a_separate_destination(
    pull_persist_stores, api
) -> None:
    """Older clients replace the destination with the source of the pull."""
    config, source, destination, now = pull_persist_stores
    with open(source.path, "rb") as f:
        source_before = f.read()
    job = _remote_pull(api, config, source, now)

    with pytest.raises(Exception, match="Upgrade the Feast client"):
        _call_put(
            api="persist",
            api_parameters={
                "allow_overwrite": True,
                "timeout": None,
                **job.api_parameters,
                "retrieve_func": api,
            },
            client=job.client,
            entity_df=None,
            table=None,
        )

    with open(source.path, "rb") as f:
        assert f.read() == source_before
