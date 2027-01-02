import ast
import copy
import json
import logging
import os
import signal
import sys
import threading
import traceback
from datetime import datetime
from typing import Any, Dict, Iterator, List, Optional, Union, cast

_FIPS_CIPHER_SUITES = ":".join(
    [
        "ECDHE-RSA-AES128-GCM-SHA256",
        "ECDHE-RSA-AES256-GCM-SHA384",
        "ECDHE-ECDSA-AES128-GCM-SHA256",
        "ECDHE-ECDSA-AES256-GCM-SHA384",
        "AES128-GCM-SHA256",
        "AES256-GCM-SHA384",
    ]
)


def _is_fips_enabled() -> bool:
    try:
        with open("/proc/sys/crypto/fips_enabled") as f:
            return f.read().strip() == "1"
    except (FileNotFoundError, PermissionError, OSError):
        return False


def _configure_grpc_fips() -> bool:
    if _is_fips_enabled() and "GRPC_SSL_CIPHER_SUITES" not in os.environ:
        os.environ["GRPC_SSL_CIPHER_SUITES"] = _FIPS_CIPHER_SUITES
        return True
    return False


# On FIPS-enabled systems (notably IBM Power ppc64le), gRPC reads
# GRPC_SSL_CIPHER_SUITES during shared-library initialization.  The env var
# must be set before any gRPC-linked module (pyarrow.flight) is imported.
_fips_configured = _configure_grpc_fips()

import click  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.flight as fl  # noqa: E402
from google.protobuf.json_format import Parse  # noqa: E402

from feast import FeatureStore, FeatureView, utils  # noqa: E402
from feast.arrow_error_handler import (  # noqa: E402
    arrow_server_error_handling_decorator,
)
from feast.data_source import DataSource  # noqa: E402
from feast.errors import (  # noqa: E402
    DataSourceObjectNotFoundException,
    FeastPermissionError,
    FeatureViewNotFoundException,
)
from feast.feature_logging import FeatureServiceLoggingSource  # noqa: E402
from feast.feature_view import DUMMY_ENTITY_NAME  # noqa: E402
from feast.infra.offline_stores.offline_utils import (  # noqa: E402
    get_offline_store_from_config,
    resolve_offline_write_view,
)
from feast.permissions.action import AuthzedAction  # noqa: E402
from feast.permissions.security_manager import assert_permissions  # noqa: E402
from feast.permissions.server.arrow import (  # noqa: E402
    AuthorizationMiddlewareFactory,
    inject_user_details_decorator,
)
from feast.permissions.server.utils import (  # noqa: E402
    AuthManagerType,
    ServerType,
    init_auth_manager,
    init_security_manager,
    str_to_auth_manager_type,
)
from feast.protos.feast.core.DataSource_pb2 import (  # noqa: E402
    DataSource as DataSourceProto,
)
from feast.saved_dataset import SavedDatasetStorage  # noqa: E402

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

if _fips_configured:
    logger.info("FIPS mode detected, configured FIPS-compliant gRPC cipher suites.")


# Arrow Flight/IPC refuses to send any single RecordBatch above 2GiB
# ("Cannot send record batches exceeding 2GiB yet"); stay well under it.
_MAX_BATCH_BYTES = 1_500_000_000


def _split_oversized(batch: pa.RecordBatch) -> Iterator[pa.RecordBatch]:
    if batch.num_rows <= 1 or pa.ipc.get_record_batch_size(batch) <= _MAX_BATCH_BYTES:
        yield batch
        return
    half = batch.num_rows // 2
    yield from _split_oversized(batch.slice(0, half))
    yield from _split_oversized(batch.slice(half))


def _bounded_reader(
    data: Union[pa.Table, pa.RecordBatchReader],
) -> pa.RecordBatchReader:
    """Re-batch a result so no single RecordBatch exceeds _MAX_BATCH_BYTES."""
    batches = data.to_batches() if isinstance(data, pa.Table) else data
    return pa.RecordBatchReader.from_batches(
        data.schema, (part for batch in batches for part in _split_oversized(batch))
    )


def _assert_historical_features_authorized(
    store: FeatureStore, project: str, feature_views: list, entity_df: Any
) -> None:
    for feature_view in feature_views:
        assert_permissions(resource=feature_view, actions=[AuthzedAction.READ_OFFLINE])

    # A SQL-string entity_df is executed by the offline store under its own
    # warehouse credentials and is not constrained to the requested feature
    # views' sources. It is therefore a privileged capability: disabled unless
    # explicitly enabled, and then restricted to admin-level (project UPDATE)
    # callers rather than any single READ_OFFLINE grant.
    if isinstance(entity_df, str):
        if not store.config.offline_server.enable_sql_entity_df:
            raise FeastPermissionError(
                "SQL string entity_df is not enabled on this offline server. "
                "Set offline_server.enable_sql_entity_df: true in feature_store.yaml "
                "to allow it."
            )
        project_obj = store.registry.get_project(name=project, allow_cache=True)
        assert_permissions(resource=project_obj, actions=[AuthzedAction.UPDATE])


def _resolve_authorized_data_source(store: FeatureStore, command: dict) -> DataSource:
    requested = OfflineServer._extract_data_source_from_command(command)
    try:
        data_source = store.get_data_source(requested.name)
    except DataSourceObjectNotFoundException:
        data_source = requested
    assert_permissions(data_source, actions=[AuthzedAction.READ_OFFLINE])
    return data_source


class OfflineServer(fl.FlightServerBase):
    def __init__(
        self,
        store: FeatureStore,
        location: str,
        host: str = "localhost",
        tls_certificates: List = [],
        **kwargs,
    ):
        super(OfflineServer, self).__init__(
            location=location,
            middleware=self.arrow_flight_auth_middleware(
                str_to_auth_manager_type(store.config.auth_config.type)
            ),
            tls_certificates=tls_certificates,
            verify_client=False,  # this is needed for when we don't need mTLS
            **kwargs,
        )
        self._location = location
        # A dictionary of configured flights, e.g. API calls received and not yet served
        self.flights: Dict[str, Any] = {}
        self.store = store
        self.offline_store = get_offline_store_from_config(store.config.offline_store)
        self.host = host
        self.tls_certificates = tls_certificates

    def arrow_flight_auth_middleware(
        self,
        auth_type: AuthManagerType,
    ) -> dict[str, fl.ServerMiddlewareFactory]:
        """
        A dictionary with the configured middlewares to support extracting the user details when the authorization manager is defined.
        The authorization middleware key is `auth`.

        Returns:
            dict[str, fl.ServerMiddlewareFactory]: Optional dictionary of middlewares. If the authorization type is set to `NONE`, it returns an empty dict.
        """

        if auth_type == AuthManagerType.NONE:
            return {}

        return {
            "auth": AuthorizationMiddlewareFactory(),
        }

    @classmethod
    def descriptor_to_key(self, descriptor: fl.FlightDescriptor):
        return (
            descriptor.descriptor_type.value,
            descriptor.command,
            tuple(descriptor.path or tuple()),
        )

    def _make_flight_info(self, key: Any, descriptor: fl.FlightDescriptor):
        if len(self.tls_certificates) != 0:
            location = fl.Location.for_grpc_tls(self.host, self.port)
        else:
            location = fl.Location.for_grpc_tcp(self.host, self.port)
        endpoints = [
            fl.FlightEndpoint(repr(key), [location]),
        ]
        schema = pa.schema([])

        return fl.FlightInfo(schema, descriptor, endpoints, -1, -1)

    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def list_flights(self, context: fl.ServerCallContext, criteria: bytes):
        for key, table in self.flights.items():
            if key[1] is not None:
                descriptor = fl.FlightDescriptor.for_command(key[1])
            else:
                descriptor = fl.FlightDescriptor.for_path(*key[2])

            yield self._make_flight_info(key, descriptor)

    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def get_flight_info(
        self, context: fl.ServerCallContext, descriptor: fl.FlightDescriptor
    ):
        key = OfflineServer.descriptor_to_key(descriptor)
        if key in self.flights:
            return self._make_flight_info(key, descriptor)
        raise KeyError("Flight not found.")

    # Expects to receive request parameters and stores them in the flights dictionary
    # Indexed by the unique command
    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def do_put(
        self,
        context: fl.ServerCallContext,
        descriptor: fl.FlightDescriptor,
        reader: fl.MetadataRecordBatchReader,
        writer: fl.FlightMetadataWriter,
    ):
        key = OfflineServer.descriptor_to_key(descriptor)
        command = json.loads(key[1])
        if "api" in command:
            data = reader.read_all()
            logger.debug(f"do_put: command is{command}, data is {data}")
            self.flights[key] = data

            self._call_api(command["api"], command, key)
        else:
            logger.warning(f"No 'api' field in command: {command}")

    def _call_api(self, api: str, command: dict, key: str):
        assert api is not None, "api can not be empty"

        remove_data = False
        try:
            if api == OfflineServer.offline_write_batch.__name__:
                self.offline_write_batch(command, key)
                remove_data = True
            elif api == OfflineServer.write_logged_features.__name__:
                self.write_logged_features(command, key)
                remove_data = True
            elif api == OfflineServer.persist.__name__:
                self.persist(command, key)
                remove_data = True
            elif api == OfflineServer.validate_data_source.__name__:
                self.validate_data_source(command)
                remove_data = True
        except Exception as e:
            remove_data = True
            logger.exception(e)
            traceback.print_exc()
            raise e
        finally:
            if remove_data:
                # Get service is consumed, so we clear the corresponding flight and data
                del self.flights[key]

    def get_feature_view_by_name(
        self,
        fv_name: str,
        name_alias: str,
        project: str,
        join_key_map: Optional[Dict[str, str]] = None,
    ) -> FeatureView:
        """
        Retrieves a feature view of any type by name, including label views.

        Args:
            fv_name: Name of feature view
            name_alias: Alias to be applied to the projection of the registered view
            project: Feast project that this feature view belongs to
            join_key_map: The join key map of the client's projection. None for
                clients that do not send it.

        Returns:
            Returns either the specified feature view, or raises an exception if
            none is found
        """
        try:
            fv = self.store.registry.get_any_feature_view(name=fv_name, project=project)
        except FeatureViewNotFoundException:
            logger.error(
                f"Cannot find any FeatureView by name {fv_name} in project {project}"
            )
            raise
        if name_alias is not None:
            projection = None
            for fs in self.store.registry.list_feature_services(project=project):
                for p in fs.feature_view_projections:
                    if p.name == fv_name and p.name_alias == name_alias:
                        logger.debug(
                            f"Found matching FeatureService {fs.name} with projection {p}"
                        )
                        projection = copy.copy(p)
            # Services that were not applied and older model versions are not in that
            # list, and can use the same alias for other features.
            if projection is None:
                projection = copy.copy(fv.projection)
                projection.name_alias = name_alias
            else:
                utils._merge_projection_features(projection, fv.projection)
            fv = fv.with_projection(projection)
        # The alias alone does not say which join key map the client used: a
        # projection can remap join keys without an alias, and several feature
        # services can reuse one alias with different maps. Label views do not
        # support join key maps.
        if join_key_map is not None and isinstance(fv, FeatureView):
            fv = fv.with_join_key_map(join_key_map)
        return cast(FeatureView, fv)

    def list_feature_views_by_name(
        self,
        feature_view_names: List[str],
        name_aliases: List[str],
        project: str,
        join_key_maps: Optional[List[Dict[str, str]]] = None,
    ) -> List[FeatureView]:
        return [
            remove_dummies(
                self.get_feature_view_by_name(
                    fv_name=fv_name,
                    name_alias=name_aliases[index],
                    project=project,
                    join_key_map=join_key_maps[index] if join_key_maps else None,
                )
            )
            for index, fv_name in enumerate(feature_view_names)
        ]

    def _validate_do_get_parameters(self, command: dict):
        assert "api" in command, "api parameter is mandatory"

    # Extracts the API parameters from the flights dictionary, delegates the execution to the FeatureStore instance
    # and returns the stream of data
    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def do_get(self, context: fl.ServerCallContext, ticket: fl.Ticket):
        key = ast.literal_eval(ticket.ticket.decode())
        if key not in self.flights:
            logger.error(f"Unknown key {key}")
            return None

        command = json.loads(key[1])

        self._validate_do_get_parameters(command)

        api = command["api"]
        logger.debug(f"get command is {command}")
        logger.debug(f"requested api is {api}")
        try:
            table = self._execute_read_api(api, command, key)
        except Exception as e:
            logger.exception(e)
            traceback.print_exc()
            raise e

        # Get service is consumed, so we clear the corresponding flight and data
        del self.flights[key]
        return fl.RecordBatchStream(_bounded_reader(table))

    @inject_user_details_decorator
    @arrow_server_error_handling_decorator
    def do_exchange(
        self,
        context: fl.ServerCallContext,
        descriptor: fl.FlightDescriptor,
        reader: fl.MetadataRecordBatchReader,
        writer: fl.MetadataRecordBatchWriter,
    ):
        """Handle read APIs in a single bidirectional stream.

        Unlike the legacy do_put → get_flight_info → do_get flow (which stores
        intermediate state in ``self.flights`` between calls), ``do_exchange``
        receives the entity data **and** returns the query results within one
        gRPC stream.  This makes the offline server compatible with multiple
        replicas / HPA because no cross-call in-memory state is required.
        """
        key = OfflineServer.descriptor_to_key(descriptor)
        command = json.loads(key[1])
        self._validate_do_get_parameters(command)
        api = command["api"]

        logger.debug(f"do_exchange: api={api}, command={command}")

        # Read the entity data sent by the client on this stream.
        data = reader.read_all()

        # For get_historical_features the entity table must be converted to a
        # pandas DataFrame and passed in via the ``key`` mechanism.  Other read
        # APIs do not use entity data so we can call them directly.
        try:
            if api == OfflineServer.get_historical_features.__name__:
                entity_df = pa.Table.to_pandas(data)
                if len(entity_df.columns) == 1 and "key" in entity_df.columns:
                    entity_df = None
                if entity_df is None and "entity_df_sql" in command:
                    entity_df = command["entity_df_sql"]
                table = self._get_historical_features_direct(
                    command, entity_df
                ).to_arrow()
            else:
                table = self._execute_read_api(api, command, key=None)
        except Exception as e:
            logger.exception(e)
            traceback.print_exc()
            raise e

        bounded = _bounded_reader(table)
        writer.begin(bounded.schema)
        for batch in bounded:
            writer.write_batch(batch)

    def _execute_read_api(
        self, api: str, command: dict, key: Optional[str] = None
    ) -> pa.Table:
        """Dispatch a read API call and return the result as an Arrow table."""
        if api == OfflineServer.get_historical_features.__name__:
            return self.get_historical_features(command, key).to_arrow()
        elif api == OfflineServer.pull_all_from_table_or_query.__name__:
            return self.pull_all_from_table_or_query(command).to_arrow()
        elif api == OfflineServer.pull_latest_from_table_or_query.__name__:
            return self.pull_latest_from_table_or_query(command).to_arrow()
        elif (
            api
            == OfflineServer.get_table_column_names_and_types_from_data_source.__name__
        ):
            return self.get_table_column_names_and_types_from_data_source(command)
        else:
            raise NotImplementedError(f"Unknown read API: {api}")

    def _get_historical_features_direct(self, command: dict, entity_df):
        """Run get_historical_features without relying on self.flights."""
        self._validate_get_historical_features_parameters(command, key=None)

        feature_view_names = command["feature_view_names"]
        name_aliases = command["name_aliases"]
        feature_refs = command["feature_refs"]
        project = command["project"]
        full_feature_names = command["full_feature_names"]

        feature_views = self.list_feature_views_by_name(
            feature_view_names=feature_view_names,
            name_aliases=name_aliases,
            project=project,
            join_key_maps=command.get("join_key_maps"),
        )

        _assert_historical_features_authorized(
            self.store, project, feature_views, entity_df
        )

        kwargs = {}
        if "start_date" in command and command["start_date"] is not None:
            kwargs["start_date"] = utils.make_tzaware(
                datetime.fromisoformat(command["start_date"])
            )
        if "end_date" in command and command["end_date"] is not None:
            kwargs["end_date"] = utils.make_tzaware(
                datetime.fromisoformat(command["end_date"])
            )

        return self.offline_store.get_historical_features(
            config=self.store.config,
            feature_views=feature_views,
            feature_refs=feature_refs,
            entity_df=entity_df,
            registry=self.store.registry,
            project=project,
            full_feature_names=full_feature_names,
            **kwargs,
        )

    def _validate_offline_write_batch_parameters(self, command: dict):
        assert "feature_view_names" in command, (
            "feature_view_names is a mandatory parameter"
        )
        assert "name_aliases" in command, "name_aliases is a mandatory parameter"

        feature_view_names = command["feature_view_names"]
        assert len(feature_view_names) == 1, (
            "feature_view_names list should only have one item"
        )

        name_aliases = command["name_aliases"]
        assert len(name_aliases) == 1, "name_aliases list should only have one item"

    def offline_write_batch(self, command: dict, key: str):
        self._validate_offline_write_batch_parameters(command)

        feature_view_names = command["feature_view_names"]
        name_aliases = command["name_aliases"]

        project = self.store.config.project
        feature_views = self.list_feature_views_by_name(
            feature_view_names=feature_view_names,
            name_aliases=name_aliases,
            project=project,
        )

        assert len(feature_views) == 1, "incorrect feature view"
        table = self.flights[key]
        self.offline_store.offline_write_batch(
            self.store.config,
            resolve_offline_write_view(
                cast(
                    FeatureView,
                    assert_permissions(
                        feature_views[0], actions=[AuthzedAction.WRITE_OFFLINE]
                    ),
                )
            ),
            table,
            command["progress"],
        )

    def _validate_write_logged_features_parameters(self, command: dict):
        assert "feature_service_name" in command

    def write_logged_features(self, command: dict, key: str):
        self._validate_write_logged_features_parameters(command)
        table = self.flights[key]
        feature_service = self.store.get_feature_service(
            command["feature_service_name"]
        )

        assert feature_service.logging_config is not None, (
            "feature service must have logging_config set"
        )

        assert_permissions(
            resource=feature_service,
            actions=[AuthzedAction.WRITE_OFFLINE],
        )
        self.offline_store.write_logged_features(
            config=self.store.config,
            data=table,
            source=FeatureServiceLoggingSource(
                feature_service, self.store.config.project
            ),
            logging_config=feature_service.logging_config,
            registry=self.store.registry,
        )

    def _validate_pull_all_from_table_or_query_parameters(self, command: dict):
        assert "data_source_name" in command, (
            "data_source_name is a mandatory parameter"
        )
        assert "join_key_columns" in command, (
            "join_key_columns is a mandatory parameter"
        )
        assert "feature_name_columns" in command, (
            "feature_name_columns is a mandatory parameter"
        )
        assert "timestamp_field" in command, "timestamp_field is a mandatory parameter"
        assert "start_date" in command, "start_date is a mandatory parameter"
        assert "end_date" in command, "end_date is a mandatory parameter"

    def pull_all_from_table_or_query(self, command: dict):
        self._validate_pull_all_from_table_or_query_parameters(command)
        data_source = self.store.get_data_source(command["data_source_name"])
        assert_permissions(data_source, actions=[AuthzedAction.READ_OFFLINE])

        return self.offline_store.pull_all_from_table_or_query(
            config=self.store.config,
            data_source=data_source,
            join_key_columns=command["join_key_columns"],
            feature_name_columns=command["feature_name_columns"],
            created_timestamp_column=command["created_timestamp_column"],
            timestamp_field=command["timestamp_field"],
            start_date=utils.make_tzaware(
                datetime.fromisoformat(command["start_date"])
            ),
            end_date=utils.make_tzaware(datetime.fromisoformat(command["end_date"])),
        )

    def _validate_pull_latest_from_table_or_query_parameters(self, command: dict):
        assert "data_source_name" in command, (
            "data_source_name is a mandatory parameter"
        )
        assert "join_key_columns" in command, (
            "join_key_columns is a mandatory parameter"
        )
        assert "feature_name_columns" in command, (
            "feature_name_columns is a mandatory parameter"
        )
        assert "timestamp_field" in command, "timestamp_field is a mandatory parameter"
        assert "start_date" in command, "start_date is a mandatory parameter"
        assert "end_date" in command, "end_date is a mandatory parameter"

    def pull_latest_from_table_or_query(self, command: dict):
        self._validate_pull_latest_from_table_or_query_parameters(command)
        data_source = self.store.get_data_source(command["data_source_name"])
        assert_permissions(resource=data_source, actions=[AuthzedAction.READ_OFFLINE])
        return self.offline_store.pull_latest_from_table_or_query(
            self.store.config,
            data_source,
            command["join_key_columns"],
            command["feature_name_columns"],
            command["timestamp_field"],
            command["created_timestamp_column"],
            utils.make_tzaware(datetime.fromisoformat(command["start_date"])),
            utils.make_tzaware(datetime.fromisoformat(command["end_date"])),
        )

    @arrow_server_error_handling_decorator
    def list_actions(self, context):
        return [
            (
                OfflineServer.offline_write_batch.__name__,
                "Writes the specified arrow table to the data source underlying the specified feature view.",
            ),
            (
                OfflineServer.write_logged_features.__name__,
                "Writes logged features to a specified destination in the offline store.",
            ),
            (
                OfflineServer.persist.__name__,
                "Synchronously executes the underlying query and persists the result in the same offline store at the "
                "specified destination.",
            ),
        ]

    def _validate_get_historical_features_parameters(
        self, command: dict, key: Optional[str] = None
    ):
        if key:
            assert key in self.flights, f"missing key={key}"
        assert "feature_view_names" in command, "feature_view_names is mandatory"
        assert "name_aliases" in command, "name_aliases is mandatory"
        assert "feature_refs" in command, "feature_refs is mandatory"
        assert "project" in command, "project is mandatory"
        assert "full_feature_names" in command, "full_feature_names is mandatory"

    def get_historical_features(self, command: dict, key: Optional[str] = None):
        self._validate_get_historical_features_parameters(command, key)
        entity_df = None
        if key:
            # Extract parameters from the internal flights dictionary
            entity_df_value = self.flights[key]
            entity_df = pa.Table.to_pandas(entity_df_value)
            # Check if this is a mock/empty table (contains only 'key' column)
            if len(entity_df.columns) == 1 and "key" in entity_df.columns:
                entity_df = None

        # If the client sent a SQL string, use it directly
        if entity_df is None and "entity_df_sql" in command:
            entity_df = command["entity_df_sql"]

        feature_view_names = command["feature_view_names"]
        name_aliases = command["name_aliases"]
        feature_refs = command["feature_refs"]
        project = command["project"]
        full_feature_names = command["full_feature_names"]

        feature_views = self.list_feature_views_by_name(
            feature_view_names=feature_view_names,
            name_aliases=name_aliases,
            project=project,
            join_key_maps=command.get("join_key_maps"),
        )

        _assert_historical_features_authorized(
            self.store, project, feature_views, entity_df
        )

        # Extract and deserialize start_date/end_date if present
        kwargs = {}
        if "start_date" in command and command["start_date"] is not None:
            kwargs["start_date"] = utils.make_tzaware(
                datetime.fromisoformat(command["start_date"])
            )
        if "end_date" in command and command["end_date"] is not None:
            kwargs["end_date"] = utils.make_tzaware(
                datetime.fromisoformat(command["end_date"])
            )

        retJob = self.offline_store.get_historical_features(
            config=self.store.config,
            feature_views=feature_views,
            feature_refs=feature_refs,
            entity_df=entity_df,
            registry=self.store.registry,
            project=project,
            full_feature_names=full_feature_names,
            **kwargs,
        )

        return retJob

    def _validate_persist_parameters(self, command: dict):
        assert "retrieve_func" in command, "retrieve_func is mandatory"
        assert "data_source_name" in command, "data_source_name is mandatory"
        assert "allow_overwrite" in command, "allow_overwrite is mandatory"

    @staticmethod
    def _pull_parameters(command: dict) -> dict:
        if "retrieve_parameters" not in command:
            # Older clients send the source of the pull as the data_source_name, in
            # place of the destination. Persisting would overwrite the source.
            raise ValueError(
                f"The command to persist the result of {command['retrieve_func']} does "
                "not name its destination. Upgrade the Feast client."
            )
        return command["retrieve_parameters"]

    def persist(self, command: dict, key: str):
        self._validate_persist_parameters(command)

        try:
            retrieve_func = command["retrieve_func"]
            if retrieve_func == OfflineServer.get_historical_features.__name__:
                ret_job = self.get_historical_features(command, key)
            elif (
                retrieve_func == OfflineServer.pull_latest_from_table_or_query.__name__
            ):
                ret_job = self.pull_latest_from_table_or_query(
                    self._pull_parameters(command)
                )
            elif retrieve_func == OfflineServer.pull_all_from_table_or_query.__name__:
                ret_job = self.pull_all_from_table_or_query(
                    self._pull_parameters(command)
                )
            else:
                raise NotImplementedError

            data_source = self.store.get_data_source(command["data_source_name"])
            assert_permissions(
                resource=data_source,
                actions=[AuthzedAction.WRITE_OFFLINE],
            )
            storage = SavedDatasetStorage.from_data_source(data_source)
            ret_job.persist(storage, command["allow_overwrite"], command["timeout"])
        except Exception as e:
            logger.exception(e)
            traceback.print_exc()
            raise e

    @staticmethod
    def _extract_data_source_from_command(command) -> DataSource:
        data_source_proto_str = command["data_source_proto"]
        logger.debug(f"Extracted data_source_proto {data_source_proto_str}")
        data_source_proto = DataSourceProto()
        Parse(data_source_proto_str, data_source_proto)
        data_source = DataSource.from_proto(data_source_proto)
        logger.debug(f"Converted to DataSource {data_source}")
        return data_source

    def validate_data_source(self, command: dict):
        data_source = _resolve_authorized_data_source(self.store, command)
        logger.debug(f"Validating data source {data_source.name}")

        self.offline_store.validate_data_source(
            config=self.store.config,
            data_source=data_source,
        )

    def get_table_column_names_and_types_from_data_source(self, command: dict):
        data_source = _resolve_authorized_data_source(self.store, command)
        logger.debug(f"Fetching table columns metadata from {data_source.name}")

        column_names_and_types = data_source.get_table_column_names_and_types(
            self.store.config
        )

        column_names, types = zip(*column_names_and_types)
        logger.debug(
            f"DataSource {data_source.name} has columns {column_names} with types {types}"
        )
        return pa.table({"name": column_names, "type": types})

    def serve(self):
        message = "offline server starting with pid: "
        logger.info(
            message + "[%d]",
            os.getpid(),
            extra={"color_message": message + "[" + click.style("%d", fg="cyan") + "]"},
        )
        super().serve()

    def shutdown(self):
        message = "Sending a shutdown signal to the offline server running with pid:: "
        logger.info(
            message + "[%d]",
            os.getpid(),
            extra={"color_message": message + "[" + click.style("%d", fg="cyan") + "]"},
        )
        super().shutdown()


def remove_dummies(fv: FeatureView) -> FeatureView:
    """
    Removes dummmy IDs from FeatureView instances created with FeatureView.from_proto
    """
    if DUMMY_ENTITY_NAME in fv.entities:
        fv.entities = []
        fv.entity_columns = []
    return fv


def _init_auth_manager(store: FeatureStore):
    auth_type = str_to_auth_manager_type(store.config.auth_config.type)
    init_security_manager(auth_type=auth_type, fs=store)
    init_auth_manager(
        auth_type=auth_type,
        server_type=ServerType.ARROW,
        auth_config=store.config.auth_config,
    )


def start_server(
    store: FeatureStore,
    host: str,
    port: int,
    tls_key_path: str = "",
    tls_cert_path: str = "",
):
    _init_auth_manager(store)
    _configure_grpc_fips()

    tls_certificates = []
    scheme = "grpc+tcp"
    if tls_key_path and tls_cert_path:
        logger.info(
            "Found SSL certificates in the args so going to start offline server in TLS(SSL) mode."
        )
        scheme = "grpc+tls"
        with open(tls_cert_path, "rb") as cert_file:
            tls_cert_chain = cert_file.read()
        with open(tls_key_path, "rb") as key_file:
            tls_private_key = key_file.read()
        tls_certificates.append((tls_cert_chain, tls_private_key))

    location = "{}://{}:{}".format(scheme, host, port)
    server = OfflineServer(
        store,
        location=location,
        host=host,
        tls_certificates=tls_certificates,
    )
    _exit_on_sigterm()
    try:
        logger.info(f"Offline store server serving at: {location}")
        server.serve()
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt received, stopping the offline server.")
    finally:
        server.shutdown()
        logger.info("offline server stopped.")
        sys.exit(0)


def _exit_on_sigterm() -> None:
    if threading.current_thread() is not threading.main_thread():
        return

    def _handle_sigterm(signum, frame):
        logger.info("SIGTERM received, stopping the offline server.")
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, _handle_sigterm)
