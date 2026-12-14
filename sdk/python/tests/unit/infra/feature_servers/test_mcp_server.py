import asyncio
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

from pydantic import ValidationError

import feast.api.registry.rest.rest_registry_server  # noqa: F401
from feast.feature_store import FeatureStore
from feast.infra.mcp_servers.mcp_config import McpFeatureServerConfig
from feast.infra.mcp_servers.mcp_server import (
    _get_call_tool_handler_key,
    _resolve_schema_references_safe,
    _trace_call_tool_handler,
)


class TestResolveSchemaReferencesSafe(unittest.TestCase):
    """Tests for the circular-ref-safe OpenAPI schema resolver."""

    def test_simple_ref_resolution(self):
        reference_schema = {
            "components": {
                "schemas": {
                    "Pet": {
                        "type": "object",
                        "properties": {"name": {"type": "string"}},
                    }
                }
            }
        }
        schema_part = {"$ref": "#/components/schemas/Pet"}
        result = _resolve_schema_references_safe(schema_part, reference_schema)
        self.assertEqual(result["type"], "object")
        self.assertNotIn("$ref", result)
        self.assertIn("name", result["properties"])

    def test_circular_ref_breaks_cycle(self):
        """Value -> Struct -> Value must not recurse infinitely."""
        reference_schema = {
            "components": {
                "schemas": {
                    "Value": {
                        "type": "object",
                        "properties": {
                            "struct_value": {"$ref": "#/components/schemas/Struct"},
                        },
                    },
                    "Struct": {
                        "type": "object",
                        "properties": {
                            "fields": {
                                "type": "object",
                                "additionalProperties": {
                                    "$ref": "#/components/schemas/Value"
                                },
                            }
                        },
                    },
                }
            }
        }
        schema_part = {"$ref": "#/components/schemas/Value"}
        result = _resolve_schema_references_safe(schema_part, reference_schema)
        self.assertEqual(result["type"], "object")
        self.assertNotIn("$ref", result)
        # The circular Value ref should be replaced with {"type": "object"}
        additional = result["properties"]["struct_value"]["properties"]["fields"][
            "additionalProperties"
        ]
        self.assertEqual(additional.get("type"), "object")
        self.assertNotIn("$ref", additional)

    def test_self_referential_schema(self):
        """A schema referencing itself (e.g. a tree node)."""
        reference_schema = {
            "components": {
                "schemas": {
                    "TreeNode": {
                        "type": "object",
                        "properties": {
                            "children": {
                                "type": "array",
                                "items": {"$ref": "#/components/schemas/TreeNode"},
                            }
                        },
                    }
                }
            }
        }
        schema_part = {"$ref": "#/components/schemas/TreeNode"}
        result = _resolve_schema_references_safe(schema_part, reference_schema)
        self.assertEqual(result["type"], "object")
        child_items = result["properties"]["children"]["items"]
        self.assertEqual(child_items.get("type"), "object")
        self.assertNotIn("$ref", child_items)

    def test_no_ref_passthrough(self):
        schema_part = {"type": "string", "description": "a name"}
        result = _resolve_schema_references_safe(schema_part, {})
        self.assertEqual(result, schema_part)

    def test_unknown_ref_preserved(self):
        schema_part = {"$ref": "#/components/schemas/Missing"}
        reference_schema = {"components": {"schemas": {}}}
        result = _resolve_schema_references_safe(schema_part, reference_schema)
        self.assertIn("$ref", result)

    def test_does_not_mutate_input(self):
        reference_schema = {
            "components": {
                "schemas": {
                    "Foo": {"type": "object"},
                }
            }
        }
        schema_part = {"$ref": "#/components/schemas/Foo"}
        original_copy = schema_part.copy()
        _resolve_schema_references_safe(schema_part, reference_schema)
        self.assertEqual(schema_part, original_copy)


class TestPatchFastapiMcpSchemaResolver(unittest.TestCase):
    """Tests for the monkey-patch helper."""

    @patch("feast.infra.mcp_servers.mcp_server.MCP_AVAILABLE", True)
    def test_patch_replaces_function(self):
        from feast.infra.mcp_servers.mcp_server import (
            _patch_fastapi_mcp_schema_resolver,
            _resolve_schema_references_safe,
        )

        try:
            import fastapi_mcp.openapi.utils as mcp_utils

            original = mcp_utils.resolve_schema_references
            _patch_fastapi_mcp_schema_resolver()
            self.assertIs(
                mcp_utils.resolve_schema_references,
                _resolve_schema_references_safe,
            )
            mcp_utils.resolve_schema_references = original
        except ImportError:
            self.skipTest("fastapi_mcp not installed")


class TestMcpFeatureServerConfig(unittest.TestCase):
    """Test MCP feature server configuration."""

    def test_default_config(self):
        """Test default MCP configuration values."""
        config = McpFeatureServerConfig()

        self.assertEqual(config.type, "mcp")
        self.assertFalse(config.enabled)
        self.assertFalse(config.mcp_enabled)
        self.assertEqual(config.mcp_server_name, "feast-mcp-server")
        self.assertEqual(config.mcp_server_version, "1.0.0")
        self.assertEqual(config.mcp_transport, "sse")
        self.assertEqual(config.transformation_service_endpoint, "localhost:6566")

    def test_custom_config(self):
        """Test custom MCP configuration values."""
        config = McpFeatureServerConfig(
            enabled=True,
            mcp_enabled=True,
            mcp_server_name="custom-feast-server",
            mcp_server_version="2.0.0",
            mcp_transport="sse",
            transformation_service_endpoint="custom-host:8080",
        )

        self.assertEqual(config.type, "mcp")
        self.assertTrue(config.enabled)
        self.assertTrue(config.mcp_enabled)
        self.assertEqual(config.mcp_server_name, "custom-feast-server")
        self.assertEqual(config.mcp_server_version, "2.0.0")
        self.assertEqual(config.mcp_transport, "sse")
        self.assertEqual(config.transformation_service_endpoint, "custom-host:8080")

    def test_config_validation(self):
        """Test configuration validation."""
        for transport in ["sse", "http"]:
            config = McpFeatureServerConfig(mcp_transport=transport)
            self.assertEqual(config.mcp_transport, transport)
        with self.assertRaises(ValidationError):
            McpFeatureServerConfig(mcp_transport="websocket")

    def test_config_inheritance(self):
        """Test that McpFeatureServerConfig properly inherits from BaseFeatureServerConfig."""
        config = McpFeatureServerConfig()
        # Verify it has the base configuration attributes
        self.assertTrue(hasattr(config, "type"))
        self.assertTrue(hasattr(config, "enabled"))


@patch("feast.infra.mcp_servers.mcp_server.MCP_AVAILABLE", True)
class TestMCPServerUnit(unittest.TestCase):
    """Unit tests for MCP server functionality with mocked dependencies."""

    @patch("feast.infra.mcp_servers.mcp_server.FastApiMCP")
    def test_add_mcp_support_success(self, mock_fast_api_mcp):
        """Test successful MCP support addition."""
        from feast.infra.mcp_servers.mcp_server import add_mcp_support_to_app

        mock_app = Mock()
        mock_store = Mock(spec=FeatureStore)
        mock_config = SimpleNamespace(
            mcp_server_name="test-server",
            mcp_server_version="1.0.0",
            mcp_transport="sse",
        )

        mock_mcp_instance = Mock(spec_set=["mount_sse", "mount", "mount_http"])
        mock_fast_api_mcp.return_value = mock_mcp_instance

        result = add_mcp_support_to_app(mock_app, mock_store, mock_config)

        # Verify FastApiMCP was called correctly
        mock_fast_api_mcp.assert_called_once_with(
            mock_app,
            name="test-server",
            description="Feast Feature Store MCP Server - Access feature store data and operations through MCP",
        )

        mock_mcp_instance.mount_sse.assert_called_once()

        # Verify the result
        self.assertEqual(result, mock_mcp_instance)

    @patch("feast.infra.mcp_servers.mcp_server.FastApiMCP")
    def test_add_mcp_support_with_defaults(self, mock_fast_api_mcp):
        """Test MCP support addition with default configuration values."""
        from feast.infra.mcp_servers.mcp_server import add_mcp_support_to_app

        mock_app = Mock()
        mock_store = Mock(spec=FeatureStore)
        mock_config = SimpleNamespace(mcp_transport="sse")

        mock_mcp_instance = Mock(spec_set=["mount_sse", "mount", "mount_http"])
        mock_fast_api_mcp.return_value = mock_mcp_instance

        result = add_mcp_support_to_app(mock_app, mock_store, mock_config)

        # Verify FastApiMCP was called with default name
        mock_fast_api_mcp.assert_called_once_with(
            mock_app,
            name="feast-feature-store",
            description="Feast Feature Store MCP Server - Access feature store data and operations through MCP",
        )

        self.assertEqual(result, mock_mcp_instance)

    @patch("feast.infra.mcp_servers.mcp_server.FastApiMCP")
    def test_add_mcp_support_http_transport(self, mock_fast_api_mcp):
        from feast.infra.mcp_servers.mcp_server import add_mcp_support_to_app

        mock_app = Mock()
        mock_store = Mock(spec=FeatureStore)
        mock_config = SimpleNamespace(
            mcp_server_name="test-server", mcp_transport="http"
        )

        mock_mcp_instance = Mock(spec_set=["mount_http"])
        mock_fast_api_mcp.return_value = mock_mcp_instance

        result = add_mcp_support_to_app(mock_app, mock_store, mock_config)
        mock_mcp_instance.mount_http.assert_called_once()
        self.assertEqual(result, mock_mcp_instance)

    @patch("feast.infra.mcp_servers.mcp_server.FastApiMCP")
    def test_add_mcp_support_http_missing_mount_http_fails(self, mock_fast_api_mcp):
        from feast.infra.mcp_servers.mcp_server import (
            McpTransportNotSupportedError,
            add_mcp_support_to_app,
        )

        mock_app = Mock()
        mock_store = Mock(spec=FeatureStore)
        mock_config = SimpleNamespace(mcp_transport="http")

        mock_mcp_instance = Mock(spec_set=["mount"])
        mock_fast_api_mcp.return_value = mock_mcp_instance

        with self.assertRaises(McpTransportNotSupportedError):
            add_mcp_support_to_app(mock_app, mock_store, mock_config)

    @patch("feast.infra.mcp_servers.mcp_server.FastApiMCP")
    @patch("feast.infra.mcp_servers.mcp_server.logger")
    def test_add_mcp_support_with_exception(self, mock_logger, mock_fast_api_mcp):
        """Test MCP support addition when FastApiMCP raises an exception."""
        from feast.infra.mcp_servers.mcp_server import add_mcp_support_to_app

        mock_app = Mock()
        mock_store = Mock(spec=FeatureStore)
        mock_config = SimpleNamespace(
            mcp_server_name="test-server", mcp_transport="sse"
        )

        # Mock FastApiMCP to raise an exception
        mock_fast_api_mcp.side_effect = Exception("MCP initialization failed")

        result = add_mcp_support_to_app(mock_app, mock_store, mock_config)

        # Verify the result is None when exception occurs
        self.assertIsNone(result)

        # Verify error was logged
        mock_logger.error.assert_called_once_with(
            "Failed to initialize MCP integration: MCP initialization failed",
            exc_info=True,
        )

    @patch("feast.infra.mcp_servers.mcp_server.FastApiMCP")
    def test_add_mcp_support_mount_exception(self, mock_fast_api_mcp):
        """Test MCP support addition when mount() raises an exception."""
        from feast.infra.mcp_servers.mcp_server import add_mcp_support_to_app

        mock_app = Mock()
        mock_store = Mock(spec=FeatureStore)
        mock_config = SimpleNamespace(
            mcp_server_name="test-server", mcp_transport="sse"
        )

        mock_mcp_instance = Mock(spec_set=["mount"])
        mock_mcp_instance.mount.side_effect = Exception("Mount failed")
        mock_fast_api_mcp.return_value = mock_mcp_instance

        result = add_mcp_support_to_app(mock_app, mock_store, mock_config)

        # Verify the result is None when mount fails
        self.assertIsNone(result)


@patch("feast.infra.mcp_servers.mcp_server.MCP_AVAILABLE", False)
class TestMCPNotAvailable(unittest.TestCase):
    """Test behavior when MCP is not available."""

    @patch("feast.infra.mcp_servers.mcp_server.logger")
    def test_add_mcp_support_mcp_not_available(self, mock_logger):
        """Test add_mcp_support_to_app when MCP is not available."""
        from feast.infra.mcp_servers.mcp_server import add_mcp_support_to_app

        mock_app = Mock()
        mock_store = Mock()
        mock_config = Mock()

        result = add_mcp_support_to_app(mock_app, mock_store, mock_config)

        self.assertIsNone(result)
        mock_logger.warning.assert_called_once_with(
            "MCP support requested but fastapi_mcp is not available"
        )


class TestFeatureServerMCPHooks(unittest.TestCase):
    """Test MCP hooks in feature server."""

    @patch("feast.feature_server.logger")
    def test_add_mcp_support_if_enabled_exception(self, mock_logger):
        """Test _add_mcp_support_if_enabled when an exception occurs."""
        from feast.feature_server import _add_mcp_support_if_enabled

        mock_app = Mock()
        mock_store = Mock()
        mock_store.config.feature_server = Mock()
        mock_store.config.feature_server.type = "mcp"
        mock_store.config.feature_server.mcp_enabled = True

        # Mock the import to raise an exception
        with patch(
            "feast.infra.mcp_servers.mcp_server.add_mcp_support_to_app",
            side_effect=Exception("Test error"),
        ):
            _add_mcp_support_if_enabled(mock_app, mock_store)

            mock_logger.error.assert_called_with(
                "Error checking/adding MCP support: Test error"
            )

    @patch("feast.infra.mcp_servers.mcp_server.add_mcp_support_to_app")
    def test_add_mcp_support_if_enabled_transport_not_supported_fails(self, mock_add):
        from feast.feature_server import _add_mcp_support_if_enabled
        from feast.infra.mcp_servers.mcp_server import McpTransportNotSupportedError

        mock_app = Mock()
        mock_store = Mock()
        mock_store.config.feature_server = Mock()
        mock_store.config.feature_server.type = "mcp"
        mock_store.config.feature_server.mcp_enabled = True
        mock_store.config.feature_server.mcp_transport = "http"

        mock_add.side_effect = McpTransportNotSupportedError("bad")

        with self.assertRaises(McpTransportNotSupportedError):
            _add_mcp_support_if_enabled(mock_app, mock_store)


class TestRestRegistryServerMCP(unittest.TestCase):
    """Test MCP integration in RestRegistryServer."""

    @patch("fastapi_mcp.FastApiMCP")
    @patch("feast.api.registry.rest.rest_registry_server.RegistryServer")
    @patch("feast.api.registry.rest.rest_registry_server.RestRegistryServer._init_auth")
    @patch(
        "feast.api.registry.rest.rest_registry_server.RestRegistryServer._register_routes"
    )
    def test_mcp_mounted_when_enabled(
        self, mock_register, mock_auth, mock_grpc, mock_fast_api_mcp
    ):
        """Test that MCP is mounted on RestRegistryServer when registry.mcp.enabled is True."""
        from feast.api.registry.rest.rest_registry_server import RestRegistryServer

        mock_store = Mock()
        mock_store.config.registry.mcp = SimpleNamespace(enabled=True)
        mock_store.config.auth_config.type = "no_auth"
        mock_store.registry = Mock()
        mock_store.project = "test_project"

        mock_mcp_instance = Mock(spec_set=["mount_sse", "mount", "mount_http"])
        mock_fast_api_mcp.return_value = mock_mcp_instance

        server = RestRegistryServer(mock_store)

        mock_fast_api_mcp.assert_called_once_with(server.app, name="feast-registry-mcp")
        mock_mcp_instance.mount_sse.assert_called_once()

    @patch("feast.api.registry.rest.rest_registry_server.RegistryServer")
    @patch("feast.api.registry.rest.rest_registry_server.RestRegistryServer._init_auth")
    @patch(
        "feast.api.registry.rest.rest_registry_server.RestRegistryServer._register_routes"
    )
    def test_mcp_not_mounted_when_disabled(self, mock_register, mock_auth, mock_grpc):
        """Test that MCP is not mounted when registry.mcp.enabled is False."""
        from feast.api.registry.rest.rest_registry_server import RestRegistryServer

        mock_store = Mock()
        mock_store.config.registry.mcp = SimpleNamespace(enabled=False)
        mock_store.config.auth_config.type = "no_auth"
        mock_store.registry = Mock()
        mock_store.project = "test_project"

        with patch("fastapi_mcp.FastApiMCP") as mock_fast_api_mcp:
            RestRegistryServer(mock_store)
            mock_fast_api_mcp.assert_not_called()

    @patch("feast.api.registry.rest.rest_registry_server.RegistryServer")
    @patch("feast.api.registry.rest.rest_registry_server.RestRegistryServer._init_auth")
    @patch(
        "feast.api.registry.rest.rest_registry_server.RestRegistryServer._register_routes"
    )
    def test_mcp_not_mounted_when_mcp_config_absent(
        self, mock_register, mock_auth, mock_grpc
    ):
        """Test that MCP is not mounted when registry.mcp is None."""
        from feast.api.registry.rest.rest_registry_server import RestRegistryServer

        mock_store = Mock()
        mock_store.config.registry.mcp = None
        mock_store.config.auth_config.type = "no_auth"
        mock_store.registry = Mock()
        mock_store.project = "test_project"

        with patch("fastapi_mcp.FastApiMCP") as mock_fast_api_mcp:
            RestRegistryServer(mock_store)
            mock_fast_api_mcp.assert_not_called()


class TestTraceCallToolHandler(unittest.TestCase):
    def test_tool_call_span_joins_caller_trace(self):
        traceparent = f"00-{'ab' * 16}-{'cd' * 8}-01"

        async def original(req):
            return SimpleNamespace(isError=False)

        key = _get_call_tool_handler_key()
        request = SimpleNamespace(headers={"traceparent": traceparent})
        mcp = SimpleNamespace(
            server=SimpleNamespace(
                request_handlers={key: original},
                request_context=SimpleNamespace(request=request),
            )
        )
        app = SimpleNamespace(state=SimpleNamespace(mlflow_tracing=True))
        _trace_call_tool_handler(mcp, app)
        req = SimpleNamespace(params=SimpleNamespace(name="get_online_features"))

        fake_mlflow = MagicMock()
        modules = {"mlflow": fake_mlflow, "mlflow.tracing": fake_mlflow.tracing}
        with patch.dict(sys.modules, modules):
            asyncio.run(mcp.server.request_handlers[key](req))

        set_parent = fake_mlflow.tracing.set_tracing_context_from_http_request_headers
        self.assertEqual(set_parent.call_args.args[0]["traceparent"], traceparent)
        self.assertEqual(
            fake_mlflow.start_span.call_args.args[0], "tools/call get_online_features"
        )
