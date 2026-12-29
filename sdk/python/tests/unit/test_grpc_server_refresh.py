from unittest.mock import MagicMock, patch

from feast.infra.contrib.grpc_server import GrpcFeatureServer

TIMER = "feast.infra.contrib.grpc_server.threading.Timer"


def test_async_refresh_reschedules_after_failed_refresh():
    """A failing refresh must not stop future refreshes."""
    fs = MagicMock()
    fs.refresh_registry.side_effect = RuntimeError("registry unavailable")

    with patch(TIMER) as timer_cls:
        server = GrpcFeatureServer(fs, registry_ttl_sec=5)

    timer_cls.assert_called_once_with(5, server._async_refresh)
    timer_cls.return_value.start.assert_called_once()


def test_async_refresh_reschedules_after_successful_refresh():
    fs = MagicMock()

    with patch(TIMER) as timer_cls:
        server = GrpcFeatureServer(fs, registry_ttl_sec=5)

    fs.refresh_registry.assert_called_once()
    timer_cls.assert_called_once_with(5, server._async_refresh)


def test_async_refresh_does_not_reschedule_when_shutting_down():
    fs = MagicMock()

    with patch.object(GrpcFeatureServer, "_shuting_down", True):
        with patch(TIMER) as timer_cls:
            GrpcFeatureServer(fs, registry_ttl_sec=5)

    timer_cls.assert_not_called()
