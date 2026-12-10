from unittest.mock import MagicMock

from click.testing import CliRunner

from feast.cli.serve import _serve_rest_registry, serve_registry_command


def _run(mocker, args):
    mock_store = MagicMock()
    mocker.patch("feast.cli.serve.create_feature_store", return_value=mock_store)
    result = CliRunner().invoke(serve_registry_command, args)
    assert result.exit_code == 0, result.output
    return mock_store


def test_help_advertises_dual_stack_default():
    result = CliRunner().invoke(serve_registry_command, ["--help"])
    assert "::" in result.output


def test_rest_only_defaults_host_to_dual_stack(mocker):
    store = _run(mocker, ["--no-grpc", "--rest-api"])
    store.serve_registry.assert_called_once()
    assert store.serve_registry.call_args.kwargs["host"] == "::"


def test_rest_only_host_flag_overrides_default(mocker):
    store = _run(mocker, ["--no-grpc", "--rest-api", "-h", "0.0.0.0"])
    assert store.serve_registry.call_args.kwargs["host"] == "0.0.0.0"


def test_grpc_and_rest_passes_host_to_rest_process(mocker):
    mock_process_cls = mocker.patch("feast.cli.serve.multiprocessing.Process")
    mocker.patch("feast.cli.serve.multiprocessing.set_start_method")
    mock_store = MagicMock(repo_path="/tmp/repo")
    mocker.patch("feast.cli.serve.create_feature_store", return_value=mock_store)

    CliRunner().invoke(serve_registry_command, ["--rest-api", "-h", "0.0.0.0"])

    rest_call = next(
        c
        for c in mock_process_cls.call_args_list
        if c.kwargs["name"] == "rest_registry_server"
    )
    assert rest_call.kwargs["args"][-1] == "0.0.0.0"


def test_serve_rest_registry_forwards_host(mocker):
    mock_store = MagicMock()
    mocker.patch("feast.FeatureStore", return_value=mock_store)

    _serve_rest_registry("/tmp/repo", 6572, "", "", "0.0.0.0")

    mock_store.serve_registry.assert_called_once_with(
        port=6572, tls_key_path="", tls_cert_path="", rest_api=True, host="0.0.0.0"
    )


def test_help_advertises_metrics_flag():
    result = CliRunner().invoke(serve_registry_command, ["--help"])
    assert "--metrics" in result.output
    assert "-m" in result.output


def test_grpc_only_forwards_metrics_flag(mocker):
    store = _run(mocker, ["--metrics"])
    store.serve_registry.assert_called_once()
    assert store.serve_registry.call_args.kwargs["metrics"] is True


def test_rest_only_forwards_metrics_flag(mocker):
    store = _run(mocker, ["--no-grpc", "--rest-api", "-m"])
    store.serve_registry.assert_called_once()
    assert store.serve_registry.call_args.kwargs["metrics"] is True


def test_grpc_and_rest_starts_metrics_once_in_parent(mocker):
    import os

    mock_process_cls = mocker.patch("feast.cli.serve.multiprocessing.Process")
    observed_env = []
    mock_process_cls.return_value.start.side_effect = lambda: observed_env.append(
        os.environ.get("_FEAST_PARENT_METRICS_SERVER")
    )
    mocker.patch("feast.cli.serve.multiprocessing.set_start_method")
    mock_start_metrics = mocker.patch(
        "feast.feature_store._maybe_start_metrics_server", return_value=True
    )
    mock_store = MagicMock(repo_path="/tmp/repo")
    mocker.patch("feast.cli.serve.create_feature_store", return_value=mock_store)

    result = CliRunner().invoke(serve_registry_command, ["--rest-api", "--metrics"])

    assert result.exit_code == 0, result.output
    mock_start_metrics.assert_called_once_with(
        mock_store, metrics=True, start_monitors=False
    )
    assert mock_process_cls.call_count == 2
    assert observed_env == ["1", "1"]
    assert "_FEAST_PARENT_METRICS_SERVER" not in os.environ
