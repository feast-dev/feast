from datetime import date, datetime
from typing import List, Optional

import click

from feast.cli.output import invocation
from feast.infra.offline_stores.offline_store import OfflineStore
from feast.repo_operations import create_feature_store

VALID_GRANULARITIES = OfflineStore.MONITORING_VALID_GRANULARITIES


@click.group(name="monitor")
def monitor_cmd():
    """Feature monitoring commands."""
    pass


@monitor_cmd.command("run")
@click.option(
    "--project",
    "-p",
    default=None,
    help="Feast project name. Defaults to the project in feature_store.yaml.",
)
@click.option(
    "--feature-view",
    "-v",
    default=None,
    help="Feature view name. If omitted, all feature views are computed.",
)
@click.option(
    "--feature-name",
    "-f",
    multiple=True,
    help="Feature name(s) to compute. Can be specified multiple times.",
)
@click.option(
    "--start-date",
    default=None,
    help="Start date (YYYY-MM-DD). If omitted, auto-detected from source data.",
)
@click.option(
    "--end-date",
    default=None,
    help="End date (YYYY-MM-DD). If omitted, auto-detected from source data.",
)
@click.option(
    "--granularity",
    "-g",
    default=None,
    type=click.Choice(list(VALID_GRANULARITIES)),
    help="Metric granularity. If omitted, all granularities are computed (auto mode).",
)
@click.option(
    "--set-baseline",
    is_flag=True,
    default=False,
    help="Mark this computation as the baseline for drift detection.",
)
@click.option(
    "--feature-service",
    "-s",
    default=None,
    help="Feature service name (required for --source-type log with explicit dates).",
)
@click.option(
    "--source-type",
    type=click.Choice(["batch", "log", "all"]),
    default="batch",
    help="Data source type: 'batch' (offline store), 'log' (serving logs), or 'all'.",
)
@click.pass_context
def monitor_run(
    ctx: click.Context,
    project: Optional[str],
    feature_view: Optional[str],
    feature_name: tuple,
    start_date: Optional[str],
    end_date: Optional[str],
    granularity: Optional[str],
    set_baseline: bool,
    feature_service: Optional[str],
    source_type: str,
):
    """Compute feature quality metrics.

    Without --start-date/--end-date/--granularity, runs in auto mode:
    detects date ranges from source data and computes all granularities.

    Use --source-type log to compute metrics from feature serving logs
    (requires feature services with logging configured).
    """
    store = create_feature_store(ctx)

    if project is None:
        project = store.project

    from feast.monitoring.monitoring_service import MonitoringService

    svc = MonitoringService(store)

    auto_mode = start_date is None and end_date is None and granularity is None
    feat_names: Optional[List[str]] = list(feature_name) if feature_name else None

    if source_type in ("batch", "all"):
        _run_batch_monitoring(
            svc,
            project,
            feature_view,
            feat_names,
            start_date,
            end_date,
            granularity,
            set_baseline,
            auto_mode,
        )

    if source_type in ("log", "all"):
        _run_log_monitoring(
            svc,
            project,
            feature_service,
            start_date,
            end_date,
            granularity,
            auto_mode,
        )


def _run_batch_monitoring(
    svc,
    project,
    feature_view,
    feat_names,
    start_date,
    end_date,
    granularity,
    set_baseline,
    auto_mode,
):
    if auto_mode and set_baseline and not start_date and not end_date:
        click.echo("Computing baseline from all available source data...")
        result = svc.compute_baseline(
            project=project,
            feature_view_name=feature_view,
            feature_names=feat_names,
        )
        click.echo(f"Status: {result['status']}")
        click.echo(f"Features computed: {result['computed_features']}")
        click.echo(f"Feature views computed: {result['computed_feature_views']}")
        click.echo(f"Duration: {result['duration_ms']}ms")
        click.echo("Baseline: SET")
    elif auto_mode and not set_baseline:
        click.echo("Auto-computing batch metrics for all granularities...")
        result = svc.auto_compute(
            project=project,
            feature_view_name=feature_view,
        )
        click.echo(f"Status: {result['status']}")
        click.echo(f"Feature views computed: {result['computed_feature_views']}")
        click.echo(f"Features computed: {result['computed_features']}")
        click.echo(f"Granularities: {', '.join(result['granularities'])}")
        click.echo(f"Duration: {result['duration_ms']}ms")
    else:
        start_d = date.fromisoformat(start_date) if start_date else None
        end_d = date.fromisoformat(end_date) if end_date else None

        result = svc.compute_metrics(
            project=project,
            feature_view_name=feature_view,
            feature_names=feat_names,
            start_date=start_d,
            end_date=end_d,
            granularity=granularity or "daily",
            set_baseline=set_baseline,
        )

        click.echo(f"Status: {result['status']}")
        click.echo(f"Granularity: {result['granularity']}")
        click.echo(f"Features computed: {result['computed_features']}")
        click.echo(f"Feature views computed: {result['computed_feature_views']}")
        click.echo(f"Feature services computed: {result['computed_feature_services']}")
        click.echo(f"Metric dates: {', '.join(result['metric_dates'])}")
        click.echo(f"Duration: {result['duration_ms']}ms")

        if set_baseline:
            click.echo("Baseline: SET")


def _run_log_monitoring(
    svc, project, feature_service_name, start_date, end_date, granularity, auto_mode
):
    if auto_mode:
        click.echo("Auto-computing log metrics for all granularities...")
        result = svc.auto_compute_log_metrics(
            project=project,
            feature_service_name=feature_service_name,
        )
        click.echo(f"Status: {result['status']}")
        click.echo(f"Feature services computed: {result['computed_feature_services']}")
        click.echo(f"Features computed: {result['computed_features']}")
        click.echo(f"Granularities: {', '.join(result['granularities'])}")
        click.echo(f"Duration: {result['duration_ms']}ms")
    else:
        if not feature_service_name:
            click.echo(
                "Error: --feature-service is required for log source with explicit dates."
            )
            return

        start_d = date.fromisoformat(start_date) if start_date else None
        end_d = date.fromisoformat(end_date) if end_date else None

        result = svc.compute_log_metrics(
            project=project,
            feature_service_name=feature_service_name,
            start_date=start_d,
            end_date=end_d,
            granularity=granularity or "daily",
        )

        click.echo(f"Status: {result['status']}")
        click.echo("Source: log")
        click.echo(f"Features computed: {result.get('computed_features', 0)}")
        click.echo(f"Duration: {result['duration_ms']}ms")


def _to_datetime(value: Optional[str]) -> Optional[datetime]:
    if value is None:
        return None
    return datetime.combine(date.fromisoformat(value), datetime.min.time())


@monitor_cmd.command("consistency")
@click.option(
    "--feature-service",
    "-s",
    required=True,
    help="Feature service whose serving logs are compared against an offline replay.",
)
@click.option(
    "--project",
    "-p",
    default=None,
    help="Feast project name. Defaults to the project in feature_store.yaml.",
)
@click.option(
    "--start-date",
    default=None,
    help="Start date (YYYY-MM-DD) for the serving-log window.",
)
@click.option(
    "--end-date",
    default=None,
    help="End date (YYYY-MM-DD) for the serving-log window.",
)
@click.option(
    "--sample-rate",
    default=1.0,
    type=click.FloatRange(0.0, 1.0),
    help="Fraction of logged requests to replay (bounds offline compute cost).",
)
@click.option(
    "--tolerance",
    default=1e-6,
    type=float,
    help="Relative and absolute tolerance for comparing numeric feature values.",
)
@click.option(
    "--fail-threshold",
    default=None,
    type=click.FloatRange(0.0, 1.0),
    help=(
        "Exit non-zero if the overall consistency score is below this value. "
        "Use in CI/alerting to catch online/offline skew regressions. "
        "Applies to text output only; with --output, inspect the returned "
        "overall_consistency_score instead."
    ),
)
@click.pass_context
def monitor_consistency(
    ctx: click.Context,
    feature_service: str,
    project: Optional[str],
    start_date: Optional[str],
    end_date: Optional[str],
    sample_rate: float,
    tolerance: float,
    fail_threshold: Optional[float],
):
    """Measure online/offline feature consistency (training/serving skew).

    Replays logged online fetches for a feature service through the offline
    store (point-in-time correct) and compares the recomputed offline values
    against the values that were actually served online, producing a
    quantitative consistency score per feature and overall.

    Requires the feature service to have logging configured.
    """
    store = create_feature_store(ctx)

    from feast.monitoring.consistency_service import ConsistencyService

    svc = ConsistencyService(store)
    result = svc.compute_consistency(
        feature_service_name=feature_service,
        project=project,
        start_date=_to_datetime(start_date),
        end_date=_to_datetime(end_date),
        sample_rate=sample_rate,
        rel_tol=tolerance,
        abs_tol=tolerance,
    )

    state = invocation.get()
    if state is not None:
        # Structured --output mode: emit the result as the envelope payload and
        # suppress the human-readable table (--fail-threshold is a text-mode
        # convenience; structured consumers apply their own policy).
        state.data = result
        return

    if result["status"] == "skipped":
        click.echo(f"Skipped: {result['reason']}")
        return

    click.echo(f"Feature service: {result['feature_service']}")
    click.echo(
        f"Rows compared:   {result['rows_compared']} (sample_rate={result['sample_rate']})"
    )
    click.echo("")
    header = f"{'feature':<40} {'match_rate':>11} {'mismatch':>9} {'null_div':>9}"
    click.echo(header)
    click.echo("-" * len(header))
    for name, feat in sorted(result["features"].items()):
        rate = feat["match_rate"]
        rate_str = f"{rate:.4f}" if rate is not None else "n/a"
        click.echo(
            f"{name:<40} {rate_str:>11} {feat['mismatches']:>9} "
            f"{feat['null_divergence']:>9}"
        )
    click.echo("")

    overall = result["overall_consistency_score"]
    overall_str = f"{overall:.4f}" if overall is not None else "n/a"
    click.echo(f"Overall consistency score: {overall_str}")
    click.echo(f"Total null divergences:    {result['total_null_divergence']}")
    if result["uncompared_features"]:
        click.echo(
            f"Uncompared features (not in offline replay): "
            f"{', '.join(result['uncompared_features'])}"
        )
    click.echo(f"Duration: {result['duration_ms']}ms")

    if fail_threshold is not None:
        if overall is None:
            click.echo(
                "Error: no comparable values; cannot evaluate --fail-threshold.",
                err=True,
            )
            ctx.exit(1)
        elif overall < fail_threshold:
            click.echo(
                f"Error: consistency score {overall:.4f} is below threshold "
                f"{fail_threshold:.4f}.",
                err=True,
            )
            ctx.exit(1)
