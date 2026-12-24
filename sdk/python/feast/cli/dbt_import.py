"""
CLI commands for importing dbt models as Feast features.

This module provides the `feast dbt` command group for integrating
dbt models with Feast feature stores.
"""

import os
from typing import Any, Dict, List, Optional

import click
import yaml
from colorama import Fore, Style

from feast.constants import DEFAULT_DBT_TTL_DAYS, FEAST_FS_YAML_FILE_PATH_ENV_NAME
from feast.repo_config import FeastConfigError, load_repo_config
from feast.repo_operations import cli_check_repo, create_feature_store


def _resolve_ttl_days(ctx: click.Context, ttl_days: Optional[int]) -> int:
    """Resolve CLI, repository, and built-in TTL defaults without opening a store."""
    default_ttl_days = DEFAULT_DBT_TTL_DAYS
    fs_yaml_file = ctx.obj["FS_YAML_FILE"]
    explicit_config = ctx.find_root().params.get("feature_store_yaml") or os.getenv(
        FEAST_FS_YAML_FILE_PATH_ENV_NAME
    )
    if fs_yaml_file.exists() or explicit_config:
        try:
            config = load_repo_config(ctx.obj["CHDIR"], fs_yaml_file)
        except (FeastConfigError, OSError, yaml.YAMLError) as e:
            raise click.ClickException(str(e)) from e
        default_ttl_days = config.dbt.default_ttl_days

    resolved = default_ttl_days if ttl_days is None else ttl_days
    if resolved < 1 or resolved > 365:
        click.secho(
            f"Warning: Feature TTL is {resolved} days, outside the usual range "
            "of 1 to 365 days. Confirm this is intentional.",
            fg="yellow",
            err=True,
        )
    return resolved


@click.group(name="dbt")
def dbt_cmd():
    """Import dbt models as Feast features."""
    pass


@dbt_cmd.command("import")
@click.option(
    "--manifest-path",
    "-m",
    required=True,
    type=click.Path(exists=True),
    help="Path to dbt manifest.json file (typically target/manifest.json)",
)
@click.option(
    "--entity-column",
    "-e",
    "entity_columns",
    multiple=True,
    required=True,
    help="Entity column name (can be specified multiple times, e.g., -e user_id -e merchant_id)",
)
@click.option(
    "--data-source-type",
    "-d",
    type=click.Choice(["bigquery", "snowflake", "file"]),
    default="bigquery",
    show_default=True,
    help="Type of data source to create",
)
@click.option(
    "--file-path-template",
    default=None,
    help="Path template for file sources; {model} is the model name. "
    "Defaults to /data/{model}.parquet.",
)
@click.option(
    "--timestamp-field",
    "-t",
    default="event_timestamp",
    show_default=True,
    help="Timestamp field name for point-in-time joins",
)
@click.option(
    "--tag",
    "tag_filter",
    default=None,
    help="Only import models with this dbt tag (e.g., --tag feast)",
)
@click.option(
    "--model",
    "model_names",
    multiple=True,
    help="Specific model names to import (can be specified multiple times)",
)
@click.option(
    "--ttl-days",
    type=click.IntRange(min=0),
    default=None,
    help="Feature TTL in days. Overrides dbt.default_ttl_days in feature_store.yaml "
    f"(default: {DEFAULT_DBT_TTL_DAYS} days).",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Preview what would be created without applying changes",
)
@click.option(
    "--exclude-columns",
    default=None,
    help="Comma-separated list of columns to exclude from features",
)
@click.option(
    "--output",
    "-o",
    type=click.Path(),
    default=None,
    help="Output Python file path (e.g., features.py). Generates code instead of applying to registry.",
)
@click.pass_context
def import_command(
    ctx: click.Context,
    manifest_path: str,
    entity_columns: tuple,
    data_source_type: str,
    timestamp_field: str,
    tag_filter: Optional[str],
    model_names: tuple,
    ttl_days: Optional[int],
    dry_run: bool,
    exclude_columns: Optional[str],
    output: Optional[str],
    file_path_template: Optional[str] = None,
):
    """
    Import dbt models as Feast FeatureViews.

    This command parses a dbt manifest.json file and creates corresponding
    Feast DataSource and FeatureView objects.

    Examples:

        # Import all models with 'feast' tag
        feast dbt import -m target/manifest.json -e driver_id --tag feast

        # Import specific models
        feast dbt import -m target/manifest.json -e customer_id --model orders --model customers

        # Dry run to preview changes
        feast dbt import -m target/manifest.json -e driver_id --tag feast --dry-run

        # Generate Python file instead of applying to registry
        feast dbt import -m target/manifest.json -e driver_id --tag feast --output features.py
    """
    from feast.dbt.mapper import (
        DbtToFeastMapper,
        _validate_file_path_template,
        map_dbt_type_to_feast_type,
    )
    from feast.dbt.parser import DbtManifestParser, DbtModel
    from feast.types import (
        Array,
        Int32,
        Int64,
        String,
        UnixTimestamp,
        ZonedTimestamp,
    )

    try:
        _validate_file_path_template(file_path_template, data_source_type)
    except ValueError as e:
        raise click.BadParameter(str(e), param_hint="--file-path-template") from e

    ttl_days = _resolve_ttl_days(ctx, ttl_days)
    click.echo(f"Feature TTL: {ttl_days} days")

    # Parse manifest
    click.echo(f"{Fore.CYAN}Parsing dbt manifest: {manifest_path}{Style.RESET_ALL}")

    try:
        parser = DbtManifestParser(manifest_path)
        parser.parse()
    except (FileNotFoundError, ValueError, ImportError) as e:
        click.echo(f"{Fore.RED}Error: {e}{Style.RESET_ALL}", err=True)
        raise SystemExit(1)

    # Display manifest info
    if parser.dbt_version:
        click.echo(f"  dbt version: {parser.dbt_version}")
    if parser.project_name:
        click.echo(f"  Project: {parser.project_name}")

    # Convert tuple to list and validate
    entity_cols: List[str] = list(entity_columns) if entity_columns else []

    # Validation: At least one entity required (redundant with required=True but explicit)
    if not entity_cols:
        click.echo(
            f"{Fore.RED}Error: At least one entity column required{Style.RESET_ALL}",
            err=True,
        )
        raise SystemExit(1)

    # Validation: No duplicate entity columns
    if len(entity_cols) != len(set(entity_cols)):
        duplicates = [col for col in entity_cols if entity_cols.count(col) > 1]
        click.echo(
            f"{Fore.RED}Error: Duplicate entity columns: {', '.join(set(duplicates))}{Style.RESET_ALL}",
            err=True,
        )
        raise SystemExit(1)

    click.echo(f"Entity columns: {', '.join(entity_cols)}")

    # Get models with filters
    model_list: Optional[List[str]] = list(model_names) if model_names else None
    models = parser.get_models(model_names=model_list, tag_filter=tag_filter)

    if not models:
        click.echo(
            f"{Fore.YELLOW}No models found matching the criteria.{Style.RESET_ALL}"
        )
        if tag_filter:
            click.echo(f"  Tag filter: {tag_filter}")
        if model_names:
            click.echo(f"  Model names: {', '.join(model_names)}")
        raise SystemExit(0)

    click.echo(f"{Fore.GREEN}Found {len(models)} model(s) to import:{Style.RESET_ALL}")
    for model in models:
        tags_str = f" [tags: {', '.join(model.tags)}]" if model.tags else ""
        click.echo(f"  - {model.name} ({len(model.columns)} columns){tags_str}")

    # Parse exclude columns
    excluded: Optional[List[str]] = None
    if exclude_columns:
        excluded = [c.strip() for c in exclude_columns.split(",")]

    # Create mapper
    mapper = DbtToFeastMapper(
        data_source_type=data_source_type,
        timestamp_field=timestamp_field,
        ttl_days=ttl_days,
        file_path_template=file_path_template,
    )

    # Generate Feast objects
    click.echo(f"\n{Fore.CYAN}Generating Feast objects...{Style.RESET_ALL}")

    all_objects: List[Any] = []
    entities_created: Dict[str, Any] = {}
    valid_models: List[DbtModel] = []

    for model in models:
        # Validate timestamp field exists
        column_names = [c.name for c in model.columns]
        if timestamp_field not in column_names:
            click.echo(
                f"{Fore.YELLOW}Warning: Model '{model.name}' missing timestamp "
                f"field '{timestamp_field}'. Skipping.{Style.RESET_ALL}"
            )
            continue

        # The parser reports STRING for columns with no declared data_type.
        timestamp_column = next(c for c in model.columns if c.name == timestamp_field)
        if map_dbt_type_to_feast_type(timestamp_column.data_type) not in (
            UnixTimestamp,
            ZonedTimestamp,
        ):
            click.echo(
                f"{Fore.YELLOW}Warning: Model '{model.name}' timestamp field "
                f"'{timestamp_field}' has type '{timestamp_column.data_type}', "
                f"which does not map to a timestamp type. Importing anyway. "
                f"Declare it as a timestamp type in schema.yml if this is wrong."
                f"{Style.RESET_ALL}"
            )

        # Validate ALL entity columns exist
        missing_entities = [e for e in entity_cols if e not in column_names]
        if missing_entities:
            click.echo(
                f"{Fore.YELLOW}Warning: Model '{model.name}' missing entity "
                f"column(s): {', '.join(missing_entities)}. Skipping.{Style.RESET_ALL}"
            )
            continue

        # Validate entity column types: arrays cannot be entity keys, and
        # types other than strings and integers make poor join keys
        columns_by_name = {c.name: c for c in model.columns}
        entity_types = {
            e: map_dbt_type_to_feast_type(columns_by_name[e].data_type)
            for e in entity_cols
        }
        array_entities = [e for e, t in entity_types.items() if isinstance(t, Array)]
        if array_entities:
            click.echo(
                f"{Fore.YELLOW}Warning: Model '{model.name}' has array entity "
                f"column(s): {', '.join(array_entities)}. Skipping.{Style.RESET_ALL}"
            )
            continue

        for entity_col, feast_type in entity_types.items():
            if feast_type not in (String, Int32, Int64):
                click.echo(
                    f"{Fore.YELLOW}Warning: Model '{model.name}' entity column "
                    f"'{entity_col}' has type "
                    f"'{columns_by_name[entity_col].data_type}' (Feast type "
                    f"{feast_type}), which may not be suitable as an entity key. "
                    f"Recommended types: STRING, INT64. Importing anyway."
                    f"{Style.RESET_ALL}"
                )

        # Create or reuse entities (one per entity column)
        model_entities: List[Any] = []
        for entity_col in entity_cols:
            if entity_col not in entities_created:
                # Use mapper's internal method for value type inference
                entity_value_type = mapper._infer_entity_value_type(model, entity_col)
                entity = mapper.create_entity(
                    name=entity_col,
                    description="Entity key for dbt models",
                    value_type=entity_value_type,
                )
                entities_created[entity_col] = entity
                all_objects.append(entity)
            else:
                entity = entities_created[entity_col]
            model_entities.append(entity)

        # Create data source
        data_source = mapper.create_data_source(
            model=model,
            timestamp_field=timestamp_field,
        )
        all_objects.append(data_source)

        # Create feature view
        feature_view = mapper.create_feature_view(
            model=model,
            source=data_source,
            entity_columns=entity_cols,
            entities=model_entities,
            timestamp_field=timestamp_field,
            ttl_days=ttl_days,
            exclude_columns=excluded,
        )
        all_objects.append(feature_view)
        valid_models.append(model)

        click.echo(
            f"  {Fore.GREEN}✓{Style.RESET_ALL} {model.name}: "
            f"DataSource + FeatureView ({len(feature_view.features)} features)"
        )

    if not all_objects:
        click.echo(
            f"{Fore.YELLOW}No valid models to import (check warnings above).{Style.RESET_ALL}"
        )
        raise SystemExit(0)

    # Summary
    click.echo(f"\n{Fore.CYAN}Summary:{Style.RESET_ALL}")
    click.echo(f"  Entities: {len(entities_created)}")
    click.echo(f"  DataSources: {len(valid_models)}")
    click.echo(f"  FeatureViews: {len(valid_models)}")

    # Generate Python file if --output specified
    if output:
        from feast.dbt.codegen import generate_feast_code

        code = generate_feast_code(
            models=valid_models,
            entity_columns=entity_cols,
            data_source_type=data_source_type,
            timestamp_field=timestamp_field,
            ttl_days=ttl_days,
            manifest_path=manifest_path,
            project_name=parser.project_name or "",
            exclude_columns=excluded,
            online=True,
            file_path_template=file_path_template,
        )

        with open(output, "w") as f:
            f.write(code)

        click.echo(
            f"\n{Fore.GREEN}✓ Generated Feast definitions: {output}{Style.RESET_ALL}"
        )
        click.echo("  You can now import this file in your feature_store.yaml repo.")
        return

    if dry_run:
        click.echo(f"\n{Fore.YELLOW}Dry run - no changes applied.{Style.RESET_ALL}")
        click.echo("Remove --dry-run flag to apply changes.")
        return

    # Apply to Feast
    click.echo(f"\n{Fore.CYAN}Applying to Feast registry...{Style.RESET_ALL}")

    repo = ctx.obj["CHDIR"]
    fs_yaml_file = ctx.obj["FS_YAML_FILE"]
    cli_check_repo(repo, fs_yaml_file)
    store = create_feature_store(ctx)

    store.apply(all_objects)

    click.echo(
        f"{Fore.GREEN}✓ Successfully imported {len(valid_models)} dbt model(s) "
        f"to Feast project '{store.project}'{Style.RESET_ALL}"
    )


@dbt_cmd.command("list")
@click.option(
    "--manifest-path",
    "-m",
    required=True,
    type=click.Path(exists=True),
    help="Path to dbt manifest.json file",
)
@click.option(
    "--tag",
    "tag_filter",
    default=None,
    help="Filter models by dbt tag",
)
@click.option(
    "--show-columns",
    is_flag=True,
    default=False,
    help="Show column details for each model",
)
def list_command(
    manifest_path: str,
    tag_filter: Optional[str],
    show_columns: bool,
):
    """
    List dbt models available for import.

    Examples:

        # List all models
        feast dbt list -m target/manifest.json

        # List models with specific tag
        feast dbt list -m target/manifest.json --tag feast

        # Show column details
        feast dbt list -m target/manifest.json --show-columns
    """
    from feast.dbt.parser import DbtManifestParser

    click.echo(f"{Fore.CYAN}Parsing dbt manifest: {manifest_path}{Style.RESET_ALL}")

    try:
        parser = DbtManifestParser(manifest_path)
        parser.parse()
    except (FileNotFoundError, ValueError, ImportError) as e:
        click.echo(f"{Fore.RED}Error: {e}{Style.RESET_ALL}", err=True)
        raise SystemExit(1)

    if parser.dbt_version:
        click.echo(f"  dbt version: {parser.dbt_version}")
    if parser.project_name:
        click.echo(f"  Project: {parser.project_name}")

    models = parser.get_models(tag_filter=tag_filter)

    if not models:
        click.echo(f"{Fore.YELLOW}No models found.{Style.RESET_ALL}")
        return

    click.echo(f"\n{Fore.GREEN}Found {len(models)} model(s):{Style.RESET_ALL}\n")

    for model in models:
        tags_str = f" [tags: {', '.join(model.tags)}]" if model.tags else ""
        click.echo(f"{Fore.CYAN}{model.name}{Style.RESET_ALL}{tags_str}")
        click.echo(f"  Table: {model.full_table_name}")
        if model.description:
            desc = model.description[:80] + (
                "..." if len(model.description) > 80 else ""
            )
            click.echo(f"  Description: {desc}")

        if show_columns and model.columns:
            click.echo(f"  Columns ({len(model.columns)}):")
            for col in model.columns:
                type_str = col.data_type or "unknown"
                click.echo(f"    - {col.name}: {type_str}")

        click.echo()
