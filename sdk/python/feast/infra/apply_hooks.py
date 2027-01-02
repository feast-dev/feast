from typing import Iterable

from feast.base_feature_view import BaseFeatureView
from feast.feature_view import FeatureView
from feast.repo_config import RepoConfig


def run_data_source_hooks(
    config: RepoConfig,
    project: str,
    views_to_delete: Iterable[BaseFeatureView],
    views_to_keep: Iterable[BaseFeatureView],
) -> None:
    """
    Tells the batch source of each feature view that the view was applied or deleted.

    Args:
        config: The config of the feature store being applied.
        project: The Feast project the views belong to.
        views_to_delete: Views that this apply removes from the project.
        views_to_keep: Views that this apply creates, updates or leaves unchanged.
    """
    for view in views_to_keep:
        if isinstance(view, FeatureView) and view.batch_source is not None:
            view.batch_source.on_feature_view_applied(config, project, view)
    for view in views_to_delete:
        if isinstance(view, FeatureView) and view.batch_source is not None:
            view.batch_source.on_feature_view_deleted(config, project, view)
