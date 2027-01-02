import warnings

GE_VALIDATION_DEPRECATION_MESSAGE = (
    "Great Expectations based dataset validation (ge_profiler, ValidationReference, "
    "FeatureStore.validate_logged_features and `feast validate`) is deprecated and will "
    "be removed in a future release. Use Feature Quality Monitoring "
    "(`feast monitor run`) instead: "
    "https://docs.feast.dev/how-to-guides/feature-monitoring"
)


def warn_ge_validation_deprecated(stacklevel: int = 2) -> None:
    """
    Warn that Great Expectations based validation is deprecated.

    Call this where a user opts in to validation, not where stored validation
    references are read: every registry read deserializes them.

    Args:
        stacklevel: Same meaning as in ``warnings.warn``, relative to the caller.
    """
    warnings.warn(
        GE_VALIDATION_DEPRECATION_MESSAGE,
        DeprecationWarning,
        stacklevel=stacklevel + 1,
    )
