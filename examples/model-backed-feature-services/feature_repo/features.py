from datetime import timedelta

from feast import Entity, FeatureService, FeatureView, Field, FileSource, ValueType
from feast.permissions.action import AuthzedAction
from feast.permissions.permission import Permission
from feast.permissions.policy import RoleBasedPolicy
from feast.types import Float64, Int64

card = Entity(name="card", join_keys=["card_id"], value_type=ValueType.INT64)

card_activity = FeatureView(
    name="card_activity",
    entities=[card],
    ttl=timedelta(days=30),
    schema=[
        Field(name="spend_7d", dtype=Float64),
        Field(name="transactions_7d", dtype=Int64),
    ],
    source=FileSource(
        path="data/card_activity.parquet", timestamp_field="event_timestamp"
    ),
)

card_risk = FeatureView(
    name="card_risk",
    entities=[card],
    ttl=timedelta(days=30),
    schema=[Field(name="chargebacks_90d", dtype=Int64)],
    source=FileSource(path="data/card_risk.parquet", timestamp_field="event_timestamp"),
)

# The only thing registered for the model: a pointer. It lists no features and
# does not change when a new model version is pushed.
fraud = FeatureService(name="fraud", model="models:/fraud@production")

# Feast registers module-level objects only, so do not put these in a list: it
# would be skipped, and without permissions every authenticated user has access.

# The application may read whatever the fraud model needs, and nothing else.
fraud_app = Permission(
    name="fraud-app",
    types=FeatureService,
    name_patterns=["^fraud$"],
    policy=RoleBasedPolicy(roles=["fraud-app"]),
    actions=[AuthzedAction.READ_ONLINE],
)

# Data scientists may read the feature views themselves.
data_science = Permission(
    name="data-science",
    types=FeatureView,
    policy=RoleBasedPolicy(roles=["data-scientist"]),
    actions=[AuthzedAction.READ_ONLINE, AuthzedAction.READ_OFFLINE],
)
