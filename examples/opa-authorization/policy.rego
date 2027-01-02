# An example policy. `allow` sees one resource and one action:
#
#   input.user      name, roles, groups, namespaces, claims
#   input.project   Feast project
#   input.action    create, describe, update, delete,
#                   read_online, read_offline, write_online or write_offline
#   input.resource  type, name, tags, owner
package feast

default allow := false

feature_view_types := {
	"FeatureView",
	"BatchFeatureView",
	"StreamFeatureView",
	"OnDemandFeatureView",
	"LabelView",
}

allow if "admin" in input.user.roles

# Applications read the feature service named after them.
allow if {
	input.action == "read_online"
	input.resource.type == "FeatureService"
	input.user.name == sprintf("%s-app", [input.resource.name])
}

# Data scientists read feature views, but personal data only from within the EU. This
# needs `forward_claims: [region]` in feature_store.yaml.
allow if {
	"data-scientist" in input.user.roles
	input.action in {"describe", "read_online", "read_offline"}
	input.resource.type in feature_view_types
	may_see_data
}

may_see_data if object.get(input.resource.tags, "pii", "false") != "true"

may_see_data if input.user.claims.region == "eu"
