# Run with: opa test .
package feast_test

import data.feast

scientist := {"name": "dana", "roles": ["data-scientist"], "groups": [], "namespaces": [], "claims": {}}

view(name, pii) := {"type": "FeatureView", "name": name, "owner": "", "tags": {"pii": pii}}

test_personal_data_needs_eu if {
	resources := [view("cards", "false"), view("people", "true")]
	feast.allowed == {0} with input as {"user": scientist, "actions": ["read_online"], "resources": resources}

	in_eu := object.union(scientist, {"claims": {"region": "eu"}})
	feast.allowed == {0, 1} with input as {"user": in_eu, "actions": ["read_online"], "resources": resources}
}

test_all_actions_must_be_allowed if {
	feast.allowed == set() with input as {
		"user": scientist,
		"actions": ["describe", "update"],
		"resources": [view("cards", "false")],
	}
}

test_application_reads_only_its_service if {
	feast.allowed == {0} with input as {
		"user": {"name": "fraud-app", "roles": [], "groups": [], "namespaces": [], "claims": {}},
		"actions": ["read_online"],
		"resources": [
			{"type": "FeatureService", "name": "fraud", "tags": {}, "owner": ""},
			{"type": "FeatureService", "name": "churn", "tags": {}, "owner": ""},
			view("fraud", "false"),
		],
	}
}
