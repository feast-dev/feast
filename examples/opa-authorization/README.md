# Authorizing Feast with Open Policy Agent

An example policy for Feast servers that ask [Open Policy Agent](https://www.openpolicyagent.org/) (OPA) what a user may do. See
[the documentation](../../docs/getting-started/components/authz_manager.md#deciding-with-open-policy-agent) for all options.

| File | |
|---|---|
| `policy.rego` | The rules. Replace them with your own. |
| `feast.rego` | Connects Feast's queries to the `allow` rule. Keep it as it is. |
| `policy_test.rego` | Tests for the rules. |

Test the policy, then start OPA with it:

```bash
opa test .
opa run --server --addr localhost:8181 feast.rego policy.rego
```

Point the Feast servers to it in `feature_store.yaml`:

```yaml
auth:
  type: oidc
  auth_discovery_url: https://idp.example.com/.well-known/openid-configuration
  authorization:
    type: opa
    url: http://localhost:8181/v1/data/feast/allowed
    forward_claims: [region]
```

Add `--set decision_logs.console=true` to see each query and its answer.
