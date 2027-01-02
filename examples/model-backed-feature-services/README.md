# Model-backed feature services

Keeps the list of features a model needs inside the model, so pushing a new model
version needs no change in Feast.

```bash
pip install "feast[mlflow]" scikit-learn
python demo.py
```

It takes about a minute, needs no other services, and cleans up after itself.

| Step | Shows |
|---|---|
| 1 | The platform team applies a pointer, before any model exists |
| 2 | A data scientist trains with a feature service that is never applied, and pushes v1 |
| 3 | The application reads v1's features from `feast serve` |
| 4 | v2 starts using another feature view; only `feast feature-services sync` is needed |
| 5 | Servers still running v1 keep getting v1's features |
| 6 | The application can read the model's features but not the views; a data scientist can read the views but not the service; an intern is denied |
| 7 | Serving and `feast apply` survive losing the MLflow database |
| 8 | Rolling back the model rolls back its features |

- [`feature_repo/features.py`](feature_repo/features.py): the pointer and the permissions
- [`demo.py`](demo.py): `push_model` is the data scientist's side, `predict` the application's
- [`identity_provider.py`](identity_provider.py): issues signed tokens in place of Keycloak; for demonstration only

See [the MLflow reference](../../docs/reference/mlflow.md#keep-the-feature-definition-with-the-model)
for details and limitations.
