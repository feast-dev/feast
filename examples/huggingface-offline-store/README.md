# Hugging Face offline store example

This example exercises Feast historical retrieval and latest-value
materialization from a Hugging Face dataset repository using the `datasets`
library.

From the Feast repository root, install the optional Hugging Face Datasets and
Hub dependencies. Authenticate if you will upload to a private dataset repo:

```bash
uv sync --extra hf_datasets
hf auth login
```

Create a small dataset repository and upload the example rows:

```bash
uv run python examples/huggingface-offline-store/upload_sample.py YOUR_ACCOUNT/feast-hf-demo
export HF_DATASET_REPO=YOUR_ACCOUNT/feast-hf-demo
```

The dataset can be public or private. For a private repository, the Hub login
must be available to both the upload script and Feast process.

Register the example feature view and run historical retrieval, materialization,
and online retrieval:

```bash
uv run feast -c examples/huggingface-offline-store apply
uv run python examples/huggingface-offline-store/run_demo.py
```

The demo expects `driver_id`, `event_timestamp`, and `conv_rate` columns. To
read a different dataset, set `HF_DATASET_REPO` and update the schema, split,
config, or timestamp field in `repo.py` to match it. A revision can be pinned
with `HF_DATASET_REVISION` (defaults to `main`).

The integration is contrib and in alpha development. It loads the configured
dataset split into pandas for local execution, so it is intended for local and
moderate-sized datasets.
