"""Create a tiny Parquet split and upload it to a Hugging Face dataset repo."""

import argparse
import tempfile
from pathlib import Path

import pandas as pd
from huggingface_hub import HfApi


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "repo_id", help="Dataset repo id, for example your-account/feast-hf-demo"
    )
    args = parser.parse_args()

    sample = pd.DataFrame(
        {
            "driver_id": [1, 1, 2],
            "event_timestamp": pd.to_datetime(
                [
                    "2025-01-01T00:00:00Z",
                    "2025-01-02T00:00:00Z",
                    "2025-01-01T12:00:00Z",
                ],
                utc=True,
            ),
            "conv_rate": [0.12, 0.15, 0.08],
        }
    )

    api = HfApi()
    api.create_repo(repo_id=args.repo_id, repo_type="dataset", exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="feast-hf-example-") as temp_dir:
        parquet_path = Path(temp_dir) / "train-00000-of-00001.parquet"
        sample.to_parquet(parquet_path, index=False)
        api.upload_file(
            path_or_fileobj=str(parquet_path),
            path_in_repo="data/train-00000-of-00001.parquet",
            repo_id=args.repo_id,
            repo_type="dataset",
            commit_message="Add Feast Hugging Face offline store example data",
        )

    print(f"Uploaded sample split to https://huggingface.co/datasets/{args.repo_id}")


if __name__ == "__main__":
    main()
