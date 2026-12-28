import boto3
import pytest
from moto import mock_s3

from feast.infra.offline_stores import ibis
from feast.infra.utils import aws_utils

BUCKET = "staging"
REGION = "us-west-2"


@pytest.fixture(params=["aws_utils", "ibis"])
def list_s3_files(request):
    """Both helpers that list the files of an export staged in S3."""
    if request.param == "aws_utils":
        return lambda path: aws_utils.list_s3_files(REGION, path)
    return lambda path: ibis.list_s3_files(path, None)


@pytest.fixture
def s3(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    with mock_s3():
        client = boto3.client("s3", region_name=REGION)
        client.create_bucket(
            Bucket=BUCKET,
            CreateBucketConfiguration={"LocationConstraint": REGION},
        )
        yield client


def test_lists_more_files_than_fit_in_one_response(s3, list_s3_files):
    # S3 returns at most 1,000 objects per response.
    keys = [f"export/part-{i:05d}.parquet" for i in range(1001)]
    for key in keys:
        s3.put_object(Bucket=BUCKET, Key=key, Body=b"")
    s3.put_object(Bucket=BUCKET, Key="other/part-00000.parquet", Body=b"")

    files = list_s3_files(f"s3://{BUCKET}/export")

    assert files == [f"s3://{BUCKET}/{key}" for key in keys]


def test_returns_no_files_for_an_empty_export(s3, list_s3_files):
    assert list_s3_files(f"s3://{BUCKET}/export") == []
