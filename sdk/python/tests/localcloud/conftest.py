"""Collection gate for the LocalCloud integration tests.

These tests exercise live GCP-compatible services (BigQuery, Bigtable, GCS)
provided by the LocalCloud harness and are driven exclusively by the dedicated
``pr-local-cloud-integration-tests`` workflow (``.github/workflows/localcloud.yml``),
which sets ``LOCALCLOUD_TEST=1`` and points the SDK at the running services.

The general integration suites (e.g. ``make test-python-integration`` and the
master benchmark run) collect the whole ``sdk/python/tests`` tree. Importing this
module there pulls in optional cloud SDKs (``google-cloud-bigtable`` and its
OpenTelemetry stack) at collection time and, even when those import cleanly, the
tests cannot pass without the LocalCloud services and their environment. Gate
collection on ``LOCALCLOUD_TEST`` so these tests only run under their own
workflow and are skipped everywhere else.
"""

import os

if not os.environ.get("LOCALCLOUD_TEST"):
    collect_ignore_glob = ["test_*.py"]
