#!/usr/bin/env bash
# Run one Python version on the shared macOS unit test runner.
set -euo pipefail

export PYTHON="$1"
interpreter=$(command -v "python$PYTHON")
checkout=$(mktemp -d "$RUNNER_TEMP/feast-$PYTHON.XXXXXXXX")
git worktree add --quiet --detach "$checkout" HEAD

# Free the checkout and installed dependencies before the next version, even on failure.
cleanup() {
    cd "$GITHUB_WORKSPACE"
    git worktree remove --force "$checkout"
    uv cache prune --ci
}
trap cleanup EXIT
cd "$checkout"

# Make selects the pinned requirements using python on PATH.
uv venv --python "$interpreter" .venv
source .venv/bin/activate
UV_COMPILE_BYTECODE=1 make install-python-dependencies-ci
uv run --no-sync python -m compileall -q -j 0 sdk/python/feast

export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
export PYTHONPATH="$PWD/sdk/python:$PWD/.venv/lib/python$PYTHON/site-packages"
make test-python-unit
