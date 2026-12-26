#!/usr/bin/env bash
# Run the Python unit suites concurrently on one macOS runner.
set -euo pipefail

run_dir=$(mktemp -d "$RUNNER_TEMP/feast-python.XXXXXXXX")
# uv coordinates concurrent cache access. Leave pruning until the runner is torn down.
export UV_CACHE_DIR="$run_dir/cache"

run_suite() (
    export PYTHON="$1"
    checkout="$run_dir/source-$PYTHON"
    interpreter=$(command -v "python$PYTHON") || exit 1
    git worktree add --quiet --detach "$checkout" HEAD || exit 1
    trap 'cd "$GITHUB_WORKSPACE" && git worktree remove --force "$checkout"' EXIT
    cd "$checkout"

    export TMPDIR="$run_dir/tmp-$PYTHON"
    mkdir "$TMPDIR"

    # Make selects the pinned requirements using python on PATH.
    uv venv --python "$interpreter" .venv
    source .venv/bin/activate
    UV_COMPILE_BYTECODE=1 make install-python-dependencies-ci
    uv run --no-sync python -m compileall -q -j 1 sdk/python/feast

    export PYSPARK_PYTHON="$PWD/.venv/bin/python"
    export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
    export PYTHONPATH="$PWD/sdk/python:$PWD/.venv/lib/python$PYTHON/site-packages"
    printf 'Python %s unit tests started at %s\n' "$PYTHON" "$(date -u +%FT%TZ)"
    make test-python-unit
    test -s coverage.xml
    printf 'Python %s unit tests finished at %s\n' "$PYTHON" "$(date -u +%FT%TZ)"
)

versions=("$@")
pids=()
for version in "${versions[@]}"; do
    run_suite "$version" > "$run_dir/$version.log" 2>&1 &
    pids+=("$!")
done

# Wait for every suite and emit its full log without interleaving output.
result=0
for i in "${!versions[@]}"; do
    version=${versions[$i]}
    status=0
    wait "${pids[$i]}" || status=$?
    printf '::group::Python %s (exit %s)\n' "$version" "$status"
    cat "$run_dir/$version.log"
    printf '::endgroup::\n'
    if ((status != 0)); then
        printf '::error::Python %s unit suite failed with exit %s\n' "$version" "$status"
        result=1
    fi
done
exit "$result"
