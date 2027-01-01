# Setting up your environment
> Please see the [Development Guide](https://docs.feast.dev/project/development-guide) for project level development instructions and [Contributing Guide](https://github.com/feast-dev/feast/blob/master/CONTRIBUTING.md) for specific details on how to set up your develop environment and contribute to Feast.

# Maintainers Development
> In most scenarios, your code changes or the areas of Feast that you are actively maintaining will only touch parts of the code(e.g one offline store/online store).

## Forked Repo Best Practices
1.  You should setup your fork so that you can make pull requests against your own master branch.
    - This prevents unnecessary integration tests and other github actions that are irrelevant to your code changes from being run every time you would like to make a code change.
    - **NOTE**: Most workflows are enabled by default so manually [disable workflows](https://docs.github.com/en/actions/managing-workflow-runs/disabling-and-enabling-a-workflow) that are not needed.
2. When you are ready to merge changes into the official feast branch, make a pull request with the main feast branch and request a review from other maintainers.
    - Since your code changes should only touch tests that are relevant to your functionality, and other tests should pass as well.

**NOTE**: Remember to frequently sync your fork master branch with `feast-dev/feast:master`.

## Github Actions Workflow on Fork
- **Recommended**: The github actions workflows that should be enabled on the fork are as follows:
    - `unit-tests`
        - Runs all of the unit tests that should always pass.
    - `linter`
        - Lints your pr for styling or complexity issues using mypy, isort, and flake.
    - `build_wheels`
        - Release verification workflow to use for [release](release-process.md).

## Integration tests on your own cloud account
Pull requests to `feast-dev/feast` run the tests that need no credentials. Tests on real AWS and GCP services run nightly on `master`.

To test a change against a cloud service before it is merged, set up your credentials as described in the [Development Guide](development-guide.md), then run the tests for that provider:

```bash
make test-python-aws-integration
make test-python-gcp-integration
make test-python-snowflake-integration
```
