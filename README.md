# Alchemy

Databricks project that uses [Databricks Asset Bundles (DABs)](https://docs.databricks.com/aws/en/dev-tools/bundles).

To setup your local development environment, follow the [setup instructions](docs/setup-databricks-developer.md).

## Testing

### Running Tests Locally

```bash
# Run all unit tests
uv run pytest tests/unit -v

# Run tests in parallel
uv run pytest tests/unit -v -n auto

# Run with coverage
uv run pytest tests/unit --cov=src --cov-report=term-missing
```

### Pre-commit Hooks

Tests run automatically on `git push` via pre-commit:

```bash
# Install hooks
uv run pre-commit install --install-hooks

# Run manually
uv run pre-commit run --all-files
```

#### ⚡ Performance Note

The pre-push pytest hook takes **2-3 minutes** to run because it initializes a remote Databricks Spark session. This is intentional to ensure tests run against production-like infrastructure.

**For rapid iteration during development:**

```bash
# Skip pytest during push (useful for WIP commits)
SKIP=pytest git push

# Or bypass all pre-commit hooks
git push --no-verify
```

**Note:** CI will still run all tests. These options are for local development convenience only.

**Why does it take 3 minutes?** See [PYTEST_PERFORMANCE_ANALYSIS.md](PYTEST_PERFORMANCE_ANALYSIS.md) for detailed performance analysis and recommendations.

### CI/CD Integration

Tests run automatically in GitHub Actions:

- On every push to `main` or `dev` branches
- On every pull request to `main` or `dev` branches
- Before every deployment (dev, stage, prod)

**Deployments are blocked if tests fail.** The workflow runs:

1. Unit tests with pytest
2. Ruff linting and format checks
3. Coverage reporting

Test results and coverage reports are uploaded as artifacts.
