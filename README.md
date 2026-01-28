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

#### Workspace Configuration

Tests automatically detect the correct Databricks workspace for volume paths. The workspace is determined by:

1. **DATABRICKS_WORKSPACE** environment variable (set by CI/CD or explicit override)
2. **DATABRICKS_CONFIG_PROFILE** environment variable (for local development, e.g., `ctl-dev` → `dev`)
3. Default to `dev` workspace

**In CI/CD:** The GitHub Actions workflows automatically pass the correct workspace based on the deployment target:
- `ctl-dev-deploy.yml` → `dev` workspace
- `ctl-external-contractors-deploy.yml` → `external_contractors_v4c` workspace
- `ctl-stage-deploy.yml` → `stage` workspace
- `ctl-prod-deploy.yml` → `prod` workspace

**For local development:**
```bash
# Run tests in dev workspace (default)
DATABRICKS_CONFIG_PROFILE=ctl-dev uv run pytest tests/unit

# Run tests in external contractors workspace
DATABRICKS_CONFIG_PROFILE=ctl-external-contractors uv run pytest tests/unit

# Explicit workspace override
DATABRICKS_WORKSPACE=custom_workspace uv run pytest tests/unit
```

### Pre-commit Hooks

Tests run automatically on `git push` via pre-commit:

```bash
# Install hooks
uv run pre-commit install --install-hooks

# Run manually
uv run pre-commit run --all-files
```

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
