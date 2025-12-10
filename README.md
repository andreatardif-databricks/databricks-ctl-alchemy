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

### Test Structure

Tests are located in `tests/unit/` and cover:

- `config_validation_test.py` - YAML configuration validation
- `pipeline_entry_test.py` - Pipeline entry point logic
- `append_loader_test.py` - Append loader functionality
- `merge_loader_test.py` - CDC/merge loader functionality
- `test_json_cloudfiles_reader.py` - JSON Auto Loader reader
- `test_kafka_topic_reader.py` - Kafka reader
- `vrd_transformer_test.py` - VRD transformer
- `decryption_transformer_test.py` - Decryption transformer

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
