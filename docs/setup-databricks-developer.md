# Local development environment setup for Databricks
Follow these instruction to setup Databricks CLI and VS Code to work on Databricks development. Note that you can also [develop directly in the Databricks workspace.](https://docs.databricks.com/aws/en/dev-tools/bundles/workspace).

1. [Install Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install#homebrew-install)
2. [Authenticate](https://docs.databricks.com/aws/en/dev-tools/cli/authentication#oauth-user-to-machine-u2m-authentication)
    For the first authentication in `ctl-dev`, run: `databricks auth login --host https://dbc-e9387fef-8cf9.cloud.databricks.com/`
    Then use `ctl-dev` as a profile name.
    For next authentications: `databricks auth login -p ctl-dev`
3. [Install uv](https://docs.astral.sh/uv/getting-started/installation/).
4. On the root directory of alchemy (the folder containing pyproject.toml), run: `uv sync --dev`
5. Activate the virtual environment: `source .venv/bin/activate`
6. Then install pre-commit hooks by running: `pre-commit install`
7. Install [Databricks extension for VS Code](https://marketplace.visualstudio.com/items?itemName=databricks.databricks).
8. Set `DATABRICKS_PROJECT_PACKAGES` to your target group (e.g., `dev`).
9. Test your setup by running unit tests on a DBR compute: `DATABRICKS_CONFIG_PROFILE=ctl-dev DATABRICKS_SERVERLESS_COMPUTE_ID=auto uv run pytest`
10. To deploy to dev environment, run `DATABRICKS_CONFIG_PROFILE=ctl-dev databricks bundle deploy -t dev_local`
(The target is important as DAB configuration is different for local vs GHA. So always use either dev_local or external_contractors_vc4_local when deploying from your development environment which will deploy a bundle in your own space and non shared pipelines for you while GHA uses Shared pipelines)

NOTE: Instead of prefixing commands, you can set these for the current session in bash/zsh: `export DATABRICKS_CONFIG_PROFILE=ctl-dev` and `export DATABRICKS_PROJECT_PACKAGES=dev`. You may also add them to your shell profile (e.g., `~/.zshrc`) or manage via a `.env` file if using dotenv.
