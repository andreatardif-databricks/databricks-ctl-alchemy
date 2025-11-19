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
8. Test your setup by running unit tests on a DBR compute: `DATABRICKS_CONFIG_PROFILE=ctl-dev uv run pytest`
9. To deploy to dev environment, run `DATABRICKS_CONFIG_PROFILE=ctl-dev databricks bundle deploy -t dev` (or just omit the env, since dev is the default target)

NOTE: Instead of prefixing your commands with the environment variable, you can also run `export DATABRICKS_CONFIG_PROFILE=ctl-dev` to set this for the current session OR add this directly to your `~/.zshrc` so it defaults to `ctl-dev` profile. A third option is to not name it `ctl-dev`, but use it as the `default` profile instead. This is a matter of personal preference on how you'd like to manage your own environment. Having this as a variable in `.env` is also an option if you use `dotenv` for example.

### When deploying a Databricks Asset Bundle from scratch, remove the terraform.tfstate file first. This file stores the previous deployment state, and keeping it can cause conflicts during a fresh deployment.
folder location -> .databricks\bundle\external-contractors\terraform\terraform.tfstate

