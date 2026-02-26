#!/bin/bash
# Run tests on Databricks compute from local VS Code

# Check if you have ctl-dev profile
if ! grep -q "\[ctl-dev\]" ~/.databrickscfg 2>/dev/null; then
    echo "❌ No ctl-dev profile found. Run:"
    echo "   databricks auth login --host https://dbc-e9387fef-8cf9.cloud.databricks.com/"
    echo "   (Use 'ctl-dev' as the profile name)"
    exit 1
fi

# Check if uv is installed
if ! command -v uv &> /dev/null; then
    echo "❌ uv not installed. Install with:"
    echo "   brew install uv"
    exit 1
fi

# Setup project if needed
if [ ! -d ".venv" ]; then
    echo "📦 Setting up virtual environment..."
    uv sync --dev
fi

# Run tests on Databricks
echo "☁️  Running tests on Databricks compute..."
DATABRICKS_CONFIG_PROFILE=ctl-dev uv run pytest tests/unit/ -v
