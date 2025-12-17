#!/bin/bash

# "$@" correctly expands to the list of staged files, e.g., "file1.yml" "file2.yml"
uv run python src/pipeline_framework/config/validator/config_validator.py "$@"

# Exit with the status code of the last executed command (uv run)
exit $?
