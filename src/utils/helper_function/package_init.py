import logging
import os
import sys

library_name = ["pycryptodome", "phonenumbers"]


def check_and_install_libraries():
    # Only install at runtime in Databricks
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        logging.info("Checking and installing required libraries in Databricks...")
        for lib in library_name:
            if lib not in sys.modules:
                import subprocess

                subprocess.check_call([sys.executable, "-m", "pip", "install", lib])  # noqa: S603
    else:
        # For local, assume dependencies are pre-installed
        logging.info("Skipping runtime install of libraries in local/CI environment.")
