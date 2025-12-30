import sys

library_name = ["pycryptodome"]


def check_and_install_libraries():
    for lib in library_name:
        if lib not in sys.modules:
            import subprocess

            subprocess.check_call([sys.executable, "-m", "pip", "install", lib])  # noqa: S603
