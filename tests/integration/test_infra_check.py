import sys
import os
current_dir = os.path.dirname(__file__)
pipeline_framework_path = os.path.abspath(
    os.path.join(current_dir, "..", "..", "src", "pipeline_framework")
)
if pipeline_framework_path not in sys.path:
    sys.path.insert(0, pipeline_framework_path)

def test_debug_paths():
    """Print paths to see where Python is looking."""
    print(f"\nPython Executable: {sys.executable}")
    print(f"Current Working Dir: {os.getcwd()}")
    print(f"System Path: {sys.path[:3]}") # Show first 3 paths

def test_spark_session(spark):
    """Verify local spark starts."""
    assert spark.conf.get("spark.master") == "local[2]"
    print("✅ Spark is running locally!")

def test_imports():
    """Verify we can see the alchemy source code."""
    try:
        from config.pipeline_config import PipelineConfig
        print("✅ Imports from 'config' are working!")
    except ImportError as e:
        print(f"❌ Import failed: {e}")
        raise