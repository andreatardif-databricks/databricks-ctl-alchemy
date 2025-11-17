import yaml
import pytest
from yaml import Loader
from typing import List
from importlib import resources

from pii_scrubber.privateai_response_replace import PrivateAIResponseAgeBucketingReplaceStrategy


@pytest.mark.parametrize(
    "file_path",
    [
        "age_buckets.yaml"
        
    ]
)
def test_yaml_no_duplicates(file_path: str):
    # Test if YAML file has no duplicate keys

    try:
        replace_strategy = PrivateAIResponseAgeBucketingReplaceStrategy()
        replace_strategy.read_age_buckets_mapping(file_path=file_path)
        # If no exception is raised, the test passes (no duplicates)
        assert True
    except ValueError as e:
        # If an exception is raised, it means there are duplicates
        pytest.fail(f"YAML file contains duplicate keys. Error: {str(e)}")
