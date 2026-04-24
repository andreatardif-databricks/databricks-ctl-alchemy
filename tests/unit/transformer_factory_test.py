"""
Unit tests for transformer_factory.create_transformer_pipeline()

Coverage:
  P0 – empty list → None, single → unwrapped instance, multiple → TransformerPipeline
       all 9 known transformer names instantiate correctly
       unknown name raises ValueError
  P1 – TransformerPipeline contains transformers in order,
       single transformer is NOT wrapped in a pipeline
"""

import pytest

from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.transformer.transformer_factory import (
    create_transformer_pipeline,
)
from pipeline_framework.transformer.transformer_pipeline import TransformerPipeline
from pipeline_framework.transformer.transformers.batch_privateai_scrubber_transformer import (
    BatchPrivateAIScrubberTransformer,
)
from pipeline_framework.transformer.transformers.decryption_transformer import (
    DecryptionTransformer,
)
from pipeline_framework.transformer.transformers.encryption_transformer import (
    EncryptionTransformer,
)
from pipeline_framework.transformer.transformers.field_redaction_transformer import (
    FieldRedactionTransformer,
)
from pipeline_framework.transformer.transformers.load_timestamp_transformer import (
    LoadTimestampTransformer,
)
from pipeline_framework.transformer.transformers.lowercase_columns_transformer import (
    LowercaseColumnsTransformer,
)
from pipeline_framework.transformer.transformers.trim_phone_transformer import (
    TrimPhoneTransformer,
)
from pipeline_framework.transformer.transformers.type_cast_transfromer import (
    TypeCastTransformer,
)
from pipeline_framework.transformer.transformers.vrd_transformer import VRDTransformer

# 32-byte hex key (256-bit AES) used for constructors that call AWS at init time.
_FAKE_KEY_HEX = "a" * 64


@pytest.fixture()
def cfg():
    return PipelineConfig(table="t", loader="append")


@pytest.fixture(autouse=True)
def _patch_aws_constructors(cfg, monkeypatch):
    """Prevent real AWS calls in transformer constructors.

    Three transformers (decryption, encryption, batch_privateai_scrubber) make
    AWS / network calls in __init__.  We patch the call sites and pre-populate
    the minimum config so the factory smoke-test passes without credentials.
    """
    # Provide the required otherproperties keys for encryption / decryption.
    cfg.otherproperties = {
        "encryption_key_secret_arn": "arn:aws:secretsmanager:us-east-1:000000000000:secret:key",
        "encryption_key_aws_region": "us-east-1",
        "encryption_key_service_credential": "",
        "encryption_key_version": "v1",
    }
    # Provide the required batch_privateai_scrubber config.
    cfg.batch_privateai_scrubber = {"privateai_url": "https://fake.privateai.local"}

    # Patch the AWS secret helpers wherever each transformer imports them.
    monkeypatch.setattr(
        "pipeline_framework.transformer.transformers.encryption_transformer.get_secret_from_aws_secret_manager",
        lambda *a, **kw: _FAKE_KEY_HEX,
    )
    monkeypatch.setattr(
        "transformer.transformers.decryption_transformer.get_secret",
        lambda *a, **kw: _FAKE_KEY_HEX,
    )
    # pandas_udf resolves its return type against an active SparkSession, which
    # is unavailable in non-Spark unit tests.  Replace it with a no-op decorator.
    monkeypatch.setattr(
        "pipeline_framework.transformer.transformers.decryption_transformer.pandas_udf",
        lambda *a, **kw: (lambda fn: fn),
    )
    monkeypatch.setattr(
        "pipeline_framework.transformer.transformers.encryption_transformer.pandas_udf",
        lambda *a, **kw: (lambda fn: fn),
    )


# ── P0: empty / None input ────────────────────────────────────────────────────


class TestCreateTransformerPipelineEmpty:
    def test_empty_list_returns_none(self, cfg):
        assert create_transformer_pipeline([], cfg) is None

    def test_none_list_would_be_handled(self, cfg):
        # Passing an empty list (the docstring says list[str])
        result = create_transformer_pipeline([], cfg)
        assert result is None


# ── P0: single transformer ────────────────────────────────────────────────────


class TestCreateTransformerPipelineSingle:
    def test_single_returns_direct_instance_not_pipeline(self, cfg):
        result = create_transformer_pipeline(["load_timestamp"], cfg)
        assert not isinstance(result, TransformerPipeline)

    def test_single_load_timestamp(self, cfg):
        result = create_transformer_pipeline(["load_timestamp"], cfg)
        assert isinstance(result, LoadTimestampTransformer)

    def test_single_type_cast(self, cfg):
        result = create_transformer_pipeline(["type_cast"], cfg)
        assert isinstance(result, TypeCastTransformer)


# ── P0: multiple → TransformerPipeline ───────────────────────────────────────


class TestCreateTransformerPipelineMultiple:
    def test_two_transformers_returns_pipeline(self, cfg):
        result = create_transformer_pipeline(["load_timestamp", "type_cast"], cfg)
        assert isinstance(result, TransformerPipeline)

    def test_pipeline_contains_correct_transformer_count(self, cfg):
        result = create_transformer_pipeline(
            ["load_timestamp", "type_cast", "vrd_filter"], cfg
        )
        assert isinstance(result, TransformerPipeline)
        assert len(result.transformers) == 3

    def test_pipeline_preserves_order(self, cfg):
        names = ["load_timestamp", "vrd_filter", "type_cast"]
        result = create_transformer_pipeline(names, cfg)
        assert isinstance(result.transformers[0], LoadTimestampTransformer)
        assert isinstance(result.transformers[1], VRDTransformer)
        assert isinstance(result.transformers[2], TypeCastTransformer)


# ── P0: all 9 known transformer names ────────────────────────────────────────


_KNOWN_TRANSFORMERS = [
    ("load_timestamp", LoadTimestampTransformer),
    ("type_cast", TypeCastTransformer),
    ("vrd_filter", VRDTransformer),
    ("redaction", FieldRedactionTransformer),
    ("phone_trim", TrimPhoneTransformer),
    ("batch_privateai_scrubber", BatchPrivateAIScrubberTransformer),
    ("decryption", DecryptionTransformer),
    ("encryption", EncryptionTransformer),
    ("lowercase_columns", LowercaseColumnsTransformer),
]


@pytest.mark.parametrize("name,expected_class", _KNOWN_TRANSFORMERS)
def test_all_known_transformer_names_instantiate(cfg, name, expected_class):
    """Every registered transformer name must produce the correct class."""
    result = create_transformer_pipeline([name], cfg)
    assert isinstance(result, expected_class), (
        f"Expected {expected_class.__name__} for name '{name}', got {type(result).__name__}"
    )


# ── P0: unknown name raises ───────────────────────────────────────────────────


class TestCreateTransformerPipelineUnknown:
    def test_unknown_name_raises_value_error(self, cfg):
        with pytest.raises(ValueError, match="not found"):
            create_transformer_pipeline(["nonexistent_transformer"], cfg)

    def test_one_bad_name_in_list_raises(self, cfg):
        with pytest.raises(ValueError):
            create_transformer_pipeline(["load_timestamp", "bogus"], cfg)
