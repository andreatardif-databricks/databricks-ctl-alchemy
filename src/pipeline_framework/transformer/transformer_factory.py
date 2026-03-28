"""
Factory for creating transformer instances
"""

from config.pipeline_config import PipelineConfig
from transformer.base_transformer import BaseTransformer
from transformer.transformer_pipeline import TransformerPipeline
from transformer.transformers.alchemer.alchemer_question_transformer import (
    AlchemerQuestionTransformer,
)
from transformer.transformers.alchemer.alchemer_response_detail_transformer import (
    AlchemerResponseDetailTransformer,
)
from transformer.transformers.alchemer.alchemer_response_transformer import (
    AlchemerResponseTransformer,
)
from transformer.transformers.alchemer.alchemer_survey_transformer import (
    AlchemerSurveyTransformer,
)
from transformer.transformers.batch_privateai_scrubber_transformer import (
    BatchPrivateAIScrubberTransformer,
)
from transformer.transformers.decryption_transformer import DecryptionTransformer
from transformer.transformers.encryption_transformer import EncryptionTransformer
from transformer.transformers.field_redaction_transformer import (
    FieldRedactionTransformer,
)
from transformer.transformers.load_timestamp_transformer import LoadTimestampTransformer
from transformer.transformers.lowercase_columns_transformer import (
    LowercaseColumnsTransformer,
)
from transformer.transformers.trim_phone_transformer import TrimPhoneTransformer
from transformer.transformers.type_cast_transfromer import TypeCastTransformer
from transformer.transformers.vrd_transformer import VRDTransformer


def create_transformer_pipeline(
    transformer_list: list[str], config: PipelineConfig
) -> BaseTransformer | None:
    """
    Create transformer pipeline from list of transformer names

    Args:
        transformer_list: List of transformer names (strings)
        config: PipelineConfig object

    Returns:
        Single BaseTransformer, TransformerPipeline for multiple, or None if empty
    """
    if not transformer_list:
        return None

    transformers = []

    # Map transformer types to classes
    transformer_map = {
        "load_timestamp": LoadTimestampTransformer,
        "type_cast": TypeCastTransformer,
        "vrd_filter": VRDTransformer,
        "redaction": FieldRedactionTransformer,
        "phone_trim": TrimPhoneTransformer,
        "batch_privateai_scrubber": BatchPrivateAIScrubberTransformer,
        "decryption": DecryptionTransformer,
        "encryption": EncryptionTransformer,
        "lowercase_columns": LowercaseColumnsTransformer,
        "alchemer_survey": AlchemerSurveyTransformer,
        "alchemer_question": AlchemerQuestionTransformer,
        "alchemer_response": AlchemerResponseTransformer,
        "alchemer_response_detail": AlchemerResponseDetailTransformer,
    }

    for transformer_name in transformer_list:
        transformer_type = transformer_name
        if transformer_type in transformer_map:
            transformer_class = transformer_map[transformer_type]
            transformers.append(transformer_class(config))
        else:
            raise ValueError(f"Transformer type '{transformer_type}' not found")

    if not transformers:
        return None
    elif len(transformers) == 1:
        return transformers[0]
    else:
        # Multiple transformers - use TransformerPipeline
        pipeline = TransformerPipeline()
        for transformer in transformers:
            pipeline.add_transformer(transformer)
        return pipeline
