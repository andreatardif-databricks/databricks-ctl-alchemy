from pyspark.sql import Row
from transformer.transformer_factory import create_transformer_pipeline


def test_int1_error_propagation_complete(spark, integration_config):
    """
    INT-1: Invalid Cast Populates error_details / triggers redaction.
    Validates that corrupt data triggers downstream redaction using the factory-built pipeline.
    """

    # INPUT DATA WITH ONE GOOD AND ONE BAD ROW
    data = [
        Row(id=1, event_ts="2023-01-01 12:00:00", pii_note="Normal"),
        Row(id=2, event_ts="broken_abc", pii_note="Private PHI"),
    ]
    df = spark.createDataFrame(data)

    # CONFIGURATION
    # Setup the rules for the pipeline
    integration_config.type_cast_config = {"event_ts": "timestamp"}
    integration_config.redaction_config = [
        {
            "pii_note": {
                "condition": "F.col('event_ts').isNull()",
                "redaction_value": "[REDACTED]",
            }
        }
    ]

    # BUILD AND RUN PIPELINE (The Factory Pattern)
    transformer_list = ["type_cast", "redaction"]
    pipeline = create_transformer_pipeline(transformer_list, integration_config)

    final_df = pipeline.transform()(df)

    # 4. ASSERTIONS
    results = sorted(final_df.collect(), key=lambda x: x.id)
    row_good = results[0]
    row_bad = results[1]

    assert len(results) == 2, "Rows were silently dropped!"
    assert row_bad.event_ts is None, "Cast failed to nullify invalid format"

    # This assertion now proves the 'redaction' transformer correctly
    # interpreted the output of the 'type_cast' transformer.
    assert row_bad.pii_note == "[REDACTED]", (
        "Metadata handshake failed: Bad row was not redacted"
    )
    assert row_good.pii_note == "Normal", "Good data was incorrectly redacted"
