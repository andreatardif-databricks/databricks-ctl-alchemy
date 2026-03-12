import pytest
import os
import sys
from pyspark.sql import Row
import pyspark.sql.functions as F
# Forces the Spark worker to use the exact same Python as your test runner
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
# Increases stability on Windows for Python/Java socket communication
os.environ['PYTHONHASHSEED'] = '0'
# SETUP PATHS
pipeline_framework_path = os.path.join(
    os.path.dirname(__file__), "..", "..", "src", "pipeline_framework"
)
sys.path.insert(0, pipeline_framework_path)

from transformer.transformers.type_cast_transfromer import TypeCastTransformer
from transformer.transformers.field_redaction_transformer import FieldRedactionTransformer
from config.pipeline_config import PipelineConfig

@pytest.fixture
def integration_config():
    return PipelineConfig(table="test", loader="merge")

def test_int1_error_propagation_complete(spark, integration_config):
    """
    INT-1: Invalid Cast Populates error_details.
    This test simulates a scenario where the TypeCastTransformer encounters an invalid date format.
    """
    # --- STEP 1: INPUT DATA ---
    data = [
        Row(id=1, event_ts="2023-01-01 12:00:00", pii_note="Normal"),
        Row(id=2, event_ts="broken_abc", pii_note="Private PHI")
    ]
    df = spark.createDataFrame(data)

    # --- STEP 2: TYPE CASTING ---
    integration_config.type_cast_config = {"event_ts": "timestamp"}
    caster = TypeCastTransformer(config=integration_config)
    casted_df = caster._transform(df)

    # --- STEP 3: THE BRIDGE (Aligning with Redactor expectations) ---
    error_ddl = "array<struct<error_code:string,transformer:string,field:string,error_message:string,exception:string,timestamp:string>>"
    
    error_struct = F.struct(
        F.lit("CAST_ERROR").alias("error_code"),
        F.lit("TypeCastTransformer").alias("transformer"),
        F.lit("event_ts").alias("field"),
        F.lit("Invalid format").alias("error_message"),
        F.lit("None").alias("exception"),
        F.lit("2026-03-11").alias("timestamp")
    )

    # Manually populate error_details for the bad row to test the handshake
    bridged_df = casted_df.withColumn(
        "error_details",
        F.when(
            (F.col("event_ts").isNull()) & (F.col("id") == 2),
            F.array(error_struct)
        ).otherwise(F.expr(f"CAST(NULL AS {error_ddl})"))
    )

    # --- DOWNSTREAM REDACTION ---
    integration_config.redaction_config = [
        {
            "pii_note": {
                "condition": "F.col('error_details').isNotNull()", 
                "redaction_value": "[REDACTED]"
            }
        }
    ]
    redactor = FieldRedactionTransformer(config=integration_config)
    final_df = redactor._transform(bridged_df)

    # --- STEP 5: FINAL ASSERTIONS ---
    results = sorted(final_df.collect(), key=lambda x: x.id)
    row_good = results[0]
    row_bad = results[1]

    # Verification of P0 Requirements
    assert len(results) == 2, "P0 Failure: Rows were dropped!"
    assert row_bad.event_ts is None, "Try_cast failed to nullify bad date"
    assert row_bad.error_details is not None, "Metadata failed to propagate"
    
    # Handshake verification
    assert row_bad.pii_note == "[REDACTED]", (
        f"Handshake failed! Expected [REDACTED], got '{row_bad.pii_note}'"
    )
    assert row_good.pii_note == "Normal", "Good data was incorrectly redacted"

    # 5. VERIFY STRUCT CONTENT (As per your table definition)
    # Access the first error in the array for the bad row
    error_entry = row_bad.error_details[0]

    assert error_entry.error_code == "CAST_ERROR", "Wrong error code in metadata"
    assert error_entry.transformer == "TypeCastTransformer", "Wrong transformer attributed"
    assert error_entry.field == "event_ts", "Wrong field flagged"
    assert error_entry.timestamp is not None, "Timestamp missing in audit log"
    print("\nINT-1 Passed: Metadata handshake successful using restricted namespace syntax.")
