import logging

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer

logger = logging.getLogger(__name__)


class FieldRedactionTransformer(BaseTransformer):
    """
    Field redaction transformer (VRD-style)

    Redacts values in specified columns, optionally under conditional expressions.

    Configuration (YAML) examples:

        redaction_rules:
          # Always redact the entire column:
          - email: null

          # Conditionally redact using a pyspark expression:
          - phone: "F.col('country') == 'US'"

          # Multiple columns each with an expression in separate dict entries:
          - message: "F.col('message').rlike('(?i)PII|SSN|SECRET')"
          - user_id: "F.col('user_id').isin(['u123', 'u456'])"

        # Optional override for the replacement token:
        redaction_value: "[redacted]"

    Notes:
      - Each item in `redaction_rules` is a dict of {column_name: condition_expr}.
      - Use null/None/""/True or "true" (case-insensitive) to indicate *unconditional* redaction.
      - `condition_expr` is evaluated with a restricted namespace: only `F` and `df`.
      - Example condition_expr: "F.col('country') == 'US'"
    """

    def __init__(self, config: PipelineConfig, enable_logging: bool = True):
        """
        Args:
            config: PipelineConfig containing `redaction_rules` and optionally `redaction_value`
            enable_logging: If False, reduces logging and avoids counts for performance
        """
        self.config = config
        self.table = config.table
        self.redaction_rules = config.redaction_config.get("redaction_rules", [])
        self.redaction_value = config.redaction_config.get(
            "redaction_value", "[redacted]"
        )
        self.enable_logging = enable_logging

    def _transform(self, df: DataFrame) -> DataFrame:
        """
        Apply redaction rules to columns

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with specified fields redacted (replaced with a constant)
        """
        if not self.redaction_rules:
            logger.info("No redaction rules specified for table %s", self.table)
            return df

        if self.enable_logging:
            logger.info("Applying redaction rules for table %s", self.table)

        for rule in self.redaction_rules:
            # Each rule is a dict: {col_name: condition_expr}
            for col_name, condition_expr in rule.items():
                # Optional: skip rules for columns that don't exist
                if col_name not in df.columns:
                    logger.error(
                        "Column '%s' not found in DataFrame; skipping redaction rule",
                        col_name,
                    )
                    continue

                unconditional = condition_expr in (None, "", True) or (
                    isinstance(condition_expr, str)
                    and condition_expr.strip().lower() == "true"
                )

                if unconditional:
                    logger.info(f"Unconditional redaction of column {col_name}")

                    if self.enable_logging:
                        try:
                            affected = df.filter(F.col(col_name).isNotNull()).count()
                            logger.info(
                                f"    Affected cells (non-null rows): {affected}"
                            )
                        except Exception as e:
                            # Column may not exist or be complex; log and continue
                            logger.warning(
                                f"    Could not compute affected count for column {col_name}: {e}"
                            )

                    df = df.withColumn(col_name, F.lit(self.redaction_value))

                else:
                    logger.info(
                        f"Conditional redaction of column {col_name} with condition: {condition_expr}"
                    )

                    # Evaluate the condition expression in a restricted namespace
                    try:
                        condition = eval(  # noqa: S307
                            condition_expr, {"__builtins__": {}}, {"F": F, "df": df}
                        )
                    except Exception as e:
                        logger.error(
                            f"Error evaluating condition expression '{condition_expr}' for column '{col_name}': {e}"
                        )
                        continue

                    if self.enable_logging:
                        try:
                            affected = df.filter(
                                condition & F.col(col_name).isNotNull()
                            ).count()
                            logger.info(
                                f"    Affected cells (non-null rows meeting condition): {affected}"
                            )
                        except Exception as e:
                            logger.warning(
                                f"    Could not compute affected count for column {col_name} with condition: {e}"
                            )

                    df = df.withColumn(
                        col_name,
                        F.when(condition, F.lit(self.redaction_value)).otherwise(
                            F.col(col_name)
                        ),
                    )
        return df
