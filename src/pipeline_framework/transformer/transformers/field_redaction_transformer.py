import logging

import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from pyspark.sql import DataFrame
from transformer.base_transformer import BaseTransformer

logger = logging.getLogger(__name__)


class ConfigError(Exception):
    """Raised when the YML configuration is invalid."""

    pass


class FieldRedactionTransformer(BaseTransformer):
    """
    Field redaction transformer

    Redacts values in specified columns, optionally under conditional expressions.

    Configuration (YML) examples:

          # each rule is in the format of column_name: {"condition":condition_expr, "redaction_value":redaction_value}}
          # Always redact the entire column:
          - email: {"condition": null, "redaction_value": "[redacted]"}

          # Conditionally redact using a pyspark expression:
          - phone: {"condition": "F.col('country') == 'US'", "redaction_value": "[redacted]"}

          # Multiple columns each with an expression in separate dict entries:
          - message: {"condition": "F.col('message').rlike('(?i)PII|SSN|SECRET')", "redaction_value": "[redacted]"}
          - user_id: {"condition": "F.col('user_id').isin(['u123', 'u456'])", "redaction_value": "[redacted]"}

    Notes:
      - each rule is in the format of {column_name: {"condition":condition_expr, "redaction_value":redaction_value}}
      - Use null/None/""/True or "true" (case-insensitive) to indicate *unconditional* redaction.
      - `condition_expr` is evaluated with a restricted namespace: only `F` and `df`.
      - Example condition_expr: "F.col('country') == 'US'"
    """

    def __init__(
        self,
        config: PipelineConfig,
        transformer_config: list = None,
        enable_logging: bool = True,
    ):
        """
        Args:
            config: PipelineConfig containing redaction_config list
            enable_logging: If False, reduces logging and avoids counts for performance
        """
        self.config = config
        self.table = config.table
        self.redaction_rules = transformer_config
        self.default_redaction_value = config.otherproperties.get(
            "default_redaction_value", ""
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
            # Each rule is a dict: {col_name: {"condition":condition_expr, "redaction_value":redaction_value}}
            for col_name, condition_expr in rule.items():
                if "redaction_value" not in condition_expr:
                    redaction_value = self.default_redaction_value
                else:
                    redaction_value = condition_expr["redaction_value"]

                # throw error if columns doesn't exist
                if col_name not in df.columns:
                    raise KeyError(
                        f"Redaction rule references missing column '{col_name}' "
                        f"in table '{self.table}'. Available columns: {df.columns}"
                    )

                unconditional = condition_expr["condition"] in (None, "", True) or (
                    isinstance(condition_expr["condition"], str)
                    and condition_expr["condition"].strip().lower() == "true"
                )
                if unconditional:
                    logger.info(f"Unconditional redaction of column {col_name}")

                    df = df.withColumn(col_name, F.lit(redaction_value))

                else:
                    logger.info(
                        f"Conditional redaction of column {col_name} with condition: {condition_expr['condition']}"
                    )
                    # Evaluate the condition expression in a restricted namespace
                    try:
                        condition = eval(  # noqa: S307
                            condition_expr["condition"],
                            {"__builtins__": {}},
                            {"F": F, "df": df},
                        )
                        df = df.withColumn(
                            col_name,
                            F.when(condition, F.lit(redaction_value)).otherwise(
                                F.col(col_name)
                            ),
                        )

                    except SyntaxError as e:
                        raise ConfigError(
                            f"Invalid configuration in YML: syntax error in condition "
                            f"'{condition_expr['condition']}' for column '{col_name}': {e}"
                        ) from e

                    except NameError as e:
                        raise ConfigError(
                            f"Invalid configuration in YML: undefined variable in condition "
                            f"'{condition_expr['condition']}' for column '{col_name}': {e}. "
                            "Allowed names are Spark 'F' functions and 'df' columns."
                        ) from e

                    except TypeError as e:
                        raise ConfigError(
                            f"Invalid configuration in YML: type mismatch in condition "
                            f"'{condition_expr['condition']}' for column '{col_name}': {e}"
                        ) from e

                    except Exception as e:
                        # Unexpected error, still convert for consistent handling
                        raise ConfigError(
                            f"Failed to evaluate condition {condition_expr['condition']} or failed to transform column '{col_name}': {e}"
                        ) from e

        return df
