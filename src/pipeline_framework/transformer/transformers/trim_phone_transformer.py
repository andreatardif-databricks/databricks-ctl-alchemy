import logging
import re

import pyspark.sql.functions as F
from pyspark.sql.types import StringType

# Use the correct PipelineConfig import
from pipeline_framework.config.pipeline_config import PipelineConfig
from pipeline_framework.transformer.base_transformer import BaseTransformer

# phonenumbers is optional; we check availability for graceful fallback
try:
    PHONENUMBERS_AVAILABLE = True
except Exception:
    PHONENUMBERS_AVAILABLE = False

logger = logging.getLogger(__name__)


class TrimPhoneTransformer(BaseTransformer):
    """
    A unified transformer that supports two trimming strategies per column:
      - 'default': If value length is between 10 and 13 -> last 6 digits; else 'NA'
      - 'force':   Clean, validate, and geocode -> return location name (or None)
    Configuration (in PipelineConfig.otherproperties):
    ---------------------------------------------------
    # Option A (recommended - explicit per column):
    trim_phone:
      columns:
        - column: caller_phone
          mode: default
        - column: counselor_contact
          mode: force
          region: US       # optional, default: US
          locale: en       # optional, default: en
          regex: "^(?![A-Za-z])\\+?\\d{7,12}$"  # optional
    # Option B (backward compatibility - simple list means 'default'):
    trim_columns:
      - caller_phone
      - alt_phone
    Notes:
      * 'force' mode depends on the 'phonenumbers' library. If not available,
        the transformer logs a warning and returns None for those columns.
      * All outputs are strings.
    """

    def __init__(
        self,
        config: PipelineConfig,
        enable_logging: bool = True,
    ):
        self.config = config
        self.enable_logging = enable_logging

        # Base default trim function (no external deps)
        def default_trim(value: str):
            if value is None:
                return "NA"
            try:
                s = str(value)
            except Exception:
                return "NA"
            length = len(s)
            if 10 <= length <= 13:
                return s[-6:]
            return "NA"

        # Bind as UDF once (no per-column params needed)
        self.default_udf = F.udf(default_trim, StringType())

    def _force_udf_factory(self, pattern: str, region: str, locale: str):
        """
        Create a per-column UDF for 'force' mode so it can close over
        pattern/region/locale from configuration.
        """
        if not PHONENUMBERS_AVAILABLE:
            # Fallback UDF when phonenumbers is not available
            def fallback_force(value: str):
                return None

            return F.udf(fallback_force, StringType())

        # phonenumbers is available: build actual force trim UDF
        def force_trim(value: str):
            import phonenumbers
            from phonenumbers import geocoder

            if not value:
                return None
            try:
                s = str(value)
            except Exception:
                return None

            # Keep digits and '+' for international format; drop others
            cleaned = re.sub(r"[^0-9A-Za-z\+]", "", s)

            # Validate against configured pattern
            if not re.match(pattern, cleaned):
                return None

            try:
                # If cleaned does not start with '+', parse with region
                num = phonenumbers.parse(
                    cleaned, region if cleaned[:1] != "+" else None
                )
                desc = geocoder.description_for_number(num, locale)
                return desc or None
            except Exception:
                return None

        return F.udf(force_trim, StringType())

    def _resolve_rules(self):
        """
        Resolve configuration from PipelineConfig.otherproperties.
        Supports both 'trim_phone.columns' and legacy 'trim_columns'.
        """
        props = getattr(self.config, "otherproperties", {}) or {}

        # New structure
        rules = props.get("trim_phone", {}).get("columns", [])

        # Backward compatibility: simple list -> default mode
        if not rules:
            legacy_cols = props.get("trim_columns", [])
            if legacy_cols:
                rules = [{"column": c, "mode": "default"} for c in legacy_cols]

        return rules

    def _transform(self, df):
        rules = self._resolve_rules()
        if not rules:
            if self.enable_logging:
                logger.info("No columns configured for TrimPhoneTransformer.")
            return df

        for rule in rules:
            col = rule.get("column") or rule.get("name")
            mode = (rule.get("mode") or "default").lower()

            if not col:
                if self.enable_logging:
                    logger.warning(f"Skipping rule without 'column': {rule}")
                continue

            if mode == "default":
                if self.enable_logging:
                    logger.info(f"Applying DEFAULT phone trimming on column: {col}")
                df = df.withColumn(col, self.default_udf(F.col(col)))

            elif mode == "force":
                region = rule.get("region", "US")
                locale = rule.get("locale", "en")
                pattern = rule.get("regex", r"^(?![A-Za-z])\+?\d{7,12}$")

                if self.enable_logging:
                    if not PHONENUMBERS_AVAILABLE:
                        logger.warning(
                            f"phonenumbers not available; 'force' mode will return None "
                            f"for column: {col}"
                        )
                    logger.info(
                        f"Applying FORCE phone trimming on column: {col} "
                        f"(region={region}, locale={locale}, regex={pattern})"
                    )

                force_udf = self._force_udf_factory(pattern, region, locale)
                df = df.withColumn(col, force_udf(F.col(col)))

            else:
                if self.enable_logging:
                    logger.warning(
                        f"Unknown mode '{mode}' for column '{col}'. Skipping."
                    )

        return df
