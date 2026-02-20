import logging
import os
import re
import sys

import phonenumbers  # type: ignore
import pyspark.sql.functions as F
from config.pipeline_config import PipelineConfig
from phonenumbers import geocoder  # type: ignore
from pyspark.sql.types import StringType
from transformer.base_transformer import BaseTransformer

# Handle __file__ potentially not being defined in DLT/notebook context
try:
    src_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../.."))
    if src_path not in sys.path:
        sys.path.insert(0, src_path)
except NameError:
    # __file__ not defined, imports will work via installed wheel package
    pass

from utils.exception_handler import append_errors, ensure_error_column  # noqa: E402

logger = logging.getLogger(__name__)


class TrimPhoneTransformer(BaseTransformer):
    """
    A unified transformer that supports two trimming strategies per column:
      - 'mask': If value length is between 10 and 13 -> last 6 digits; else 'NA'
      - 'geocode':   Clean, validate, and geocode -> return location name (or None)
    Configuration (in PipelineConfig.phone_trim_config) example:
    ---------------------------------------------------
    phone_trim:
      columns:
        - column: caller_phone
          mode: mask       # returns last 6 digits
        - column: counselor_contact
          mode: geocode    # returns location name
          region: US       # optional, default: US
          locale: en       # optional, default: en
          regex: "^(?![A-Za-z])\\+?\\d{7,12}$"  # optional
    """

    def __init__(
        self,
        config: PipelineConfig,
        enable_logging: bool = True,
    ):
        self.config = config
        self.phone_trim_config = getattr(config, "phone_trim_config", {}) or {}
        self.enable_logging = enable_logging

        # Base mask phone function
        def mask_phone(value: str):
            if value is None:
                return "NA"
            try:
                phone_str = str(value)
            except (TypeError, ValueError):
                return "NA"
            length = len(phone_str)
            if 10 <= length <= 13:
                return phone_str[-6:]
            return "NA"

        # Bind as UDF
        self.mask_phone_udf = F.udf(mask_phone, StringType())

    def _create_geocode_udf(
        self, col_name: str, pattern: str, region: str, locale: str
    ):
        """
        per-column UDF for 'geocode' mode so it can close over
        pattern/region/locale from configuration.
        """
        try:
            worker_src_path = os.path.abspath(
                os.path.join(os.path.dirname(__file__), "../../..")
            )
            if worker_src_path not in sys.path:
                sys.path.insert(0, worker_src_path)
        except NameError:
            # __file__ not defined in DLT context, imports work via wheel
            pass
        from utils.exception_handler import result_struct

        # geocode UDF
        def geocode_phone(value: str):
            try:
                worker_src_path = os.path.abspath(
                    os.path.join(os.path.dirname(__file__), "../../..")
                )
                if worker_src_path not in sys.path:
                    sys.path.insert(0, worker_src_path)
            except NameError:
                # __file__ not defined in DLT context, imports work via wheel
                pass

            from utils.exception_handler import build_error_dict

            try:
                if not value:
                    return {"value": None, "errors": []}
                try:
                    phone_str = str(value)
                except (TypeError, ValueError) as e:
                    err = build_error_dict(
                        error_code="GEOCODE_ERROR",
                        transformer="TrimPhoneTransformer",
                        field=col_name,
                        error_message=str(e),
                        exception=e,
                    )
                    return {"value": value, "errors": [err]}

                # Keep digits, alphabets and '+' for international format; drop others
                digits_only = re.sub(r"[^0-9\+]", "", phone_str)

                # Validate against configured pattern
                if not re.match(pattern, digits_only):
                    return {"value": None, "errors": []}

                parsed_phone = phonenumbers.parse(
                    digits_only, region if digits_only[:1] != "+" else None
                )
                location_name = geocoder.description_for_number(parsed_phone, locale)
                final_val = location_name or None
                return {"value": final_val, "errors": []}
            except Exception as e:
                err = build_error_dict(
                    error_code="GEOCODE_ERROR",
                    transformer="TrimPhoneTransformer",
                    field=col_name,
                    error_message=str(e),
                    exception=e,
                )
                return {"value": value, "errors": [err]}

        return F.udf(geocode_phone, result_struct(StringType()))

    def _transform(self, df):
        rules = self.phone_trim_config.get("columns", [])
        if not rules:
            if self.enable_logging:
                logger.info("No columns configured for TrimPhoneTransformer.")
            return df

        df = ensure_error_column(df)

        for rule in rules:
            col = rule.get("column") or rule.get("name")
            mode = (rule.get("mode") or "mask").lower()

            if not col:
                if self.enable_logging:
                    logger.warning(f"Skipping rule without 'column': {rule}")
                continue

            if mode == "mask":
                if self.enable_logging:
                    logger.info(f"Applying MASK phone trimming on column: {col}")
                df = df.withColumn(col, self.mask_phone_udf(F.col(col)))

            elif mode == "geocode":
                region = rule.get("region", "US")
                locale = rule.get("locale", "en")
                pattern = rule.get("regex", r"^(?![A-Za-z])\+?\d{7,12}$")

                if self.enable_logging:
                    logger.info(
                        f"Applying GEOCODE phone trimming on column: {col} "
                        f"(region={region}, locale={locale}, regex={pattern})"
                    )

                force_udf = self._create_geocode_udf(col, pattern, region, locale)

                temp_col = f"{col}_result"
                df = df.withColumn(temp_col, force_udf(F.col(col)))

                df = df.withColumn(
                    "error_details",
                    append_errors(F.col("error_details"), F.col(f"{temp_col}.errors")),
                )

                df = df.withColumn(col, F.col(f"{temp_col}.value"))

                df = df.drop(temp_col)

            else:
                if self.enable_logging:
                    logger.warning(
                        f"Unknown mode '{mode}' for column '{col}'. Skipping."
                    )

        return df
