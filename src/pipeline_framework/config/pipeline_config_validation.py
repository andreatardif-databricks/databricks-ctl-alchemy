"""
Validation helpers for PipelineConfig.
"""

import warnings
from typing import Any


def validate_required_reader_and_loader(
    table: str, reader: str, loader: str, enforce: bool = True
) -> None:
    if not enforce:
        return
    if not reader:
        msg = f"Table '{table}' must specify a reader."
        raise ValueError(msg)
    if not loader:
        msg = f"Table '{table}' must specify a loader."
        raise ValueError(msg)


def warn_for_inconsistent_redaction_conditions(redaction_config: list[Any]) -> None:
    for redaction_entry in redaction_config:
        if not isinstance(redaction_entry, dict):
            continue

        for redaction_field, rule in redaction_entry.items():
            if not isinstance(rule, dict):
                continue

            condition = rule.get("condition")
            if not isinstance(condition, str):
                continue

            if condition.count("==") != 1 or "f.col" not in condition.lower():
                continue

            left, right = condition.split("==", 1)
            left_condition_flags = _extract_condition_flags(left)
            right_condition_flags = _extract_condition_flags(right)

            issues: list[str] = []
            if (
                not left_condition_flags["has_trim"]
                or not right_condition_flags["has_trim"]
            ):
                issues.append("trim() must be applied on both sides")

            left_case_normalization = (
                "lower"
                if left_condition_flags["has_lower"]
                else "upper"
                if left_condition_flags["has_upper"]
                else None
            )
            right_case_normalization = (
                "lower"
                if right_condition_flags["has_lower"]
                else "upper"
                if right_condition_flags["has_upper"]
                else None
            )

            if not left_case_normalization or not right_case_normalization:
                issues.append(
                    "case normalization (lower/upper) must be applied on both sides"
                )
            elif left_case_normalization != right_case_normalization:
                issues.append(
                    "case normalization mismatch: "
                    f"left uses {left_case_normalization}(), right uses {right_case_normalization}()"
                )

            if issues:
                warnings.warn(
                    f"Redaction string comparison for '{redaction_field}' is not consistently normalized: "
                    + "; ".join(issues)
                    + f". Condition: {condition}",
                    stacklevel=2,
                )


def _extract_condition_flags(expression: str) -> dict[str, bool]:
    expression = expression.lower()
    return {
        "has_trim": "trim(" in expression,
        "has_lower": "lower(" in expression,
        "has_upper": "upper(" in expression,
    }
