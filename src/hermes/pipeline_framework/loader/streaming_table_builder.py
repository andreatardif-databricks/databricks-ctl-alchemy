"""
StreamingTableBuilder - DLT table registration and CDC flow builder.
"""

import re
from typing import Any, List, Optional, Dict
from pyspark.sql.functions import col, expr, struct

try:
    import dlt
except ImportError:
    dlt = None  # For unit testing without DLT


class StreamingTableBuilder:
    """Builder for registering DLT streaming tables and CDC flows."""
    
    def register_streaming_table(
        self,
        name: str,
        df: Any,
        layer: str,
        comment: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None
    ):
        """
        Register a streaming table with DLT.
        
        Bronze layer creates 1 table with no constraints.
        Silver layer creates 2 tables: main table with expect_all_or_drop constraint,
        and quarantine table for invalid records.
        
        Args:
            name: Table name (can be 3-part catalog.schema.table)
            df: DataFrame to register
            layer: Layer name ("bronze" or "silver")
            comment: Optional table comment
            properties: Optional table properties
            
        Returns:
            Registered table(s)
        """
        if layer.lower() == "bronze":
            # Bronze: Single table, no constraints
            return dlt.create_streaming_table(
                name=name,
                comment=comment,
                table_properties=properties or {}
            )
        
        elif layer.lower() == "silver":
            # Silver: Main table with data quality expectations
            main_table = dlt.create_streaming_table(
                name=name,
                comment=comment,
                table_properties=properties or {},
                expect_all_or_drop={
                    "Cleaned": "error_details IS NULL"
                }
            )
            
            # Silver: Quarantine table for invalid records
            quarantine_name = f"{name}_quarantine"
            quarantine_table = dlt.create_streaming_table(
                name=quarantine_name,
                comment=f"Quarantine table for {name}",
                table_properties=properties or {}
            )
            
            return main_table, quarantine_table
        
        else:
            raise ValueError(f"Unknown layer: {layer}")
    
    def register_cdc_flow(
        self,
        target: str,
        source: str,
        keys: List[str],
        sequence_by: Optional[List[str]] = None,
        apply_as_deletes: Optional[str] = None,
        apply_as_truncates: Optional[List[str]] = None,
        stored_as_scd_type: int = 1
    ):
        """
        Register a CDC flow with DLT apply_changes.
        
        If sequence_by is empty or None, falls back to col("load_ts").
        If sequence_by has multiple columns, wraps in struct().
        If apply_as_truncates provided, wraps each string in expr().
        
        Args:
            target: Name of the target table
            source: Name of the source table/view
            keys: List of key columns
            sequence_by: List of columns for ordering (defaults to ["load_ts"])
            apply_as_deletes: Expression for delete condition
            apply_as_truncates: List of expressions for truncate conditions
            stored_as_scd_type: SCD type (1 or 2)
            
        Returns:
            CDC flow registration result
        """
        # Handle sequence_by fallback
        if not sequence_by:
            sequence_col = col("load_ts")
        elif len(sequence_by) == 1:
            sequence_col = col(sequence_by[0])
        else:
            # Multiple columns: wrap in struct
            sequence_col = struct(*[col(c) for c in sequence_by])
        
        # Wrap apply_as_truncates strings in expr()
        truncate_exprs = None
        if apply_as_truncates:
            truncate_exprs = [expr(t) for t in apply_as_truncates]
        
        return dlt.apply_changes(
            target=target,
            source=source,
            keys=keys,
            sequence_by=sequence_col,
            apply_as_deletes=apply_as_deletes,
            apply_as_truncates=truncate_exprs,
            stored_as_scd_type=stored_as_scd_type
        )
    
    def register_view(self, name: str, query: Optional[str] = None):
        """
        Register a temporary view.
        
        Args:
            name: View name
            query: SQL query (required)
            
        Raises:
            ValueError: If view name or query is None
        """
        if not name or not query:
            raise ValueError("View name and query cannot be None")
        
        return dlt.create_view(name=name, query=query)
    
    def quarantine_append_flow(
        self,
        target: str,
        source: str,
        flow_name: Optional[str] = None
    ):
        """
        Create an append flow for quarantine tables.
        
        Sanitizes flow name by replacing non-alphanumeric characters with underscores.
        Validates that target and source are not empty.
        Adds recovery_status='PENDING' to quarantine records.
        
        Args:
            target: Target quarantine table name
            source: Source table/view name
            flow_name: Optional flow name (sanitized)
            
        Returns:
            Append flow registration
            
        Raises:
            ValueError: If target or source is empty
        """
        if not target or not source:
            raise ValueError("Target and source table names cannot be empty")
        
        # Sanitize flow name
        if flow_name:
            sanitized_name = re.sub(r"[^A-Za-z0-9_]", "_", flow_name)
        else:
            sanitized_name = f"quarantine_append_{target}"
        
        # Create append query with recovery_status
        @dlt.append_flow(target=target, name=sanitized_name)
        def append_quarantine():
            return dlt.read(source).withColumn("recovery_status", expr("'PENDING'"))
        
        return append_quarantine
