from functools import reduce

import sys, os

project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)

from pyspark.sql.functions import col

from lib.silver.silvervalidationlib import BadRecordWriter


class ReferentialIntegrityValidator:
    """Referential integrity validator (drafted in this file; to be merged
    into lib/silver/silvervalidationlib.py later).

    Checks that every combination of source column values in the target
    DataFrame exists in a reference (parent) table. Rule parameters are read
    from the 'parameters' map that SilverConfig.getSilverValidationConfig()
    builds from ai.00_etlcontrol.silver_validation_parameter:

        reference_table    - parent table name. A bare name (no catalog/schema)
                             is resolved as
                             {badrecord_catelog}.{badrecord_schema}.{name},
                             i.e. inside the silver schema.
        reference_columns  - matching columns in the parent table.
        source_columns     - matching columns in the target DataFrame
                             (defaults to the config target_columns).

    NOTE: when merging this class into silvervalidationlib.py, remove the
    sys.path block and the BadRecordWriter import above - they are only
    needed while the class lives in this standalone file.
    """

    def __init__(self, tbl_config: dict, badrecord_config: dict):

        self.target_table = tbl_config.get("target_table")
        self.columns = tbl_config.get("target_columns")
        parameters = tbl_config.get("parameters") or {}
        self.reference_table = self._unwrap(parameters.get("reference_table"))
        self.reference_columns = parameters.get("reference_columns")
        self.source_columns = parameters.get("source_columns") or self.columns
        self.failure_action = tbl_config.get("failure_action")
        self.error = (f"Referential integrity violation. Values in columns {self.source_columns} "
                      f"not found in reference table {self.reference_table} ({self.reference_columns})")
        self.badrecord_table = badrecord_config.get("badrecord_table")
        self.badrecord_schema = badrecord_config.get("badrecord_schema")
        self.badrecord_catelog = badrecord_config.get("badrecord_catelog")
        self.rule_code = tbl_config.get("rule_code")

    @staticmethod
    def _unwrap(value):
        """parameter_value is ARRAY<STRING>; scalar parameters such as
        reference_table are stored as single-element arrays."""
        if isinstance(value, list) and len(value) == 1:
            return value[0]
        return value

    def validate(self, df):

        badRecordWriter = BadRecordWriter(self.badrecord_table, self.badrecord_schema,
                                          self.badrecord_catelog, self.target_table,
                                          self.rule_code, self.source_columns,
                                          self.failure_action, self.error)

        if not self.reference_table or not self.reference_columns or not self.source_columns:
            raise ValueError("Incomplete REFERENTIAL parameters: reference_table="
                             f"{self.reference_table}, reference_columns={self.reference_columns}, "
                             f"source_columns={self.source_columns}")
        if len(self.reference_columns) != len(self.source_columns):
            raise ValueError(f"reference_columns {self.reference_columns} and source_columns "
                             f"{self.source_columns} must have the same number of columns")

        reference_table = (self.reference_table if "." in self.reference_table
                           else f"{self.badrecord_catelog}.{self.badrecord_schema}.{self.reference_table}")

        # alias reference columns to avoid ambiguity when they match source column names
        ref_df = (df.sparkSession.read.table(reference_table)
                  .select(*[col(ref_col).alias(f"__ref_{ref_col}") for ref_col in self.reference_columns]))

        join_condition = reduce(
            lambda left, right: left & right,
            [col(source_col) == col(f"__ref_{ref_col}")
             for source_col, ref_col in zip(self.source_columns, self.reference_columns)]
        )

        invalid_df = df.join(ref_df, join_condition, "left_anti")

        if self.failure_action in ('FAILED', 'FAIL', 'ERROR'):
            if invalid_df.count() > 0:
                badRecordWriter.write_bad_records(invalid_df)
                raise ValueError(self.error)
        elif self.failure_action == "REJECT":
            if invalid_df.count() > 0:
                badRecordWriter.write_bad_records(invalid_df)
                return df.join(ref_df, join_condition, "left_semi")
        else:
            raise ValueError(f"Invalid failure action {self.failure_action}")

        return df
