"""Dynamic Delta APPEND generator driven by silver control tables.

Reads the target-table registration for a target table and assembles the
equivalent PySpark DataFrameWriter append operation, which appends the
incoming DataFrame into the target table. Schema conformance of the
source DataFrame is owned by the separate schema-validation module.
"""
import importlib
import logging
import os, sys
from pyspark.sql import SparkSession, DataFrame, DataFrameWriter

project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)

import lib.silver.silverconfig
importlib.reload(lib.silver.silverconfig)

import lib.common.commonfunctions
importlib.reload(lib.common.commonfunctions)

from lib.silver.silverconfig import SilverConfig
from lib.common.commonfunctions import BWLib



logger = logging.getLogger(__name__)


class SilverAppend:

    def __init__(self,spark: SparkSession, env: str, catalog: str, controlTableSchema: str, target_table: str):
        """Initialize environment config and resolve control table names.

        Args:
            spark: Active SparkSession.
            env: Environment name (e.g. "dev").
            catalog: Catalog name.
            controlTableSchema: Schema holding the ETL control tables.
            target_table: Name of the target table.
        """
        self.spark = spark
        self.env = env
        self.catalog = catalog
        self.controlTableSchema = controlTableSchema
        self.target_table = target_table
        self.silverConfig = SilverConfig(spark, env, catalog, controlTableSchema)

        target_rows = self.silverConfig.load_target_table(self.target_table)
        self.targetTableID = target_rows[0].get("id")
        self.targetFullName = (f"{target_rows[0].get('target_catalog')}."
                               f"{target_rows[0].get('target_schema')}."
                               f"{target_rows[0].get('target_table')}")
        # lazy DataFrame of active target columns, ordered by column_order
        self.targetcolumns = self.silverConfig.getSilverTargetColumns(self.targetTableID)

    def project_to_target_columns(self, source: DataFrame) -> DataFrame:
        """Project the source to EXACTLY the columns registered for this
        target in silver_process_target_column (is_active rows, in
        column_order, column_alias applied when set), then add the standard
        audit columns (createdat, createdby, updatedat, updatedby). Anything
        else the source carries (e.g. page_content / page_text from the
        staging parquet) is dropped and never written — the silver layer
        has a fixed schema. Column expressions are built from the config
        DataFrame with BWLib.getAliasExpressions. Raises when no columns are
        configured; a
        configured column that is absent from the source fails naturally
        in the select with Spark's column-resolution error.

        Args:
            source: DataFrame holding the incoming records to append.

        Returns:
            DataFrame with only the configured target columns + audit columns.
        """
        target_expressions = BWLib.getAliasExpressions(self.targetcolumns, "column_name", "column_alias")
        if len(target_expressions) == 0:
            raise Exception("No target columns found for table: " + self.target_table)

        projected = source.select(*target_expressions)

        return BWLib.addAuditColumns(projected)

    def final_process_dataframe(self, source: DataFrame) -> DataFrameWriter:
        """Assemble the DataFrame append write operation for the target table.

        The source DataFrame is first projected to the configured target
        columns (see project_to_target_columns) — only what
        silver_process_target_column registers, plus the standard audit
        columns, is ever written. Schema conformance of the projected
        columns is owned by the separate schema-validation module. This
        method builds the configured DataFrameWriter (delta, append mode)
        pointed at the registered target table. The returned writer is not
        yet executed.

        Args:
            source: DataFrame holding the incoming records to append.

        Returns:
            A configured DataFrameWriter; call .saveAsTable(self.targetFullName)
            on it to run the append.
        """
        projected = self.project_to_target_columns(source)
        writer = (projected
                  .write
                  .format("delta")
                  .mode("append"))

        logger.info("append writer assembled for %s with %d column(s)",
                    self.targetFullName, len(projected.columns),
                    extra={"event": "APPEND_WRITER_ASSEMBLED"})
        return writer

    def execute(self, source: DataFrame):
        """Run the configured append to load the source into the target.

        Args:
            source: DataFrame holding the incoming records to append.
        """
        self.final_process_dataframe(source).saveAsTable(self.targetFullName)
        logger.info("append executed for %s", self.targetFullName,
                    extra={"event": "APPEND_EXECUTED"})
