"""Silver-layer dynamic join operations.

Builds a silver target table by dynamically joining multiple source tables,
with sources, join conditions, filters, and select columns all driven by
ETL control-table configuration (no hardcoded table logic).
"""
import importlib
import logging
import os, sys
from pyspark.sql.functions import col, expr, concat_ws

# Required only when running this file directly; a no-op when imported as
# part of the PDFProject package. Remove once the package is installed.
project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)

import lib.common.etlConfig
importlib.reload(lib.common.etlConfig)

from lib.common.etlConfig import  EnvConf

import lib.common.commonfunctions
importlib.reload(lib.common.commonfunctions)

from lib.common.commonfunctions import BWLib

logger = logging.getLogger(__name__)


class JoinSilver:
    """Builds a silver target table from control-table-driven dynamic joins.

    Reads source-table, join, column, and filter configuration from the ETL
    control schema for a given table_id, then assembles the resulting
    DataFrame by joining the configured sources in sequence.
    """

    def __init__(self, spark, env, catalog, controlTableSchema, table_name):
        """Initialize the join configuration for a target table.

        Args:
            spark: Active SparkSession.
            env: Environment name (e.g. "dev").
            catalog: Catalog name.
            controlTableSchema: Schema holding the ETL control tables.
            table_id: ID of the target table being built.
        """
        self.table_name = table_name
        self.spark = spark
        self.env = env
        self.catalog = catalog
        self.controlTableSchema = controlTableSchema
        EnvConf.initialize(self.spark, env, catalog, controlTableSchema)  
        self.envConfig = EnvConf.getEnvProperties()
        self.silverprocesstargettable = self.envConfig.get("silverprocesstargettable")
        self.table_id = self.load_target_table()[0].get('id')
        logger.info("target table config resolved: %s (id=%s)", self.table_name, self.table_id,
                    extra={"event": "TARGET_RESOLVED"})

        # Caches so control tables are read once per instance, not per lookup
        self._other_tables_cache = None
        self._filter_config_cache = None
        
        

        self.silverjoinsourcetableconfig = self.envConfig.get("silverprocesssource") 
        self.silverjoinconfig = self.envConfig.get("silverprocessjoin") 
        self.silverjoincolumnconfig = self.envConfig.get("silverprocesscolumn") 
        self.silverjoinfilterconfig = self.envConfig.get("silverprocessfilter")
        


    def load_target_table(self):
        """Return the target-table control rows for this table_id as dicts."""

        df = (self.get_dataframe_by_table(f"{self.catalog}.{self.controlTableSchema}.{self.silverprocesstargettable}")
              .filter(col("target_table") == self.table_name))
        
        if df.count() > 1:
            raise Exception(f"Multiple target-table config rows found for {self.table_name}")
        if df.count() == 0:
            raise Exception(f"No target-table config rows found for {self.table_name}")

        try:
            return ([item.asDict() for item in df.collect()])
        except Exception as e:
            logger.exception("Control-table read failed for %s", self.table_name)
            raise

    def load_primary_table(self):
        """Return the primary source-table config row(s) for this target as dicts."""

        df = (self.get_dataframe_by_table(f"{self.catalog}.{self.controlTableSchema}.{self.silverjoinsourcetableconfig}")
              .filter((col("target_id") == self.table_id) & (col("is_primary") == True)))

        try:
            return ([item.asDict() for item in df.collect()])
        except Exception as e:
            logger.exception("Control-table read failed for %s", self.table_name)
            raise

    def load_other_tables(self):
        """Return the non-primary (right-side) source-table config rows as dicts.

        Cached: the control table is read only once per instance, so repeated
        lookups (e.g. get_source_by_id inside the join loop) are free.
        """

        if self._other_tables_cache is None:
            df = (self.get_dataframe_by_table(f"{self.catalog}.{self.controlTableSchema}.{self.silverjoinsourcetableconfig}")
                  .filter((col("target_id") == self.table_id) & (col("is_primary") == False)))

            try:
                self._other_tables_cache = [item.asDict() for item in df.collect()]
            except Exception as e:
                print(f"Error: {e}")
                raise

        return self._other_tables_cache


    def load_joins_config(self):
        """Return join config rows for this target, ordered by join_sequence."""

        df = (self.get_dataframe_by_table(f"{self.catalog}.{self.controlTableSchema}.{self.silverjoinconfig}")
              .filter(col("target_id") == self.table_id)
              .orderBy(col("join_sequence").asc()))

        try:
            return ([item.asDict() for item in df.collect()])
        except Exception as e:
            logger.exception("Control-table read failed for %s", self.table_name)
            raise


    def load_select_column_config(self):
        """Return the ordered select list ("alias.column_name") for this target,
        falling back to column_name when no alias is configured."""

        col_df = (self.get_dataframe_by_table(f"{self.catalog}.{self.controlTableSchema}.{self.silverjoincolumnconfig}")
                  .filter(col("target_id") == self.table_id)
        )

        src_df = (self.get_dataframe_by_table(f"{self.catalog}.{self.controlTableSchema}.{self.silverjoinsourcetableconfig}")
                  .filter(col("target_id") == self.table_id)
        )

        df = (col_df.alias("col_df").join(src_df.alias("src_df"), col("src_df.id") == col("source_id"), "inner")
              .orderBy(col("column_order").asc())
              .select(concat_ws(".", col("source_alias"), col("column_name")).alias("column_name"), "column_order")
        )

        try:
            columns = [item.column_name for item in df.collect()]
        except Exception as e:
            logger.exception("Control-table read failed for %s", self.table_name)
            raise

        return columns

    def load_filter_config(self):
        """Return filter config rows for this target as dicts.

        Cached: the control table is read only once per instance.
        """

        if self._filter_config_cache is None:
            df = (self.get_dataframe_by_table(f"{self.catalog}.{self.controlTableSchema}.{self.silverjoinfilterconfig}")
                  .filter(col("target_id") == self.table_id))

            try:
                self._filter_config_cache = [item.asDict() for item in df.collect()]
            except Exception as e:
                print(f"Error: {e}")
                raise

        return self._filter_config_cache

    def get_source_by_id(self, id:int):
        """Return the non-primary source config dict matching the given id."""

        try:
            return next((item for item in self.load_other_tables() if item.get("id") == id), None)
        except Exception as e:
            logger.exception("Control-table read failed for %s", self.table_name)
            raise
    
    def get_dataframe_by_table(self, table_name:str):
        """Read a table by fully qualified name and return its DataFrame."""

        return (
            self.spark.read.table(f"{table_name}")
        )

    def apply_join(self, df, right_table, join_condition, join_type, source_table_alias):
        """Join df with right_table (aliased) using an SQL-expression condition."""

        right_df = self.get_dataframe_by_table(right_table).alias(source_table_alias)
        return (
            df.join(
                right_df,
                expr(join_condition),
                join_type
            )
        )

    
    def apply_filter(self, df, filter_condition):
        """Apply a filter to df using an SQL-expression condition."""

        return (
            df.filter(expr(filter_condition))
        )

    def process_filter(self,df, source, pre_filter):
        """Apply the source's filters (pre- or post-join) in sequence order."""

        source_table_id = source.get("id")

        # Reuse the cached target filter config instead of re-reading the control table;
        # sort by filter_sequence (nulls first, matching Spark's asc ordering)
        df_filter = sorted(
            [f for f in self.load_filter_config() if f.get("source_table_id") == source_table_id],
            key=lambda f: f.get("filter_sequence") if f.get("filter_sequence") is not None else float("-inf")
        )

        if len(df_filter) > 0:
            for filter in df_filter:
                if filter.get("is_before_join") == pre_filter:
                    df = self.apply_filter(df, filter.get("filter_condition"))

        return df

    def get_join_dataframe(self):
        """Build and return the final joined DataFrame for this target table.

        Loads the primary source, applies pre-join filters, joins each
        configured source in join_sequence order, applies post-join filters,
        then selects the configured column list.
        """

        li_primary_table = self.load_primary_table()
        li_other_tables = self.load_other_tables()
        li_joins = self.load_joins_config()
        li_select_columns = self.load_select_column_config()
        # print(li_select_columns)

        if len(li_select_columns) == 0:
            li_select_columns = ["*"]

        if len(li_primary_table) == 0:
            raise Exception("No primary table found")

        if len(li_primary_table) > 1:
            raise Exception("More than one primary table found")

        primary_table = li_primary_table[0]

        primary_table_alias = primary_table.get("source_alias")
        df = self.get_dataframe_by_table(f"{primary_table.get("source_catalog")}.{primary_table.get("source_schema")}.{primary_table.get("source_table")}").alias(primary_table_alias)

        pre_filter = True
        df = self.process_filter(df, primary_table, pre_filter)

        # Skip joining entirely when no joins or no secondary sources are configured
        if len(li_joins) == 0 or len(li_other_tables) == 0:
            logger.info("join dataframe built for target %s with no joins", self.table_name,
                        extra={"event": "JOIN_DATAFRAME_BUILT"})
            return BWLib.addAuditColumns(df.select(*li_select_columns))

        for item in li_joins:
            source = self.get_source_by_id(item.get("right_source_id"))
            # display(source)

            if source is None:
                raise Exception(f"Source not found: {item.get('right_source_id')}")

            source_table = f"{source.get("source_catalog")}.{source.get("source_schema")}.{source.get("source_table")}"
            source_table_alias = source.get("source_alias")
            df = self.process_filter(df, source, pre_filter)
            df = self.apply_join(df, source_table, item.get("join_condition"), item.get("join_type"),  source_table_alias)

        post_filter = False
        df = self.process_filter(df, primary_table, post_filter)
        df = df.select(*li_select_columns)

        logger.info("join dataframe built for target %s with %d join(s)",
                    self.table_name, len(li_joins),
                    extra={"event": "JOIN_DATAFRAME_BUILT"})
        return df




# --- Test driver: remove when importing this module as a library ---
# obj = JoinSilver(spark, 'dev', 'ai', '00_etlcontrol', "dim_document")
# df = obj.get_join_dataframe()
# print(df.columns)

            
        

    





        

    
    

    