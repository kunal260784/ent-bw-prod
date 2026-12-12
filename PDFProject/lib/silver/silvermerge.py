"""Dynamic Delta MERGE generator driven by silver control tables.

Reads the merge definition, actions, ON-clause conditions and column
mappings configured for a target table and assembles the equivalent
DeltaTable merge builder (PySpark API), which can be executed to upsert
a source DataFrame.
"""
import importlib
import logging
import os, sys
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, expr
from delta.tables import DeltaTable

project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)

import lib.silver.silverconfig
importlib.reload(lib.silver.silverconfig)

from lib.silver.silverconfig import SilverConfig

import lib.silver.silverjoinops
importlib.reload(lib.silver.silverjoinops)

from lib.silver.silverjoinops import JoinSilver




logger = logging.getLogger(__name__)


class SilverMerge:

    def __init__(self,spark: SparkSession, env: str, catalog: str, controlTableSchema: str, target_table: str):
        """Initialize environment config and resolve control table names.

        Args:
            spark: Active SparkSession.
            env: Environment name (e.g. "dev").
            catalog: Catalog name.
            controlTableSchema: Schema holding the ETL control tables.
            target_table: Name of the target table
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
        self.mergeaction = self.silverConfig.getSilverMergeAction(self.targetTableID)
        self.columnmapping = self.silverConfig.getSilverMergeColumnMapping(self.targetTableID)
        self.condition = self.silverConfig.getSilverMergeCondition(self.targetTableID)
        self.mergedefinition = self.silverConfig.getSilverMergeDefinition(self.targetTableID)
    
    
    def get_merge_strategy(self):
        """Return the configured merge strategy (e.g. SCD1)."""

        if len(self.mergedefinition) > 1:
            raise Exception("Multiple merge definitions found for table: " + self.target_table)
        elif len(self.mergedefinition) == 0:
            raise Exception("No merge definition found for table: " + self.target_table)
        else:
            merge = self.mergedefinition[0]

        return merge.get('merge_strategy')

    def get_merge_condition(self):
        """Return active ON-clause condition expressions ordered by sequence."""
        if len(self.condition) == 0:
            raise Exception("No merge condition found for table: " + self.target_table)

        return [row.get('condition_expression') for row in
                sorted(self.condition, key=lambda row: row.get('sequence') or 0)]

    def get_merge_column_mapping(self):
        
        if len(self.columnmapping) ==0:
            raise Exception("No merge column mapping found for table: " + self.target_table)
        else:
            merge = self.columnmapping

        return merge

    def _ordered_actions(self):
        """Return active merge actions ordered by execution sequence."""
        if len(self.mergeaction) == 0:
            raise Exception("No merge actions found for table: " + self.target_table)

        return sorted(self.mergeaction, key=lambda row: row.get('sequence') or 0)

    def _ordered_columns(self, clause_flag):
        """Return column mappings enabled for the given clause flag.

        Args:
            clause_flag: Either 'is_insert' or 'is_update'.
        """
        columns = [row for row in self.columnmapping if row.get(clause_flag)]
        if len(columns) == 0:
            raise Exception(f"No column mappings with {clause_flag}=true found for table: " + self.target_table)

        return sorted(columns, key=lambda row: row.get('sequence') or 0)

    def _update_set_map(self):
        """Build the whenMatchedUpdate set dict from update-enabled mappings."""
        return {col_map.get('target_column'): col(f"source.{col_map.get('source_column')}")
                for col_map in self._ordered_columns('is_update')}

    def _insert_values_map(self):
        """Build the whenNotMatchedInsert values dict from insert-enabled mappings."""
        return {col_map.get('target_column'): col(f"source.{col_map.get('source_column')}")
                for col_map in self._ordered_columns('is_insert')}

    def _apply_action(self, builder, action):
        """Apply one silver_merge_action row to a DeltaMergeBuilder.

        Args:
            builder: The DeltaMergeBuilder under construction.
            action: Dict with clause_type, action_type, condition_expression.

        Returns:
            The builder with the configured when clause appended.
        """
        clause_type = (action.get('clause_type') or '').strip().upper()
        action_type = (action.get('action_type') or '').strip().upper()
        condition = (action.get('condition_expression') or '').strip()
        when_condition = expr(condition) if condition else None

        if clause_type == 'MATCHED':
            if action_type == 'UPDATE':
                return builder.whenMatchedUpdate(set=self._update_set_map(), condition=when_condition)
        elif clause_type == 'NOT_MATCHED':
            if action_type == 'INSERT':
                return builder.whenNotMatchedInsert(values=self._insert_values_map(), condition=when_condition)
        elif clause_type == 'NOT_MATCHED_BY_SOURCE':
            if action_type == 'UPDATE':
                return builder.whenNotMatchedBySourceUpdate(set=self._update_set_map(), condition=when_condition)

        raise Exception(f"Unsupported clause_type/action_type combination '{clause_type}/{action_type}' "
                        f"found for table: {self.target_table}")

    def generate_merge(self, source: DataFrame):
        """Assemble the DeltaTable merge builder for the target table.

        Args:
            source: DataFrame holding the incoming records to upsert.

        Returns:
            A configured DeltaMergeBuilder, aliased so that configured
            expressions can reference source.<column> and target.<column>.
            Call .execute() on it to run the merge.
        """
        target = DeltaTable.forName(self.spark, self.targetFullName)
        on_condition = expr(" AND ".join(f"({condition})"
                                         for condition in self.get_merge_condition()))
        builder = target.alias("target").merge(source.alias("source"), on_condition)

        for action in self._ordered_actions():
            builder = self._apply_action(builder, action)

        logger.info("merge builder assembled for %s with %d condition(s) and %d action(s)",
                    self.targetFullName, len(self.condition), len(self.mergeaction),
                    extra={"event": "MERGE_BUILDER_ASSEMBLED"})
        return builder

    def execute(self, source: DataFrame):
        """Run the configured merge to upsert the source into the target.

        Args:
            source: DataFrame holding the incoming records to upsert.
        """
        self.generate_merge(source).execute()
        logger.info("merge executed for %s", self.targetFullName,
                    extra={"event": "MERGE_EXECUTED"})

    def getmerge(self, source: DataFrame):
        """Print the resolved merge configuration.

        Args:
            source: Optional DataFrame to also assemble (without running)
                the configured merge builder.

        Returns:
            The DeltaMergeBuilder when a source is given, else None.
        """
        logger.info("merge strategy: %s", self.get_merge_strategy())
        logger.info("merge conditions: %s", self.get_merge_condition())
        logger.info("merge column mappings: %s", self.columnmapping)

        if source is not None:
            builder = self.generate_merge(source)
            # print(builder)
            return builder



# if __name__ == "__main__":

#     spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
#     bnz_obj = JoinSilver(spark, 'dev', 'ai', '00_etlcontrol', "dim_document")
#     slv_obj = SilverMerge(spark, "dev", "ai", "00_etlcontrol", "dim_document")
#     df = bnz_obj.get_join_dataframe()
#     display(df)

#     # slv_obj.execute(df)
 



        
    