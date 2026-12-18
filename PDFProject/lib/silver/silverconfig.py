"""Silver-layer configuration loader.

Resolves the fully qualified names of the silver validation and process
control tables from ETL environment properties, and exposes helpers to read
validation definitions, table properties, and validation config from them.
"""
import importlib
import logging
from pyspark.sql.functions import col, lower
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType


import importlib
import sys, os, json

project_root = os.path.abspath("../../") 
if project_root not in sys.path:
    sys.path.append(project_root)

import lib.common.sparkConfig
importlib.reload(lib.common.sparkConfig)
from lib.common.sparkConfig import EnvConf

import lib.common.commonfunctions
importlib.reload(lib.common.commonfunctions)
from lib.common.commonfunctions import BWLib


logger = logging.getLogger(__name__)


class SilverConfig:
    """Provides silver-layer control-table names and config readers.

    Resolves fully qualified names for validation, table-property, and
    process control tables from the ETL environment configuration.
    """

    def __init__(self,spark: SparkSession, env: str, catalog: str, controlTableSchema: str):
        """Initialize environment config and resolve control table names.

        Args:
            spark: Active SparkSession.
            env: Environment name (e.g. "dev").
            catalog: Catalog name.
            controlTableSchema: Schema holding the ETL control tables.
        """
        self.spark = spark
        self.env = env
        self.catalog = catalog
        self.controlTableSchema = controlTableSchema
        EnvConf.initialize(self.spark, self.env, self.catalog, self.controlTableSchema)  
        envConfig = EnvConf.getEnvProperties()
        self.silvervalidationdefinition = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvervalidationdefinition')}"
        self.silvervalidationconfig = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvervalidationconfig')}"
        self.silvertableproperties = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvertableproperties')}"
        self.silvervalidationparameter = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvervalidationparameter')}"

        self.silverprocesstableproperties = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverprocesstableproperties')}"
        # self.silverprocesstablepymupdfproperties = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverprocesstableproperties')}"

        self.silverprocesstargettable = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverprocesstargettable')}"
        self.silverprocesssourcewindowsspac = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverprocesssourcewindowsspac')}"
        self.silverprocesssourcetargettablemapping = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverprocesssourcetargettablemapping')}"
        self.silverprocesscalculatedcolumns = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverprocesscalculatedcolumns')}"
        self.silverprocesstargetcolumn = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverprocesstargetcolumn')}"

        self.silvermergeaction = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvermergeaction')}"
        self.silvermergecolumnmapping = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvermergecolumnmapping')}"
        self.silvermergecondition = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvermergecondition')}"
        self.silvermergedefinition = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silvermergedefinition')}"
        self.silverdocumentparserconfig = f"{self.catalog}.{self.controlTableSchema}.{envConfig.get('silverdocumentparserconfig')}"


    def getParserConfig(self, type: str):
        return BWLib.convertToList( (self.spark.read.table(self.silverdocumentparserconfig)
                .filter(lower(col('document_type')) == type.lower())
                .select('parser_code')),'parser_code')
        

    def getTargetTableID(self, table_name: str):
        return self.load_target_table(table_name)[0].get('id')
    
    def get_dataframe_by_table(self, table_name:str):
        """Read a table by fully qualified name and return its DataFrame."""

        return self.spark.read.table(table_name)


    def load_target_table(self, table_name:str):
        """Return the target-table control rows for this table_id as dicts."""

        df = (self.get_dataframe_by_table(self.silverprocesstargettable)
              .filter(col("target_table") == table_name))
        
        if df.count() > 1:
            raise Exception(f"Multiple target-table config rows found for {table_name}")
        if df.count() == 0:
            raise Exception(f"No target-table config rows found for {table_name}")

        logger.info("target-table config loaded for %s", table_name,
                    extra={"event": "TARGET_CONFIG_LOADED"})
        try:
            return ([item.asDict() for item in df.collect()])
        except Exception as e:
            logger.exception("Failed to read target-table config for %s", table_name)
            raise

    

    def getSilverMergeAction(self, table_id):

        return [item.asDict() for item in (self.spark.read.table(self.silvermergeaction)
                .filter((col('is_active') == True) & (table_id == col('target_table_id')))
                .collect()
        )]

    def getSilverMergeColumnMapping(self, table_id):

        return [item.asDict() for item in (self.spark.read.table(self.silvermergecolumnmapping)
                .filter((col('is_active') == True) & (table_id == col('target_table_id')))
                .collect()
        )]

    def getSilverMergeCondition(self, table_id):

        return [item.asDict() for item in (self.spark.read.table(self.silvermergecondition)
                .filter((col('is_active') == True) & (table_id == col('target_table_id')))
                .collect()
        )]

    def getSilverMergeDefinition(self, table_id):

        return [item.asDict() for item in (self.spark.read.table(self.silvermergedefinition)
                .filter((col('is_active') == True) & (table_id == col('target_table_id')))
                .collect()
        )]

    def getCalculatedColumns(self, table_id):

        return (self.spark.read.table(self.silverprocesscalculatedcolumns)
                .filter((col('is_active') == True) & (table_id == col('table_id')))
                .selectExpr("CONCAT(expression , ' as ', column_name) as expression")
                        
        )

 
    def getSilverTargetColumns(self, table_id):


        return (self.spark.read.table(self.silverprocesstargetcolumn)
                .filter((col('is_active') == True) & (table_id == col('target_id')))
                .orderBy(col('column_order'))
        )
  


    def getSilverValidationConfig(self):
        """Return the fully qualified silver validation config table name."""
        return self.silvervalidationconfig

    def getSilverValidationDefinition(self):
        """Return the fully qualified silver validation definition table name."""
        return self.silvervalidationdefinition
    

    def getSilverTableColumns(self):
        """Return a comma-joined string of VALIDATION_CONFIG_COLUMN column names."""
        return ','.join([item.value for item in 
                         (self.spark.read
                            .table(self.silvertableproperties)
                            ).filter(col('type') == 'VALIDATION_CONFIG_COLUMN')
                         .select('name','value').collect()])
        
    def getSilverRejectedConfig(self):
        """Return a dict of REJECTED_RECORDS name/value property pairs."""
        return {item.name : item.value for item in 
                         (self.spark.read
                            .table(self.silvertableproperties)
                            ).filter(col('type') == 'REJECTED_RECORDS')
                         .select('name','value').collect()}

    def getSilverValidationConfig(self, target_table):
        """Return the joined validation config DataFrame (definition + config
        + parameter), projected to the configured validation columns."""

        return self.spark.sql(f""" 
          SELECT {self.getSilverTableColumns()}
          FROM  {self.silvervalidationdefinition} d
                INNER JOIN  {self.silvervalidationconfig} c    
                ON d.definition_id = c.definition_id
                LEFT JOIN {self.silvervalidationparameter} p
                ON p.validation_id = c.validation_id
            WHERE d.is_active = true
                AND c.is_active = true
                AND c.target_table = '{target_table}'
          """)
        

    def getSilverParquetSchema(self):
        """Return a STRUCT TYPE object holding parquet schema."""
        df = ((self.spark.read
                            .table(self.silverprocesstableproperties)
                            ).filter(col('type') == 'PARQUET_SCHEMA')
                         .select('name','value')
                         .orderBy(col('order'))
        )

        return BWLib.generateSchemaFromConfig(df, 'name','value')
    
    def getSilverPYMUPDFProperties(self):
        """Return a STRUCT TYPE object holding parquet schema."""
        df = ((self.spark.read
                            .table(self.silverprocesstableproperties)
                            ).filter(col('type') == 'PYMUPDF_PROCESS_CONFIG')
                         .select('name','value')
                         .orderBy(col('order'))
        )

        return BWLib.convertToDict(df, 'name','value')
        

  