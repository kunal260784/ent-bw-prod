import logging

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, sha2, concat, current_timestamp, current_user, concat_ws, sha1
from pyspark.sql.window import Window
from datetime import datetime
import pyspark.sql.functions as F
from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)


class BWLib:

    @staticmethod
    def convertToList(df: DataFrame, name: str) -> list:
        return [row[name] for row in df.select(name).collect()]

    @staticmethod
    def convertToDict(df: DataFrame, key: str, value: str) -> dict:
        return {row[key]: row[value] for row in df.select(key, value).collect()}

    @staticmethod
    def getAliasExpressions(df: DataFrame, name: str, alias: str) -> list:
        """Return one PySpark column expression per row of `df`, in the
        DataFrame's row order: col(<name>).alias(<alias>) when the alias
        value is set, else col(<name>).alias(<name>) — an alias is ALWAYS
        applied, falling back to the name when the alias is null. Ready to
        spread into a select()."""
        return [col(row[name]).alias(row[alias] or row[name])
                for row in df.select(name, alias).collect()]

    @staticmethod
    def getNullRows(df: DataFrame, name: str) -> DataFrame:
        return df.filter(col(name).isNull())

    @staticmethod
    def getNotNullRows(df: DataFrame, name: str) -> DataFrame:
        return df.filter(col(name).isNotNull())
    
    @staticmethod
    def addAuditColumns(df: DataFrame) -> DataFrame:
        return (df
            .withColumn('updatedat', current_timestamp())
            .withColumn('createdat', current_timestamp())
            .withColumn('updatedby', current_user())
            .withColumn('createdby', current_user()))
    

    @staticmethod
    def addHashColumnsha2(df: DataFrame,document_hash:str,length:int, *columns) -> DataFrame:
        return df.select('*', sha2(concat_ws('-',*columns), length).alias(document_hash))
    
    @staticmethod
    def addHashColumnsha1(df: DataFrame,document_hash:str,length:int, *columns) -> DataFrame:
        return df.select('*', sha1(concat_ws('-',*columns), length).alias(document_hash))
    
    @staticmethod
    def generateBatchID() -> int:
        return int(datetime.now().strftime('%Y%m%d%H%M%S'))
    

    @staticmethod
    def getDataFrameSchema(df: DataFrame) -> StructType:
        return df.schema
    
    @staticmethod
    def generateSchemaFromConfig(df: DataFrame, col_name: str, col_type:str):
        return (StructType.fromDDL(','.join([f"{getattr(item, col_name)}  {getattr(item, col_type)}"
                                               for item in df.select(col_name, col_type).collect()
                                               if getattr(item, col_type) is not None])))

