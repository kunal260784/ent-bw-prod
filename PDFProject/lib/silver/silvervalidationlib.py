import logging

from pyspark.sql.functions import col, struct, to_json, current_timestamp, lit, current_user, count,expr, when
from pyspark.sql.window import Window
import importlib
import os, sys

project_root = os.path.abspath("../../")
if project_root not in sys.path:
    sys.path.append(project_root)

import lib.common.pagevalidationlib
importlib.reload(lib.common.pagevalidationlib)

logger = logging.getLogger(__name__)


class BadRecordWriter:

    def __init__(self, badrecord_table, badrecord_schema, badrecord_catalog, target_table, rule_code,columns,failure_action,error ):
        self.badrecord_table = badrecord_table
        self.badrecord_schema = badrecord_schema
        self.badrecord_catalog = badrecord_catalog
        self.target_table = target_table
        self.rule_code = rule_code
        self.columns = columns
        self.failure_action = failure_action
        self.error = error

    
    def write_bad_records(self, df):
        
         (df.select(col('loadid').alias('load_id'),
                  lit(self.target_table).alias('target_table'),
                  to_json(struct('*')).alias('record_data'),
                  lit(self.rule_code).alias('rule_code'),
                  lit(self.columns).alias('failed_columns'),
                  lit(self.error).alias('failure_reason'),
                  lit(self.failure_action).alias('failure_action'),
                  current_timestamp().alias('rejected_ts'),
                  current_user().alias('rejected_by'))
          .write
            .format("delta")
            .mode("append")
            .saveAsTable(f"{self.badrecord_catalog}.{self.badrecord_schema}.{self.badrecord_table}"))



class NotNullValidator:

    def __init__(self, tbl_config: dict, badrecord_config: dict):
        
        self.target_table = tbl_config.get("target_table")
        self.columns = tbl_config.get("target_columns")
        self.failure_action = tbl_config.get("failure_action")
        self.error = f"Null values found in columns. Check Columns {self.columns}"
        self.badrecord_table = badrecord_config.get("badrecord_table")
        self.badrecord_schema = badrecord_config.get("badrecord_schema")
        self.badrecord_catalog = badrecord_config.get("badrecord_catalog")
        self.rule_code = tbl_config.get("rule_code")            

    def validate(self, df):
        
        badRecordWriter = BadRecordWriter(self.badrecord_table, self.badrecord_schema, self.badrecord_catalog, self.target_table, self.rule_code,self.columns,self.failure_action,self.error)
        
        invalid_condition = None
        valid_condition = None
        for column in self.columns:
            inv_condition = col(column).isNull()
            val_condition = col(column).isNotNull()

            if invalid_condition is None:
                invalid_condition = inv_condition
                valid_condition = val_condition
            else:
                invalid_condition = invalid_condition | inv_condition
                valid_condition = valid_condition & val_condition

        invalid_count = df.filter(invalid_condition).count()

        if invalid_count > 0:
            logger.warning("rule %s: %d row(s) failed null check on %s for %s",
                           self.rule_code, invalid_count, self.columns, self.target_table,
                           extra={"event": "VALIDATION_FAILED"})
        else:
            logger.info("rule %s passed: no null values in %s", self.rule_code, self.columns,
                        extra={"event": "VALIDATION_PASSED"})

        if self.failure_action in ('FAILED','FAIL','ERROR') :

            if invalid_count > 0:
                badRecordWriter.write_bad_records(df.filter(invalid_condition))
                raise ValueError(f"Null values found in columns. Check Columns {self.columns}")

        elif self.failure_action == "REJECT":
            if invalid_count > 0:
                badRecordWriter.write_bad_records(df.filter(invalid_condition))
                return df.filter(valid_condition)
        else:
            raise ValueError(f"Invalid failure action {self.failure_action}")

        return df



class UniqueValidator:

    def __init__(self, tbl_config: dict, badrecord_config: dict):
        
        self.target_table = tbl_config.get("target_table")
        self.columns = tbl_config.get("target_columns")
        self.failure_action = tbl_config.get("failure_action")
        self.error = f"Duplicate values found in columns. Check Columns {self.columns}"
        self.badrecord_table = badrecord_config.get("badrecord_table")
        self.badrecord_schema = badrecord_config.get("badrecord_schema")
        self.badrecord_catalog = badrecord_config.get("badrecord_catalog")
        self.rule_code = tbl_config.get("rule_code")     

    def validate(self, df):
        
        # print(self.columns)
        badRecordWriter = BadRecordWriter(self.badrecord_table, self.badrecord_schema, self.badrecord_catalog, self.target_table, self.rule_code,self.columns,self.failure_action,self.error)
        
        dplict_cnt_df = df.groupBy(self.columns).agg(count("*").alias("count")).filter(col("count") > 1)
        dplict_cnt = dplict_cnt_df.count()

        if not self.columns:
            raise ValueError("UniqueValidator requires at least one target column.")

        if self.failure_action not in ("FAILED", "FAIL", "ERROR", "REJECT"):
            raise ValueError(f"Invalid failure action: {self.failure_action}")

        if dplict_cnt > 0:
            logger.warning("rule %s: %d duplicate group(s) found on %s for %s",
                           self.rule_code, dplict_cnt, self.columns, self.target_table,
                           extra={"event": "VALIDATION_FAILED"})
        else:
            logger.info("rule %s passed: values unique on %s", self.rule_code, self.columns,
                        extra={"event": "VALIDATION_PASSED"})

        if self.failure_action in ('FAILED','FAIL','ERROR') :
            if dplict_cnt > 0:
                badRecordWriter.write_bad_records(df.join(
                            dplict_cnt_df.select(*self.columns),
                            on=self.columns,
                            how="left_semi"
                        ))  
                raise ValueError(f"{self.error}")
        elif self.failure_action == "REJECT":
            if dplict_cnt > 0:
                badRecordWriter.write_bad_records(df.join(
                    dplict_cnt_df,
                    on = self.columns,
                    how = "inner"
                ))
                # return df.dropDuplicates(self.columns)
                return  df.join(
                            dplict_cnt_df.select(*self.columns),
                            on=self.columns,
                            how="left_anti"
                        )
        else:
            raise ValueError(f"Invalid failure action {self.failure_action}")

        return df

class AllowedValuesValidator:

    def __init__(self, tbl_config: dict, badrecord_config: dict):
        
        self.target_table = tbl_config.get("target_table")
        self.columns = tbl_config.get("target_columns")
        self.allowed_values = tbl_config.get("parameter_value")
        self.failure_action = tbl_config.get("failure_action")
        self.error = f"Column Values not in List. Check Column {self.columns[0]}"
        self.badrecord_table = badrecord_config.get("badrecord_table")
        self.badrecord_schema = badrecord_config.get("badrecord_schema")
        self.badrecord_catalog = badrecord_config.get("badrecord_catalog")
        self.rule_code = tbl_config.get("rule_code")   


    def validate(self, df):
        
        badRecordWriter = BadRecordWriter(self.badrecord_table, self.badrecord_schema, self.badrecord_catalog, self.target_table, self.rule_code,self.columns,self.failure_action,self.error)
        # print(self.columns[0])

        if not self.columns or len(self.columns) != 1:
            raise ValueError(
                "AllowedValuesValidator requires exactly one target column."
            )

        if not self.allowed_values:
            raise ValueError(
                "AllowedValuesValidator requires allowed values."
            )

        if self.failure_action not in ("FAILED", "FAIL", "ERROR", "REJECT"):
            raise ValueError(
                f"Invalid failure action: {self.failure_action}"
            )


        invalid_count = df.filter(~col(self.columns[0]).isin(self.allowed_values)).count()

        if invalid_count > 0:
            logger.warning("rule %s: %d row(s) outside allowed values in %s for %s",
                           self.rule_code, invalid_count, self.columns[0], self.target_table,
                           extra={"event": "VALIDATION_FAILED"})
        else:
            logger.info("rule %s passed: all values allowed in %s", self.rule_code, self.columns[0],
                        extra={"event": "VALIDATION_PASSED"})

        if self.failure_action in ('FAILED','FAIL','ERROR') :
            if invalid_count > 0:
                badRecordWriter.write_bad_records(df.filter(~col(self.columns[0]).isin(self.allowed_values)))
                raise ValueError(f"{self.error}")
        elif self.failure_action == "REJECT":
            if invalid_count > 0:
                badRecordWriter.write_bad_records(df.filter(~col(self.columns[0]).isin(self.allowed_values)))
                return df.filter(col(self.columns[0]).isin(self.allowed_values))
        else:
            raise ValueError(f"Invalid failure action {self.failure_action}")

        return df
    
class ExpressionValidator:

        def __init__(self, tbl_config: dict, badrecord_config: dict):
        
            self.target_table = tbl_config.get("target_table")
            self.columns = tbl_config.get("target_columns")
            self.allowed_values = tbl_config.get("parameter_value")
            self.failure_action = tbl_config.get("failure_action")
            self.error = f"Check Column Expression {self.allowed_values[0]}. it failed"
            self.badrecord_table = badrecord_config.get("badrecord_table")
            self.badrecord_schema = badrecord_config.get("badrecord_schema")
            self.badrecord_catalog = badrecord_config.get("badrecord_catalog")
            self.rule_code = tbl_config.get("rule_code")  

        def validate(self, df):
            
            badRecordWriter = BadRecordWriter(self.badrecord_table, self.badrecord_schema, self.badrecord_catalog, self.target_table, self.rule_code,self.columns,self.failure_action,self.error)

            if not self.allowed_values or len(self.allowed_values) != 1:
                raise ValueError(
                    "ExpressionValidator requires exactly one expression."
                )

            if not self.failure_action or self.failure_action not in (
                "FAILED", "FAIL", "ERROR", "REJECT","INFO"
            ):
                raise ValueError(
                    f"Invalid failure action: {self.failure_action}"
                )

            expression_condition = expr(self.allowed_values[0])
            invalid_condition = expression_condition.isNull() | ~expression_condition
            valid_condition = expression_condition.isNotNull() & expression_condition

            invalid_count = df.filter(invalid_condition).count()

            if invalid_count > 0:
                logger.warning("rule %s: %d row(s) failed expression '%s' for %s",
                               self.rule_code, invalid_count, self.allowed_values[0], self.target_table,
                               extra={"event": "VALIDATION_FAILED"})
            else:
                logger.info("rule %s passed: expression '%s' satisfied",
                            self.rule_code, self.allowed_values[0],
                            extra={"event": "VALIDATION_PASSED"})

            if self.failure_action in ('FAILED','FAIL','ERROR') :
                if invalid_count > 0:
                    badRecordWriter.write_bad_records(df.filter(invalid_condition))
                    raise ValueError(f"{self.error}")
            elif self.failure_action == "REJECT":
                if invalid_count > 0:
                    badRecordWriter.write_bad_records(df.filter(invalid_condition))
                    return df.filter(valid_condition)
            elif self.failure_action == "INFO":
                return df.select("*", lit(self.allowed_values[0]).alias(self.rule_code.lower()),
                          when(invalid_condition, lit("FAILED")).otherwise(lit("PASSED")).alias(f'{self.rule_code}_result'.lower()))
            else:
                raise ValueError(f"Invalid failure action {self.failure_action}")

            return df


        




    

        
