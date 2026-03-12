from __future__ import annotations

from pyspark.sql.functions import *
import logging
from utils.helpers import get_meta_data_id, serialize_udf, wrap_in_md5

import logging

from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F
from pyspark.sql.functions import *
from pyspark.sql.types import *

from utils.helpers import *

from utils.helpers import (
    get_meta_data_id,
    serialize_udf,
    wrap_in_md5,
)
from utils.spark_utils import spark
from functools import reduce
from etl.highest_open_interest import highest_open_interest
from etl.options_delta_marker import options_delta_marker
import json


transformation_df = None

class TransformationContext:
    def __init__(self):
        self.where_statements: list = []
        self.filter_statements: list = []
        self.mapped_columns: list = []
        self.join_clause: list = []
        self.transformation_columns: list = []
        self.select_transformation: list = []
        self.join_transformation: list = []
        self.where_transformation: list = []
        self.first_alias: str = None
        self.first_join_clause: str = ""
        self.first_select_clause: str = ""
        self.first_transformation: bool = None
        self.new_columns_to_compute: list = []  # List of rows for new columns
        self.custom_columns_to_compute: list = []  # List of rows for custom functions
        self.join_rows: list = []  # List of rows for new columns
        self.meta_data_df: DataFrame = None
        self.entity_source_id: int = None
        self.new_meta_data_df: DataFrame = None
        self.entity_target_id: int = None
        self.joined_df: DataFrame = None
        
CUSTOM_FUNCS = {
    "highest_open_interest": highest_open_interest,
    "options_delta_marker": options_delta_marker,
}

def handle_direct_source(row: Row, context: TransformationContext, property_col_name: str, db_schema: str):
    source_col = row[property_col_name]
    target_col = row['Property code']
    context.mapped_columns.append(target_col)
    old_meta_data_id = get_meta_data_id(context.meta_data_df, source_col, context.entity_source_id)
    context.where_statements.append(f"di.meta_data_id = {old_meta_data_id}")

def handle_filter(row: Row, context: TransformationContext, property_col_name: str, db_schema: str):
    source_col = row[property_col_name]
    target_col = row['Property code']
    context.mapped_columns.append(target_col)
    old_meta_data_id = get_meta_data_id(context.meta_data_df, source_col, context.entity_source_id)
    context.where_statements.append(f"di.meta_data_id = {old_meta_data_id}")
    filter_value = row["TRANSFORMATION"]
    md5_value = wrap_in_md5(filter_value, old_meta_data_id)
    context.filter_statements.append(
        f"(di_{old_meta_data_id}.meta_data_id = {old_meta_data_id} AND (md5(TRIM(BOTH ' ' FROM di_{old_meta_data_id}.value ->> 'value')) {md5_value}))"
    )
    if not context.first_alias:
        context.first_join_clause = f"{db_schema}.data_item di_{old_meta_data_id}"
        context.first_select_clause = f"di_{old_meta_data_id}.entity_id"
        context.first_alias = f"di_{old_meta_data_id}"
    else:
        context.join_clause.append(f"INNER JOIN {db_schema}.data_item di_{old_meta_data_id} on {context.first_alias}.entity_id = di_{old_meta_data_id}.entity_id")

def handle_transformation(row: Row, context: TransformationContext, property_col_name: str, db_schema: str):
    source_col = row[property_col_name]
    target_col = row['Property code']
    context.mapped_columns.append(target_col)
    text_value = row["TRANSFORMATION"]
    transformation_expr = text_value.replace(source_col, f"di_{target_col}.value ->> 'value'")
    old_meta_data_id = get_meta_data_id(context.meta_data_df, source_col, context.entity_source_id)
    if not context.first_transformation:
        context.select_transformation.append(f"di_{target_col}.entity_id, di_{target_col}.date, di_{target_col}.source_id")
        context.first_transformation = True
    select = f"{transformation_expr} as {target_col}"
    context.select_transformation.append(select)
    join = f"inner join {db_schema}.data_item di_{target_col} on di.entity_id = di_{target_col}.entity_id"
    context.join_transformation.append(join)
    where = f"di_{target_col}.meta_data_id = {old_meta_data_id}"
    context.where_transformation.append(where)
    context.transformation_columns.append(target_col)

def handle_new_column(row: Row, context: TransformationContext, property_col_name: str, db_schema: str):
    context.new_columns_to_compute.append(row)
    
def handle_custom_function(row: Row, context: TransformationContext, property_col_name: str, db_schema: str):
    context.custom_columns_to_compute.append(row)
    
def handle_joins(row: Row, context: TransformationContext, property_col_name: str, db_schema: str):
    context.join_rows.append(row)
    
TRANSFORMATION_HANDLERS = {
    "DirectSource": handle_direct_source,
    "Filter": handle_filter,
    "Transformation": handle_transformation,
    "New column": handle_new_column,
    "Join": handle_joins,
    "Custom function":handle_custom_function
    # Add new types here
}

def apply_transformation(row: Row, context: TransformationContext, db_schema: str):
    trans_type = row["TransformationType"]
    property_col_name = 'Property code source'
    if trans_type in TRANSFORMATION_HANDLERS:
        TRANSFORMATION_HANDLERS[trans_type](row, context, property_col_name, db_schema)
    else:
        logging.warning(f"Unknown transformation type: {trans_type}")


    
def compute_new_columns(mapping_entity_df: DataFrame, new_meta_data_df: DataFrame, entity_target_id: int, dataframe: DataFrame, new_columns: list[Row]) -> DataFrame:
    dfs = []
    wide_df = None
    computed_columns = []
    result_df = dataframe
    for row in new_columns:
        new_column = row["Property code"]
        new_column_id = get_meta_data_id(new_meta_data_df, new_column, entity_target_id)
        formula_row = row["TRANSFORMATION"]
        parts = formula_row.split("|")
        formula = parts[-1].strip()
        columns = [col.strip() for col in parts[:-1]]
        
        column_dfs = {}
        for column in columns:
            if wide_df is not None and column in wide_df.columns:
                column_dfs[column] = (
                    wide_df
                    .select("entity_id", "date", F.col(column), "source_id")
                )
            else:
                col_id = get_meta_data_id(new_meta_data_df, column, entity_target_id)
                
                column_dfs[column] = dataframe.filter(dataframe.meta_data_id == col_id) \
                                              .select("entity_id", "date",
                                                      get_json_object(col('value'), "$.value").alias(column),
                                                      "source_id")
        if columns:
            combined_df = column_dfs[columns[0]]
            for column in columns[1:]:
                next_df = column_dfs[column]
                join_condition = (col(f"{columns[0]}_df.entity_id") == col(f"{column}_df.entity_id")) & \
                                 (col(f"{columns[0]}_df.source_id") == col(f"{column}_df.source_id")) & \
                                 ((col(f"{columns[0]}_df.date") == col(f"{column}_df.date")) | 
                                  (col(f"{columns[0]}_df.date").isNull() & col(f"{column}_df.date").isNull()))
                joined_df = combined_df.alias(f"{columns[0]}_df").join(next_df.alias(f"{column}_df"), join_condition, "inner")
                combined_df = joined_df.select(
                    *[col(f"{columns[0]}_df.{c}") for c in combined_df.columns if c != column],
                    col(f"{column}_df.{column}")
                )
            new_col_df = combined_df.select(
                col("entity_id"),
                col("date"),
                expr(formula).alias("value"),
                col("source_id")
            )
            
        else:  # Static text
            static_text = formula_row.strip().strip('"')
            new_col_df = dataframe.select("entity_id", "date", "source_id").distinct() \
                                  .withColumn("value", lit(static_text))
        new_col_df = new_col_df.withColumn("meta_data_id", lit(new_column_id)) \
                               .withColumn("raw_value", col('value')) \
                               .withColumn("value", serialize_udf(col('value'))) \
                               .select("meta_data_id", "entity_id", "value", "date", "source_id","raw_value")
        if new_col_df is not None and new_col_df.columns and new_col_df.count() > 0 :  # skip empties if needed
            
            produced_col_df = ( 
                new_col_df.select("entity_id", "date", "source_id", F.col("raw_value").cast("string").alias(new_column) ).distinct() 
            ) 
            
            KEYS = ["entity_id", "date", "source_id"]
            
            # 3) join by key names (Spark keeps one copy of the keys)
            if wide_df is None: 
                wide_df = produced_col_df
            else: 
                # Join ON unqualified KEYS (Spark keeps one copy of the keys)
                wide_df = (
                    wide_df.alias("joined")
                    .join(produced_col_df.alias("produced"), on=KEYS, how="left")                  # single copy of keys retained
                    .select("joined.*",f"produced.{new_column}")       # restore desired column order
                )
                #joined_df.cache().count().localCheckpoint(eager=True)

            new_col_df = new_col_df.select("meta_data_id", "entity_id", "value", "date", "source_id")
            dfs.append(new_col_df)
            computed_columns.append(new_column)
    if dfs:
        merged_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
    else:
        merged_df = spark.createDataFrame([], StructType([]))
    
    return merged_df, wide_df, computed_columns

def parse_transformation(formula_row):
    # --- NEW JSON CONFIG ---
    if isinstance(formula_row, str) and formula_row.strip().startswith("{"):
        try:
            config = json.loads(formula_row)

            func_name = config["function_name"]
            columns = list(config.get("column_names", {}))
            parameters = config.get("parameters", {})

            return func_name, columns, parameters

        except json.JSONDecodeError:
            pass  # fallback to legacy

    # --- LEGACY FORMAT ---
    parts = formula_row.split("|")
    func_name = parts[-1].strip()
    columns = [col.strip() for col in parts[:-1]]

    return func_name, columns, {}
    
def compute_custom_function(mapping_entity_df: DataFrame, new_meta_data_df: DataFrame, entity_target_id: int, dataframe: DataFrame, new_columns: list[Row]) -> DataFrame:
    dfs = []
    wide_df = None
    computed_columns = []
    result_df = dataframe
    for row in new_columns:
        new_column = row["Property code"]
        new_column_id = get_meta_data_id(new_meta_data_df, new_column, entity_target_id)
        formula_row = row["TRANSFORMATION"]
        
        func_name, columns, parameters = parse_transformation(formula_row)
        column_dfs = {}
        for column in columns:
            if wide_df is not None and column in wide_df.columns:
                column_dfs[column] = (
                    wide_df
                    .select("entity_id", "date", F.col(column), "source_id")
                )
            else:
                col_id = get_meta_data_id(new_meta_data_df, column, entity_target_id)
                
                column_dfs[column] = dataframe.filter(dataframe.meta_data_id == col_id) \
                                              .select("entity_id", "date",
                                                      get_json_object(col('value'), "$.value").alias(column),
                                                      "source_id")
        if columns:
            combined_df = column_dfs[columns[0]]
            for column in columns[1:]:
                next_df = column_dfs[column]
                join_condition = (col(f"{columns[0]}_df.entity_id") == col(f"{column}_df.entity_id")) & \
                                 (col(f"{columns[0]}_df.source_id") == col(f"{column}_df.source_id")) & \
                                 ((col(f"{columns[0]}_df.date") == col(f"{column}_df.date")) | 
                                  (col(f"{columns[0]}_df.date").isNull() & col(f"{column}_df.date").isNull()))
                joined_df = combined_df.alias(f"{columns[0]}_df").join(next_df.alias(f"{column}_df"), join_condition, "inner")
                combined_df = joined_df.select(
                    *[col(f"{columns[0]}_df.{c}") for c in combined_df.columns if c != column],
                    col(f"{column}_df.{column}")
                )
            func = CUSTOM_FUNCS.get(func_name)
            if func is None:
                raise ValueError(f"Unknown custom function: {func_name}")
            if parameters:
                new_col_df = func(combined_df, new_column, **parameters)
            else:
                new_col_df = func(combined_df, new_column)
            
        new_col_df = new_col_df.withColumn("meta_data_id", lit(new_column_id)) \
                               .withColumn("raw_value", col('value')) \
                               .withColumn("value", serialize_udf(col('value'))) \
                               .select("meta_data_id", "entity_id", "value", "date", "source_id","raw_value")
        
        if new_col_df is not None and new_col_df.columns and new_col_df.count() > 0 :  # skip empties if needed
            
            produced_col_df = ( 
                new_col_df.select("entity_id", "date", "source_id", F.col("raw_value").cast("string").alias(new_column) ).distinct() 
            ) 
            
            KEYS = ["entity_id", "date", "source_id"]
            
            # 3) join by key names (Spark keeps one copy of the keys)
            if wide_df is None: 
                wide_df = produced_col_df
            else: 
                # Join ON unqualified KEYS (Spark keeps one copy of the keys)
                wide_df = (
                    wide_df.alias("joined")
                    .join(produced_col_df.alias("produced"), on=KEYS, how="left")                  # single copy of keys retained
                    .select("joined.*",f"produced.{new_column}")       # restore desired column order
                )
                #joined_df.cache().count().localCheckpoint(eager=True)

            new_col_df = new_col_df.select("meta_data_id", "entity_id", "value", "date", "source_id")
            dfs.append(new_col_df)
            computed_columns.append(new_column)
    if dfs:
        merged_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)
    else:
        merged_df = spark.createDataFrame([], StructType([]))
    
    return merged_df, wide_df, computed_columns
    