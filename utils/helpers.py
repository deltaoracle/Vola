from pyspark.sql.functions import *
import logging
from pyspark.sql.types import *
from utils.db_utils import  load_table
from utils.spark_utils import spark
from config.runtime_config import (
    AI_DATABASE,
    DB_AI_SCHEMA,
    DB_HOST,
    DB_PASSWORD,
    DB_TABLE,
    DB_USERNAME,
    DB_PORT,
    MAX_WORKERS,
)
from pyspark.sql import functions as F
import pandas as pd
from pyspark.sql.types import *
import psycopg2
import json
from pyspark.sql.functions import udf
import os
import shutil
import time
import re
from pyspark.sql import types as T
import concurrent.futures
from multiprocessing import Pool

def long_to_wide(df,meta_data):
    df_long = (
        df.join(meta_data, df.meta_data_id == meta_data.id, "inner")
          .select(
              df.entity_id,
              meta_data.code,
              F.get_json_object("value", "$.value").alias("val_str")
          )
    )
    wide = (
        df_long
          .groupBy("entity_id")
          .pivot("code")
          .agg(F.first("val_str"))
    )
    return wide

def refresh_all_materialized_views(db_name: str, db_schema: str):
    conn, cursor = connect_to_db(db_name)
    try:
        cursor.execute(
            "SELECT matviewname FROM pg_matviews WHERE schemaname = %s",
            (db_schema,)
        )
        matviews = [r[0] for r in cursor.fetchall()]
    finally:
        cursor.close()
        conn.close()

    def refresh_mv(matview: str):
        c, cur = connect_to_db(db_name)
        try:
            cur.execute(
                f"REFRESH MATERIALIZED VIEW {db_schema}.{matview}"
            )
            c.commit()
            logging.info("Refreshed %s.%s", db_schema, matview)
            return (matview, True, None)
        except Exception as e:
            logging.error("Error refreshing %s.%s: %s", db_schema, matview, e)
            return (matview, False, str(e))
        finally:
            cur.close()
            c.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        results = list(ex.map(refresh_mv, matviews))

def pandas_to_spark(spark,pandas_df):
    try:
        if not pandas_df.empty:
            return spark.createDataFrame(pandas_df)
        else:
            return None
    except Exception as e:
        print(f"Exception: {e}")
        return None

def copy_chunk_to_postgres(args):
    """Copy CSV data to PostgreSQL and archive the file."""
    file_path, archive_path, db_name, db_schema = args
    try:
        conn = psycopg2.connect(
            dbname=db_name,
            user=DB_USERNAME,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT,
        )
        cur = conn.cursor()
        with open(file_path, "r") as f:
            cur.copy_expert(
                f"COPY {db_schema}.{DB_TABLE} "
                f"(meta_data_id, entity_id, value, date, source_id) "
                f"FROM STDIN WITH CSV HEADER ESCAPE '\\' DELIMITER E'|'",
                f,
            )
        conn.commit()
        cur.close()
        conn.close()
        os.makedirs(os.path.dirname(archive_path), exist_ok=True)
        shutil.move(file_path, archive_path)
    except Exception as e:
        logging.error(f"Error copying {file_path}: {e}")


def wrap_in_md5(condition, table_alias = None):
    # Use regex to match the condition structure
    condition = " ".join(condition.splitlines())
    match = re.match(r"^(.*?)(=|<>|IN|NOT IN)(.*)$", condition.strip(), re.IGNORECASE)
    if not match:
        raise ValueError(f"Invalid condition format: {condition}")
    
    key, operator, value = match.groups()
    key = key.strip()
    operator = operator.strip().upper()
    value = value.strip()
    
    if operator in {"IN", "NOT IN"}:     
        # Handle the IN clause: values inside parentheses
        match_in_values = re.match(r"^\((.*?)\)$", value)
        if match_in_values:
            values = match_in_values.group(1).split(",")
            values = [f"md5({v.strip()})" for v in values]
            value = f"({', '.join(values)})"
        else:
            raise ValueError(f"Invalid {operator} condition format: {condition}")
    else:
        # Wrap the value in md5() only if it isn't already wrapped
        if not value.startswith("md5("):
            value = f"md5({value})"
    if (operator == "<>" and value != "null"):
        if(table_alias):
            value += f" OR di_{table_alias}.value ->> 'value' IS NULL"
    # Handle cases where the key is missing (e.g., <> '0')
    if key == "":
        return f"{operator} {value}"
    else:
        return f"{key} {operator} {value}"
        
def serialize(value):
    if pd.isnull(value):
        return None
    return str(value).strip()
    
@udf
def serialize_udf(value):
    return json.dumps({"value": serialize(value)})

def get_id_by_name(df, name):
    row = df.filter(trim(col("name")) == trim(F.lit(name))).select("id").first()
    if row:
        return row[0]
    raise ValueError(f"No ID found for name {name}")

def get_id_by_code(df, code):
    row = df.filter(trim(col("code")) == trim(F.lit(code))).select("id").first()
    if row:
        return row[0]
    raise ValueError(f"No ID found for code {code}")

def get_meta_data_id(df, code, entity_id):
    row = df.filter((col("code") == code) & (col("entity_meta_data_id") == entity_id)).select("id").first()
    if row:
        return row[0]
    raise ValueError(f"No meta data ID found for code {code} in entity {entity_id}")

def connect_to_db(db_name, retries=5, delay=2):
    attempt = 0
    while attempt < retries:
        try:
            connection = psycopg2.connect(
                user=DB_USERNAME, 
                password=DB_PASSWORD, 
                host=DB_HOST, 
                port=DB_PORT, 
                database=db_name
            )
            cursor = connection.cursor()
            return connection, cursor
        except Exception as e:
            attempt += 1
            print(f"Attempt {attempt} connecting to database failed: {e}")
            if attempt < retries:
                print(f"Retrying in {delay} seconds...")
                time.sleep(delay)
            else:
                print("All retry attempts failed. Exiting.")
                raise e

def refresh_materialized_view(db_name: str, db_schema: str, matview: str):
    try:
        conn, cursor = connect_to_db( db_name)
        cursor.execute(f"REFRESH MATERIALIZED VIEW {db_schema}.{matview}")
        conn.commit()
        conn.close()
        print(f"Refreshed {matview}")
    except Exception as e:
        print(f"Error refreshing {matview}: {e}")
        
def convert_to_long_structure(data, json_mapping, entity_meta_data_id_df, meta_data_id_df, source_id):
    entity_code = json_mapping['columns'][0]['entity_code']
    entity_meta_data_id = get_id_by_code(entity_meta_data_id_df, entity_code)   
    
    for e, entity in enumerate(json_mapping['columns']):
        json_mapping['columns'][e]['metadata_id'] = get_meta_data_id(meta_data_id_df, entity['metadata_code'], entity_meta_data_id)
        json_mapping['columns'][e]['source_id'] = source_id
    
    # Convert json_mapping to a Spark DataFrame
    metadata_schema = T.StructType([
        T.StructField("name", T.StringType(), True),
        T.StructField("metadata_id", T.LongType(), True),
        T.StructField("source_id", T.LongType(), True)
    ])
        
    metadata_df = spark.createDataFrame(json_mapping['columns'], schema=metadata_schema)
    
    data_with_row_number = data.withColumn(
        "unique_row_id",
        F.concat(
            F.lit(entity_code),
            F.lit("-"),
            F.date_format(F.current_date(), "yyyyMMdd"),
            F.lit("-"),
            F.monotonically_increasing_id()
        )
    )
    
    for c in data_with_row_number.columns:
        data_with_row_number = data_with_row_number.withColumnRenamed(c, f'data__{c}')
    
    # Reshape data: Convert all column values into a struct (name, value)
    melted_df = (
        data_with_row_number
        .withColumn(
            "col_struct",
            F.explode(
                F.array(
                    *[
                        F.struct(F.lit(col).alias("name"), serialize_udf(F.col(col)).alias("value"))
                        for col in data_with_row_number.columns if col != "data__unique_row_id"
                    ]
                )
            )
        )
        .select("*","data__unique_row_id", "col_struct.*")  # Extract struct fields into separate columns
    )
    
    #melted_df.filter(F.col("data__unique_row_id") == "GMAE-34359738452").show()
    # Join with metadata_df instead of using crossJoin
    long_df = melted_df.alias("data").join(
        metadata_df.alias("metadata"),
        F.lower(F.trim(F.col("metadata.name"))) == F.lower(F.trim(F.expr("replace(data.name, 'data__', '')"))),
        "inner"
    ).drop("metadata.name")  # Drop redundant column if needed

    # Generate entity_id
    primary_keys = json_mapping['primary_keys']
    primary_key_columns = [f"data__{col.replace('.', '')}" for col in primary_keys]

    ts_col = json_mapping.get('timestamp')
    if ts_col:
        long_df = long_df.withColumn("date", F.to_date(F.col(f"data__{ts_col}")))
        
    if primary_key_columns:
        long_df = long_df.withColumn(
            'entity_id',
            F.concat_ws("-", *[F.col(col) for col in primary_key_columns])
        )
    else:                    # no PKs -> unique_row_id + optional date
        parts = [F.col("data__unique_row_id")]
        if ts_col:
            parts.append(F.col("date"))
        long_df = long_df.withColumn("entity_id", F.concat_ws("-", *parts))
    
    # Select final required columns
    final_df = long_df.select(
        F.col("metadata_id").alias("meta_data_id"),
        F.col("entity_id"),
        F.col("value"),
        (F.col("date") if ts_col else F.lit(None).cast("date")).alias("date"),
        F.when(F.col("source_id").isNotNull(), F.col("source_id")).otherwise(F.lit(None)).alias("source_id")
    )
   
    return final_df

def convert_dataframe_to_long_structure(data, entity_name, source_name=None, primary_keys=None, date=None):
    meta_data_df = load_table(AI_DATABASE, DB_AI_SCHEMA, 'meta_data')
    entity_meta_data_df = load_table(AI_DATABASE, DB_AI_SCHEMA, 'entity_meta_data')
    joined_meta_data = \
        meta_data_df.alias("meta_data").join(entity_meta_data_df.alias("entity_meta_data"), \
        meta_data_df["entity_meta_data_id"] == entity_meta_data_df["id"],"inner") \
        .filter(F.col("entity_meta_data.name") == entity_name) \
        .select("meta_data.*",F.col("entity_meta_data.code").alias("entity_code"))
    
    entity_code = joined_meta_data.select("entity_code").rdd.flatMap(lambda x: x).collect()[0]
    
    data_with_row_number = data.withColumn(
        "unique_row_id",
        F.concat(
            F.lit(entity_code),
            F.lit("-"),
            F.date_format(F.current_date(), "yyyyMMdd"),
            F.lit("-"),
            F.monotonically_increasing_id()
        )
    )
    for c in data_with_row_number.columns:
        data_with_row_number = data_with_row_number.withColumnRenamed(c, f'data__{c}')
        
    # Reshape data: Convert all column values into a struct (name, value)
    melted_df = (
        data_with_row_number
        .withColumn(
            "col_struct",
            F.explode(
                F.array(
                    *[
                        F.struct(F.lit(col).alias("name"), serialize_udf(F.col(col)).alias("value"))
                        for col in data_with_row_number.columns if col != "data__unique_row_id"
                    ]
                )
            )
        )
        .select("*","data__unique_row_id", "col_struct.*")  # Extract struct fields into separate columns
    )
        
    
    # Join with metadata_df instead of using crossJoin
    long_df = melted_df.alias("data").join(
        joined_meta_data.alias("metadata"),
        F.lower(F.trim(F.col("metadata.name"))) == F.lower(F.trim(F.expr("replace(data.name, 'data__', '')"))),
        "inner"
    ).drop("metadata.name")  # Drop redundant column if needed

    primary_key_columns = None
    if primary_keys:
        primary_key_columns = [f"data__{col.replace('.', '')}" for col in primary_keys]
    if date:
        long_df = long_df.withColumn("date", F.to_date(F.col(f"data__{date}")))
        
    if primary_key_columns:
        long_df = long_df.withColumn(
            'entity_id',
            F.concat_ws("-", *[F.col(col) for col in primary_key_columns])
        )
    else:                    # no PKs -> unique_row_id + optional date
        parts = [F.col("data__unique_row_id")]
        if date:
            parts.append(F.col("date"))
        long_df = long_df.withColumn("entity_id", F.concat_ws("-", *parts))
    
    source_id = None
    if source_name:
        source_df = load_table(AI_DATABASE, f'{DB_AI_SCHEMA}', 'source')
        
        source_id = source_df.filter(F.col("name") == source_name).select("id").rdd.flatMap(lambda x: x).collect()[0]
        
    final_df = long_df.select(
        F.col("metadata.id").alias("meta_data_id"),
        F.col("entity_id"),
        F.col("value"),
        (F.col("date").cast("date") if date is not None else F.lit(None).cast("date")).alias("date"),
        (F.lit(source_id) if source_id is not None else F.lit(None)).alias("source_id"),
    )

    final_df.coalesce(10).write \
                        .option("header", True) \
                        .mode("overwrite") \
                        .option("sep","|") \
                        .csv(f"/tmp/output/{entity_name}")
    return final_df

def move_to_postgres(db_name, db_schema, name):
    long_files_directory = f"/tmp/output/{name}/"
    archive_files_directory = f"/tmp/output/archive/{name}/"
    files = os.listdir(long_files_directory)
    csv_files = []
    args_list = []
    for file in files:
        if file.endswith(".csv"):
            file_path = os.path.join(long_files_directory, file)       
            
            csv_files.append(file_path)
            args_list.append((file_path, archive_files_directory,  db_name, db_schema))
    
    if args_list:
        with Pool(processes=40) as pool:  # Adjust for available CPU cores
            pool.map(copy_chunk_to_postgres, args_list)