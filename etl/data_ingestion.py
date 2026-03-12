import os
import json
import logging
import pandas as pd
import concurrent.futures as cf
from io import BytesIO
from multiprocessing import Pool

import pyspark.sql.functions as F
from pyspark.sql.types import StringType
from azure.storage.blob import BlobServiceClient

from config.runtime_config import (
    DB_INGESTION_SCHEMA,
    INGESTION_DATABASE,
    CONTAINER_NAME,
    BLOB_NAME,
    BLOB_CONNECTION_STRING
)
from utils.spark_utils import spark, clear_spark, set_spark, create_spark_session
from utils.db_utils import load_table
from utils.helpers import *
from threading import Lock

# ---- Helpers --------------------------------------------------------------

date_cast_lock = Lock()

def cast_date_columns(spark,sdf):
    string_cols = {f.name for f in sdf.schema.fields if isinstance(f.dataType, StringType)}
    exprs = []

    for c in sdf.columns:
        if c in string_cols:
            exprs.append(
                F.coalesce(
                    F.to_date(F.col(c), "yyyyMMdd"),
                    F.to_date(F.col(c), "yyyy-MM-dd"),
                    F.col(c)
                ).alias(c)
            )
        else:
            exprs.append(F.col(c).alias(c))

    with date_cast_lock:
        spark.conf.set("spark.sql.ansi.enabled", "false")
        result = sdf.select(*exprs)
        result.cache().count()  # force execution while ANSI is disabled
        spark.conf.set("spark.sql.ansi.enabled", "true")
    return result

def process_entity(key, value, json_mapping, entity_meta_data_id_df, meta_data_id_df, source_id_df, source_name):
    """Process each entity, including reading and transformation"""
    long_files_directory = f"/tmp/output/ingestion/"
    os.makedirs(long_files_directory, exist_ok=True)
    folder_names = os.listdir(long_files_directory)

    if 'sources' in value:
        sep = None
        
        # Process each source for this entity
        for source in value['sources']:
            url = source['url']
            type = source['type']
            try:
                if type == 'excel':
                    blob_service_client = BlobServiceClient.from_connection_string(BLOB_CONNECTION_STRING)
                    container_client = blob_service_client.get_container_client(CONTAINER_NAME)
                        
                    blob_list = [blob.name for blob in container_client.list_blobs(name_starts_with=url)]
                    # Filter for all Excel files in the folder
                    excel_files = [blob for blob in blob_list if blob.endswith('.xlsx')]
                    print(excel_files)
                    if not excel_files:
                        raise FileNotFoundError("No Excel files found in the specified folder.")
                        
                    # Initialize an empty DataFrame
                    data = None
                        
                    for excel_file_name in sorted(excel_files):  # Sorting ensures order
                        print(f"Processing file: {excel_file_name}")
                            
                        # Download the Excel file
                        blob_client = blob_service_client.get_blob_client(container=CONTAINER_NAME, blob=excel_file_name)
                        blob_data = blob_client.download_blob().readall()

                        skip_rows = source.get('skip_rows', '0')  # Default skip rows
                        # Read the Excel file into a DataFrame
                        with BytesIO(blob_data) as excel_file:
                            if 'sheet_name' in source:
                                sheet_name = source['sheet_name']
                                print(f"Reading sheet: {sheet_name}")
                                temp_df = pd.read_excel(excel_file, sheet_name=sheet_name,skiprows=skip_rows)
                            else:
                                temp_df = pd.read_excel(excel_file,skiprows=skip_rows)
                                
                        #temp_df = fix_large_integer_floats(temp_df)
                        
                        part_data = pandas_to_spark(spark, temp_df)
                        part_data = cast_date_columns(spark,part_data)
                        # Merge with previous DataFrames
                        if data is None:
                            data = part_data
                        else:
                            data = data.union(part_data)
                elif type == 'csv':
                    url = f"wasbs://{CONTAINER_NAME}@{BLOB_CONNECTION_STRING.split(';')[1].split('=')[1]}.blob.core.windows.net/{url}"
                    print(url)
                    sep = source.get('sep', ';')  # Default separator
                    header = source.get('header', True)  # Default header
                    encoding = source.get('encoding', "UTF-8")  # Default encoding
                    data = spark.read.option("encoding", encoding).csv(url, sep=sep, header=header)
                    data = cast_date_columns(spark,data)
            except Exception as e:
                logging.error(f"{key}: An error occurred: {e}")
                continue
                
            if not data:
                continue
                
            if len(data.head(1)) == 0:
                continue
            data.cache().count()
            # Clean column names
            cleaned_columns = [s.replace('.', '').strip() for s in data.columns]
            data = data.toDF(*cleaned_columns)

            # Processing data
            source_id = get_id_by_name(source_id_df, source_name)
            part_df = convert_to_long_structure(data, json_mapping[key], entity_meta_data_id_df, meta_data_id_df, source_id)
            
            unique_dir = f"/tmp/output/ingestion/{key}"
            os.makedirs(unique_dir, exist_ok=True)
            part_df.repartition(10).write \
                .option("header", True) \
                .mode("overwrite") \
                .option("sep", '|') \
                .csv(unique_dir)
        
def run_ingestion_from_blob(
    blob_name: str = BLOB_NAME,
    source_name:str = 'IPV'
) -> None:
    """
    End-to-end ingestion:
      1) Read ingestion mapping JSON from Azure Blob.
      2) For each entity/source, load files (Excel/CSV) → Spark DF → long structure → write CSVs.
      3) Optionally delete FULL LOAD entities from Postgres.
      4) Copy staged CSVs to Postgres (parallel).
      5) Refresh all materialized views (parallel).

    """
    # ---- Spark + DB tables ----------------------------------------------------
    try:
        
        
        entity_meta_data_id_df = load_table(INGESTION_DATABASE, DB_INGESTION_SCHEMA, "entity_meta_data")
        meta_data_id_df        = load_table(INGESTION_DATABASE, DB_INGESTION_SCHEMA, "meta_data")
        source_id_df           = load_table(INGESTION_DATABASE, DB_INGESTION_SCHEMA, "source")
        
        entity_meta_data_id_df.cache().count()
        meta_data_id_df.cache().count()
        source_id_df.cache().count()
        # ---- Load mapping JSON from Blob -----------------------------------------
        bsc        = BlobServiceClient.from_connection_string(BLOB_CONNECTION_STRING)
        blob_client= bsc.get_blob_client(container=CONTAINER_NAME, blob=blob_name)
        mapping    = json.loads(blob_client.download_blob().readall().decode("utf-8"))
    
        entities   = [(k, v) for k, v in mapping.items()]
    
        # ---- Process entities in parallel (threads) -------------------------------
        logging.info("Staging entity data to CSV...")
        with cf.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futures = [ex.submit(process_entity, k, v, mapping, entity_meta_data_id_df, meta_data_id_df, source_id_df, source_name) for k, v in entities]
            for f in cf.as_completed(futures):
                f.result()
        
        logging.info("Staged CSVs created.")
    
        # ---- Copy staged CSVs to Postgres (process pool; no Spark objects) -------
        staging_root  = "/tmp/output/ingestion"
        archive_root  = "/tmp/output/archive/ingestion"
        os.makedirs(staging_root, exist_ok=True)
        os.makedirs(archive_root, exist_ok=True)
    
        args_list = []
        for entry in os.listdir(staging_root):
            entry_path = os.path.join(staging_root, entry)
            if not os.path.isdir(entry_path) or entry.startswith(".") or entry.startswith("_"):
                continue
            for root, dirs, files in os.walk(entry_path):
                # exclude hidden/underscore subdirs
                dirs[:] = [d for d in dirs if not d.startswith(".") and not d.startswith("_")]
                for fn in files:
                    if not fn.endswith(".csv"):
                        continue
                    file_path     = os.path.join(root, fn)
                    relative_path = os.path.relpath(root, staging_root)
                    archive_path  = os.path.join(archive_root, relative_path, fn)
                    args_list.append(
                        (file_path, archive_path, INGESTION_DATABASE, DB_INGESTION_SCHEMA)
                    )
    
        if args_list:
            with Pool(processes=MAX_WORKERS) as pool:
                pool.map(copy_chunk_to_postgres, args_list)
    
        # ---- Refresh all materialized views --------------------------------------
        #refresh_all_materialized_views(INGESTION_DATABASE, DB_INGESTION_SCHEMA)
    
        logging.info("Ingestion completed.")
    except Exception as e:
        logging.error(f"An error occurred during ingestion: {e}")
    finally:
        clear_spark()
if __name__ == "__main__":
    run_ingestion_from_blob()
