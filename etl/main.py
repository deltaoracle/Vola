from io import BytesIO
from utils.spark_utils import spark
from utils.db_utils import load_table
from etl.processing import process_entity
from config.runtime_config import (
    INGESTION_DATABASE,
    DB_INGESTION_SCHEMA,
    CONTAINER_NAME,
    BLOB_CONNECTION_STRING
)
from multiprocessing import Pool
import logging, os, pandas as pd
import concurrent.futures
from pyspark.sql import functions as F
import argparse
from utils.helpers import *
import concurrent.futures as cf
from functools import partial
from config.logging_config import setup_logging
from azure.storage.blob import BlobServiceClient



def main_run(excel_path: str, sheet_name: str, delta_load = False) -> None:
    
    #setup_logging()
    """Run full pipeline for given Excel cookbook path and sheet name."""
    #try:
    # Read cookbook (pandas → Spark)
    blob_service_client = BlobServiceClient.from_connection_string(BLOB_CONNECTION_STRING)
    blob_client = blob_service_client.get_blob_client(container=CONTAINER_NAME, blob=excel_path)
    
    blob_data = blob_client.download_blob().readall()  # Read all content of the blob
    
    with BytesIO(blob_data) as excel_file:
        transformation_df = pd.read_excel(excel_file, sheet_name=sheet_name, skiprows=1)
        transformation_df=spark.createDataFrame(transformation_df) 

    # Distinct entity names
    entity_codes = [r["Entity code"] for r in transformation_df.select("Entity code").distinct().collect()]

    # Load reference tables (Spark)
    new_meta_data_df         = load_table(AI_DATABASE,        DB_AI_SCHEMA,        "meta_data")
    new_entity_df            = load_table(AI_DATABASE,        DB_AI_SCHEMA,        "entity_meta_data")
    old_meta_data_df         = load_table(INGESTION_DATABASE, DB_INGESTION_SCHEMA, "meta_data")
    old_entity_meta_data_df  = load_table(INGESTION_DATABASE, DB_INGESTION_SCHEMA, "entity_meta_data")

    # Warm caches
    new_meta_data_df.cache().count()
    new_entity_df.cache().count()
    old_meta_data_df.cache().count()
    old_entity_meta_data_df.cache().count()

    spark.sparkContext.setCheckpointDir("/tmp/checkpoints")

    logging.info("Start entities transformation")
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(process_entity, transformation_df,name, new_entity_df, new_meta_data_df, old_entity_meta_data_df, old_meta_data_df, delta_load) for name in entity_codes]
            
        # Wait for all tasks to finish
        for future in concurrent.futures.as_completed(futures):
            future.result()  # Handle any exceptions here if needed
            
    logging.info("All entities are transformed")

    # Prepare CSV -> Postgres copy tasks
    long_dir    = "/tmp/output/transformation/"
    archive_dir = "/tmp/output/archive/transformation/"
    args_list   = []

    for entry in os.listdir(long_dir):
        full_entry = os.path.join(long_dir, entry)
        if entry.startswith(".") or entry.startswith("_") or not os.path.isdir(full_entry):
            continue
        for root, dirs, files in os.walk(full_entry):
            dirs[:] = [d for d in dirs if not d.startswith(".") and not d.startswith("_")]
            for f in files:
                if f.endswith(".csv"):
                    file_path     = os.path.join(root, f)
                    relative_path = os.path.relpath(root, long_dir)
                    archive_path  = os.path.join(archive_dir, relative_path, f)
                    args_list.append((file_path, archive_path, AI_DATABASE, DB_AI_SCHEMA))

    if args_list:
        with Pool(processes=MAX_WORKERS) as pool:
            pool.map(copy_chunk_to_postgres, args_list)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--excel_path", required=True)
    ap.add_argument("--sheet_name", required=True)
    args = ap.parse_args()
    main_run(args.excel_path, args.sheet_name)
