from utils.helpers import refresh_all_materialized_views
from utils.spark_utils import spark, clear_spark, set_spark, create_spark_session
from scripts.move_files_to_processed import run_for_all_inbound_paths, run_for_inbound_path
from config.runtime_config import (
    PRISM_JSON_BLOB_NAME, 
    RAI_JSON_BLOB_NAME,
    AI_DATABASE, 
    DB_AI_SCHEMA, 
    INGESTION_DATABASE, 
    DB_INGESTION_SCHEMA, 
    CONTAINER_NAME,
    LOG_FILE,
    LOG_BLOB_NAME,
    COOKBOOK_BLOB_PATH,
    COOKBOOK_SETTINGS_PATH,
    VOL_JSON_BLOB_NAME,
    VOL_INBOUND_PATH,
    BLOB_CONNECTION_STRING,
)
from etl.main import main_run
from config.logging_config import setup_logging
from scripts.clean_ipv_previous_run import clean_ipv_run
from scripts.clean_vol_previous_run import clean_vol_run
from etl.data_ingestion import run_ingestion_from_blob
import logging, os, time, subprocess, sys
import json
import sys
import argparse
import logging
import os

setup_logging()

from azure.storage.blob import BlobServiceClient

def _get_blob_service_client():
    conn_str = os.environ.get("BLOB_CONNECTION_STRING", BLOB_CONNECTION_STRING)
    if not conn_str:
        raise ValueError("BLOB_CONNECTION_STRING is not set for this pipeline run.")
    return BlobServiceClient.from_connection_string(conn_str)

def get_parameters(pipeline_name: str):
    try:
        bsc = _get_blob_service_client()
        blob_client = bsc.get_blob_client(container=CONTAINER_NAME, blob=COOKBOOK_SETTINGS_PATH)
        mapping = json.loads(blob_client.download_blob().readall().decode("utf-8"))
    except Exception as ex:
        logging.warning("Could not load cookbook settings from blob (%s). Falling back to defaults.", ex)
        mapping = None

    if mapping:
        PARAMS = []

        for source in mapping:
            # Filter by pipeline name if provided
            if pipeline_name and source.get("name") != pipeline_name:
                continue

            excel_path = source["cookbook_blob_path"]

            for s in source.get("sheets", []):
                PARAMS.append(
                    (
                        excel_path,
                        s["name"],
                        s.get("delta_load", False)
                    )
                )
    else:
        if pipeline_name == "IPV":
            PARAMS = [
                (COOKBOOK_BLOB_PATH, "MoveToAI", False),
                (COOKBOOK_BLOB_PATH, "IPV21", False),
                (COOKBOOK_BLOB_PATH, "IPV22-1", False),
                (COOKBOOK_BLOB_PATH, "IPV22", True),
                (COOKBOOK_BLOB_PATH, "IPV23-1", True),
                (COOKBOOK_BLOB_PATH, "IPV23", True),
                (COOKBOOK_BLOB_PATH, "IPV24", True),
                (COOKBOOK_BLOB_PATH, "IPV25", True),
            ]
        elif pipeline_name == "COMEX_VOL":
            PARAMS = [
                (COOKBOOK_BLOB_PATH, "MoveToAI", False)
            ]
        else:
            PARAMS = [
                (COOKBOOK_BLOB_PATH, "MoveToAI", False)
            ]

    return PARAMS


def upload_log_to_blob():
    """Uploads the log file to Azure Blob Storage."""
    blob_service_client = _get_blob_service_client()
    blob_client = blob_service_client.get_blob_client(container=CONTAINER_NAME, blob=LOG_BLOB_NAME)
    try:
        with open(LOG_FILE, "rb") as data:
            blob_client.upload_blob(data, overwrite=True)
        logging.info("Log file successfully uploaded to Azure Blob Storage.")
    except Exception as e:
        logging.error(f"Failed to upload log to Azure: {str(e)}", exc_info=True)

def run_ipv_ingestion():
    clean_ipv_run()
    logging.info(f"FINISHED CLEAN PREVIOUS RUN!")

    logging.info(f"START PRISM INGESTION!")
    run_ingestion_from_blob(blob_name=PRISM_JSON_BLOB_NAME,source_name="IPV")
    logging.info(f"FINISHED PRISM INGESTION!")
    
    logging.info(f"START RAI INGESTION!")
    run_ingestion_from_blob(blob_name=RAI_JSON_BLOB_NAME)
    logging.info(f"FINISHED RAI INGESTION!")

    logging.info(f"REFRESHING MATERIALIZED VIEWS IN INGESTION_LAYER!")
    refresh_all_materialized_views(INGESTION_DATABASE,DB_INGESTION_SCHEMA)
    logging.info(f"FINISHED REFRESHING MATERIALIZED VIEWS IN INGESTION_LAYER!")

    run_for_all_inbound_paths()
    logging.info(f"FINISHED MOVING FILES TO PROCESSED FOLDERS!")

def run_all(pipeline_name: str):
    
    logging.info(f"STARTING PIPELINE!")
    spark = create_spark_session()
    set_spark(spark)

    if pipeline_name == "IPV":
        try:
            run_ipv_ingestion()
        except Exception as e:
            logging.error(f"[ERROR] Failed for COMEX_VOL: {e}", exc_info=True)
            logging.error(f"PIPELINE ABORTED!")
            clear_spark()
            return None
    elif pipeline_name == "COMEX_VOL":
        try:
            clean_vol_run()
            logging.info(f"FINISHED CLEAN PREVIOUS RUN!")
            logging.info(f"START VOL INGESTION!")
            run_ingestion_from_blob(blob_name=VOL_JSON_BLOB_NAME, source_name="VOL")
            logging.info(f"FINISHED VOL INGESTION!")
            run_for_inbound_path(VOL_INBOUND_PATH)
            logging.info(f"FINISHED MOVING FILES TO PROCESSED FOLDERS!")
        except Exception as e:
            logging.error(f"[ERROR] Failed for COMEX_VOL: {e}", exc_info=True)
            logging.error(f"PIPELINE ABORTED!")
            clear_spark()
            return None

    PARAMS = get_parameters(pipeline_name=pipeline_name)

    for excel_path, sheet_name, delta_load in PARAMS:
        logging.info(f"RUN: {excel_path} :: {sheet_name}")
        print(f"RUN: {excel_path} :: {sheet_name}", flush=True)
        try:
            main_run(excel_path, sheet_name, delta_load)
            logging.info(f"FINISHED RUN: {excel_path} :: {sheet_name}")
        except Exception as e:
            logging.error(f"[ERROR] Failed for ({excel_path}, {sheet_name}): {e}", exc_info=True)
            logging.error(f"PIPELINE ABORTED!")
            clear_spark()
            break
        clear_spark()
        time.sleep(5)
    logging.info(f"REFRESHING MATERIALIZED VIEWS IN AI_LAYER!")
    refresh_all_materialized_views(AI_DATABASE,DB_AI_SCHEMA)
    logging.info(f"FINISHED REFRESHING MATERIALIZED VIEWS IN AI_LAYER!")

    logging.info(f"PIPELINE COMPLETED SUCCESSFULLY!")
    upload_log_to_blob()
    logging.info(f"LOG FILE UPLOADED TO BLOB!")
    clear_spark()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Unified Spark Pipeline Runner")
    parser.add_argument("--job", required=True)

    args = parser.parse_args()
    job = args.job

    logging.info("Starting job: %s", job)
    try:
        run_all(pipeline_name=job)
        logging.info("Job %s completed successfully.", job)

    except Exception as e:
        logging.exception("Job %s failed: %s", job, e)
        sys.exit(1)
