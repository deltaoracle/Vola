import json
import logging
import os
import re
import shutil
import time
from datetime import datetime, timedelta
from io import BytesIO
from typing import Optional, Tuple
from utils.spark_utils import spark

import pandas as pd  # noqa: F401  # (import kept if used elsewhere in your env)
import pyspark.sql.functions as F  # noqa: F401
from azure.identity import ClientSecretCredential  # noqa: F401
from azure.keyvault.secrets import SecretClient  # noqa: F401
from azure.storage.blob import BlobServiceClient
from pyspark.sql import SparkSession  # noqa: F401
from pyspark import StorageLevel  # noqa: F401
from utils.helpers import *
from utils.db_utils import load_query, load_table, load_transformation
from utils.spark_utils import spark, clear_spark, set_spark, create_spark_session

from config.runtime_config import (
    AI_DATABASE,
    DB_AI_SCHEMA,
    DB_INGESTION_SCHEMA,
    INGESTION_DATABASE,
    CONTAINER_NAME,
    IXM_SOURCE,
    IXM_MD_SOURCE,
    PRISM_JSON_BLOB_NAME,
    IPV_INGESTION_SOURCE,
    RAI_SOURCE,
    BLOB_CONNECTION_STRING
)
# Assumed available from your environment:
# - blob_connection_string, container_name
# - db_username, db_password, db_host, ai_database, ingestion_database
# - AI_DB_SCHEMA
# - connect_to_db(db_username, db_password, db_host, database) -> (conn, cursor)
# - load_table(spark, db_username, db_password, db_host, database, table_name)
# - get_id_by_name(df, name)
# - spark (SparkSession)


def list_and_insert_dates(container_client, url: str) -> Tuple[Optional[str], Optional[str]]:
    """
    Pull start/end dates from the first blob path that matches the given prefix.
    If only one date is present, use today's date as end_date.
    If no file exists, set both to tomorrow's date (BIReports missing case).
    """
    try:
        filenames = [b.name for b in container_client.list_blobs(name_starts_with=url)]
        file_name = filenames[0] if filenames else None
    except Exception:
        file_name = None
    ad_hoc = False
    if file_name:
        matches = re.findall(r"\d{4}-\d{2}-\d{2}", file_name)
        if len(matches) == 2:
            start_date, end_date = matches
            ad_hoc = True
        elif len(matches) == 1:
            start_date = matches[0]
            end_date = datetime.today().strftime("%Y-%m-%d")
        else:
            start_date = end_date = None
            
    logging.info("Date pulled from filename")
    logging.info("Start date: %s, End date: %s", start_date, end_date)
    return start_date, end_date, ad_hoc


def upsert_date_window(start_date: str, end_date: str) -> None:
    """Create (if needed) and truncate/insert date window into AI schema."""
    conn, cursor = connect_to_db(AI_DATABASE)
    try:
        create_sql = f"""
        CREATE TABLE IF NOT EXISTS {DB_AI_SCHEMA}.date_updates (
            start_date DATE,
            end_date   DATE,
            type       VARCHAR
        );
        DELETE FROM {DB_AI_SCHEMA}.date_updates WHERE type='IPV';
        """
        cursor.execute(create_sql)
        conn.commit()

        insert_sql = f"""
        INSERT INTO {DB_AI_SCHEMA}.date_updates (start_date, end_date, type)
        VALUES (%s, %s, 'IPV')
        """
        cursor.execute(insert_sql, (start_date, end_date))
        conn.commit()
    except Exception as e:
        logging.error("Error during date window upsert: %s", str(e))
    finally:
        cursor.close()
        conn.close()

def clean_ipv_run() -> None:
    try:
        # --- Load JSON mapping from Blob ---
        logging.info("Connecting to BLOB storage")
        blob_service_client = BlobServiceClient.from_connection_string(BLOB_CONNECTION_STRING)
        blob_client = blob_service_client.get_blob_client(container=CONTAINER_NAME, blob=PRISM_JSON_BLOB_NAME)
        blob_bytes = blob_client.download_blob().readall()
        json_mapping = json.loads(blob_bytes.decode("utf-8"))
        if "dbo_Prices" in json_mapping:
            selected_key = "dbo_Prices"
            selected_value = json_mapping[selected_key]
        else:
            raise KeyError('Key "dbo_Prices" not found in the JSON mapping')

        #first_key, first_value = next(iter(json_mapping.items()))
        url = selected_value["sources"][0]["url"]
        container_client = blob_service_client.get_container_client(CONTAINER_NAME)

        # --- Resolve date window ---
        start_date, end_date, ad_hoc_run = list_and_insert_dates(container_client, url)

        # Store date window in AI schema
        if start_date and end_date:
            upsert_date_window(start_date, end_date)

        # --- Resolve source IDs (AI layer) ---
        source_df_ai = load_table(AI_DATABASE, DB_AI_SCHEMA, "source")
        ixm_source_id = get_id_by_name(source_df_ai, IXM_SOURCE)
        ixm_md_source_id = get_id_by_name(source_df_ai, IXM_MD_SOURCE)
        rai_source_id = get_id_by_name(source_df_ai, RAI_SOURCE)
    except Exception as e:
        logging.error("Error during setup: %s", str(e))
        return
    # --- Delete from AI layer ---
    try:
        conn, cursor = connect_to_db(AI_DATABASE)
        window_clause = (
            f" OR (source_id IN ({ixm_source_id}, {rai_source_id}) AND date >= '{start_date}' AND date <= '{end_date}')"
            if ad_hoc_run
            else ""
        )

        delete_sql = f"""
        SET work_mem = '4096MB';
        SET max_parallel_workers_per_gather = 10;
        
        DELETE FROM {DB_AI_SCHEMA}.data_item
        WHERE
          (
            source_id IN ({ixm_md_source_id})
            {window_clause}        -- e.g. "AND date >= '2025-06-01'"
          )
        """
        # In case there is no delta loading for last two steps
        '''
            OR meta_data_id IN (
            SELECT md.id
            FROM {DB_AI_SCHEMA}.meta_data md
            JOIN {DB_AI_SCHEMA}.entity_meta_data emd
              ON emd.id = md.entity_meta_data_id
            WHERE emd.code IN ('IPAR','IPRE')
          );
        '''
        cursor.execute(delete_sql)
        conn.commit()
        logging.info("Data cleared from AI Layer")
    except Exception as e:
        logging.error("Error during AI layer cleanup: %s", str(e))
    finally:
        cursor.close()
        conn.close()


    # --- Delete from Ingestion layer ---
    # --- Resolve source IDs (AI layer) ---
    try:
        source_df_ing = load_table(INGESTION_DATABASE, DB_INGESTION_SCHEMA, "source")
        ipv_source_id = get_id_by_name(source_df_ing, IPV_INGESTION_SOURCE)
        conn, cursor = connect_to_db(INGESTION_DATABASE)
        delete_sql = f"""
        DELETE FROM {DB_INGESTION_SCHEMA}.data_item
        WHERE source_id IN 
        ({ipv_source_id});
        """
        cursor.execute(delete_sql)
        conn.commit()
        logging.info("Data cleared from Ingestion Layer")
    except Exception as e:
        logging.error("Error during Ingestion layer cleanup: %s", str(e))
    finally:
        cursor.close()
        conn.close()
    # --- Clean temp path ---
    try:
        dir_path = "/tmp/output/"
        if os.path.exists(dir_path):
            shutil.rmtree(dir_path)

        # --- Clean checkpoints path ---
        dir_path = "/tmp/checkpoints/"
        if os.path.exists(dir_path):
            shutil.rmtree(dir_path)
    except Exception as e:
        logging.error("Error during temp/checkpoint cleanup: %s", str(e))
    # --- Stop Spark if available ---
    try:
        clear_spark()
    except Exception:
        logging.warning("No active Spark session to clear.")
        pass


if __name__ == "__main__":
    clean_ipv_run()
