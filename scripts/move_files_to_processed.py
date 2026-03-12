from azure.storage.blob import BlobServiceClient
from pyspark.sql import SparkSession
from datetime import datetime
import os
import pyspark.sql.functions as F
import pandas as pd
import json
from typing import List
from pyspark.sql import SparkSession
from azure.storage.blob import BlobServiceClient
import os
from functools import reduce
from multiprocessing import Pool
from pyspark.sql.functions import *
import os
import time
from azure.identity import ClientSecretCredential
from pyspark import StorageLevel
from azure.keyvault.secrets import SecretClient
from datetime import datetime
from io import BytesIO
import logging
from utils.spark_utils import spark
from pathlib import PurePosixPath
from config.runtime_config import (
    DB_INGESTION_SCHEMA,
    INGESTION_DATABASE,
    MAX_WORKERS,
    CONTAINER_NAME,
    BLOB_NAME,
    PRISM_INBOUND_PATH,
    MDM_INBOUND_PATH,
    RAI_INBOUND_PATH,
    BLOB_CONNECTION_STRING
)

def process_inbound_path(folder_path: str) -> None:
    try:
        """Copy blobs from Inbound -> Processed (with special rename for ManualAdjustments),
        then delete original. Operates within the same container."""

        # Normalize the prefix to ensure it ends with a single slash
        prefix = folder_path.rstrip('/') + '/'                           # enforce 'dir/' style

        # Initialize client(s)
        blob_service_client = BlobServiceClient.from_connection_string(  # build service client
            BLOB_CONNECTION_STRING
        )
        container_client = blob_service_client.get_container_client(     # get container client
            CONTAINER_NAME
        )

        # Gather all blob names under the prefix
        file_list = []                                                   # will hold blob names
        for blob in container_client.list_blobs(name_starts_with=prefix):# list "folder"
            file_list.append(blob.name)                                  # collect full path

        date_str = datetime.now().strftime("%Y-%m-%dT%H-%M-%S") 
        
        # Process each blob
        for source_blob_path in file_list:                               # iterate files
            # --- build destination path: replace the 'Inbound' segment with 'Processed/<date>' ---
            p = PurePosixPath(source_blob_path)                       # treat as posix path
            parts = list(p.parts)                                     # split to segments
            if 'Inbound' in parts:                                    # only if segment exists
                i = parts.index('Inbound')                            # find the segment
                parts[i] = 'Processed'                                # replace with 'Processed'
                parts.insert(i + 1, date_str)                         # insert date folder after
            else:
                # Fallback: if no 'Inbound' segment, prefix under Processed/<date> at same depth
                parts = ['Processed', date_str] + parts
        
            dest_blob_path = str(PurePosixPath(*parts))               # reassemble path

            # If folder path indicates ManualAdjustments, append date before extension
            if 'ManualAdjustments' in folder_path:                       # special-case rename
                name_parts = dest_blob_path.split('.')                   # split on '.'
                if len(name_parts) > 1:                                  # ensure we have an ext
                    codec = name_parts.pop(-1)                           # take extension
                    dest_blob_path = '.'.join(name_parts) + '_' + datetime.now().strftime("%Y-%m-%d") + '.' + codec
                else:
                    # If no extension, just append the date
                    dest_blob_path = dest_blob_path + '_' + datetime.now().strftime("%Y-%m-%d")

            # Build blob clients for source and destination
            source_blob = container_client.get_blob_client(source_blob_path)   # src client
            dest_blob = container_client.get_blob_client(dest_blob_path)       # dst client

            # Start server-side copy (within same container), get copy ID
            dest_blob.start_copy_from_url(source_blob.url)  # fire-and-forget start
            
            copy_properties = dest_blob.get_blob_properties().copy
        
            if copy_properties.status != "success":
                dest_blob.abort_copy(copy_properties.id)
                raise Exception(f"Unable to copy blob %s with status %s" % (source_blob_path, copy_properties.status))

            source_blob.delete_blob()
    except Exception as e:
        logging.error("Error processing inbound path %s: %s", folder_path, str(e))

def run_for_all_inbound_paths() -> None:
    """Run the processing for both PRISM and MDM inbound paths."""
    for inbound in (PRISM_INBOUND_PATH, RAI_INBOUND_PATH):
        process_inbound_path(inbound)

def run_for_inbound_path(INBOUND_PATH) -> None:
    """Run the processing for specific inbound path."""
    process_inbound_path(INBOUND_PATH)
if __name__ == "__main__":
    run_for_all_inbound_paths()
