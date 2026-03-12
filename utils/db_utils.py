import time
import logging
from config.runtime_config import DB_USERNAME, DB_PASSWORD, DB_HOST, DB_PORT
from utils.spark_utils import spark

def load_transformation(query: str, db_name: str, retries=10, delay=5):
    attempt = 0
    while attempt < retries:
        try:
            postgres_url = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{db_name}?options=-c%20enable_nestloop%3Doff"
            spark_df = spark.read \
                .format("jdbc") \
                .option("url", postgres_url) \
                .option("dbtable", f"({query}) AS query_alias") \
                .option("user", DB_USERNAME) \
                .option("password", DB_PASSWORD) \
                .option("driver", "org.postgresql.Driver") \
                .load()
            return spark_df
        except Exception as e:
            attempt += 1
            logging.warning(f"Attempt {attempt} failed: {e}")
            if attempt < retries:
                time.sleep(delay)
            else:
                raise e

def load_query(query: str, db_name: str, retries=10, delay=5):
    attempt = 0
    while attempt < retries:
        try:
            postgres_url = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{db_name}?options=-c%20enable_nestloop%3Doff"
            spark_df = spark.read \
                .format("jdbc") \
                .option("url", postgres_url) \
                .option("dbtable", f"({query}) AS query_alias") \
                .option("user", DB_USERNAME) \
                .option("password", DB_PASSWORD) \
                .option("driver", "org.postgresql.Driver") \
                .option("batchsize", "100000") \
                .option("fetchsize", "100000") \
                .option("upperBound", "10000") \
                .option("lowerBound", "0") \
                .option("numPartitions", "16") \
                .option("partitionColumn", "old_meta_data_id") \
                .load()
            return spark_df
        except Exception as e:
            attempt += 1
            logging.warning(f"Attempt {attempt} failed: {e}")
            if attempt < retries:
                time.sleep(delay)
            else:
                raise e

def load_table(db_name: str, db_schema: str, table_name: str, retries=10, delay=5):
    postgres_url = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{db_name}"
    attempt = 0
    while attempt < retries:
        try:
            df = spark.read \
                .format("jdbc") \
                .option("url", postgres_url) \
                .option("dbtable", f"{db_schema}.{table_name}") \
                .option("user", DB_USERNAME) \
                .option("password", DB_PASSWORD) \
                .option("driver", "org.postgresql.Driver") \
                .load()
            return df
        except Exception as e:
            attempt += 1
            logging.warning(f"Attempt {attempt} failed: {e}")
            if attempt < retries:
                time.sleep(delay)
            else:
                raise e