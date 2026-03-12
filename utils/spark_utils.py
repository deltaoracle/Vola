from pyspark.sql import SparkSession
from config.runtime_config import BLOB_ACCOUNT_NAME, BLOB_ACCOUNT_KEY
from typing import Optional
from threading import Lock
from pyspark import TaskContext
import gc

__spark_lock = Lock()
__spark_global: Optional[SparkSession] = None


def create_spark_session():
    spark = SparkSession.builder \
        .appName("price_coe_ipv") \
        .config("spark.jars", "/opt/spark/jars/postgresql-42.5.4.jar") \
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.3.1,com.microsoft.azure:azure-storage:8.6.6") \
        .config("spark.executor.memory", "8g") \
        .config("spark.driver.memory", "8g") \
        .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN") \
        .config("spark.hadoop.fs.azure", "org.apache.hadoop.fs.azure.NativeAzureFileSystem") \
        .config(f"spark.hadoop.fs.azure.account.key.{BLOB_ACCOUNT_NAME}.blob.core.windows.net", BLOB_ACCOUNT_KEY) \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")
    
    return spark

def set_spark(s: SparkSession) -> None:
    """Set the shared SparkSession (call this once from main)."""
    global __spark_global
    with __spark_lock:
        __spark_global = s

def SPARK() -> SparkSession:
    # 🚫 Executors must never call this
    if TaskContext.get() is not None:
        raise RuntimeError("SPARK() called on executor; only allowed on driver.")
    global __spark_global
    if __spark_global is not None:
        return __spark_global
    with __spark_lock:
        if __spark_global is not None:
            return __spark_global
        active = SparkSession.getActiveSession()
        __spark_global = active if active is not None else create_spark_session()
        return __spark_global
        
def clear_spark() -> None:
    """Unbind global SparkSession & clear active/default refs."""
    global __spark_global
    with __spark_lock:
        __spark_global = None
    try:
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
    except Exception:
        pass
    gc.collect()  # nudge Python GC
        
class _SparkProxy:
    def __getattr__(self, name):
        return getattr(SPARK(), name)  # resolves on first use (driver only)
spark = _SparkProxy()
