from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from utils.helpers import  long_to_wide
from utils.db_utils import load_query, load_table, load_transformation

from pyspark.sql import functions as F
from pyspark.sql.window import Window

def options_delta_marker(
    combined_df: DataFrame,
    target_column,
    markers,
    delta_cutoff
) -> DataFrame:
    # Define target delta values for each marker (in priority order)
    target_deltas = {m: float(m.replace("DELTA", "")) / 100 for m in markers}
    
    # --- 1) Add DCE (for Calls: delta, for Puts: 1-delta), only when delta < 0.5 ---
    df = (
        combined_df
        .withColumn(
            "DCE",
            F.when(
                F.col("delta") < F.lit(delta_cutoff),
                F.when(F.col("put_call") == F.lit("C"), F.col("delta"))
                 .when(F.col("put_call") == F.lit("P"), F.lit(1.0) - F.col("delta"))
                 .otherwise(F.lit(None))
            ).otherwise(F.lit(None))
        )
        .withColumn("delta_marker", F.lit(None))
    )
    
    # Window per symbol group
    window_spec = Window.partitionBy("underlying_product_code", "date", "contract_year", "contract_month")
    
    # --- 2) Assign delta_marker based on closest DCE to each target delta ---
    for marker, target_delta in target_deltas.items():
        diff_column = F.abs(F.col("DCE") - F.lit(target_delta))
    
        # IMPORTANT: push DCE=NULL rows to the end so they don't get row_number=1
        df = df.withColumn(
            f"delta_marker_temp_{marker}",
            F.when(
                F.row_number().over(
                    window_spec.orderBy(
                        F.col("DCE").isNull().cast("int"),  # 0 first (non-null), 1 last (null)
                        diff_column
                    )
                ) == 1,
                F.lit(marker)
            ).otherwise(F.lit(None))
        )
    
    # Pick first non-null marker by priority
    df = df.withColumn(
        "delta_marker",
        F.coalesce(*[F.col(f"delta_marker_temp_{m}") for m in target_deltas.keys()])
    )
    
    # Drop temp columns
    df = df.drop(*[f"delta_marker_temp_{m}" for m in target_deltas.keys()])
    
    # --- 3) Map marker -> target delta (same as before), then compute gap using DCE ---
    marker_to_delta_expr = F.lit(None)
    for marker, target_delta in target_deltas.items():
        marker_to_delta_expr = F.when(F.col("delta_marker") == F.lit(marker), F.lit(target_delta)).otherwise(marker_to_delta_expr)
    
    df = df.withColumn(
        "delta_gap",
        F.when(
            F.col("DCE").isNull() | F.col("delta_marker").isNull(),
            F.lit(None)
        ).otherwise(
            F.format_number(F.col("DCE") - marker_to_delta_expr, 6)
        )
    )
    
    result = (
        df
        .select(
            F.col("entity_id"),
            F.col("date"),
            F.col(target_column).alias("value"),
            F.col("source_id"),
        )
    )
    return result