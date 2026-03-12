from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from utils.helpers import  long_to_wide
from utils.db_utils import load_query, load_table, load_transformation

from config.runtime_config import (
    AI_DATABASE,
    DB_AI_SCHEMA,
)


def highest_open_interest(
    combined_df: DataFrame,   # left side: entity_id, date, observation_date, source_id, ...
    target_column: str,       # which column from the join to expose as `value` (e.g. "maturity_HOI")
) -> DataFrame:
    """
    For each observation_date in combined_df, compute the highest open-interest maturity (HOI)
    using IBHG data, then return a DF shaped like a 'new column' transformation:
        (entity_id, date, value, source_id)
    where `value` = combined_df[target_column] after the join.

    Business rule:
    - For each observation_date:
        * Take all contracts where expiry_date > observation_date
        * Sort by expiry_date, keep the first 2 expiries
        * From those 2, pick the one with the highest open interest.
    """
    allowed_months = [3, 5, 7, 9, 12]
    combined_df.toPandas().to_csv("test.csv")
    
    # -------------------------------------------------------------------------
    # 1) Load IBHG data_item rows (long format) from the AI DB
    # -------------------------------------------------------------------------
    oi_query = f"""
        SELECT *
        FROM {DB_AI_SCHEMA}.data_item di
        WHERE meta_data_id IN (
            SELECT id
            FROM {DB_AI_SCHEMA}.meta_data md
            WHERE entity_meta_data_id IN (
                SELECT id
                FROM {DB_AI_SCHEMA}.entity_meta_data
                WHERE code = 'IBHG'
            )
        )
    """
    
    meta_data_query= f"""
    SELECT * 
    FROM {DB_AI_SCHEMA}.meta_data md 
    WHERE entity_meta_data_id IN (
            SELECT id 
            FROM {DB_AI_SCHEMA}.entity_meta_data 
            WHERE code = 'IBHG')
    """

    oi_df_long = load_transformation(oi_query, AI_DATABASE)
    meta_data_df = load_transformation(meta_data_query, AI_DATABASE)

    # Convert long -> wide using your existing helper
    oi_df = long_to_wide(oi_df_long, meta_data_df)

    # -------------------------------------------------------------------------
    # 2) Keep only the contract of interest (obs_id = 7697) and needed columns
    # -------------------------------------------------------------------------
    oi_df = (
        oi_df
        .filter(F.col("observation_id") == 7697)
        .filter(F.month("expiry_date").isin(allowed_months))
        .select(
            "expiry_date",
            "expiry_period",
            "observation_date",
            "observation_id",
            "price_value",
        )
    )

    # -------------------------------------------------------------------------
    # 3) Parse price_value ("50.6K", "105K", "760") -> numeric oi_value
    # -------------------------------------------------------------------------
    num_part = F.regexp_extract("price_value", r"([\d\.]+)", 1).cast("double")

    oi_with_num = (
        oi_df
        .withColumn(
            "oi_value",
            F.when(F.lower(F.col("price_value")).endswith("k"), num_part * 1000)
             .otherwise(num_part)
        )
    )

    # -------------------------------------------------------------------------
    # 4) Keep only expiries strictly after the observation date
    #    (contract is considered expired on its expiry_date)
    # -------------------------------------------------------------------------
    oi_future = oi_with_num.filter(F.col("expiry_date") > F.col("observation_date"))

    # -------------------------------------------------------------------------
    # 5) For each observation_date, keep the first 5 expiries after it
    # -------------------------------------------------------------------------
    w_next_exp = Window.partitionBy("observation_date").orderBy("expiry_date")

    oi_next5 = (
        oi_future
        .withColumn("rn_expiry", F.row_number().over(w_next_exp))
        .filter(F.col("rn_expiry") <= 5)
    )

    # -------------------------------------------------------------------------
    # 6) Among those 5, pick the contract with highest oi_value
    # -------------------------------------------------------------------------
    w_best_oi = Window.partitionBy("observation_date").orderBy(F.col("oi_value").desc())

    oi_best = (
        oi_next5
        .withColumn("rn_oi", F.row_number().over(w_best_oi))
        .filter(F.col("rn_oi") == 1)
        .select(
            "observation_date",
            F.col("expiry_period").alias("maturity_HOI"),  # period to use as maturity
            F.col("oi_value").alias("highest_open_interest"),         # numeric OI for debugging/analysis
            "expiry_date",
        )
    )

    # -------------------------------------------------------------------------
    # 7) Join back to left DF on observation_date and emit 'new column' shape
    # -------------------------------------------------------------------------
    joined = (
        combined_df
        .join(oi_best, on="observation_date", how="left")
    )
    
    joined = joined.withColumn(
        "maturity_HOI",
        F.when(
            (F.col("observation_date") <= F.lit("2025-11-21").cast("date")) &
            F.col("maturity_HOI").isNull(),
            F.lit("2025-12")
        ).otherwise(F.col("maturity_HOI"))
    )

    # 8) Forward-fill highest_open_interest over observation_date:
    #     if OI is NULL for a given obs_date, take the first previous non-NULL.
    # -------------------------------------------------------------------------
    w_fill_oi = (
        Window
        .orderBy("observation_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    
    joined = (
        joined
        .withColumn(
            "highest_open_interest",
            F.last("highest_open_interest", ignorenulls=True).over(w_fill_oi)
        )
        .withColumn(
            "maturity_HOI",
            F.last("maturity_HOI", ignorenulls=True).over(w_fill_oi)
        )
    )
    # Expose whatever you want as `value` (e.g. maturity_HOI)
    result = (
        joined
        .select(
            F.col("entity_id"),
            F.col("date"),
            F.col(target_column).alias("value"),
            F.col("source_id"),
        )
    )

    return result
