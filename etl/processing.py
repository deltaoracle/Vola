from __future__ import annotations

import logging
import os
from pyspark.sql.window import Window

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F, Window as W
from pyspark.sql.functions import *  # you use col, lit, array, etc.
from pyspark.sql.types import *
import concurrent.futures

from utils.helpers import *
from config.runtime_config import (
    AI_DATABASE,
    DB_AI_SCHEMA,
    DB_INGESTION_SCHEMA,
    INGESTION_DATABASE,
    MAX_WORKERS
)
from utils.db_utils import load_query, load_table, load_transformation
from utils.helpers import (
    get_id_by_code,
    get_id_by_name,
    get_meta_data_id,
    serialize_udf,
)
from utils.spark_utils import spark
from etl.transformations import (
    TransformationContext,
    apply_transformation,
    compute_new_columns,
    compute_custom_function
)
from etl.joins import process_join_transformations
from utils.query_builder import build_unified_query

transformation_df = None


# --------------------------------------------------------------------------- #
#                             SQL building helpers                            #
# --------------------------------------------------------------------------- #



# --------------------------------------------------------------------------- #
#                     Computed & Direct transformation steps                  #
# --------------------------------------------------------------------------- #
def process_computed_transformations(
    transformation_df: DataFrame,
    context: TransformationContext,
    entity_target_id: int,
) -> DataFrame:
    """Unpivot computed columns and map to target meta_data_id."""
    if not context.transformation_columns:
        return spark.createDataFrame(
            [],
            StructType(
                [
                    StructField("meta_data_id", IntegerType(), True),
                    StructField("entity_id", StringType(), True),
                    StructField("value", StringType(), True),
                    StructField("date", StringType(), True),
                    StructField("source_id", IntegerType(), True),
                ]
            ),
        )

    unpivoted_df = (
        transformation_df.select(
            col("entity_id"),
            col("date"),
            col("source_id"),
            explode(
                array(
                    *[
                        struct(lit(c).alias("column_name"), col(c).alias("value"))
                        for c in context.transformation_columns
                    ]
                )
            ).alias("exploded"),
        )
        .select(
            col("entity_id"),
            col("date"),
            col("source_id"),
            col("exploded.value").alias("value"),
            col("exploded.column_name").alias("column_name"),
        )
    )

    result_df = (
        unpivoted_df.join(
            context.new_meta_data_df,
            col("column_name") == context.new_meta_data_df["code"],
            "inner",
        )
        .filter(context.new_meta_data_df["entity_meta_data_id"] == entity_target_id)
        .select(
            col("id").alias("meta_data_id"),
            col("entity_id"),
            col("value"),
            col("date"),
            col("source_id"),
        )
        .withColumn("value", serialize_udf(col("value")))
        .select("meta_data_id", "entity_id", "value", "date", "source_id")
    )

    return result_df


def process_direct_transformations(
    data_item: DataFrame,
    entity_df_source: DataFrame,
    new_meta_data_df: DataFrame,
    entity_target_id: int,
) -> DataFrame:
    """Map DirectSource/Filter rows to target meta_data_id (exclude Join/New/NULL)."""
    new_meta_data_df_filtered = new_meta_data_df.filter(
        col("entity_meta_data_id") == entity_target_id
    )

    map_df = (
        entity_df_source.filter(F.col("TransformationType").isin("DirectSource", "Filter"))
        .filter(F.col("Property code source").isNotNull())
        .filter(F.col("Property code").isNotNull())
    )

    result_df = (
        data_item.alias("di")
        .join(
            map_df.alias("map"),
            col("di.meta_data_code") == col("map.Property code source"),
            "inner",
        )
        .join(
            new_meta_data_df_filtered.alias("md"),
            col("map.Property code") == col("md.code"),
            "inner",
        )
        .select(
            col("md.id").alias("meta_data_id"),
            col("di.entity_id").alias("entity_id"),
            col("di.value").alias("value"),
            col("di.date").alias("date"),
            col("di.source_id").alias("source_id"),
        )
    )

    return result_df

# --------------------------------------------------------------------------- #
#                    Orchestrating the query-backed steps                     #
# --------------------------------------------------------------------------- #
def process_query_based_transformations(
    context: TransformationContext,
    entity_source_id: int,
    database: str,
    entity_df_source: DataFrame,
    mapping_entity_df: DataFrame,
    new_meta_data_df: DataFrame,
    entity_target_id: int,
    db_schema: str,
    new_entity_df: DataFrame | None = None,
    old_entity_meta_df: DataFrame | None = None,
    old_meta_data_df: DataFrame | None = None,
) -> DataFrame:
    """Process JOIN (first), then computed transformations, then direct mappings."""
    result_schema = StructType(
        [
            StructField("meta_data_id", IntegerType(), True),
            StructField("entity_id", StringType(), True),
            StructField("value", StringType(), True),
            StructField("date", StringType(), True),
            StructField("source_id", IntegerType(), True),
        ]
    )
    result_df = spark.createDataFrame([], result_schema)

     # 1) Transformations
    if context.transformation_columns:
        query = build_unified_query(context, entity_source_id, db_schema, is_direct=False)
        transformation_df = load_transformation(query, database)
        computed_df = process_computed_transformations(
            transformation_df, context, entity_target_id
        )
        result_df = result_df.union(computed_df)
        transformation_df.unpersist(blocking=False) if transformation_df.is_cached else None
    # 2) Direct (DirectSource / Filter)
    if context.where_statements or context.select_transformation:
        query = build_unified_query(context, entity_source_id, db_schema, is_direct=True)
        data_item = load_query(query, database)
        direct_df = process_direct_transformations(
            data_item, entity_df_source, new_meta_data_df, entity_target_id
        )
        result_df = result_df.union(direct_df)
        data_item.unpersist(blocking=False) if data_item.is_cached else None
    # 3) New columns - first attempt
    computed_columns = []
    if context.new_columns_to_compute:
        new_columns_df, joined_df, computed_columns = compute_new_columns(
            mapping_entity_df,
            new_meta_data_df,
            entity_target_id,
            result_df,
            context.new_columns_to_compute,
        )
        if new_columns_df.count() > 0:
            for column in computed_columns:
                context.mapped_columns.append(column)
            result_df = result_df.union(new_columns_df)
        if joined_df:
            context.joined_df = joined_df
    result_df = result_df.checkpoint(eager=True)
    # Custom functions
    computed_custom_columns = []
    if context.custom_columns_to_compute:
        custom_columns_df, joined_df, computed_custom_columns = compute_custom_function(
            mapping_entity_df,
            new_meta_data_df,
            entity_target_id,
            result_df,
            context.custom_columns_to_compute,
        )
        if custom_columns_df.count() > 0:
            for column in computed_custom_columns:
                context.mapped_columns.append(column)
            result_df = result_df.union(custom_columns_df)
        if joined_df:
            if context.joined_df:
                context.joined_df = context.joined_df.join(joined_df, ["entity_id","date","source_id"], "outer")
            else:
                context.joined_df = joined_df
    result_df = result_df.checkpoint(eager=True)
    # 4) JOINs
    if context.join_rows:
        join_df = process_join_transformations(
            context=context,
            entity_df_source=entity_df_source,
            left_database=database,
            left_schema=db_schema,
            new_entity_df=new_entity_df,
            new_meta_data_df=new_meta_data_df,
            old_entity_meta_df=old_entity_meta_df,
            old_meta_data_df=old_meta_data_df,
            entity_source_id=entity_source_id,
            entity_target_id=entity_target_id,
        )
        if join_df and join_df.count() > 0:
            result_df = result_df.union(join_df)

    result_df = result_df.checkpoint(eager=True)
    base_for_compute = (
        result_df
          .withColumn("__base_eid", F.regexp_replace(F.col("entity_id"), r"-\d+$", ""))  # strip '-N' if present
          .groupBy("__base_eid", "date", "source_id", "meta_data_id")
          .agg(F.first("value", ignorenulls=True).alias("value"))
          .withColumnRenamed("__base_eid", "entity_id")
    )
    
    # 5) New columns - second attempt
    remaining_columns = [r for r in context.new_columns_to_compute if r['Property name'] not in set(computed_columns)]
    if context.new_columns_to_compute:
        new_columns_df, joined_df, computed_columns = compute_new_columns(
            mapping_entity_df,
            new_meta_data_df,
            entity_target_id,
            base_for_compute,
            remaining_columns,
        )
        if new_columns_df.count() > 0:
            for column in computed_columns:
                context.mapped_columns.append(column)
            result_df = result_df.union(new_columns_df)
    result_df = result_df.checkpoint(eager=True)
    if getattr(context, "fanout_index_df", None) is not None:
        i = context.fanout_index_df.alias("i").checkpoint(eager=True)
    
        # fanout per meta
        per_meta = (
            i.groupBy("entity_id", "date", "source_id", "__join_meta_id")
             .agg(F.max("__idx").alias("mx"))
        )
    
        # pick the driver meta (largest fanout) for each base key
        w_driver = (
            Window
            .partitionBy("entity_id", "date", "source_id")
            .orderBy(F.col("mx").desc(), F.col("__join_meta_id").asc())
        )
        driver_meta = (
            per_meta.withColumn("__rn", F.row_number().over(w_driver))
                    .filter(F.col("__rn") == 1)
                    .drop("__rn")
        )
    
        # 1) GLOBAL fanout index 1..max_idx per base key
        max_idx = (
            i.groupBy("entity_id", "date", "source_id")
             .agg(F.max("__idx").alias("max_idx"))
        )
        full_index = (
            max_idx
            .withColumn("__idx", F.explode(F.sequence(F.lit(1), F.col("max_idx"))))
            .select("entity_id", "date", "source_id", "__idx")
            .alias("gi")
        ).persist(StorageLevel.MEMORY_AND_DISK)
    
        # 2) Split current result into JOIN vs NON-JOIN (your join ids set)
        join_ids    = list(getattr(context, "join_meta_ids", set()))
        join_part   = result_df.filter(F.col("meta_data_id").isin(join_ids)).alias("jp")
        nonjoin_part= result_df.filter(~F.col("meta_data_id").isin(join_ids)).alias("np")
    
        # helpers
        def has_real_value(col_json):
            return col_json.isNotNull() & (col_json != F.lit('{"value":"NULL"}'))
    
        def eq_ns(l, r):
            return ((l == r) | (l.isNull() & r.isNull()))
    
        # 3) For JOIN rows: figure which metas already have multiple matches per base key
        base_eid_jp = F.regexp_replace(F.col("jp.entity_id"), r"-\d+$", "")
    
        join_counts = (
            join_part
            .withColumn("__base_eid", base_eid_jp)
            .groupBy("meta_data_id", "__base_eid", "date", "source_id")
            .agg(F.count(F.lit(1)).alias("__cnt"))
        ).persist()
    
        cols_needed = ["meta_data_id", "entity_id", "value", "date", "source_id"]
    
        meta_max = (
            join_counts.groupBy("meta_data_id")
                       .agg(F.max("__cnt").alias("mx"))
        )
    
        # Tag join rows as multi or single by joining meta_max
        jp_with_tag = (
            join_part
            .join(meta_max, on="meta_data_id", how="left")
            .withColumn("__is_multi", F.col("mx") > 1)
            .drop("mx")
            .alias("jp2")
        ).persist()
    
        # 3a) KEEP multi-match JOIN metas as-is
        join_multi = jp_with_tag.filter(F.col("__is_multi") == True).select(*cols_needed)
    
        # 3b) REPLICATE single-match JOIN metas to the full fanout
        join_single_base = (
            jp_with_tag
            .filter((F.col("__is_multi") == False) & has_real_value(F.col("value")))
            .withColumn("__base_eid", F.regexp_replace(F.col("entity_id"), r"-\d+$", ""))
            .drop("entity_id", "__is_multi")
            .dropDuplicates(["meta_data_id", "__base_eid", "date", "source_id"])
            .alias("jsb")
        )
    
        join_single_rep = (
            F.broadcast(join_single_base).alias("jsb")
            .join(
                full_index.alias("gi"),
                on=(
                    eq_ns(col("jsb.__base_eid"), col("gi.entity_id")) &
                    eq_ns(col("jsb.date"),       col("gi.date")) &
                    eq_ns(col("jsb.source_id"),  col("gi.source_id"))
                ),
                how="inner"
            )
            .withColumn(
                "entity_id",
                F.concat_ws("-", F.col("jsb.__base_eid"), F.col("gi.__idx").cast("string"))
            )
            .select(
                F.col("jsb.meta_data_id").alias("meta_data_id"),
                "entity_id",
                F.col("jsb.value").alias("value"),
                F.col("gi.date").alias("date"),
                F.col("gi.source_id").alias("source_id"),
            )
        )
    
        # 4) REPLICATE NON-JOIN rows to the same fanout
        nonjoin_rep = (
            nonjoin_part.alias("np")
            .filter(has_real_value(col("np.value")))
            .join(
                full_index.alias("gi"),
                on=(
                    eq_ns(col("np.entity_id"), col("gi.entity_id")) &
                    eq_ns(col("np.date"),      col("gi.date")) &
                    eq_ns(col("np.source_id"), col("gi.source_id"))
                ),
                how="inner"
            )
            .select(
                col("np.meta_data_id").alias("meta_data_id"),
                col("np.entity_id").alias("__base_eid"),
                col("np.value").alias("value"),
                col("gi.date").alias("date"),
                col("gi.source_id").alias("source_id"),
                col("gi.__idx").alias("__idx"),
            )
            .withColumn("entity_id", concat_ws("-", col("__base_eid"), col("__idx").cast("string")))
            .select("meta_data_id", "entity_id", "value", "date", "source_id")
        )
    
        # after you compute full_index
        gi_keys = (
            full_index
            .select("entity_id", "date", "source_id")
            .distinct()
            .alias("gi")
        )
    
        # 5) Keys without any fanout remain unsuffixed
        leftovers = (
            nonjoin_part.alias("np")
            .join(
                gi_keys,
                on=(
                    eq_ns(col("np.entity_id"), col("gi.entity_id")) &
                    eq_ns(col("np.date"),      col("gi.date")) &
                    eq_ns(col("np.source_id"), col("gi.source_id"))
                ),
                how="left_anti"
            )
            .select(
                col("np.meta_data_id").alias("meta_data_id"),
                col("np.entity_id").alias("entity_id"),
                col("np.value").alias("value"),
                col("np.date").alias("date"),
                col("np.source_id").alias("source_id"),
            )
        )
    
        result_df = (
            join_multi
            .unionByName(join_single_rep)
            .unionByName(nonjoin_rep)
            .unionByName(leftovers)
        )
    
        # housekeeping
        join_part.unpersist()
        nonjoin_part.unpersist()
        join_counts.unpersist()
        jp_with_tag.unpersist()
        full_index.unpersist()
        
    
    result_df = result_df.checkpoint(eager=True)  # final cut after fanout
    return result_df


# --------------------------------------------------------------------------- #
#                               Post-processing                               #
# --------------------------------------------------------------------------- #
def add_null_columns(result_df, all_entity_columns, mapped_columns, new_meta_data_df, entity_target_id):
    null_columns = [c for c in all_entity_columns if c not in mapped_columns]
    if not null_columns:
        return result_df

    null_ids = [get_meta_data_id(new_meta_data_df, c, entity_target_id) for c in null_columns]
    null_ids_arr = F.array(*[F.lit(mid) for mid in null_ids])
    null_json = F.to_json(F.struct(F.lit("NULL").alias("value")))

    unique = result_df.select("entity_id","date","source_id").distinct()
    all_columns_df = (unique
                      .withColumn("meta_data_id", F.explode(null_ids_arr))
                      .withColumn("value", null_json)
                      .select("meta_data_id","entity_id","value","date","source_id"))
    return result_df.unionByName(all_columns_df)


def add_source_id_if_needed(result_df: DataFrame, source_code: str) -> DataFrame:
    """Add source_id column if the source is from ingestion layer."""
    source_df = load_table(AI_DATABASE, DB_AI_SCHEMA, 'source')
    if source_df:
        source_id = get_id_by_name(source_df, source_code)
        if source_id:
            return result_df.withColumn("source_id", lit(source_id))

    return result_df.withColumn("source_id", None)
# --------------------------------------------------------------------------- #
#                              Orchestration API                               #
# --------------------------------------------------------------------------- #
def map_source(
    entity_source: str,
    mapping_entity_df: DataFrame,
    new_entity_df: DataFrame,
    new_meta_data_df: DataFrame,
    entity_meta_data_df: DataFrame,
    old_meta_data_df: DataFrame,
    all_entity_columns: list[str],
) -> DataFrame | None:
    """Map source data to target entity, applying cookbook transformations."""
    entity_df_source = mapping_entity_df.filter(col("Entity code source") == entity_source)
    if not entity_df_source.count():
        logging.warning(f"No mappings found for source {entity_source}")
        return None

    # Left side fixed to Ingestion in this module.
    #db_layer = entity_df_source.collect()[0]['DB Layer']
    db_layer = entity_df_source.select("DB Layer").first()["DB Layer"]
    if db_layer == "AI": 
        database = AI_DATABASE
        db_schema = DB_AI_SCHEMA
        meta_data_df = new_meta_data_df
        entity_meta_data_df_local = new_entity_df
    elif db_layer == "Ingestion":
        database = INGESTION_DATABASE
        db_schema = DB_INGESTION_SCHEMA
        meta_data_df = old_meta_data_df
        entity_meta_data_df_local = entity_meta_data_df
    else:
        logging.warning(f"Not supported database layer:{db_layer}")
        return None

    try:
        entity_source_id = get_id_by_code(entity_meta_data_df_local, entity_source)
        entity_target_code = mapping_entity_df.select("Entity code").first()["Entity code"]
        entity_target_id = get_id_by_code(new_entity_df, entity_target_code)
    except ValueError as e:
        logging.error(f"Error retrieving entity IDs: {e}")
        return None

    context = TransformationContext()
    context.meta_data_df = meta_data_df
    context.entity_source_id = entity_source_id
    context.new_meta_data_df = new_meta_data_df
    context.entity_target_id = entity_target_id

    for row in entity_df_source.collect():
        apply_transformation(row, context, db_schema)

    result_df = process_query_based_transformations(
        context=context,
        entity_source_id=entity_source_id,
        database=database,
        entity_df_source=entity_df_source,
        mapping_entity_df=mapping_entity_df,
        new_meta_data_df=new_meta_data_df,
        entity_target_id=entity_target_id,
        db_schema=db_schema,
        new_entity_df=new_entity_df,         # extras for JOIN
        old_entity_meta_df=entity_meta_data_df,
        old_meta_data_df=old_meta_data_df,
    )
    # Read target date column (meta code) from cookbook
    date_col = None
    if "DateColumn" in mapping_entity_df.columns:
        date_col = (
            mapping_entity_df
            .select(F.first(F.col("DateColumn"), ignorenulls=True).alias("d"))
            .first()["d"]
        )

    if date_col:
        # Resolve meta_data_id for that date column on the target entity
        date_mid = get_meta_data_id(new_meta_data_df, date_col, entity_target_id)
    
        # Build per (entity_id, source_id) date from JSON/plain value, pick latest
        dates_df = (
            result_df
            .filter(F.col("meta_data_id") == F.lit(date_mid))
            .withColumn("date", F.to_date(F.get_json_object("value", "$.value"), "yyyy-MM-dd"))
            .groupBy("entity_id", "source_id")
            .agg(F.max("date").alias("date"))
        )
    
        # Overwrite date while keeping all rows (LEFT join + coalesce)
        result_df = (
            result_df.alias("df")
            .join(dates_df.alias("d"), ["entity_id", "source_id"], "left")
            .withColumn("date_new", F.coalesce(F.col("d.date"), F.col("df.date")))
            .select(
                F.col("df.meta_data_id").alias("meta_data_id"),
                F.col("df.entity_id").alias("entity_id"),
                F.col("df.value").alias("value"),
                F.col("date_new").alias("date"),
                F.col("df.source_id").alias("source_id"),
            )
        )

    # result_df.persist(StorageLevel.DISK_ONLY)
    # result_df.count()

    result_df = add_null_columns(
        result_df, all_entity_columns, context.mapped_columns, new_meta_data_df, entity_target_id
    )

    result_df = result_df.checkpoint(eager=True)
    
    # Optionally enforce source_id based on source_code
    source_code = entity_df_source.select("Source type").rdd.flatMap(lambda x: x).collect()[0]
    if source_code != "NaN" and str(source_code).lower() != "nan" and source_code is not None:
        result_df = add_source_id_if_needed(result_df, source_code)

    dfn = (
        result_df.withColumn("value_str", F.get_json_object(F.col("value"), "$.value"))
          .withColumn("value_str", F.trim("value_str"))
    )
    # Drop duplicates
    domain_keys = ["date", "source_id"]

    # 3) Build an entity-level "signature" = the full set of (meta_data_id -> value_str)
    #    as a canonical map, then hash it for compact equality checks.
    entity_key = ["entity_id"] + domain_keys
    
    sig_df = (
        dfn.groupBy(entity_key)
           .agg(
               F.map_from_entries(
                   F.collect_set(
                       F.struct(
                           F.col("meta_data_id").cast("string"),
                           F.col("value_str")
                       )
                   )
               ).alias("kv_map")
           )
           .withColumn("sig", F.sha2(F.to_json("kv_map"), 256))  # stable signature
    )
    
    # 4) Pick ONE entity per identical signature within the same (date, source_id).
    #    Choose a deterministic winner; here: smallest entity_id.
    w = W.partitionBy(domain_keys + ["sig"]).orderBy(F.col("entity_id").asc())
    winners = (
        sig_df.withColumn("rn", F.row_number().over(w))
              .filter(F.col("rn") == 1)
              .select("entity_id", *domain_keys)
    )
    dfn = dfn.alias("dfn")
    winners = winners.alias("w")
    # 5) Keep all long-form rows for the winning entities only (drop true duplicates).
    dedup_df = (
        dfn.join(
            winners,
            (
                (F.col("dfn.entity_id") == F.col("w.entity_id")) &
                (F.col("dfn.source_id") == F.col("w.source_id")) &
                (F.col("dfn.date").eqNullSafe(F.col("w.date")))
            ),
            "inner"
        )
        .select(
            F.col("dfn.meta_data_id").alias("meta_data_id"),
            F.col("dfn.entity_id").alias("entity_id"),
            F.col("dfn.value").alias("value"),
            F.col("dfn.date").alias("date"),
            F.col("dfn.source_id").alias("source_id")
        )
    )
    return dedup_df
    
def process_source(
    source: str,
    mapping_entity_df: DataFrame,
    new_entity_df: DataFrame,
    new_meta_data_df: DataFrame,
    entity_meta_data_df: DataFrame,
    old_meta_data_df: DataFrame,
    all_entity_columns: list[str],
    entity_target_code: str,
    entity_code: str,
    delta_load = False
) -> DataFrame | None:
    if source == "NaN":
        return None

    final_ai_entity_df = map_source(
        source,
        mapping_entity_df,
        new_entity_df,
        new_meta_data_df,
        entity_meta_data_df,
        old_meta_data_df,
        all_entity_columns,
    )
    if final_ai_entity_df:
        if delta_load:
            date_table = load_table(AI_DATABASE, DB_AI_SCHEMA, 'date_updates')
            # Delta is only for IPV
            row = date_table.filter(F.col("type")=="IPV").select("start_date", "end_date").first()
            start_date, end_date = row["start_date"], row["end_date"]
            final_ai_entity_df = final_ai_entity_df.filter(
                (F.col("date") >= F.lit(start_date)) &
                (F.col("date") <= F.lit(end_date))
            )
            
        final_ai_entity_df = (
            final_ai_entity_df.withColumn(
                "entity_id", concat(col("entity_id"), lit("-"), F.when(F.col("date").isNotNull(), F.concat(F.lit("-"), F.col("date"))).otherwise(F.lit("")), lit("-"), lit(entity_target_code))
            ).select("meta_data_id", "entity_id", "value", "date", "source_id")
        )
        
        staging_csv_directory = f"/tmp/output/transformation/{entity_code}/{source}"
        os.makedirs(staging_csv_directory, exist_ok=True)
        
        final_ai_entity_df.coalesce(10).write \
                        .option("header", True) \
                        .mode("overwrite") \
                        .option("sep","|") \
                        .csv(staging_csv_directory)
    return final_ai_entity_df


def process_entity(
    transformation_df,
    entity_code: str,
    new_entity_df: DataFrame,
    new_meta_data_df: DataFrame,
    entity_meta_data_df: DataFrame,
    old_meta_data_df: DataFrame,
    delta_load = False
) -> DataFrame | None:
    if entity_code == "NaN":
        return None

    entity_dir = f"/tmp/output/transformation/{entity_code}"
    os.makedirs(entity_dir, exist_ok=True)

    mapping_entity_df = transformation_df.filter(col("Entity code") == entity_code)
    mapping_entity_df = mapping_entity_df.persist(StorageLevel.MEMORY_AND_DISK)

    entity_target_code = mapping_entity_df.select("Entity code").first()["Entity code"]
    entity_target_id = get_id_by_code(new_entity_df, entity_target_code)

    all_entity_columns = (
        new_meta_data_df.filter(col("entity_meta_data_id") == entity_target_id)
        .select("code")
        .rdd.flatMap(lambda x: x)
        .collect()
    )

    all_source = mapping_entity_df.select("Entity code source").distinct().collect()
    all_source_names = [row["Entity code source"] for row in all_source]

    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(process_source, source, mapping_entity_df, new_entity_df,  new_meta_data_df, entity_meta_data_df, old_meta_data_df, all_entity_columns, entity_target_code, entity_code, delta_load) for source in all_source_names]
        
        # Wait for all tasks to finish
        for future in concurrent.futures.as_completed(futures):
            future.result()
