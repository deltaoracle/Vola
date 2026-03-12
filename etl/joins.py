from utils.helpers import *
from utils.spark_utils import spark
from pyspark.sql import DataFrame, SparkSession
from utils.query_builder import build_base_query, build_filtered_entities_query, build_unified_query
from utils.db_utils import load_query, load_table, load_transformation
from pyspark import StorageLevel
from etl.transformations import (
    TransformationContext,
)

from config.runtime_config import (
    AI_DATABASE,
    DB_AI_SCHEMA,
    DB_INGESTION_SCHEMA,
    INGESTION_DATABASE,
)


#------------------------------------------------------------------------------------------------------------------
from typing import Optional, List, Tuple
import re

def _norm_where(expr: Optional[str]) -> str:
    return "" if not expr else re.sub(r"\s+", " ", expr.strip())

def _keyset_cache_key(layer: Optional[str],
                      entity: str,
                      keys: Optional[List[str]],
                      right_where: Optional[str],
                      on_const: bool) -> Tuple[str, str, Tuple[str, ...], str, bool]:
    return ((layer or "").upper(), entity, tuple(keys or ()), _norm_where(right_where), bool(on_const))

def _get_right_keyset_cached(
    context: TransformationContext,
    right_db: str, right_schema: str,
    right_entity: str, right_layer: Optional[str],
    right_keys: Optional[List[str]],
    new_entity_df: DataFrame, new_meta_data_df: DataFrame,
    old_entity_meta_df: DataFrame, old_meta_data_df: DataFrame,
    on_const: bool = False, right_where: Optional[str] = None,
) -> DataFrame:
    if not hasattr(context, "_r_keyset_cache"):
        context._r_keyset_cache = {}

    cache_key = _keyset_cache_key(right_layer, right_entity, right_keys, right_where, on_const)
    hit = context._r_keyset_cache.get(cache_key)
    if hit is not None:
        return hit

    # choose meta sources by layer
    is_ai = (right_layer or "").upper() == "AI_LAYER"
    r_meta_df = new_meta_data_df if is_ai else old_meta_data_df
    r_entity_df = new_entity_df    if is_ai else old_entity_meta_df
    r_ent_id = get_id_by_code(r_entity_df, right_entity)

    # where -> EXISTS filters
    def _parse_where(expr: Optional[str]) -> List[Tuple[str, str, List[str]]]:
        if not expr:
            return []
        parts = [p.strip() for p in re.split(r'\bAND\b', expr, flags=re.IGNORECASE) if p.strip()]
        out: List[Tuple[str, str, List[str]]] = []
        for p in parts:
            m_in = re.match(r'^([A-Za-z0-9_]+)\s+IN\s*\((.+)\)$', p, flags=re.IGNORECASE)
            if m_in:
                vals = [v.strip().strip("'").strip('"') for v in m_in.group(2).split(",") if v.strip()]
                out.append((m_in.group(1), "IN", vals))
                continue
            m_eq = re.match(r'^([A-Za-z0-9_]+)\s*=\s*([^\s]+)$', p)
            if m_eq:
                out.append((m_eq.group(1), "=", [m_eq.group(2).strip().strip("'").strip('"')]))
                continue
            raise ValueError("Unsupported right_where condition: {}".format(p))
        return out

    anchor_alias = "k1"
    extra_where = []
    for code, op, vals in _parse_where(right_where):
        md = get_meta_data_id(r_meta_df, code, r_ent_id)
        if op == "=":
            comp = "= '{}'".format(vals[0].replace("'", "''"))
        else:  # IN
            vals_sql = ", ".join("'{}'".format(v.replace("'", "''")) for v in vals)
            comp = "IN ({})".format(vals_sql)
        extra_where.append(
            "EXISTS (SELECT 1 FROM {schema}.data_item wf "
            "        WHERE wf.entity_id = {alias}.entity_id "
            "          AND wf.meta_data_id = {md} "
            "          AND (wf.value::jsonb ->> 'value') {comp})"
            .format(schema=right_schema, alias=anchor_alias, md=md, comp=comp)
        )

    if on_const:
        q = """
            SELECT DISTINCT '1' AS r_key, v.entity_id AS r_uid
            FROM {schema}.data_item v
            WHERE 1=1 {extra}
        """.format(
            schema=right_schema,
            extra=(" AND " + " AND ".join(extra_where)) if extra_where else ""
        )
        keyset = load_transformation(q, right_db).dropna(subset=["r_key", "r_uid"])
    else:
        md_ids = [get_meta_data_id(r_meta_df, k, r_ent_id) for k in (right_keys or [])]
        from_clause = "{schema}.data_item k1".format(schema=right_schema)
        joins, where, selects = [], ["k1.meta_data_id = {}".format(md_ids[0])], ["(k1.value::jsonb ->> 'value')"]
        for i, md in enumerate(md_ids[1:], start=2):
            joins.append(
                "JOIN {schema}.data_item k{idx} ON k1.entity_id = k{idx}.entity_id AND k{idx}.meta_data_id = {md}".format(
                    schema=right_schema, idx=i, md=md
                )
            )
            selects.append("(k{idx}.value::jsonb ->> 'value')".format(idx=i))
        concat_key = "CONCAT_WS('|', " + ", ".join(selects) + ")"
        where_sql = ' AND '.join(where + extra_where) if extra_where else ' AND '.join(where)
        q = """
            SELECT DISTINCT {concat} AS r_key, k1.entity_id AS r_uid
            FROM {from_clause} {joins}
            WHERE {where}
        """.format(concat=concat_key, from_clause=from_clause, joins=" ".join(joins), where=where_sql)
        keyset = load_transformation(q, right_db).dropna(subset=["r_key", "r_uid"])

    # broadcast small keysets
    try:
        small_enough = keyset.rdd.getNumPartitions() <= 5 or keyset.limit(100_001).count() <= 100_000
    except Exception:
        small_enough = False
    if small_enough:
        keyset = F.broadcast(keyset)

    context._r_keyset_cache[cache_key] = keyset
    return keyset


def _get_val_col_cached(context: TransformationContext,
                        right_db: str, right_schema: str, val_md: int) -> DataFrame:
    if not hasattr(context, "_r_val_cache"):
        context._r_val_cache = {}
    hit = context._r_val_cache.get((right_db, right_schema, val_md))
    if hit is not None:
        return hit

    q = """
        SELECT di.entity_id, (di.value::jsonb ->> 'value') AS r_val
        FROM {schema}.data_item di
        WHERE di.meta_data_id = {val_md}
    """.format(schema=right_schema, val_md=val_md)

    df = load_transformation(q, right_db)
    # usually tiny—broadcast if small
    try:
        small_enough = df.rdd.getNumPartitions() <= 5 or df.limit(100_001).count() <= 100_000
    except Exception:
        small_enough = False
    if small_enough:
        df = F.broadcast(df)

    context._r_val_cache[(right_db, right_schema, val_md)] = df
    return df




#------------------------------------------------------------------------------------------------------------------

def _parse_join_spec(spec: str) -> dict:
    """
    Supported keys (all optional):
      type=left|inner|right
      on=1=1 | map                    -> cartesian-style attach | 'map' means derive l_key from a left column via mapping
      left_key=code                  -> single left key (back-compat)
      right_key=code                 -> single right key (back-compat)
      left_keys=a,b,c                -> multi-left keys (comma-separated)
      right_keys=x,y,z               -> multi-right keys (comma-separated)
      right_entity=PRPR              -> right entity code
      right_layer=INGESTION|AI_LAYER -> where the right entity lives
      right_value=observation_date   -> right value meta code to bring back
      left_from=security_id          -> source column to derive l_key from when on=map
      map=129:1,313:1,314:1,317:24   -> mapping (left_value:right_key_value)
    """
    out = {"type": "left"}
    if not spec:
        return out
    for part in [p.strip() for p in spec.split("|")]:
        if "=" in part:
            k, v = part.split("=", 1)
            out[k.strip()] = v.strip()

    # normalize list fields
    if "left_keys" in out:
        out["left_keys"] = [x.strip() for x in out["left_keys"].split(",") if x.strip()]
    if "right_keys" in out:
        out["right_keys"] = [x.strip() for x in out["right_keys"].split(",") if x.strip()]

    # back-compat
    if "left_key" in out and "left_keys" not in out:
        out["left_keys"] = [out["left_key"]]
    if "right_key" in out and "right_keys" not in out:
        out["right_keys"] = [out["right_key"]]

    return out

def _parse_value_map(map_str: str) -> dict[str, list[str]]:
    """
    Parse '129:1,313:1,314:1,317:24' into {'129': ['1', '3'], '313': ['1'], '317': ['24']}.
    Whitespace is ignored.
    """
    if not map_str:
        return {}
    
    out: dict[str, list[str]] = {}
    for pair in map_str.split(","):
        pair = pair.strip()
        if not pair:
            continue
        if ":" not in pair:
            continue
        
        k, v = pair.split(":", 1)
        k = k.strip()
        v = v.strip()
        
        # If the key is already in the dictionary, append the new value
        if v in out:
            out[v].append(k)
        else:
            out[v] = [k]  # If key doesn't exist, create a new list with the value

    return out

def _left_scalar_from_base(db: str,
                           schema: str,
                           entity_source_id: int,
                           key_code: str,
                           left_meta_df: DataFrame,
                           context: TransformationContext) -> DataFrame:
    """
    Pull a single left key column from the LEFT (source) layer as plain text.
    Returns DF(entity_id, date, source_id, <key_code>)
    """
    md_id = get_meta_data_id(left_meta_df, key_code, entity_source_id)
    base_cte = build_base_query(entity_source_id, schema)
    filtered_cte = build_filtered_entities_query(context)
    filtered_join = "JOIN filtered_entities fe ON b.entity_id = fe.entity_id" if context.filter_statements else ""
    q = f"""
        {base_cte}
        {filtered_cte}
        SELECT b.entity_id, b.date, b.source_id, b.value ->> 'value' AS "{key_code}"
        FROM base_data b
        {filtered_join}
        WHERE b.meta_data_id = {md_id}
    """
    return load_transformation(q, db)
    

def _ensure_left_id_df(context: TransformationContext,
                       left_database: str,
                       left_schema: str,
                       entity_source_id: int) -> DataFrame:
    if getattr(context, "_left_id_df", None) is not None:
        return context._left_id_df
    base_cte = build_base_query(entity_source_id, left_schema)
    filtered_cte = build_filtered_entities_query(context)
    filtered_join = "JOIN filtered_entities fe ON b.entity_id = fe.entity_id" if context.filter_statements else ""
    q_left_ids = f"""
        {base_cte}
        {filtered_cte}
        SELECT DISTINCT b.entity_id, b.date, b.source_id
        FROM base_data b
        {filtered_join}
    """
    df = load_transformation(q_left_ids, left_database) \
            .repartition("entity_id", "date", "source_id") \
            .persist(StorageLevel.MEMORY_AND_DISK)
    _ = df.count()  # materialize cache
    context._left_id_df = df
    return df
    
def _build_left_keys_df(db: str,
                        schema: str,
                        entity_source_id: int,
                        left_keys: list[str],
                        left_meta_df: DataFrame,
                        context: TransformationContext) -> DataFrame:
    """
    Build DF(entity_id, date, source_id, l_key) with l_key = concat_ws('|', left_keys).
    """
    # Base entities
    if getattr(context, "joined_df", None) is not None:
        left_df = context.joined_df.select("entity_id", "date", "source_id").distinct()
    else:
        left_df = _ensure_left_id_df(context, db, schema, entity_source_id)

    # helper
    def _get_key_df(code: str) -> DataFrame:
        if getattr(context, "joined_df", None) is not None and code in context.joined_df.columns:
            return context.joined_df.select("entity_id", "source_id", F.col(code).cast("string").alias(code)).distinct()
        return (_left_scalar_from_base(db, schema, entity_source_id, code, left_meta_df, context)
                .select("entity_id", "source_id", F.col(code).cast("string").alias(code)))

    # attach keys (use left joins)
    for k in left_keys:
        kdf = _get_key_df(k)
        left_df = left_df.join(kdf, ["entity_id", "source_id"], "left")

    # build composite key safely
    lcols = [F.coalesce(F.col(k).cast("string"), F.lit("")) for k in left_keys]
    return (left_df
            .withColumn("l_key", F.concat_ws("|", *lcols))
            .select("entity_id", "date", "source_id", "l_key")
            .dropDuplicates())


def _load_right_lookup(right_db: str,
                       right_schema: str,
                       right_entity_code: str,
                       right_layer: str,
                       right_keys: list[str],
                       right_value_code: str,
                       new_entity_df: DataFrame,
                       new_meta_data_df: DataFrame,
                       old_entity_meta_df: DataFrame,
                       old_meta_data_df: DataFrame,
                       *,
                       on_const: bool = False,
                       right_where: str | None = None) -> DataFrame:
    """
    RIGHT lookup -> DF(r_key, r_val)
    - Casts data_item.value to JSONB before extracting text.
    - Uses CONCAT_WS to build composite keys safely.
    - right_where supports:
        * "<code>=<literal>"
        * "<code> IN (v1,v2,...)"
      Multiple conditions can be combined with "AND".
    """
    # -------- helpers --------
    def _parse_where(expr: str) -> list[tuple[str, str, list[str]]]:
        """
        Returns list of (code, op, values) where:
          op in {"=", "IN"}
          values is a list of strings (we'll quote them in SQL)
        """
        if not expr:
            return []
        parts = [p.strip() for p in re.split(r'\bAND\b', expr, flags=re.IGNORECASE) if p.strip()]
        out: list[tuple[str, str, list[str]]] = []
        for p in parts:
            m_in = re.match(r'^([A-Za-z0-9_]+)\s+IN\s*\((.+)\)$', p, flags=re.IGNORECASE)
            if m_in:
                code = m_in.group(1)
                raw_vals = m_in.group(2)
                vals = [v.strip().strip("'").strip('"') for v in raw_vals.split(",") if v.strip()]
                out.append((code, "IN", vals))
                continue
            m_eq = re.match(r'^([A-Za-z0-9_]+)\s*=\s*([^\s]+)$', p)
            if m_eq:
                code = m_eq.group(1)
                val = m_eq.group(2).strip().strip("'").strip('"')
                out.append((code, "=", [val]))
                continue
            raise ValueError(f"Unsupported right_where condition: {p}")
        return out

    import re  # local import to keep scope tight

    # pick right meta sources
    is_ai = (right_layer or "").upper() == "AI_LAYER"
    r_entity_df, r_meta_df = (new_entity_df, new_meta_data_df) if is_ai else (old_entity_meta_df, old_meta_data_df)

    r_ent_id = get_id_by_code(r_entity_df, right_entity_code)
    val_md   = get_meta_data_id(r_meta_df, right_value_code, r_ent_id)

    # Compile right_where to SQL EXISTS filters (anchored to current RIGHT row)
    parsed_where = _parse_where(right_where) if right_where else []
    # anchor alias: in keyed-join we anchor filters to k1; in on_const we anchor to v
    anchor_alias = "v" if on_const else "k1"

    def _exists_clause(code: str, op: str, values: list[str]) -> str:
        md = get_meta_data_id(r_meta_df, code, r_ent_id)
        if op == "=":
            comp = f"= '{values[0]}'"
        else:  # IN
            vals = ", ".join([f"'{v}'" for v in values])
            comp = f"IN ({vals})"
        return (
            f"EXISTS ("
            f"  SELECT 1 FROM {right_schema}.data_item wf "
            f"  WHERE wf.entity_id = {anchor_alias}.entity_id "
            f"    AND wf.meta_data_id = {md} "
            f"    AND (wf.value::jsonb ->> 'value') {comp}"
            f")"
        )

    extra_where = [_exists_clause(c, o, vs) for (c, o, vs) in parsed_where]

    if on_const:
        # constant r_key = '1'
        q = f"""
            SELECT '1' AS r_key, (v.value::jsonb ->> 'value') AS r_val, v.entity_id AS r_uid
            FROM {right_schema}.data_item v
            WHERE v.meta_data_id = {val_md}
            {(' AND ' + ' AND '.join(extra_where)) if extra_where else ''}
        """
        return load_transformation(q, right_db).dropna(subset=["r_key", "r_val", "r_uid"])

    # keyed lookup (single or multi-key)
    md_ids = [get_meta_data_id(r_meta_df, k, r_ent_id) for k in right_keys]

    from_clause = f"{right_schema}.data_item k1"
    joins = []
    where = [f"k1.meta_data_id = {md_ids[0]}"]
    selects = ["(k1.value::jsonb ->> 'value')"]

    for i, md in enumerate(md_ids[1:], start=2):
        joins.append(
            f"JOIN {right_schema}.data_item k{i} "
            f"ON k1.entity_id = k{i}.entity_id AND k{i}.meta_data_id = {md}"
        )
        selects.append(f"(k{i}.value::jsonb ->> 'value')")

    joins.append(
        f"JOIN {right_schema}.data_item v "
        f"ON k1.entity_id = v.entity_id AND v.meta_data_id = {val_md}"
    )

    # CONCAT_WS handles 1+ parts and avoids precedence issues
    concat_key = "CONCAT_WS('|', " + ", ".join(selects) + ")"

    where_sql = ' AND '.join(where + extra_where) if extra_where else ' AND '.join(where)

    q = f"""
        SELECT DISTINCT {concat_key} AS r_key, (v.value::jsonb ->> 'value') AS r_val, v.entity_id AS r_uid
        FROM {from_clause}
        {' '.join(joins)}
        WHERE {where_sql}
    """
    df = load_transformation(q, right_db).dropna(subset=["r_key", "r_val","r_uid"])
    return df

# -------------------------- JOIN main (single pass) --------------------------

def process_join_transformations(
    context: TransformationContext,
    entity_df_source: DataFrame,
    left_database: str,
    left_schema: str,
    new_entity_df: DataFrame,
    new_meta_data_df: DataFrame,
    old_entity_meta_df: DataFrame,
    old_meta_data_df: DataFrame,
    entity_source_id: int,
    entity_target_id: int,
) -> DataFrame:
    """
    Process JOIN rows from the cookbook (single pass, no inter-JOIN dependencies).

    For each JOIN row we:
      1) build LEFT keys from the source layer (or constant '1' if on=1=1)
      2) build RIGHT lookup from the declared layer/entity
      3) join and emit long rows (meta_data_id, entity_id, value, date, source_id)
    """

    join_rows = entity_df_source.filter(F.col("TransformationType") == F.lit("Join")).collect()

    
    
    if not join_rows:
        empty_schema = StructType([
            StructField("meta_data_id", IntegerType(), True),
            StructField("entity_id",   StringType(),  True),
            StructField("value",       StringType(),  True),
            StructField("date",        StringType(),  True),
            StructField("source_id",   IntegerType(), True),
        ])
        return spark.createDataFrame([], empty_schema)
    outs = []

    # build LEFT identities once for all JOIN rows (entity_id, date, source_id)
    _left_ids = _ensure_left_id_df(context, left_database, left_schema, entity_source_id)
        
    # ensure mapped_columns exists
    if not hasattr(context, "mapped_columns"):
        context.mapped_columns = []
        
    if not hasattr(context, "joined_df"):
        context.joined_df = None  # identity + any columns produced by earlier JOINs
    out_df = None
    join_idx = 0
    for jr in join_rows:
        spec = _parse_join_spec(jr["TRANSFORMATION"])

        ai_prop_code = jr["Property code"]                      # target AI column
        
        right_entity = spec.get("right_entity") or jr["Entity code source"]
        right_layer  = spec.get("right_layer")
        right_value  = spec.get("right_value", ai_prop_code)

        join_type = (spec.get("type") or "left").lower()
        if join_type not in ("left", "inner", "right"):
            join_type = "left"

        on_raw = (spec.get("on") or "").replace(" ", "").lower()
        # support 'on=map' OR 'on=1=1' with a provided 'map='
        on_const = (on_raw == "1=1")
        has_map     = bool(spec.get("map"))
        is_on_map   = (on_raw == "map") or (on_const and has_map)

        # ----- LEFT side -----
        if is_on_map:
            # derive l_key from a left column via provided mapping
            left_from = spec.get("left_from")
            if not left_from:
                raise ValueError(f"[JOIN map] 'left_from' is required (row targeting {ai_prop_code}).")
            value_map = _parse_value_map(spec.get("map", ""))  # {'129':'1', '313':'1', '317':'24', ...}
            # identities
            if context.joined_df is not None:
                left_df = context.joined_df.select("entity_id", "date", "source_id").distinct()
            else:
                left_df = _left_ids

            # fetch left_from column (from prior joins or AI layer)
            if context.joined_df is not None and left_from in context.joined_df.columns:
                lcol_df = (context.joined_df
                           .select("entity_id", "source_id", F.col(left_from).cast("string").alias(left_from))
                           .distinct())
            else:
                lcol_df = (_left_scalar_from_base(left_database, left_schema, entity_source_id,
                                                  left_from, context.meta_data_df, context)
                           .select("entity_id", "source_id", F.col(left_from).cast("string").alias(left_from)))

            left_df = left_df.join(lcol_df, ["entity_id", "source_id"], "inner")

            mapping_rows = []
            for left_val, right_vals in value_map.items():   # left_val = key, right_vals = list
                for rv in right_vals:
                    mapping_rows.append((rv, left_val))      # rv = left_from value, left_val = l_key
            
            mapping_df = spark.createDataFrame(mapping_rows, [left_from, "l_key"])
            
            left_df = (
                left_df
                    .join(mapping_df, left_df[left_from] == mapping_df[left_from], "inner")
                    .select("entity_id", "date", "source_id", "l_key")
            )
        elif on_const:
            # bring distinct identities + constant key '1'
            if context.joined_df is not None:
                left_df = context.joined_df.select("entity_id", "date", "source_id").distinct()
                left_df = left_df.withColumn("l_key",F.lit('1'))
            else:
                left_df = _left_ids.withColumn("l_key", F.lit('1'))
                
        else:
            left_keys = spec.get("left_keys")
            left_df = _build_left_keys_df(
                left_database,
                left_schema,
                entity_source_id,
                left_keys,
                context.meta_data_df,
                context,
            )
        left_df = left_df.distinct()
        # ----- RIGHT side -----
        right_db, right_schema = (
            (AI_DATABASE, DB_AI_SCHEMA) if (right_layer or "").upper() == "AI_LAYER"
            else (INGESTION_DATABASE, DB_INGESTION_SCHEMA)
        )
        right_keys = spec.get("right_keys") or spec.get("left_keys") or [jr["Property code"]]
        right_where = spec.get("right_where")
        keyset = _get_right_keyset_cached(
            context,
            right_db, right_schema,
            right_entity, right_layer,
            right_keys=right_keys,
            new_entity_df=new_entity_df, new_meta_data_df=new_meta_data_df,
            old_entity_meta_df=old_entity_meta_df, old_meta_data_df=old_meta_data_df,
            on_const=on_const, right_where=right_where,
        )
        def _build_r_lookup_for_value(value_code: str, entity_id: str) -> DataFrame:
            is_ai = (right_layer or "").upper() == "AI_LAYER"
            r_entity_df, r_meta_df = (new_entity_df, new_meta_data_df) if is_ai else (old_entity_meta_df, old_meta_data_df)
            r_ent_id = get_id_by_code(r_entity_df, entity_id)
            val_md   = get_meta_data_id(r_meta_df, value_code, r_ent_id)
            vals_df  = _get_val_col_cached(context, right_db, right_schema, val_md)
            return (keyset
                    .join(vals_df, keyset.r_uid == vals_df.entity_id, "inner")
                    .select("r_key", "r_val", keyset.r_uid.alias("r_uid"))
                    .dropDuplicates(["r_key","r_val","r_uid"]))
        r_lookup  = _build_r_lookup_for_value(right_value, right_entity)
        unique_per_key = bool(spec.get("unique_per_key", False)) 
        if unique_per_key: 
            from pyspark.sql.window import Window 
            w_one = Window.partitionBy("r_key").orderBy(F.col("r_uid").asc_nulls_last()) 
            r_lookup = (r_lookup 
                .dropDuplicates(["r_key","r_val","r_uid"]) 
                .withColumn("_rn", F.row_number().over(w_one)) 
                .filter(F.col("_rn") == 1) .drop("_rn"))
        # ----- Join & emit long rows -----
        joined = (
            left_df.alias("L")
                   .join(
                       r_lookup.alias("R"),
                       F.col("L.l_key") == F.col("R.r_key"),
                       join_type
                   )
                   .select(
                       F.col("L.entity_id"),
                       F.col("L.date"),
                       F.col("L.source_id"),
                       F.col("R.r_val").alias("value"),
                       F.col("R.r_uid").alias("_r_uid")
                   )
        )
        # rank matches per (entity_id,date,source_id); choose your ordering
        from pyspark.sql.window import Window
        w = Window.partitionBy("entity_id", "date", "source_id") \
                  .orderBy(F.col("_r_uid").asc_nulls_last())   # or desc, or another stable key
        
        ranked = joined.withColumn("_idx", F.row_number().over(w))  # 1..N per left row
        target_meta_id = get_meta_data_id(new_meta_data_df, ai_prop_code, entity_target_id)
        
        # 1) keep a fanout index to reuse later for non-join columns
        fanout_index = ranked.select("entity_id","date","source_id", F.col("_idx").alias("__idx")).distinct()
        fanout_index = (
            ranked
            .select("entity_id","date","source_id", F.col("_idx").alias("__idx"))
            .withColumn("__join_meta_id", F.lit(int(target_meta_id)))  # <— add the meta that produced this fanout
            .distinct()
        )
        if not hasattr(context, "fanout_index_df") or context.fanout_index_df is None:
            context.fanout_index_df = fanout_index
        else:
            context.fanout_index_df = (
                context.fanout_index_df.unionByName(fanout_index).dropDuplicates(["entity_id","date","source_id","__idx","__join_meta_id"])
            )
        
        # LONG output: suffix entity_id with match index -> entity_id-1, entity_id-2, ...
        suffixed_long = (
            ranked
            .withColumn("entity_id", F.concat_ws("-", F.col("entity_id"), F.col("_idx").cast("string")))
            .drop("_idx", "_r_uid")
        )
        

        if not hasattr(context, "join_meta_ids"):
            context.join_meta_ids = set()
        context.join_meta_ids.add(int(target_meta_id))

        long_df = (
            suffixed_long
            .withColumn("meta_data_id", F.lit(target_meta_id))
            .withColumn("value", serialize_udf(F.col("value")))
            .select("meta_data_id", "entity_id", "value", "date", "source_id")
        )
        # For chaining into context.joined_df:
        # collapse to ONE value per (entity_id,date,source_id) WITHOUT suffix,
        # so future joins can still derive left keys from base data.
        picked_for_chain = (
            ranked
            .withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)                 # pick a single representative match
            .drop("_rn", "_r_uid")
        )
        
        produced_col_df = (
            picked_for_chain.select(
                "entity_id", "date", "source_id",
                F.col("value").alias(ai_prop_code)
            )
        )
        
        # merge into context.joined_df (identity remains UNSUFFIXED here)
        if context.joined_df is None:
            context.joined_df = produced_col_df
        else:
            how = "left"
            join_cond = (
                (F.col("l.entity_id") == F.col("r.entity_id")) &
                ((F.col("l.date") == F.col("r.date")) | (F.col("l.date").isNull() & F.col("r.date").isNull())) &
                (F.col("l.source_id") == F.col("r.source_id"))
            )
            context.joined_df = (
                context.joined_df.alias("l")
                .join(produced_col_df.alias("r"), join_cond, how)
                .select("l.*", F.col(f"r.{ai_prop_code}").alias(ai_prop_code))
            )
        
        # accumulate ALL matches into the final long output (with suffixed IDs)
        #out_df = long_df if out_df is None else out_df.union(long_df)
        context.mapped_columns.append(ai_prop_code)
        join_idx += 1
        out_df = long_df if out_df is None else out_df.unionByName(long_df)
        if join_idx % 4 == 0:                      # cut lineage regularly
            out_df = out_df.checkpoint(eager=True)
            
        #out_df.cache().count()
    if out_df  is None:
        empty_schema = StructType([
            StructField("meta_data_id", IntegerType(), True),
            StructField("entity_id",   StringType(),  True),
            StructField("value",       StringType(),  True),
            StructField("date",        StringType(),  True),
            StructField("source_id",   IntegerType(), True),
        ])
        out_df = spark.createDataFrame([], empty_schema)
    out_df = out_df.checkpoint(eager=True)
    if getattr(context, "_left_id_df", None) is not None:
        context._left_id_df.unpersist()
        context._left_id_df = None
        
    return out_df
