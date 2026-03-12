from utils.helpers import *
from etl.transformations import (
    TransformationContext,
)

def build_base_query(entity_source_id: int, db_schema: str) -> str:
    """Build the base SQL query for data retrieval."""
    return f"""
        WITH base_data AS (
            SELECT
                di.entity_id,
                di.value,
                di.meta_data_id,
                di.date,
                di.source_id,
                md.label AS meta_data_name,
                md.code AS meta_data_code,
                md.entity_meta_data_id
            FROM
                {db_schema}.data_item di
            INNER JOIN
                {db_schema}.meta_data md
            ON di.meta_data_id = md.id
            WHERE md.entity_meta_data_id = {entity_source_id}
        )
    """


def build_filtered_entities_query(context: TransformationContext) -> str:
    """Build filtered entities query for Filter transformations."""
    if not context.filter_statements:
        return ""
    filter_clause = " AND \n\t".join(context.filter_statements)
    return f"""
        , filtered_entities AS (
            SELECT DISTINCT
                {context.first_select_clause}
            FROM
                {context.first_join_clause}
                {' '.join(context.join_clause)}
            WHERE {filter_clause}
        )
    """

def build_unified_query(
    context: TransformationContext,
    entity_source_id: int,
    db_schema: str,
    is_direct: bool = False,
) -> str:
    """
    Build a unified SQL query for transformations based on the context.
    """
    base_query = build_base_query(entity_source_id, db_schema)
    filtered_entities = build_filtered_entities_query(context)

    if is_direct:
        where_clause = (
            " OR \n\t".join(context.where_statements)
            if context.where_statements
            else "1=1"
        )
        query = f"""
            {base_query}
            {filtered_entities}
            , filtered_rows AS (
                SELECT
                    di.entity_id AS entity_id,
                    di.value AS value,
                    di.meta_data_id AS old_meta_data_id,
                    di.date AS date,
                    di.source_id AS source_id,
                    di.meta_data_name AS meta_data_name,
                    di.meta_data_code AS meta_data_code
                FROM
                    base_data di
                    {f"INNER JOIN filtered_entities fe ON di.entity_id = fe.entity_id " if context.filter_statements else ""}
                WHERE {where_clause}
            )
            SELECT * FROM filtered_rows
        """
    else:
        where_clause = (
            " AND ".join(context.where_transformation)
            if context.where_transformation
            else "1=1"
        )
        query = f"""
            {base_query}
            {filtered_entities}
            SELECT DISTINCT {', '.join(context.select_transformation)}
            FROM {f"filtered_entities di " if context.filter_statements else "base_data di"}
            {' '.join(context.join_transformation)}
            WHERE {where_clause}
        """
    return query