import psycopg2
from psycopg2 import sql
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

from config.runtime_config import (
    CONFIGURATION_DB_HOST,
    CONFIGURATION_DB_PORT,
    CONFIGURATION_DB_NAME,
    CONFIGURATION_DB_USERNAME,
    CONFIGURATION_DB_PASSWORD,
    PIPELINE_CONFIG_TABLE_NAME,
    KEY_VAULT_URI,
)

def load_profile_settings(client_id: str, pipeline_name: str) -> dict:

    conn = psycopg2.connect(
        host=CONFIGURATION_DB_HOST,
        port=CONFIGURATION_DB_PORT,
        user=CONFIGURATION_DB_USERNAME,
        password=CONFIGURATION_DB_PASSWORD,
        dbname=CONFIGURATION_DB_NAME,
    )

    with conn, conn.cursor() as cur:
        query = sql.SQL("""
            SELECT key, value, secret_ref
            FROM {table}
            WHERE client_id = %s AND pipeline_name = %s
        """).format(table=sql.Identifier(PIPELINE_CONFIG_TABLE_NAME))

        cur.execute(query, (client_id, pipeline_name))
        rows = cur.fetchall()

    if not rows:
        raise ValueError(f"No config found for client_id={client_id}, pipeline_name={pipeline_name}")

    credential = DefaultAzureCredential()
    kv_client = SecretClient(vault_url=KEY_VAULT_URI, credential=credential)

    resolved = {}
    for key, value, secret_ref in rows:
        if value is not None and secret_ref is None:
            resolved[key] = value
        elif value is None and secret_ref is not None:
            resolved[key] = kv_client.get_secret(secret_ref).value
        else:
            raise ValueError(f"Invalid row for key={key}: value and secret_ref combination not allowed")

    return resolved
