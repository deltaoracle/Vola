import os


def _env(name: str, default=None):
    return os.environ.get(name, default)


# Bootstrap/runtime service settings
CONFIGURATION_DB_HOST = _env("CONFIGURATION_DB_HOST", "postgres-revenue-ai-all-eus-002.postgres.database.azure.com")
CONFIGURATION_DB_PORT = _env("CONFIGURATION_DB_PORT", "5432")
CONFIGURATION_DB_NAME = _env("CONFIGURATION_DB_NAME", "ConfigurationDb_Dev")
CONFIGURATION_DB_USERNAME = _env("CONFIGURATION_DB_USERNAME", "pgadmin")
CONFIGURATION_DB_PASSWORD = _env("CONFIGURATION_DB_PASSWORD")
PIPELINE_CONFIG_TABLE_NAME = _env("PIPELINE_CONFIG_TABLE_NAME", "cookbook_profile_settings")
KEY_VAULT_URI = _env("KEY_VAULT_URI", "https://kv-rai-dev-eus-001.vault.azure.net/")

# DB settings
DB_HOST = _env("DB_HOST", "postgres-revenue-ai-all-eus-002.postgres.database.azure.com")
DB_PORT = _env("DB_PORT", "5432")
DB_USERNAME = _env("DB_USERNAME", "pgadmin")
DB_PASSWORD = _env("DB_PASSWORD")

# Blob settings
BLOB_CONNECTION_STRING = _env("BLOB_CONNECTION_STRING")
BLOB_ACCOUNT_NAME = _env("BLOB_ACCOUNT_NAME", "steg0ftyrantdev")
BLOB_ACCOUNT_KEY = _env("BLOB_ACCOUNT_KEY")
CONTAINER_NAME = _env("CONTAINER_NAME", "dev")

# Ingestion JSON blobs (IPV/CMX specific)
BLOB_NAME = _env("BLOB_NAME", "ipv/ingestion.json")
PRISM_JSON_BLOB_NAME = _env("PRISM_JSON_BLOB_NAME", "ipv/ingestion_prism.json")
MDM_JSON_BLOB_NAME = _env("MDM_JSON_BLOB_NAME", "ipv/ingestion_mdm.json")
RAI_JSON_BLOB_NAME = _env("RAI_JSON_BLOB_NAME", "ipv/ingestion_rai.json")
VOL_JSON_BLOB_NAME = _env("VOL_JSON_BLOB_NAME", "vol/ingestion_vol.json")

# Logging
LOG_FILE = _env("LOG_FILE", "pipeline.log")
LOG_BLOB_NAME = _env("LOG_BLOB_NAME", "ipv/pipeline.log")

# Databases/schemas
INGESTION_DATABASE = _env("INGESTION_DATABASE", "ixm_ingestion_dev")
DB_INGESTION_SCHEMA = _env("DB_INGESTION_SCHEMA", "generic_model")
AI_DATABASE = _env("AI_DATABASE", "ixm_ai_dev")
DB_AI_SCHEMA = _env("DB_AI_SCHEMA", "generic_model")
DB_TABLE = _env("DB_TABLE", "data_item")

# Cookbook settings
COOKBOOK_BLOB_PATH = _env("COOKBOOK_BLOB_PATH", "ipv/CookBook_IPV_UseCase_Arbs.xlsx")
COOKBOOK_SETTINGS_PATH = _env("COOKBOOK_SETTINGS_PATH", "cookbook_settings.json")

# Runtime controls
MAX_WORKERS = int(_env("MAX_WORKERS", "50"))

# Source names (IPV/CMX specific)
IXM_SOURCE = _env("IXM_SOURCE", "IXM")
VOL_SOURCE = _env("VOL_SOURCE", "VOL")
IXM_MD_SOURCE = _env("IXM_MD_SOURCE", "IXM_MD")
RAI_SOURCE = _env("RAI_SOURCE", "RAI")
MDM_SOURCE = _env("MDM_SOURCE", "MASTER_DATA")
IPV_INGESTION_SOURCE = _env("IPV_INGESTION_SOURCE", "IPV")
VOL_INGESTION_SOURCE = _env("VOL_INGESTION_SOURCE", "VOL")

# Inbound paths (IPV/CMX specific)
PRISM_INBOUND_PATH = _env("PRISM_INBOUND_PATH", "ipv/prism/Inbound")
MDM_INBOUND_PATH = _env("MDM_INBOUND_PATH", "ipv/mdm/Inbound")
RAI_INBOUND_PATH = _env("RAI_INBOUND_PATH", "ipv/rai/Inbound")
VOL_INBOUND_PATH = _env("VOL_INBOUND_PATH", "vol/comex/Inbound")

# API/auth (IPV/CMX specific)
IPV_API_KEY = _env("IPV_API_KEY")
