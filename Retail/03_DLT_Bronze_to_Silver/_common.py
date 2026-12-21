

# =============================================================================
# CONFIGURATION BRONZE
# =============================================================================

BRONZE_CATALOG = "dev_bronze"
BRONZE_SCHEMA = "retail_oracle"

# Identifiant du système source
SOURCE_ID = "RETAIL_ORACLE"


# =============================================================================
# CONSTRUCTION DU NOM COMPLET DE LA TABLE
# =============================================================================

def bronze_table_name(table_name: str) -> str:
    return f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"


# =============================================================================
# LECTURE STREAMING
# =============================================================================

def read_stream(spark, table_name: str):
    return spark.readStream.table(
        bronze_table_name(table_name)
    )


# =============================================================================
# LECTURE BATCH
# =============================================================================

def read_batch(spark, table_name: str):
    return spark.read.table(
        bronze_table_name(table_name)
    )


# =============================================================================
# AJOUT DE L'IDENTIFIANT SOURCE
# =============================================================================

def add_source_id(df, source_id: str):
    from pyspark.sql.functions import lit

    return df.withColumn(
        "source_id",
        lit(source_id)
    )


# =============================================================================
# AJOUT DES METADONNEES D'INGESTION
# =============================================================================

def add_ingestion_metadata(df, source_id: str):
    from pyspark.sql.functions import (
        lit,
        current_timestamp,
    )

    return (
        df
        .withColumn("source_id", lit(source_id))
        .withColumn("_ingestion_timestamp", current_timestamp())
    )
