
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    trim,
    lower,
    upper,
)

from pipelines._common import (
    SOURCE_ID,
    read_stream,
    add_ingestion_metadata,
)


# =============================================================================
# 1. CLIENTS - INCREMENTAL (STREAMING APPEND)
# =============================================================================

@dp.temporary_view(name="v_clients")
def v_clients():

    df = (
        read_stream(spark, "clients")
        .select(
            col("client_id").cast("string").alias("client_id"),
            trim(col("nom").cast("string")).alias("nom"),
            trim(col("prenom").cast("string")).alias("prenom"),
            lower(trim(col("email").cast("string"))).alias("email"),
            trim(col("telephone").cast("string")).alias("telephone"),
            trim(col("ville").cast("string")).alias("ville"),
            col("date_creation").cast("timestamp").alias("date_creation"),
            col("updated_at").cast("timestamp").alias("updated_at"),
            upper(trim(col("statut").cast("string"))).alias("statut"),
        )
    )

    return add_ingestion_metadata(df, SOURCE_ID)


# =============================================================================
# 2. TABLE SILVER - CLIENTS
# =============================================================================

@dp.table(
    name="clients",
    comment="Retail - Clients nettoyes et controles - Silver"
)

@dp.expect_all_or_fail({
    "client_id_not_null": "client_id IS NOT NULL",
    "nom_not_null": "nom IS NOT NULL",
    "date_creation_not_null": "date_creation IS NOT NULL",
})

@dp.expect_all({
    "email_format_valid":
        r"email IS NULL OR email RLIKE '^[^@]+@[^@]+\\.[^@]+$'",

    "statut_valid":
        "statut IN ('ACTIF', 'INACTIF')",

    "date_plausible":
        "date_creation <= current_timestamp()",
})

def clients():

    return spark.readStream.table("v_clients")
