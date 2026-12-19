
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    trim,
    upper,
)

from pipelines._common import (
    SOURCE_ID,
    read_stream,
    add_ingestion_metadata,
)


# =============================================================================
# 1. VENTES - INCREMENTAL (STREAMING APPEND)
# =============================================================================

@dp.temporary_view(name="v_ventes")
def v_ventes():

    df = (
        read_stream(spark, "ventes")
        .select(
            col("vente_id").cast("string").alias("vente_id"),
            col("magasin_id").cast("string").alias("magasin_id"),
            col("client_id").cast("string").alias("client_id"),
            col("date_vente").cast("timestamp").alias("date_vente"),
            trim(col("numero_ticket").cast("string")).alias("numero_ticket"),
            col("montant_total").cast("decimal(14,2)").alias("montant_total"),
            upper(trim(col("mode_paiement").cast("string"))).alias("mode_paiement"),
            upper(trim(col("statut").cast("string"))).alias("statut"),
            col("updated_at").cast("timestamp").alias("updated_at"),
        )
    )

    return add_ingestion_metadata(df, SOURCE_ID)


# =============================================================================
# 2. TABLE SILVER - VENTES
# =============================================================================

@dp.table(
    name="ventes",
    comment="Retail - Transactions de vente nettoyees et controlees - Silver"
)

@dp.expect_all_or_fail({
    "vente_id_not_null": "vente_id IS NOT NULL",
    "magasin_id_not_null": "magasin_id IS NOT NULL",
    "date_vente_not_null": "date_vente IS NOT NULL",
})

@dp.expect_all({
    "montant_total_valid": "montant_total >= 0",
    "statut_valid": "statut IN ('VALIDEE', 'ANNULEE')",
    "ticket_not_null": "numero_ticket IS NOT NULL",
})

def ventes():

    return spark.readStream.table("v_ventes")
