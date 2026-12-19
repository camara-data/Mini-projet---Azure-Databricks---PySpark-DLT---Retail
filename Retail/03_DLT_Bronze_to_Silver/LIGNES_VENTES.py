
from pyspark import pipelines as dp
from pyspark.sql.functions import col

from pipelines._common import (
    SOURCE_ID,
    read_stream,
    add_ingestion_metadata,
)


# =============================================================================
# 1. LIGNES_VENTES - INCREMENTAL (STREAMING APPEND)
# =============================================================================

@dp.temporary_view(name="v_lignes_ventes")
def v_lignes_ventes():

    df = (
        read_stream(spark, "lignes_ventes")
        .select(
            col("ligne_id").cast("string").alias("ligne_id"),
            col("vente_id").cast("string").alias("vente_id"),
            col("produit_id").cast("string").alias("produit_id"),
            col("quantite").cast("decimal(14,3)").alias("quantite"),
            col("prix_unitaire").cast("decimal(14,2)").alias("prix_unitaire"),
            col("remise").cast("decimal(14,2)").alias("remise"),
            col("montant_ligne").cast("decimal(14,2)").alias("montant_ligne"),
            col("updated_at").cast("timestamp").alias("updated_at"),
        )
    )

    return add_ingestion_metadata(df, SOURCE_ID)


# =============================================================================
# 2. TABLE SILVER - LIGNES_VENTES
# =============================================================================

@dp.table(
    name="lignes_ventes",
    comment="Retail - Details des ventes nettoyes et controles - Silver"
)

@dp.expect_all_or_fail({
    "ligne_id_not_null": "ligne_id IS NOT NULL",
    "vente_id_not_null": "vente_id IS NOT NULL",
    "produit_id_not_null": "produit_id IS NOT NULL",
})

@dp.expect_all({
    "quantite_positive": "quantite > 0",
    "prix_unitaire_valid": "prix_unitaire >= 0",
    "remise_valid": "remise >= 0",
    "montant_ligne_valid": "montant_ligne >= 0",
})

def lignes_ventes():

    return spark.readStream.table("v_lignes_ventes")
