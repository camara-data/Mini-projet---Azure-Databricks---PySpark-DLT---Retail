# =============================================================================
# SILVER - RETAIL.MAGASINS
# Pattern : FULL SNAPSHOT -> CDF -> AUTO CDC -> DQ
# SCD : Type 1
# Source : dev_bronze.retail_oracle.magasins
# Cible finale : dev_silver.retail.magasins
#
# IMPORTANT :
# - Le snapshot Bronze doit etre COMPLET a chaque execution.
# - La table stage est technique et ne porte AUCUNE expectation.
# - Le CDF est active sur la table stage.
# =============================================================================

from pyspark import pipelines as dp
from pyspark.sql.functions import col, trim, upper, expr

from pipelines._common import (
    SOURCE_ID,
    read_batch,
    add_source_id,
)


# =============================================================================
# 1. PREPARATION DU SNAPSHOT BRONZE
# =============================================================================

@dp.temporary_view(name="v_magasins_snapshot")
def v_magasins_snapshot():
    df = (
        read_batch(spark, "magasins")
        .select(
            col("magasin_id").cast("string").alias("magasin_id"),
            upper(trim(col("code_magasin").cast("string"))).alias("code_magasin"),
            trim(col("nom_magasin").cast("string")).alias("nom_magasin"),
            trim(col("ville").cast("string")).alias("ville"),
            trim(col("adresse").cast("string")).alias("adresse"),
            col("date_ouverture").cast("date").alias("date_ouverture"),
            col("actif").cast("boolean").alias("actif"),
        )
    )
    return add_source_id(df, SOURCE_ID)


# =============================================================================
# 2. TABLE INTERMEDIAIRE : SNAPSHOT SCD1 SANS DQ
# CDF active pour transmettre les changements a la table finale.
# =============================================================================

dp.create_streaming_table(
    name="magasins_snapshot_stage",
    comment="Technique - Snapshot magasins traite par AUTO CDC FROM SNAPSHOT",
    table_properties={
        "delta.enableChangeDataFeed": "true"
    },
)

dp.create_auto_cdc_from_snapshot_flow(
    target="magasins_snapshot_stage",
    source="v_magasins_snapshot",
    keys=["magasin_id"],
    stored_as_scd_type=1,
    once=False,
)


# =============================================================================
# 3. LECTURE CDF DE LA TABLE INTERMEDIAIRE
# Garder INSERT, UPDATE_POSTIMAGE et DELETE.
# Exclure UPDATE_PREIMAGE pour ne pas rejouer l'ancienne valeur.
# =============================================================================

@dp.temporary_view(name="v_magasins_cdf")
def v_magasins_cdf():
    return (
        spark.readStream
        .option("readChangeFeed", "true")
        .table("magasins_snapshot_stage")
        .filter(
            col("_change_type").isin(
                "insert",
                "update_postimage",
                "delete",
            )
        )
    )


# =============================================================================
# 4. TABLE FINALE SILVER AVEC DATA QUALITY
# =============================================================================

dp.create_streaming_table(
    name="magasins",
    comment="Retail - Magasins nettoyes et controles - Silver",
    expect_all_or_fail={
        "magasin_id_not_null": "magasin_id IS NOT NULL",
        "code_magasin_not_null": "code_magasin IS NOT NULL",
        "nom_magasin_not_null": "nom_magasin IS NOT NULL",
    },
    expect_all={
        "date_ouverture_valid": "date_ouverture IS NOT NULL",
        "ville_not_empty": "ville IS NOT NULL AND TRIM(ville) != ''",
    },
)


# =============================================================================
# 5. AUTO CDC VERS LA TABLE FINALE
# =============================================================================

dp.create_auto_cdc_flow(
    target="magasins",
    source="v_magasins_cdf",
    keys=["magasin_id"],
    sequence_by=col("_commit_version"),
    apply_as_deletes=expr("_change_type = 'delete'"),
    except_column_list=[
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
    ],
    stored_as_scd_type=1,
)
