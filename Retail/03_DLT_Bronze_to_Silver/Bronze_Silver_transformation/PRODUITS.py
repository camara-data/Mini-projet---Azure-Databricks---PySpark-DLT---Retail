
# =============================================================================
# SILVER - RETAIL.PRODUITS
# Pattern : FULL SNAPSHOT
# Mecanisme : AUTO CDC FROM SNAPSHOT + AUTO CDC
# SCD : TYPE 1
# Source : dev_bronze.retail_oracle.produits
# Cible : dev_silver.retail.produits
# =============================================================================

from pyspark import pipelines as dp

from pyspark.sql.functions import (
    col,
    trim,
    upper,
    expr,
)

from pipelines._common import (
    SOURCE_ID,
    read_batch,
    add_source_id,
)


# =============================================================================
# 1. PREPARATION DU SNAPSHOT BRONZE
# =============================================================================

@dp.temporary_view(name="v_produits_snapshot")
def v_produits_snapshot():

    df = (
        read_batch(spark, "produits")
        .select(
            col("produit_id").cast("string").alias("produit_id"),

            trim(
                col("code_barre").cast("string")
            ).alias("code_barre"),

            trim(
                col("libelle_produit").cast("string")
            ).alias("libelle_produit"),

            upper(
                trim(col("categorie").cast("string"))
            ).alias("categorie"),

            col("prix_vente").cast("decimal(14,2)").alias("prix_vente"),

            col("cout_achat").cast("decimal(14,2)").alias("cout_achat"),

            upper(
                trim(col("unite").cast("string"))
            ).alias("unite"),

            col("actif").cast("boolean").alias("actif"),

            col("updated_at").cast("timestamp").alias("updated_at"),
        )
    )

    return add_source_id(df, SOURCE_ID)


# =============================================================================
# 2. TABLE INTERMEDIAIRE SANS DATA QUALITY
# =============================================================================

dp.create_streaming_table(
    name="produits_snapshot_stage",
    comment="Retail - Snapshot intermediaire produits - SCD Type 1"
)


# =============================================================================
# 3. AUTO CDC FROM SNAPSHOT
# =============================================================================

dp.create_auto_cdc_from_snapshot_flow(
    target="produits_snapshot_stage",
    source="v_produits_snapshot",
    keys=["produit_id"],
    stored_as_scd_type=1,
    once=False,
)


# =============================================================================
# 4. LECTURE DU CHANGE DATA FEED (CDF)
# =============================================================================

@dp.temporary_view(name="v_produits_cdf")
def v_produits_cdf():

    return (
        spark.readStream
        .option("readChangeFeed", "true")
        .table("produits_snapshot_stage")
    )


# =============================================================================
# 5. TABLE FINALE SILVER AVEC DATA QUALITY
# =============================================================================

dp.create_streaming_table(
    name="produits",
    comment="Retail - Produits nettoyes et controles - Silver",

    expect_all_or_fail={
        "produit_id_not_null": "produit_id IS NOT NULL",
        "libelle_not_null": "libelle_produit IS NOT NULL",
        "prix_not_null": "prix_vente IS NOT NULL",
    },

    expect_all={
        "prix_vente_valid":
            "prix_vente >= 0",

        "cout_achat_valid":
            "cout_achat IS NULL OR cout_achat >= 0",

        "unite_not_null":
            "unite IS NOT NULL",

        "code_barre_valid":
            "code_barre IS NULL OR LENGTH(code_barre) BETWEEN 8 AND 14",
    },
)


# =============================================================================
# 6. AUTO CDC VERS LA TABLE FINALE
# =============================================================================

dp.create_auto_cdc_flow(
    target="produits",
    source="v_produits_cdf",

    keys=["produit_id"],

    sequence_by=col("_commit_version"),

    apply_as_deletes=expr("_change_type = 'delete'"),

    except_column_list=[
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
    ],

    stored_as_scd_type=1,
)
