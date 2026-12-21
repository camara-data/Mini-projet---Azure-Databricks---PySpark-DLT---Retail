
# =============================================================================
# SILVER - RETAIL.STOCKS
# Pattern : FULL SNAPSHOT -> CDF -> AUTO CDC -> DQ
# SCD : Type 1
# Source : dev_bronze.retail_oracle.stocks
# Cible finale : dev_silver.retail.stocks
#
# Cle : magasin_id + produit_id + date_stock
# Cette combinaison doit etre unique dans chaque snapshot.
# =============================================================================

from pyspark import pipelines as dp
from pyspark.sql.functions import col, expr

from pipelines._common import (
    SOURCE_ID,
    read_batch,
    add_source_id,
)


# 1. PREPARATION DU SNAPSHOT BRONZE

@dp.temporary_view(name="v_stocks_snapshot")
def v_stocks_snapshot():

    df = (
        read_batch(spark, "stocks")
        .select(
            col("stock_id").cast("string").alias("stock_id"),
            col("magasin_id").cast("string").alias("magasin_id"),
            col("produit_id").cast("string").alias("produit_id"),
            col("date_stock").cast("date").alias("date_stock"),
            col("quantite_stock").cast("decimal(14,3)").alias("quantite_stock"),
            col("quantite_reservee").cast("decimal(14,3)").alias("quantite_reservee"),
            col("seuil_alerte").cast("decimal(14,3)").alias("seuil_alerte"),
        )
    )

    return add_source_id(df, SOURCE_ID)


# 2. TABLE INTERMEDIAIRE SANS DQ + CDF

dp.create_streaming_table(
    name="stocks_snapshot_stage",
    comment="Technique - Snapshot stocks traite par AUTO CDC FROM SNAPSHOT",
    table_properties={
        "delta.enableChangeDataFeed": "true"
    },
)


# 3. AUTO CDC FROM SNAPSHOT

dp.create_auto_cdc_from_snapshot_flow(
    target="stocks_snapshot_stage",
    source="v_stocks_snapshot",
    keys=["magasin_id", "produit_id", "date_stock"],
    stored_as_scd_type=1,
    once=False,
)


# 4. LECTURE CDF

@dp.temporary_view(name="v_stocks_cdf")
def v_stocks_cdf():

    return (
        spark.readStream
        .option("readChangeFeed", "true")
        .table("stocks_snapshot_stage")
        .filter(
            col("_change_type").isin(
                "insert",
                "update_postimage",
                "delete",
            )
        )
    )


# 5. TABLE FINALE AVEC REGLES DE QUALITE

dp.create_streaming_table(
    name="stocks",
    comment="Retail - Stocks nettoyes et controles - Silver",

    expect_all_or_fail={
        "magasin_id_not_null": "magasin_id IS NOT NULL",
        "produit_id_not_null": "produit_id IS NOT NULL",
        "date_stock_not_null": "date_stock IS NOT NULL",
    },

    expect_all={
        "quantite_stock_valid":
            "quantite_stock IS NOT NULL AND quantite_stock >= 0",

        "quantite_reservee_valid":
            "quantite_reservee IS NOT NULL AND quantite_reservee >= 0",

        "seuil_alerte_valid":
            "seuil_alerte IS NULL OR seuil_alerte >= 0",

        "reserve_le_stock":
            "quantite_reservee <= quantite_stock",
    },
)


# 6. AUTO CDC VERS LA TABLE SILVER

dp.create_auto_cdc_flow(
    target="stocks",
    source="v_stocks_cdf",
    keys=["magasin_id", "produit_id", "date_stock"],

    sequence_by=col("_commit_version"),

    apply_as_deletes=expr("_change_type = 'delete'"),

    except_column_list=[
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
    ],

    stored_as_scd_type=1,
)
