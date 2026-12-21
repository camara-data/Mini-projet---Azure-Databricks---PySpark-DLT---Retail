from pyspark import pipelines as dp
from pyspark.sql import functions as F


# =============================================================================
# INVENTORY - BRONZE -> SILVER
# Lecture streaming + standardisation generique + regles de qualite (DQ)
# =============================================================================

@dp.table(
    name="retail_q.retail_silver.inventory",
    comment="Retail - Stocks standardises avec regles de qualite - Silver",
)

# Regle DQ avec rejet des lignes invalides
@dp.expect_or_drop("valid_inventory_id", "inventory_id IS NOT NULL")

# Regles DQ de controle : ligne conservee, violation journalisee
@dp.expect("valid_stock_quantity", "stock_quantity > 0")
@dp.expect("valid_product_id", "product_id IS NOT NULL")
@dp.expect("valid_store_id", "store_id IS NOT NULL")

def inventory_clean():
    # Lecture de la table source en streaming
    # (pas de skipChangeCommits : cette table n'a pas de colonnes SCD
    # __START_AT / __END_AT, elle ne recoit pas de mises a jour)
    source_df = spark.readStream.table("retail_q.postgres_bronze.inventory")

    # Selection des colonnes utiles avec standardisation
    return (
        source_df.select(
            # Identifiants et quantites conserves tels quels
            F.col("inventory_id"),
            F.col("product_id"),
            F.col("store_id"),
            F.col("stock_quantity"),
            F.col("reorder_level"),

            # Statut de stock calcule :
            # UNKNOWN si le stock ou le seuil de recomposition est null,
            # LOW_STOCK si le stock passe sous le seuil, sinon HEALTHY
            F.when(F.col("stock_quantity").isNull() | F.col("reorder_level").isNull(),
                   F.lit("UNKNOWN"))
             .when(F.col("stock_quantity") < F.col("reorder_level"),
                   F.lit("LOW_STOCK"))
             .otherwise(F.lit("HEALTHY")).alias("inventory_status"),

            # Standardisation de l'emplacement entrepot : suppression des espaces
            F.trim(F.col("warehouse_location")).alias("warehouse_location"),

            # Date de derniere mise a jour du stock conservee telle quelle
            F.col("last_stock_update"),
        )
    )
