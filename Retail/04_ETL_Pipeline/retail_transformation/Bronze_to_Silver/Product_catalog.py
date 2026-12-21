from pyspark import pipelines as dp
from pyspark.sql import functions as F


# =============================================================================
# PRODUCT_CATALOG - BRONZE -> SILVER
# Lecture streaming + standardisation generique + regles de qualite (DQ)
# =============================================================================

@dp.table(
    name="retail_q.retail_silver.product_catalog",
    comment="Retail - Catalogue produits standardise avec regles de qualite - Silver",
)

# Regles DQ avec rejet des lignes invalides
@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL AND LENGTH(TRIM(product_id)) > 0")
@dp.expect_or_drop("valid_product_name", "product_name IS NOT NULL AND LENGTH(TRIM(product_name)) > 0")
@dp.expect_or_drop("valid_launch_date", "launch_date IS NOT NULL")

# Regles DQ de controle : ligne conservee, violation journalisee
@dp.expect("valid_category", "category IS NOT NULL")
@dp.expect("valid_price", "unit_price > 0")
@dp.expect("valid_supplier", "supplier_name IS NOT NULL")

def product_catalog():
    return (
        # skipChangeCommits : la source est une table SCD-2 (colonnes
        # __START_AT / __END_AT) qui recoit des mises a jour ; on ignore les
        # commits de changement pour autoriser la lecture streaming en append
        spark.readStream
        .option("skipChangeCommits", "true")
        .table("retail_q.postgres_bronze.product_catalog")
        .select(
            # Standardisation de product_id : suppression des espaces + majuscules
            F.upper(F.trim(F.col("product_id"))).alias("product_id"),

            # Standardisation du nom : suppression des espaces + capitalisation
            F.initcap(F.trim(F.col("product_name"))).alias("product_name"),

            # Standardisation de la categorie : suppression des espaces + capitalisation
            F.initcap(F.trim(F.col("category"))).alias("category"),

            # Standardisation de la sous-categorie : trim + capitalisation,
            # valeur par defaut "Unknown" si null
            F.when(F.col("subcategory").isNotNull(),
                   F.initcap(F.trim(F.col("subcategory"))))
             .otherwise(F.lit("Unknown")).alias("subcategory"),

            # Standardisation de la marque : trim + capitalisation,
            # valeur par defaut "Unknown" si null
            F.when(F.col("brand").isNotNull(),
                   F.initcap(F.trim(F.col("brand"))))
             .otherwise(F.lit("Unknown")).alias("brand"),

            # Standardisation du prix : arrondi a 2 decimales
            F.round(F.col("unit_price"), 2).alias("unit_price"),

            # Standardisation du fournisseur : suppression des espaces + capitalisation
            F.initcap(F.trim(F.col("supplier_name"))).alias("supplier_name"),

            # Dates conservees telles quelles
            F.col("launch_date"),

            # Segmentation produit a partir du prix
            # (UNKNOWN si le prix est null, pour ne pas le classer en BUDGET)
            F.when(F.col("unit_price").isNull(), F.lit("UNKNOWN"))
             .when(F.col("unit_price") > 50000, F.lit("PREMIUM"))
             .when(F.col("unit_price") > 10000, F.lit("MID_RANGE"))
             .otherwise(F.lit("BUDGET")).alias("product_segment"),

            # Colonnes de suivi CDC (renommees)
            F.col("__START_AT").alias("start_at"),
            F.col("__END_AT").alias("end_at"),

            # is_active derive de end_at : null = enregistrement courant/actif
            F.when(F.col("__END_AT").isNull(), F.lit(True)).otherwise(F.lit(False)).alias("is_active"),

            # Horodatage de mise a jour conserve
            F.col("updated_at"),

            # Horodatage de traitement pour la piste d'audit
            F.current_timestamp().alias("processed_at"),
        )
    )
