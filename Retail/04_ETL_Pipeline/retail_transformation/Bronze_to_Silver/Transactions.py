from pyspark import pipelines as dp
from pyspark.sql import functions as F


# =============================================================================
# TRANSACTIONS - BRONZE BLOB (CSV) -> SILVER
# Lecture batch + standardisation generique + regles de qualite (DQ)
# NB : lecture batch (spark.read.table) car la source est chargee par le
# notebook Blob_to_bronze (Auto Loader autonome, hors pipeline) ; le dataset
# silver est donc une vue materialisee, rafraichie a chaque mise a jour.
# =============================================================================

@dp.table(
    name="retail_q.retail_silver.transactions",
    comment="Retail - Transactions standardisees avec regles de qualite - Silver",
)

# Regle DQ avec rejet des lignes invalides
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")

# Regles DQ de controle : ligne conservee, violation journalisee
@dp.expect("valid_quantity", "quantity > 0")
@dp.expect("valid_selling_price", "selling_price >= 0")
@dp.expect("valid_discount_amount", "discount_amount >= 0")
@dp.expect("valid_product_id", "product_id IS NOT NULL")

# Modes de paiement alignes sur les valeurs reelles de la source
# (5 valeurs constatees : Cash, Card, UPI, Net Banking, Crypto)
@dp.expect("valid_payment_mode",
           "payment_mode IN ('UPI','Card','Cash','Net Banking','Crypto')")

def transactions_clean():
    # Lecture de la table source en batch (table geree chargee hors pipeline)
    source_df = spark.read.table("retail_q.blob_bronze.transactions")

    # Selection des colonnes utiles (exclusion de _rescued_data)
    # avec standardisation generique
    return source_df.select(
        # Identifiants conserves tels quels
        F.trim(F.col("transaction_id")).alias("transaction_id"),

        # Nom de l'opportunite associee : suppression des espaces
        F.trim(F.col("opportunity_name")).alias("opportunity_name"),

        F.trim(F.col("product_id")).alias("product_id"),
        F.col("store_id").alias("store_id"),

        # Quantite et prix unitaire : cast defensif en entier
        F.col("quantity").cast("int").alias("quantity"),
        F.col("selling_price").cast("int").alias("selling_price"),

        # Montant brut = quantite x prix unitaire
        # NB : on reference les colonnes source (pas les alias du select)
        (F.col("quantity").cast("int") * F.col("selling_price").cast("int"))
            .alias("gross_amount"),

        # Remise conservee telle quelle
        F.col("discount_amount").cast("int").alias("discount_amount"),

        # Conversion de l'horodatage texte en timestamp
        # Format verifie sur la source : "21-Apr-2026 07.35.51 AM"
        F.to_timestamp(F.col("transaction_timestamp"), "dd-MMM-yyyy hh.mm.ss a")
            .alias("transaction_timestamp"),

        # Mode de paiement et canal de vente : suppression des espaces
        F.trim(F.col("payment_mode")).alias("payment_mode"),
        F.trim(F.col("sales_channel")).alias("sales_channel"),
    )
