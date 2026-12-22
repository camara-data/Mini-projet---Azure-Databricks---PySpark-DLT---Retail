from pyspark import pipelines as dp
from pyspark.sql import functions as F


# =============================================================================
# FACT_SALES - SILVER -> GOLD
# Table de faits des ventes : transactions enrichies des opportunites
# Lecture batch des vues materialisees silver -> vue materialisee gold
# =============================================================================

@dp.table(
    name="retail_q.retail_gold.fact_sales",
    comment="Retail - Table de faits des ventes (transactions x opportunites) - Gold",
)

# Regle DQ avec rejet des lignes invalides
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")

# Regles DQ de controle : ligne conservee, violation journalisee
# (memes regles que la couche silver transactions, pour tracer les
# anomalies jusqu'au gold)
@dp.expect("valid_quantity", "quantity > 0")
@dp.expect("valid_selling_price", "selling_price >= 0")
@dp.expect("valid_discount_amount", "discount_amount >= 0")

def fact_sales():
    # Lecture batch des tables silver (vues materialisees du meme pipeline)
    transactions_df = spark.read.table("retail_q.retail_silver.transactions")
    opportunity_df = spark.read.table("retail_q.retail_silver.opportunity")

    # Jointure gauche transactions -> opportunites sur le nom d'affaire
    # NB : unicite des noms d'opportunite verifiee en silver (100/100)
    # et 1100/1100 transactions trouvent leur opportunite -> pas
    # d'eclatement de jointure ni de lignes orphelines
    joined_df = transactions_df.alias("t").join(
        opportunity_df.alias("o"),
        F.upper(F.trim(F.col("t.opportunity_name")))
            == F.upper(F.trim(F.col("o.name"))),
        how="left",
    )

    # Selection des colonnes metier : dimensions, mesures et horodatages
    return joined_df.select(
        # Cle de la transaction et references
        F.col("t.transaction_id").alias("transaction_id"),
        F.col("t.opportunity_name").alias("opportunity_name"),
        F.col("t.product_id").alias("product_id"),
        # Cle magasin remapee : codes « S001 »…« S005 » -> identifiants numeriques « 1 »…« 5 » (format de dim_magasin.magasin_id)
        F.regexp_replace(F.col("t.store_id"), r"^S0*", "").alias("store_id"),

        # Mesures de la transaction
        F.col("t.quantity").alias("quantity"),
        F.col("t.selling_price").alias("selling_price"),
        F.col("t.gross_amount").alias("gross_amount"),
        F.col("t.discount_amount").alias("discount_amount"),
        # Montant net = montant brut - remise
        (F.col("t.gross_amount") - F.col("t.discount_amount"))
            .alias("net_amount"),

        # Horodatage de la transaction + date calendairique
        F.col("t.transaction_timestamp").alias("transaction_timestamp"),
        F.col("t.transaction_timestamp").cast("date")
            .alias("transaction_date"),

        # Dimensions paiement et canal
        F.col("t.payment_mode").alias("payment_mode"),
        F.col("t.sales_channel").alias("sales_channel"),

        # Attributs de l'opportunite associee (null si non trouvee)
        F.col("o.name").alias("opportunity_matched_name"),
        F.col("o.stage_name").alias("stage_name"),
        F.col("o.owner_id").alias("owner_id"),
        F.col("o.amount").alias("opportunity_amount"),
        # Compte client associe a l'opportunite
        F.col("o.account_id").alias("customer_id"),
    )
