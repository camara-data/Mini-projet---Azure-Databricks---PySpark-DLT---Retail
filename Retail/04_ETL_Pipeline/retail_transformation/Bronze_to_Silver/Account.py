from pyspark import pipelines as dp
from pyspark.sql import functions as F


# =============================================================================
# ACCOUNT - BRONZE SALESFORCE -> SILVER
# Lecture streaming + standardisation generique + regles de qualite (DQ)
# =============================================================================

@dp.table(
    name="retail_q.retail_silver.account",
    comment="Retail - Comptes Salesforce standardises avec regles de qualite - Silver",
)

# Regle DQ avec rejet des lignes invalides
@dp.expect_or_drop("valid_id", "id IS NOT NULL")

# Regle DQ de controle : ligne conservee, violation journalisee
@dp.expect("valid_customer_name", "customer_name IS NOT NULL")

def account_clean():
    # Lecture de la table source en streaming
    # NB : la source est retail_q.salesforce.account (le schema
    # salesforce_bronze n'existe pas dans retail_q)
    # skipChangeCommits : la source est une table SCD-2 (colonnes
    # __START_AT / __END_AT) qui recoit des mises a jour ; on ignore les
    # commits de changement pour autoriser la lecture streaming en append
    source_df = (
        spark.readStream
        .option("skipChangeCommits", "true")
        .table("retail_q.salesforce.account")
    )

    # Selection des colonnes metier principales avec nommage snake_case
    return source_df.select(
        # Identifiant Salesforce conserve tel quel
        F.col("Id").alias("id"),
        F.col("IsDeleted").alias("is_deleted"),

        # Standardisation du nom : suppression des espaces + majuscules
        F.upper(F.trim(F.col("Name"))).alias("customer_name"),

        # Standardisation du type : suppression des espaces
        F.trim(F.col("Type")).alias("type"),

        # Reference au compte parent
        F.col("ParentId").alias("parent_id"),

        # Adresse de facturation
        F.col("BillingStreet").alias("billing_street"),
        F.col("BillingCity").alias("billing_city"),
        F.col("BillingState").alias("billing_state"),
        F.col("BillingPostalCode").alias("billing_postal_code"),
        F.col("BillingCountry").alias("billing_country"),

        # Adresse de livraison
        F.col("ShippingStreet").alias("shipping_street"),
        F.col("ShippingCity").alias("shipping_city"),
        F.col("ShippingState").alias("shipping_state"),
        F.col("ShippingPostalCode").alias("shipping_postal_code"),
        F.col("ShippingCountry").alias("shipping_country"),

        # Contact
        F.col("Phone").alias("phone"),
        F.col("Website").alias("website"),

        # Secteur d'activite : valeur par defaut "UNKNOWN" si null
        F.coalesce(F.col("Industry"), F.lit("UNKNOWN")).alias("industry"),

        # Chiffre d'affaires et effectifs conserves tels quels
        F.col("AnnualRevenue").alias("annual_revenue"),
        F.col("NumberOfEmployees").alias("number_of_employees"),
        F.col("Description").alias("description"),

        # Colonnes de suivi CDC (renommees)
        F.col("__START_AT").alias("start_at"),
        F.col("__END_AT").alias("end_at"),

        # is_active derive de end_at : null = enregistrement courant/actif
        F.when(F.col("__END_AT").isNull(), F.lit(True)).otherwise(F.lit(False)).alias("is_active"),
    )
