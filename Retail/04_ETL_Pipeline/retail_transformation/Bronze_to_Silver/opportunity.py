from pyspark import pipelines as dp
from pyspark.sql import functions as F


# =============================================================================
# OPPORTUNITY - BRONZE SALESFORCE -> SILVER
# Lecture streaming + standardisation generique + regles de qualite (DQ)
# =============================================================================

@dp.table(
    name="retail_q.retail_silver.opportunity",
    comment="Retail - Opportunites Salesforce standardisees avec regles de qualite - Silver",
)

# Regle DQ avec rejet des lignes invalides
@dp.expect_or_drop("valid_id", "id IS NOT NULL")

# Regles DQ de controle : ligne conservee, violation journalisee
@dp.expect("valid_name", "name IS NOT NULL")
@dp.expect("valid_amount", "amount IS NULL OR amount >= 0")
@dp.expect("valid_probability", "probability IS NULL OR (probability >= 0 AND probability <= 100)")

# Etapes alignees sur le picklist reel de la source (7 valeurs constatees :
# Negotiation/Review, Closed Won, Qualification, Proposal/Price Quote,
# Needs Analysis, Prospecting, Closed Lost)
@dp.expect("valid_stage",
           "stage_name IN ('Prospecting','Qualification','Needs Analysis',"
           "'Value Proposition','Negotiation/Review','Proposal/Price Quote',"
           "'Closed Won','Closed Lost')")

def opportunity_clean():
    # Lecture de la table source en streaming
    # NB : la source est retail_q.salesforce.opportunity (le schema
    # salesforce_bronze n'existe pas dans retail_q)
    # Pas de skipChangeCommits : cette table n'a pas de colonnes SCD
    # __START_AT / __END_AT (verifie), elle ne recoit pas de mises a jour
    source_df = spark.readStream.table("retail_q.salesforce.opportunity")

    # Selection des colonnes commerciales principales avec nommage snake_case
    return source_df.select(
        # Identifiant Salesforce conserve tel quel
        F.col("Id").alias("id"),
        F.col("IsDeleted").alias("is_deleted"),

        # Reference au compte associe
        F.col("AccountId").alias("account_id"),

        # Standardisation du nom : suppression des espaces
        F.trim(F.col("Name")).alias("name"),
        F.col("Description").alias("description"),

        # Standardisation de l'etape : suppression des espaces
        F.trim(F.col("StageName")).alias("stage_name"),

        # Montant conserve tel quel
        F.col("Amount").alias("amount"),

        # Taille de l'affaire calculee a partir du montant
        # NB : on reference la colonne source "Amount" (pas l'alias "amount",
        # qui n'est pas encore defini dans ce select)
        # UNKNOWN si le montant est null, pour ne pas le classer en SMALL
        F.when(F.col("Amount").isNull(), F.lit("UNKNOWN"))
         .when(F.col("Amount") > 100000, F.lit("ENTERPRISE"))
         .when(F.col("Amount") > 25000, F.lit("MID_MARKET"))
         .otherwise(F.lit("SMALL")).alias("deal_size"),

        # Probabilite, date de cloture et type conserves tels quels
        F.col("Probability").alias("probability"),
        F.col("CloseDate").alias("close_date"),
        F.trim(F.col("Type")).alias("type"),

        # Prochaine etape et source du lead
        F.col("NextStep").alias("next_step"),
        F.trim(F.col("LeadSource")).alias("lead_source"),

        # Indicateurs de cloture et de gain
        F.col("IsClosed").alias("is_closed"),
        F.col("IsWon").alias("is_won"),

        # Categorie de prevision, proprietaire et horodatages
        F.col("ForecastCategory").alias("forecast_category"),
        F.col("OwnerId").alias("owner_id"),
        F.col("CreatedDate").alias("created_date"),
        F.col("LastModifiedDate").alias("last_modified_date"),
    )
