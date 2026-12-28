from pyspark.sql.functions import col, trim, initcap, lit, rand, when, row_number, current_timestamp
from pyspark.sql.window import Window
from spark_session import get_spark_session

def transform_production_company_dim(mysql_prodco_df, produkcijska_tvrtka_df=None):
    spark = get_spark_session()

    # --- Step 1: Normalize MySQL production company data ---
    mysql_df = (
        mysql_prodco_df
        .select(
            col("id").alias("production_company_tk"),
            initcap(trim(col("name"))).alias("name"),
            initcap(trim(col("origin_country"))).alias("origin_country")
        )
        .dropna(subset=["name", "origin_country"])
        .dropDuplicates(["name", "origin_country"])
    )

    # --- Step 2: Normalize CSV production company data ---
    if produkcijska_tvrtka_df:
        produkcijska_tvrtka_df_cleaned = (
            produkcijska_tvrtka_df
            .select(
                initcap(trim(col("`production_companies.name`"))).alias("name"),
                initcap(trim(col("`production_companies.origin_country`"))).alias("origin_country")
            )
            .dropna(subset=["name", "origin_country"])
            .dropDuplicates(["name", "origin_country"])
        )

        # Combine both sources
        combined_df = mysql_df.select("name", "origin_country").unionByName(produkcijska_tvrtka_df_cleaned.select("name", "origin_country"))
        combined_df = combined_df.dropDuplicates(["name", "origin_country"])
    else:
        combined_df = mysql_df.select("name", "origin_country")

    # --- Step 3: Add surrogate key and versioning ---
    window = Window.orderBy("name", "origin_country")
    final_df = (
        combined_df
        .withColumn("production_company_tk", row_number().over(window))
        .withColumn("version", lit(1))
        .withColumn("date_from", current_timestamp())
        .withColumn("date_to", lit(None).cast("timestamp"))
        .select("production_company_tk", "version", "date_from", "date_to", "name", "origin_country")
    )
    #assert final_df.count() == 13573, "Number of production companies from step one of the project."
    return final_df