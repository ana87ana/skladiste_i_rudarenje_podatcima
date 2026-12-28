from pyspark.sql.functions import col, lit, trim, initcap, monotonically_increasing_id, current_timestamp
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from spark_session import get_spark_session

def transform_producent_dim(mysql_producent_df, producent_df=None):
    spark = get_spark_session()

    # --- Step 1: Normalize MySQL producer data ---
    mysql_df = (
        mysql_producent_df
    .select(
        initcap(trim(col("name"))).alias("name"),
        trim(col("experience")).alias("experience")
    )
    .dropna(subset=["name", "experience"])
    .dropDuplicates(["name"])
    )

    # --- Step 2: Extract and normalize from TV show CSV ---
    if producent_df:
        producent_df_cleaned = (
            producent_df
    .select(
        initcap(trim(col("`created_by.name`"))).alias("name"),
        trim(col("producer_experience")).alias("experience")
    )
    .dropna(subset=["name", "experience"])
    .dropDuplicates(["name"])
        )

        # --- Step 3: Combine both sources ---
        combined_df = mysql_df.select("name", "experience").unionByName(producent_df_cleaned)
        combined_df = combined_df.dropDuplicates(["name", "experience"])
    else:
        combined_df = mysql_df.select("name", "experience")

    # --- Step 4: Add surrogate key and versioning ---
    window = Window.orderBy("name", "experience")
    final_df = (
        combined_df
        .withColumn("producent_tk", row_number().over(window))
        .withColumn("version", lit(1))
        .withColumn("date_from", current_timestamp())
        .withColumn("date_to", lit(None).cast("timestamp"))
        .select("producent_tk", "version", "date_from", "date_to", "name", "experience")
    )

    #assert final_df.count() == 19231, "Number of producers from step one of the project."
    return final_df
