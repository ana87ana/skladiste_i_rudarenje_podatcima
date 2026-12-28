from pyspark.sql.functions import col, trim, initcap, lit, row_number, current_timestamp
from pyspark.sql.window import Window
from spark_session import get_spark_session

def transform_viewer_dim(mysql_gledatelj_df, gledatelj_df=None):
    spark = get_spark_session()

    # --- Step 1: Normalize MySQL viewer data ---
    mysql_df = (
        mysql_gledatelj_df
        .select(
            col("id").alias("viewer_tk"),
            trim(col("age_limit")).alias("age_limit")
        )
        .dropna(subset=["age_limit"])
        .dropDuplicates(["age_limit"])
    )

    # --- Step 2: Normalize CSV viewer data ---
    if gledatelj_df:
        gledatelj_cleaned_df = (
            gledatelj_df
            .select(
                col("age_limit").alias("age_limit")  
            )
            .dropna(subset=["age_limit"])
            .dropDuplicates(["age_limit"])
        )

        combined_df = mysql_df.select("age_limit").unionByName(gledatelj_cleaned_df.select("age_limit"))
        combined_df = combined_df.dropDuplicates(["age_limit"])
    else:
        combined_df = mysql_df.select("age_limit")

    # --- Step 3: Add surrogate key and versioning ---
    window = Window.orderBy("age_limit")
    final_df = (
        combined_df
        .withColumn("viewer_tk", row_number().over(window))
        .withColumn("version", lit(1))
        .withColumn("date_from", current_timestamp())
        .withColumn("date_to", lit(None).cast("timestamp"))
        .select("viewer_tk", "version", "date_from", "date_to", "age_limit")
    )

    assert final_df.count() == 6, "Number of age limits from step one of the project."
    return final_df
