from pyspark.sql.functions import col, trim, initcap, lit, row_number, current_timestamp
from pyspark.sql.window import Window
from spark_session import get_spark_session

def transform_actor_dim(mysql_actor_df, glumac_df=None):
    spark = get_spark_session()

    # --- Step 1: Normalize MySQL actor data ---
    mysql_df = (
        mysql_actor_df
        .select(
            trim(col("name")).alias("name"),
            trim(col("type")).alias("type")
        )
        .withColumn("name", initcap(col("name")))
        .dropna(subset=["name", "type"])
        .dropDuplicates(["name", "type"])
    )

    # --- Step 2: Normalize CSV actor data ---
    if glumac_df:
        glumac_cleaned_df = (
            glumac_df
            .select(
                trim(col("main_actor")).alias("name"),
                trim(col("actor_type")).alias("type")
            )
            .withColumn("name", initcap(col("name")))
            .dropna(subset=["name", "type"])
            .dropDuplicates(["name", "type"])
        )

        combined_df = mysql_df.unionByName(glumac_cleaned_df).dropDuplicates(["name", "type"])
    else:
        combined_df = mysql_df

    # --- Step 3: Add surrogate key and versioning ---
    window = Window.orderBy("name", "type")
    final_df = (
        combined_df
        .withColumn("actor_tk", row_number().over(window))
        .withColumn("version", lit(1))
        .withColumn("date_from", current_timestamp())
        .withColumn("date_to", lit(None).cast("timestamp"))
        .select("actor_tk", "version", "date_from", "date_to", "name", "type")
    )

    assert final_df.count() == 100, "Number of actors from step one of the project."
    return final_df
