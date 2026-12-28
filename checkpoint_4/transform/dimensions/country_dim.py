import requests
import json
from pyspark.sql import Row
from pyspark.sql.functions import col, trim, initcap, lit, when, isnull, row_number, coalesce, current_timestamp
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, LongType
from spark_session import get_spark_session

def transform_country_dim(mysql_country_df, tv_show_df=None):
    spark = get_spark_session()

     # --- Step 1: Normalize MySQL country data ---
    mysql_df = (
        mysql_country_df
        .select(col("origin_country").alias("name"))  
        .withColumn("name", initcap(trim(col("name"))))  
        .dropDuplicates(["name"])  
    )

    # --- Step 2: Extract and normalize country from tv_show data ---
    tv_show_df_cleaned = (
            tv_show_df
            .select(col("origin_country").alias("name"))  
            .filter(col("name").isNotNull())  
            .withColumn("name", initcap(trim(col("name")))) 
            .dropDuplicates(["name"]) 
        )

    # --- Step 3: Combine both sources ---
    combined_df = mysql_df.unionByName(tv_show_df_cleaned).dropDuplicates(["name"])

    # --- Step 4: Add surrogate key and versioning ---
    window = Window.orderBy("name")

    final_df = (
        combined_df
        .withColumn("country_tk", row_number().over(window))
        .withColumn("version", lit(1))
        .withColumn("date_from", current_timestamp())
        .withColumn("date_to", lit(None).cast("timestamp"))
        .select("country_tk", "version", "date_from", "date_to", "name")
    )

    assert final_df.count() == 135, "Number of countries from step one of the project."
    return final_df

    
    
