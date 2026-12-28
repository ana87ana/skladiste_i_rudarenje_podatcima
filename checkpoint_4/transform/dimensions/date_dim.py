from pyspark.sql.functions import col, trim, current_timestamp, lit, row_number
from pyspark.sql.window import Window
from spark_session import get_spark_session

def transform_date_dim(mysql_tv_show_df, csv_tv_show_df=None):
    spark = get_spark_session()

    # --- Step 1: Normalize MySQL data ---
    mysql_df = (
        mysql_tv_show_df
        .select("first_air_date", "last_air_date")
        .dropna()
        .dropDuplicates()
    )

    # --- Step 2: Normalize CSV data ---
    if csv_tv_show_df:
        csv_df = (
            csv_tv_show_df
            .select("first_air_date", "last_air_date")
            .dropna()
            .dropDuplicates()
        )
        combined_df = mysql_df.unionByName(csv_df).dropDuplicates()
    else:
        combined_df = mysql_df

    # --- Step 3: Add surrogate key and versioning ---
    window = Window.orderBy("first_air_date", "last_air_date")
    
    final_df = (
        combined_df
        .withColumn("date_tk", row_number().over(window))
        .withColumn("version", lit(1))
        .withColumn("date_from", current_timestamp())
        .withColumn("date_to", lit(None).cast("timestamp"))
        .select("date_tk", "version", "date_from", "date_to", "first_air_date", "last_air_date")
        .orderBy("date_tk")
    )

    return final_df
