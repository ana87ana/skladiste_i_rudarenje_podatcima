from pyspark.sql.functions import col, trim, initcap, row_number
from pyspark.sql.window import Window

def transform_tv_show_fact(
    raw_data,
    dim_actor_df,
    dim_viewer_df,
    dim_date_df,
    dim_country_df,
    dim_producer_df,
    dim_production_company_df
):
    tv_show_df = raw_data["tv_serije"]
    csv_tv_show_df = raw_data.get("csv_tv_serije")

    # Normalize MySQL tv_show data
    mysql_df = (
        tv_show_df
        .withColumn("name", initcap(trim(col("name"))))
        .select(
            col("glavni_glumac_fk").alias("actor_id"),
            col("gledatelj_fk").alias("viewer_id"),
            col("first_air_date").alias("first_date"),
            col("last_air_date").alias("last_date"),
            col("origin_country").alias("country_id"),
            col("producent_fk").alias("producer_id"),
            col("produkcijska_tvrtka_fk").alias("production_company_id"),
            col("vote_count").cast("float"),
            col("vote_average").cast("float"),
            col("popularity").cast("float"),
            col("number_of_episodes").cast("float"),
            col("number_of_seasons").cast("float"),
            col("name"),
            col("in_production").cast("boolean"),
            col("status").cast("string")
        )
    )

    # Normalize CSV tv_show data if present
    if csv_tv_show_df:
        csv_df = (
            csv_tv_show_df
            .withColumn("original_name", initcap(trim(col("name"))))
            .select(
                col("`main_actor.id`").alias("actor_id"),
                col("`age_limit.id`").alias("viewer_id"),
                col("first_air_date").alias("first_date"),
                col("last_air_date").alias("last_date"),
                col("origin_country").alias("country_id"),
                col("`created_by.id`").alias("producer_id"),
                col("`production_companies.id`").alias("production_company_id"),
                col("vote_count").cast("float"),
                col("vote_average").cast("float"),
                col("popularity").cast("float"),
                col("number_of_episodes").cast("float"),
                col("number_of_seasons").cast("float"),
                col("name"),
                col("in_production").cast("boolean"),
                col("status").cast("string")
            )
        )
    else:
        csv_df = None

    # Merge both sources
    combined_df = mysql_df
    if csv_df:
        combined_df = combined_df.unionByName(csv_df)

    # Join with dimensions
    fact_df = (
        combined_df.alias("s")
        .join(dim_actor_df.alias("a"), col("s.actor_id") == col("a.actor_tk"), "left")
        .join(dim_viewer_df.alias("v"), col("s.viewer_id") == col("v.viewer_tk"), "left")
        .join(dim_date_df.alias("d1"), col("s.first_date") == col("d1.date_tk"), "left")
        .join(dim_date_df.alias("d2"), col("s.last_date") == col("d2.date_tk"), "left")
        .join(dim_country_df.alias("c"), trim(initcap(col("s.country_id"))) == col("c.name"), "left")
        .join(dim_producer_df.alias("pr"), col("s.producer_id") == col("pr.producent_tk"), "left")
        .join(dim_production_company_df.alias("pc"), col("s.production_company_id") == col("pc.production_company_tk"), "left")
        .select(
            col("a.actor_tk"),
            col("v.viewer_tk"),
            col("d1.date_tk").alias("first_air_date_tk"),
            col("d2.date_tk").alias("last_air_date_tk"),
            col("c.country_tk"),
            col("pr.producent_tk"),
            col("pc.production_company_tk"),
            col("s.vote_count"),
            col("s.vote_average"),
            col("s.popularity"),
            col("s.number_of_episodes"),
            col("s.number_of_seasons"),
            col("s.name"),
            col("s.in_production"),
            col("s.status")
        )
    )

    fact_df = fact_df.withColumn(
        "fact_tv_show_tk",
        row_number().over(Window.orderBy("name", "first_air_date_tk"))
    )
    
    assert fact_df.count() == 65967, "Number of tv shows from step one of the project."
    return fact_df
