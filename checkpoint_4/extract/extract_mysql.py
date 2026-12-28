# extract/extract_mysql.py
from spark_session import get_spark_session

def extract_table(table_name):
    spark = get_spark_session("ETL_App")

    jdbc_url = "jdbc:mysql://localhost:3306/dw?allowPublicKeyRetrieval=true&useSSL=false"
    connection_properties = {
        "user": "root",
        "password": "root",
        "driver": "com.mysql.cj.jdbc.Driver"
    }

    df = spark.read.jdbc(url=jdbc_url, table=table_name, properties=connection_properties)
    return df

def extract_all_tables():
    return {
        "tv_serije": extract_table("tv_show"),
        "glumac": extract_table("glavni_glumac"),
        "datum": extract_table("tv_show"),
        "drzava": extract_table("tv_show"),
        "gledatelj": extract_table("gledatelj"),
        "produkcijska_tvrtka": extract_table("produkcijska_tvrtka"),
        "producent": extract_table("producent"),
    }