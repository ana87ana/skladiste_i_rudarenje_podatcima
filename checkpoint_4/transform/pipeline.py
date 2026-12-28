from transform.dimensions.producent_dim import transform_producent_dim
from transform.dimensions.country_dim import transform_country_dim
from transform.facts.tv_shows_fact import transform_tv_show_fact  
from transform.dimensions.date_dim import transform_date_dim
from transform.dimensions.glavni_glumac_dim import transform_actor_dim
from transform.dimensions.gledatelj_dim import transform_viewer_dim
from transform.dimensions.produkcijska_tvrtka_dim import transform_production_company_dim

def run_transformations(raw_data):
        
    country_dim = transform_country_dim(
        raw_data["drzava"],
        raw_data.get("csv_tv_serije")
    )
    print("1️⃣ Country dimension complete")

    actor_dim = transform_actor_dim(
        raw_data["glumac"],
        raw_data.get("csv_tv_serije")
    )
    print("2️⃣ Actor dimension complete")

    viewer_dim = transform_viewer_dim(
        raw_data["gledatelj"],
        raw_data.get("csv_tv_serije")
    )
    print("3️⃣ Viewer dimension complete")

    producer_dim = transform_producent_dim(
        raw_data["producent"],
        raw_data.get("csv_tv_serije")
    )
    print("4️⃣ Producer dimension complete")

    production_company_dim = transform_production_company_dim(
        raw_data["produkcijska_tvrtka"],
        raw_data.get("csv_tv_serije")
    )
    print("5️⃣ Production company dimension complete")

    date_tv_dim = transform_date_dim(
        raw_data["tv_serije"],
        csv_tv_show_df=raw_data.get("csv_tv_serije")
    )
    print("6️⃣ Date dimension for TV shows complete")

    fact_tv_show = transform_tv_show_fact(
        raw_data,
        actor_dim,
        viewer_dim,
        date_tv_dim,
        country_dim,
        producer_dim,
        production_company_dim
    )
    print("6️⃣ TV show fact table complete")

    return {
        "dim_country": country_dim,
        "dim_actor": actor_dim,
        "dim_viewer": viewer_dim,
        "dim_producer": producer_dim,
        "dim_production_company": production_company_dim,
        "fact_tv_show": fact_tv_show
    }