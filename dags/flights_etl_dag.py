"""
Flight Delays ETL Pipeline
Orchestrated with Apache Airflow
Author: Eugenia Mbuña
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import pandas as pd
import sqlite3
import requests
import os
import logging

# ── Config ────────────────────────────────────────────────────────────────────
DB_PATH = os.getenv("FLIGHTS_DB_PATH", "/tmp/flights.db")
DATA_URL = "https://raw.githubusercontent.com/jpatokal/openflights/master/data/routes.dat"

default_args = {
    "owner": "eugenia",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── Helpers ───────────────────────────────────────────────────────────────────

def extract_flights(**context):
    """Extract raw flight routes data from OpenFlights public dataset."""
    logging.info("Extracting flight routes data...")

    columns = [
        "airline", "airline_id", "source_airport", "source_airport_id",
        "dest_airport", "dest_airport_id", "codeshare", "stops", "equipment"
    ]

    df = pd.read_csv(DATA_URL, header=None, names=columns, na_values=["\\N"])
    df["ingestion_timestamp"] = datetime.utcnow().isoformat()
    df["batch_date"] = context["ds"]

    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    df.to_sql("raw_flights", conn, if_exists="replace", index=False)
    conn.close()

    logging.info(f"Extracted {len(df)} flight routes.")
    return len(df)


def validate_data(**context):
    """Basic data quality checks on raw data."""
    conn = sqlite3.connect(DB_PATH)
    df = pd.read_sql("SELECT * FROM raw_flights", conn)
    conn.close()

    total = len(df)
    nulls_airline = df["airline"].isnull().sum()
    nulls_source = df["source_airport"].isnull().sum()
    nulls_dest = df["dest_airport"].isnull().sum()

    assert total > 0, "No data extracted — pipeline aborted."
    assert nulls_airline / total < 0.1, f"Too many null airlines: {nulls_airline}"
    assert nulls_source / total < 0.1, f"Too many null source airports: {nulls_source}"
    assert nulls_dest / total < 0.1, f"Too many null dest airports: {nulls_dest}"

    logging.info(f"Validation passed. Total rows: {total}")


def transform_flights(**context):
    """Clean and transform raw flight data into analytics-ready tables."""
    conn = sqlite3.connect(DB_PATH)
    df = pd.read_sql("SELECT * FROM raw_flights", conn)

    # Clean
    df = df.dropna(subset=["airline", "source_airport", "dest_airport"])
    df["airline"] = df["airline"].str.strip().str.upper()
    df["source_airport"] = df["source_airport"].str.strip().str.upper()
    df["dest_airport"] = df["dest_airport"].str.strip().str.upper()
    df["is_direct"] = (df["stops"] == 0).astype(int)
    df["route"] = df["source_airport"] + " → " + df["dest_airport"]
    df["transformed_at"] = datetime.utcnow().isoformat()

    df.to_sql("stg_flights", conn, if_exists="replace", index=False)

    # Aggregated mart: routes per airline
    mart = (
        df.groupby("airline")
        .agg(
            total_routes=("route", "count"),
            direct_routes=("is_direct", "sum"),
            unique_destinations=("dest_airport", "nunique"),
        )
        .reset_index()
    )
    mart["direct_ratio"] = (mart["direct_routes"] / mart["total_routes"]).round(4)
    mart.to_sql("mart_airline_routes", conn, if_exists="replace", index=False)

    conn.close()
    logging.info(f"Transformed {len(df)} rows. Mart: {len(mart)} airlines.")


def load_summary(**context):
    """Log final pipeline summary."""
    conn = sqlite3.connect(DB_PATH)
    total = pd.read_sql("SELECT COUNT(*) as n FROM stg_flights", conn).iloc[0]["n"]
    top5 = pd.read_sql(
        "SELECT airline, total_routes FROM mart_airline_routes ORDER BY total_routes DESC LIMIT 5",
        conn,
    )
    conn.close()

    logging.info(f"Pipeline complete. Total clean routes: {total}")
    logging.info(f"Top 5 airlines by routes:\n{top5.to_string(index=False)}")


# ── DAG Definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="flights_etl_pipeline",
    default_args=default_args,
    description="ETL pipeline for flight routes data using Airflow + SQLite",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "flights", "portfolio"],
) as dag:

    extract = PythonOperator(
        task_id="extract_flights",
        python_callable=extract_flights,
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
    )

    transform = PythonOperator(
        task_id="transform_flights",
        python_callable=transform_flights,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt_project && dbt run --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt_project && dbt test --profiles-dir .",
    )

    load = PythonOperator(
        task_id="load_summary",
        python_callable=load_summary,
    )

    extract >> validate >> transform >> dbt_run >> dbt_test >> load
