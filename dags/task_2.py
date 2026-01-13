from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
import pandas as pd
import requests
from datetime import datetime

URL = "https://fakestoreapi.com/products"


def extract_data_api():
    response = requests.get(URL, timeout=10)
    response.raise_for_status()
    return response.json()   


def transform_data(ti):
    raw_data = ti.xcom_pull(task_ids="extract_data")

    df = pd.json_normalize(raw_data)

    df = df[
        ["id", "price", "description", "category", "rating.rate"]
    ]

    df.rename(columns={"rating.rate": "rating"}, inplace=True)

    df = df.where(pd.notnull(df), None)

    return list(df.itertuples(index=False, name=None))


def load_data(ti):
    rows = ti.xcom_pull(task_ids="transform_data")

    hook = PostgresHook(postgres_conn_id="postgres_dw")

    hook.insert_rows(
        table="products",
        rows=rows,
        target_fields=["id", "price", "description", "category", "rating"]
    )


with DAG(
    dag_id="etl_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@weekly",
    catchup=False,
) as dag:

    create_table = PostgresOperator(
        task_id="create_table",
        postgres_conn_id="tutorial_pg_conn",
        sql="""
        CREATE TABLE IF NOT EXISTS products (
            id INT,
            price NUMERIC(10,2),
            description TEXT,
            category VARCHAR(100),
            rating NUMERIC(2,1)
        );
        """
    )

    extract = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data_api
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data
    )

    load = PythonOperator(
        task_id="load_data",
        python_callable=load_data
    )

    create_table >> extract >> transform >> load
