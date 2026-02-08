from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.dates import days_ago
import json

with DAG(
    dag_id='nasa_apod_postgres',
    start_date=days_ago(1),
    schedule_interval='@daily',
    catchup=False
) as dag:
    
    # step:1 create table in not exits

    @task
    def create_table():
        # initialize PostGresHook
        postgres_hook=PostgresHook(postgres_conn_id="my_postgres_connection")

        # query to create the table
        create_table_query="""
        CREATE TABLE IF NOT EXISTS apod_data(
            id SERIAL PRIMARY KEY,
            title VARCHAR(255),
            explanation TEXT,
            url TEXT,
            date DATE,
            media_type VARCHAR(50)
        );
        """

        # execute the table creation query
        postgres_hook.run(create_table_query)


    # step:2 extract NASA API Data(APOD)-Astronomy Picture of the Day
   # vm9ozXb1mIqKb6VWAi0jRj3GXL5aHDHhw8hfvuq7
    extract_apod=SimpleHttpOperator(
        task_id='extract_apod',
        http_conn_id='nasa_id', # connection id defined in Airflow for NASA setup
        endpoint='planetary/apod', # NASA API endpoint for APOD
        method='GET',
        data={"api_key":"{{conn.nasa_api.extra_dejson.api_key}}"}, # using API key from the connection
        response_filter=lambda response:response.json(), # Convert response to json
        
    )
    # step:3 transform the data(pick the information that needed to be saved)

    # step:4 loadthe data into Postgres Sql

    # step:5 Verify the data DBViewer

    # step:6 Task Dependencies
