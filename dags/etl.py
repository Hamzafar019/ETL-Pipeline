from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
# from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import json

with DAG(
    dag_id='nasa_apod_postgres',
    start_date=datetime.now() - timedelta(days=1),
    schedule='@daily',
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
    extract_apod=HttpOperator(
        task_id='extract_apod',
        http_conn_id='nasa_api', # connection id defined in Airflow for NASA setup
        endpoint='planetary/apod', # NASA API endpoint for APOD
        method='GET',
        data={"api_key":"{{ conn.nasa_api.extra_dejson.api_key }}"}, # using API key from the connection
        response_filter=lambda response:response.json(), # Convert response to json
        
    )
    # step:3 transform the data(pick the information that needed to be saved)
    @task
    def transform_apod_data(response):
        apod_data={
            'title' : response.get('title',''),
            'explanation' : response.get('explanation',''),
            'url' : response.get('url',''),
            'date' : response.get('date',''),
            'media_type' : response.get('media_type',''),
        }
        return apod_data
    
    # step:4 loadthe data into Postgres Sql
    @task
    def load_data_to_postgres(apod_data):
        postgres_hook=PostgresHook(postgres_conn_id='my_postgres_connection')

        insert_query="""
        INSERT INTO apod_data (title, explanation, url, date, media_type)
        VALUES (%s, %s, %s, %s, %s)
        """

        postgres_hook.run(insert_query, parameters=(
            apod_data['title'],
            apod_data['explanation'],
            apod_data['url'],
            apod_data['date'],
            apod_data['media_type'],
        ))

    # step:5 Verify the data DBViewer

    # step:6 Task Dependencies
    # Extract
    create_table() >> extract_apod
    api_response=extract_apod.output
    # Transform
    transformed_data=transform_apod_data(api_response)
    # Load
    load_data_to_postgres(transformed_data)

