from airflow.decorators import dag, task
from airflow.providers.http.operators.http import HttpOperator
from datetime import datetime
from airflow.providers.postgres.hooks.postgres import PostgresHook
import json

# Define our DAG.

@dag(
    dag_id='nasa-apod-data',
    start_date = datetime(2025,1,1),
    schedule = '@daily',
    catchup=False
)

def nasa_apod_etl():

    # 1. Create table if not exists
    @task
    def create_table():
        postgres_hook = PostgresHook(postgres_conn_id = 'my_connection')

        create_table_sql = """
            CREATE TABLE IF NOT EXISTS nasa_apod (
                id SERIAL PRIMARY KEY,
                title VARCHAR(255),
                date DATE ,
                explanation TEXT,
                url TEXT,
                media_type VARCHAR(50)
            );
        """

        #Execute SQL query.
        postgres_hook.run(create_table_sql)

    # 2. Fetch data from NASA APOD API
    # API = https://api.nasa.gov/planetary/apod?api_key=MevUb1ibZlzeanMUywXePyNJ3PK0FgPZeBQgkw7N

    extract_data = HttpOperator(
        task_id = 'extract_data',
        http_conn_id = 'nasa_api',
        endpoint = 'planetary/apod',
        method = 'GET',
        data = {'api_key':"{{conn.nasa_api.extra_dejson.api_key}}"},
        response_filter = lambda response: response.json()
    )

    # 3. Transform the data.
    @task
    def transform_data(response):
        apod_data = {
            'title': response.get('title',''),
            'date': response.get('date',''),
            'explanation': response.get('explanation',''),
            'url': response.get('url',''),
            'media_type': response.get('media_type','') 
        }
        return apod_data
    
    # 4. Load data into Postgres
    @task
    def load_data(apod_data):
        postgres_hook = PostgresHook(postgres_conn_id = 'my_connection')

        insert_sql = """
            INSERT INTO nasa_apod (title, date, explanation, url, media_type)
            VALUES (%s, %s, %s, %s, %s);
        """

        # Execute SQL query.
        postgres_hook.run(insert_sql, parameters=(
            apod_data['title'],
            apod_data['date'],
            apod_data['explanation'],
            apod_data['url'],
            apod_data['media_type']
        ))

    # Define task dependencies.
    create_table() >> extract_data
    api_response = extract_data.output
    transform_data_task = transform_data(api_response)
    load_data(transform_data_task)


nasa_apod_etl()