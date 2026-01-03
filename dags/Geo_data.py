import requests
import json
import sys
sys.path.insert(0, '..')  # Add parent directory to path for importing patches
import airflow_windows_patch  # Apply Windows compatibility patch
import airflow_logging_patch   # Apply logging configuration patch

import airflow 
from airflow.sdk import Asset, dag, task, get_current_context
import pendulum
import requests
import json
import airflow.providers.postgres.hooks.postgres as postgres_hook

from airflow import DAG

api_key = '********************************************'  # Replace with your actual FRED API key
POSTGRES_CONN_ID = 'postgres_default'

DEFAULT_ARGS = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'start_date': pendulum.now('UTC').subtract(days=1)
} 

with DAG(dag_id = 'geodata_etl_pipeline',
         default_args = DEFAULT_ARGS,
         schedule = '@daily',
         catchup = False) as dag:

    @task()  #decorator to define a task
    def fetch_geo_fred_data():
        base_url = 'https://api.stlouisfed.org/fred/tags'
        params = {
            'api_key': api_key,
            'file_type': 'json'
            #'limit': 1000  # Get maximum results
        }
        response = requests.get(base_url, params=params)
        #print(f"Status Code: {response.status_code}")
        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"API request failed with status code {response.status_code}")

        

    @task()
    def process_geo_fred_data(response):
        if response:
            tags_all = response
            all_tags_list = []

            for tag in tags_all.get('tags', []):
                all_tags_list.append({
                    'name': tag.get('name'),
                    'group_id': tag.get('group_id'),
                    'popularity': tag.get('popularity'),
                    'series_count': tag.get('series_count'),
                    'notes': tag.get('notes')
                })
            return all_tags_list

    @task()
    def store_geo_fred_data(processed_data):
        """Load transformed data into PostgreSQL."""
        pg_hook = postgres_hook.PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        # Create table if it doesn't exist
        cursor.execute( """
CREATE TABLE IF NOT EXISTS fred_tags (
    tag_id SERIAL PRIMARY KEY,
    name VARCHAR(255) UNIQUE NOT NULL,
    group_id VARCHAR(50),
    popularity INT,
    series_count INT,
    notes TEXT,
    created TIMESTAMP,
    inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
""")

        # Insert all tags from processed_data list
        for tag in processed_data:
            cursor.execute("""
            INSERT INTO fred_tags (name, group_id, popularity, series_count, notes)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (name) DO UPDATE SET
                group_id = EXCLUDED.group_id,
                popularity = EXCLUDED.popularity,
                series_count = EXCLUDED.series_count,
                notes = EXCLUDED.notes,
                inserted_at = CURRENT_TIMESTAMP
            """, (
                tag.get('name'),
                tag.get('group_id'),
                tag.get('popularity'),
                tag.get('series_count'),
                tag.get('notes')
            ))

        conn.commit()
        cursor.close()
        conn.close()
        print(f"Successfully inserted {len(processed_data)} tags into database")

    ## DAG Worflow- ETL Pipeline
    geo_fred_data= fetch_geo_fred_data()
    transformed_data=process_geo_fred_data(geo_fred_data)
    store_geo_fred_data(transformed_data)

        
    




    

