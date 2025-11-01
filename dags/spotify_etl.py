from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import pandas as pd
from sqlalchemy import create_engine

POSTGRES_CONN = "postgresql+psycopg2://spotify_user:spotify_pass@postgres:5432/spotify_db"

def load_csv_to_postgres(file_path, table_name):
    print(f"Loading {file_path} into {table_name}")
    df = pd.read_csv(file_path)
    engine = create_engine(POSTGRES_CONN)
    df.to_sql(table_name, engine, if_exists='replace', index=False)
    print(f"Successfully loaded {file_path} into {table_name}")

with DAG(
    dag_id="spotify_etl",
    start_date=datetime(2025, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["spotify"]
) as dag:

    task_sp_artist = PythonOperator(
        task_id="load_sp_artist",
        python_callable=load_csv_to_postgres,
        op_args=["/opt/airflow/data/raw/sp_artist.csv", "sp_artist"]
    )

    task_sp_release = PythonOperator(
        task_id="load_sp_release",
        python_callable=load_csv_to_postgres,
        op_args=["/opt/airflow/data/raw/sp_release.csv", "sp_release"]
    )

    task_audio_features = PythonOperator(
        task_id="load_audio_features",
        python_callable=load_csv_to_postgres,
        op_args=["/opt/airflow/data/raw/audio_features.csv", "audio_features"]
    )

    task_sp_track = PythonOperator(
        task_id="load_sp_track",
        python_callable=load_csv_to_postgres,
        op_args=["/opt/airflow/data/raw/sp_track.csv", "sp_track"]
    )

    task_sp_artist_track = PythonOperator(
        task_id="load_sp_artist_track",
        python_callable=load_csv_to_postgres,
        op_args=["/opt/airflow/data/raw/sp_artist_track.csv", "sp_artist_track"]
    )

    task_sp_artist_release = PythonOperator(
        task_id="load_sp_artist_release",
        python_callable=load_csv_to_postgres,
        op_args=["/opt/airflow/data/raw/sp_artist_release.csv", "sp_artist_release"]
    )

    task_sp_artist >> [task_sp_release, task_audio_features] >> task_sp_track
    task_sp_track >> task_sp_artist_track
    task_sp_release >> task_sp_artist_release
