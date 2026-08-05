import os
import json
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

logger = logging.getLogger(__name__)


def noop():
    logger.info('noop task completed')


def main():
    pass


def load_env():
    pass


def create_data_pipeline_dag():
    default_args = {
        'owner': 'airflow',
        'depends_on_past': False,
        'email_on_failure': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=5),
    }

    with DAG(
        dag_id='ride_hailing_real_time_pipeline',
        default_args=default_args,
        description='An Airflow DAG for Kafka-to-Elasticsearch ingestion, enrichment, and KPI serving',
        schedule='*/5 * * * *',
        start_date=datetime(2025, 1, 1),
        catchup=False,
        tags=['ride_hailing', 'streaming', 'kpi', 'enrichment'],
    ) as dag:

        validate_schema = PythonOperator(
            task_id='validate_avro_schema',
            python_callable=noop,
        )

        register_schema = PythonOperator(
            task_id='register_schema',
            python_callable=noop,
        )

        produce_events = PythonOperator(
            task_id='produce_events',
            python_callable=noop,
        )

        enrich_stream = PythonOperator(
            task_id='enrich_stream',
            python_callable=noop,
        )

        write_kpis = PythonOperator(
            task_id='write_kpis_to_postgres',
            python_callable=noop,
        )

        validate_schema >> register_schema >> produce_events >> enrich_stream >> write_kpis

    return dag


dag = create_data_pipeline_dag()
