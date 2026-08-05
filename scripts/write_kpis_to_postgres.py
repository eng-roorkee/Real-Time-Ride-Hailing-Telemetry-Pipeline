import os
import json
import logging
from datetime import datetime

import pandas as pd
from elasticsearch import Elasticsearch
import psycopg2
from psycopg2.extras import execute_values

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def get_es_client():
    es_url = os.getenv('ELASTICSEARCH_URL', 'http://elasticsearch:9200')
    api_key = os.getenv('ELASTICSEARCH_API_KEY')
    if api_key:
        return Elasticsearch(hosts=[es_url], api_key=api_key)
    return Elasticsearch(hosts=[es_url])


def query_kpis(es, index):
    body = {
        'size': 0,
        'aggs': {
            'zones': {
                'terms': {'field': 'city_zone.keyword', 'size': 20},
                'aggs': {
                    'active_drivers': {'cardinality': {'field': 'driver_id.keyword'}},
                    'avg_fare': {'avg': {'field': 'fare_usd'}},
                },
            }
        }
    }
    resp = es.search(index=index, body=body)
    buckets = resp['aggregations']['zones']['buckets']
    rows = []
    now = datetime.utcnow().isoformat() + 'Z'
    for bucket in buckets:
        rows.append((
            now,
            bucket['key'],
            bucket['active_drivers']['value'],
            bucket['avg_fare']['value'] if bucket['avg_fare']['value'] is not None else 0.0,
        ))
    return rows


def write_kpis_to_postgres(rows):
    pg_host = os.getenv('POSTGRES_HOST', 'postgres')
    pg_port = int(os.getenv('POSTGRES_PORT', '5432'))
    pg_db = os.getenv('POSTGRES_DB', 'airflow')
    pg_user = os.getenv('POSTGRES_USER', 'airflow')
    pg_password = os.getenv('POSTGRES_PASSWORD', 'airflow')

    conn = psycopg2.connect(
        host=pg_host,
        port=pg_port,
        dbname=pg_db,
        user=pg_user,
        password=pg_password,
    )
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                '''
                CREATE TABLE IF NOT EXISTS ride_hailing_kpis (
                    collected_at timestamptz NOT NULL,
                    city_zone text NOT NULL,
                    active_drivers integer NOT NULL,
                    avg_fare numeric NOT NULL,
                    PRIMARY KEY (collected_at, city_zone)
                )
                '''
            )
            execute_values(
                cur,
                '''
                INSERT INTO ride_hailing_kpis (collected_at, city_zone, active_drivers, avg_fare)
                VALUES %s
                ON CONFLICT (collected_at, city_zone) DO UPDATE
                  SET active_drivers = EXCLUDED.active_drivers,
                      avg_fare = EXCLUDED.avg_fare
                ''',
                rows,
            )
    conn.close()


def main():
    es = get_es_client()
    rows = query_kpis(es, os.getenv('ES_INDEX', 'ride_hailing_telemetry'))
    if not rows:
        logger.info('No KPI rows found in Elasticsearch.')
        return
    write_kpis_to_postgres(rows)
    logger.info(f'Wrote {len(rows)} KPI rows to PostgreSQL.')


if __name__ == '__main__':
    main()
