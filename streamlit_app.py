import os
import pandas as pd
import streamlit as st
from elasticsearch import Elasticsearch
import psycopg2
import sqlalchemy


ES_URL = os.getenv('ELASTICSEARCH_URL', 'http://elasticsearch:9200')
ES_API_KEY = os.getenv('ELASTICSEARCH_API_KEY')
ES_INDEX = os.getenv('ES_INDEX', 'ride_hailing_telemetry')
DLQ_INDEX = os.getenv('ES_DLQ_INDEX', 'ride_hailing_telemetry_dlq')
POSTGRES_URL = os.getenv('POSTGRES_URL', 'postgresql://airflow:airflow@postgres:5432/airflow')
SHOW_PG_KPIS = os.getenv('SHOW_PG_KPIS', 'true').lower() in ('1', 'true', 'yes')


def create_es_client():
    if ES_API_KEY:
        return Elasticsearch(hosts=[ES_URL], api_key=ES_API_KEY)
    return Elasticsearch(hosts=[ES_URL])


def query_index(es, index, size=50):
    resp = es.search(index=index, size=size, sort='@timestamp:desc', query={'match_all': {}})
    records = [hit['_source'] for hit in resp['hits']['hits']]
    return pd.DataFrame(records)


def query_postgres_kpis():
    engine = sqlalchemy.create_engine(POSTGRES_URL)
    query = 'SELECT collected_at, city_zone, active_drivers, avg_fare FROM ride_hailing_kpis ORDER BY collected_at DESC LIMIT 50'
    return pd.read_sql(query, engine)


def main():
    st.title('Ride-Hailing Telemetry Dashboard')

    es = create_es_client()

    st.sidebar.header('Settings')
    index_choice = st.sidebar.selectbox('Elasticsearch index', [ES_INDEX, DLQ_INDEX])
    if st.sidebar.button('Refresh'):
        st.experimental_rerun()

    st.subheader('Latest records')
    df = query_index(es, index_choice, size=25)
    st.dataframe(df)

    st.subheader('Vehicle density by city zone')
    density_resp = es.search(
        index=ES_INDEX,
        size=0,
        aggs={
            'zones': {
                'terms': {'field': 'city_zone.keyword', 'size': 10},
                'aggs': {'driver_count': {'cardinality': {'field': 'driver_id.keyword'}}},
            }
        },
    )
    zones = density_resp['aggregations']['zones']['buckets']
    zone_df = pd.DataFrame([{'zone': b['key'], 'active_drivers': b['driver_count']['value']} for b in zones])
    st.bar_chart(zone_df.set_index('zone'))

    st.subheader('Surge metric snapshot')
    surge_resp = es.search(
        index=ES_INDEX,
        size=0,
        aggs={
            'vehicle_types': {
                'terms': {'field': 'vehicle_type.keyword', 'size': 10},
                'aggs': {'avg_fare': {'avg': {'field': 'fare_usd'}}},
            }
        },
    )
    surge_df = pd.DataFrame([{'vehicle_type': b['key'], 'avg_fare': b['avg_fare']['value']} for b in surge_resp['aggregations']['vehicle_types']['buckets']])
    st.line_chart(surge_df.set_index('vehicle_type'))

    if SHOW_PG_KPIS:
        st.subheader('Saved KPI serving table')
        try:
            kpi_df = query_postgres_kpis()
            st.dataframe(kpi_df)
        except Exception as exc:
            st.error(f'Unable to query Postgres KPIs: {exc}')


if __name__ == '__main__':
    main()
