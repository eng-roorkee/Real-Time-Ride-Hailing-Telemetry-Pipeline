import os
import json
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from confluent_kafka import Consumer, KafkaException
from elasticsearch import Elasticsearch
import boto3

logger = logging.getLogger(__name__)
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'ride_hailing_telemetry')
ES_INDEX = os.getenv('ES_INDEX', 'ride_hailing_telemetry')
DLQ_INDEX = os.getenv('ES_DLQ_INDEX', 'ride_hailing_telemetry_dlq')


def get_secret(secret_name, region_name='us-east-1'):
    """Retrieve secret from AWS Secrets Manager"""
    session = boto3.session.Session()
    client = session.client(service_name='secretsmanager', region_name=region_name)
    try:
        response = client.get_secret_value(SecretId=secret_name)
        return json.loads(response['SecretString'])
    except Exception as e:
        logger.error(f"Error retrieving secret {secret_name}: {e}")
        raise


def parse_ride_event(event_payload):
    try:
        event = json.loads(event_payload)
    except json.JSONDecodeError as exc:
        logger.warning(f"Malformed JSON payload: {exc}")
        return None, str(exc)

    if 'event_id' not in event or 'timestamp' not in event:
        logger.warning('Ride event missing required fields event_id or timestamp')
        return None, 'missing required fields'

    try:
        parsed_timestamp = datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00'))
        event['@timestamp'] = parsed_timestamp.isoformat()
    except ValueError as exc:
        logger.warning(f"Invalid timestamp format for event {event.get('event_id')}: {exc}")
        return None, 'invalid timestamp'

    event['ingested_at'] = datetime.utcnow().isoformat() + 'Z'
    return event, None


def consume_and_index_logs(**context):
    secrets = get_secret(os.getenv('AWS_SECRET_NAME', 'mic_secrets_v1'))
    consumer_config = {
        'bootstrap.servers': (
            secrets.get('KAFKA_BOOTSTRAP_SERVERS')
            or secrets.get('KAFKA_BOOTSTRAP_SERVER')
            or secrets.get('bootstrap.servers')
        ),
        'group.id': 'ride_hailing_indexer',
        'auto.offset.reset': 'latest',
        'security.protocol': 'SASL_SSL',
        'sasl.mechanisms': 'PLAIN',
        'sasl.username': secrets.get('KAFKA_SALS_USERNAME') or secrets.get('KAFKA_SASL_USERNAME') or secrets.get('sasl.username'),
        'sasl.password': secrets.get('KAFKA_SALS_PASSWORD') or secrets.get('KAFKA_SASL_PASSWORD') or secrets.get('sasl.password'),
    }

    es_config = {
        'hosts': [secrets['ELASTICSEARCH_URL']],
        'api_key': secrets['ELASTICSEARCH_API_KEY'],
    }

    consumer = Consumer(consumer_config)
    es = Elasticsearch(**es_config)
    consumer.subscribe([TOPIC_NAME])

    try:
        for index_name in (ES_INDEX, DLQ_INDEX):
            if not es.indices.exists(index=index_name):
                es.indices.create(index=index_name)
                logger.info(f"Created Elasticsearch index: {index_name}")
    except Exception as exc:
        logger.error(f"Error creating Elasticsearch index: {exc}")
        raise

    try:
        batch = []
        seen_ids = set()

        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                break

            if msg.error():
                if msg.error().code() == KafkaException._PARTITION_EOF:
                    break
                raise KafkaException(msg.error())

            raw_payload = msg.value().decode('utf-8')
            event, error = parse_ride_event(raw_payload)

            if error:
                dlq_doc = {
                    'raw_payload': raw_payload,
                    'error': error,
                    'received_at': datetime.utcnow().isoformat() + 'Z',
                }
                batch.append({'_op_type': 'index', '_index': DLQ_INDEX, '_source': dlq_doc})
                continue

            event_id = event['event_id']
            if event_id in seen_ids:
                logger.debug(f"Duplicate event skipped: {event_id}")
                continue

            seen_ids.add(event_id)
            batch.append({'_op_type': 'index', '_index': ES_INDEX, '_id': event_id, '_source': event})

            if len(batch) >= 5000:
                es.bulk(actions=batch, refresh=True)
                logger.info(f"Indexed {len(batch)} ride-hailing documents")
                batch = []

        if batch:
            es.bulk(actions=batch, refresh=True)
            logger.info(f"Indexed {len(batch)} ride-hailing documents")
    except Exception as exc:
        logger.error(f"Kafka consumer or indexing error: {exc}")
        raise
    finally:
        consumer.close()
        es.close()


default_args = {
    'owner': 'michael data engeneer',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG (
    'ride_hailing_consumer_pipeline',
    default_args=default_args,
    description='A DAG to consume ride-hailing telemetry from Kafka and index to Elasticsearch',
    schedule='*/5 * * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['ride_hailing', 'kafka', 'elasticsearch', 'data_pipeline'],
)

consume_ride_events_task = PythonOperator(
    task_id='consume_and_index_ride_events',
    python_callable=consume_and_index_logs,
    dag=dag,
)

if __name__ == '__main__':
    consume_and_index_logs()
