import os
import random
import uuid
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from confluent_kafka import Producer
from faker import Faker

from utils import load_avro_schema, resolve_kafka_config, serialize_event

fake = Faker()
logger = logging.getLogger(__name__)
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'ride_hailing_telemetry')
EVENT_COUNT = int(os.getenv('KAFKA_EVENT_COUNT', '1000'))


def create_kafka_producer(config):
    return Producer(config)


def maybe_corrupt_message(message_bytes):
    if random.random() < 0.02:
        return b'corrupt-payload'
    return message_bytes


def generate_ride_event():
    event_type = random.choices(
        ['driver_ping', 'trip_request', 'trip_accepted', 'trip_completed'],
        weights=[0.45, 0.25, 0.18, 0.12],
        k=1,
    )[0]

    driver_id = f"driver_{random.randint(1000, 1999)}"
    rider_id = f"rider_{random.randint(5000, 5999)}" if event_type != 'driver_ping' else None
    latitude = round(random.uniform(40.55, 40.95), 6)
    longitude = round(random.uniform(-74.05, -73.75), 6)
    zone_id = f"zone_{int((latitude - 40.55) / 0.05)}_{int((longitude + 74.05) / 0.05)}"

    event = {
        'event_id': str(uuid.uuid4()),
        'event_type': event_type,
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'driver_id': driver_id,
        'rider_id': rider_id,
        'latitude': latitude,
        'longitude': longitude,
        'city_zone': zone_id,
        'vehicle_type': random.choice(['sedan', 'suv', 'luxury', 'bike']),
        'trip_status': event_type,
    }

    if event_type in ('trip_accepted', 'trip_completed'):
        event['fare_usd'] = round(random.uniform(4.0, 45.0), 2)
        event['distance_km'] = round(random.uniform(0.5, 18.0), 2)

    return {k: v for k, v in event.items() if v is not None}


def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")


def produce_ride_events(**context):
    kafka_config = resolve_kafka_config()
    producer = create_kafka_producer(kafka_config)
    schema = load_avro_schema()

    for _ in range(EVENT_COUNT):
        event = generate_ride_event()
        try:
            message = serialize_event(event, schema)
            message = maybe_corrupt_message(message)
            producer.produce(
                TOPIC_NAME,
                value=message,
                key=event['event_id'].encode('utf-8'),
                on_delivery=delivery_report,
            )
            producer.poll(0)
        except Exception as exc:
            logger.error(f"Error producing telemetry event: {exc}")
            raise

    producer.flush()
    logger.info(f"Produced {EVENT_COUNT} ride-hailing events to topic {TOPIC_NAME}")


default_args = {
    'owner': 'michael data engeneer',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


dag = DAG(
    'ride_hailing_producer_pipeline',
    default_args=default_args,
    description='A DAG to generate ride-hailing telemetry events and publish them to Kafka',
    schedule='*/5 * * * *',
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['ride_hailing', 'kafka', 'data_pipeline'],
)

produce_ride_events_task = PythonOperator(
    task_id='produce_ride_hailing_events',
    python_callable=produce_ride_events,
    dag=dag,
)

if __name__ == '__main__':
    produce_ride_events()
