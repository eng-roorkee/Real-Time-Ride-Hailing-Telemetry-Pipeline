import os
import json
import random
import uuid
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from confluent_kafka import Producer
from faker import Faker
import logging
import boto3

fake = Faker()
logger = logging.getLogger(__name__)
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'ride_hailing_telemetry')
EVENT_COUNT = int(os.getenv('KAFKA_EVENT_COUNT', '1000'))


def create_kafka_producer(config):
    return Producer(config)


def maybe_corrupt_payload(payload):
    if random.random() < 0.02:
        return payload[: -random.randint(5, 20)]
    return payload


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

    return json.dumps({k: v for k, v in event.items() if v is not None})


LAST_EVENT_PAYLOAD = None

def generate_ride_hailing_payload():
    global LAST_EVENT_PAYLOAD
    if LAST_EVENT_PAYLOAD and random.random() < 0.05:
        return LAST_EVENT_PAYLOAD

    payload = generate_ride_event()
    LAST_EVENT_PAYLOAD = payload
    return maybe_corrupt_payload(payload)


def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")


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


def load_environment_file():
    """Load values from a local .env file if present."""
    candidates = []
    env_file = os.getenv('ENV_FILE')
    if env_file:
        candidates.append(env_file)

    cwd_env = os.path.join(os.getcwd(), '.env')
    if cwd_env not in candidates:
        candidates.append(cwd_env)

    module_env = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '.env')
    if module_env not in candidates:
        candidates.append(module_env)

    for candidate in candidates:
        if not os.path.isfile(candidate):
            continue

        with open(candidate, 'r', encoding='utf-8') as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line or line.startswith('#') or '=' not in line:
                    continue
                key, value = line.split('=', 1)
                key = key.strip()
                value = value.strip().strip('"\'')
                os.environ.setdefault(key, value)
        return


def resolve_kafka_config():
    """Resolve Kafka credentials from environment variables or AWS Secrets Manager."""
    load_environment_file()

    env_values = {
        'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS') or os.getenv('bootstrap.servers'),
        'sasl.username': os.getenv('KAFKA_SALS_USERNAME') or os.getenv('KAFKA_SASL_USERNAME') or os.getenv('sasl.username'),
        'sasl.password': os.getenv('KAFKA_SALS_PASSWORD') or os.getenv('KAFKA_SASL_PASSWORD') or os.getenv('sasl.password'),
    }

    if all(env_values.values()):
        logger.info('Using Kafka configuration from environment variables')
        return {
            'bootstrap.servers': env_values['bootstrap.servers'],
            'security.protocol': 'SASL_SSL',
            'sasl.mechanisms': 'PLAIN',
            'sasl.username': env_values['sasl.username'],
            'sasl.password': env_values['sasl.password'],
            'session.timeout.ms': 6000,
        }

    logger.info('Environment variables not fully set; attempting AWS Secrets Manager lookup')
    secrets = get_secret(os.getenv('AWS_SECRET_NAME', 'mic_secrets_v1'))
    secret_values = {
        'bootstrap.servers': (
            secrets.get('KAFKA_BOOTSTRAP_SERVERS')
            or secrets.get('KAFKA_BOOTSTRAP_SERVER')
            or secrets.get('bootstrap.servers')
        ),
        'sasl.username': (
            secrets.get('KAFKA_SALS_USERNAME')
            or secrets.get('KAFKA_SASL_USERNAME')
            or secrets.get('sasl.username')
        ),
        'sasl.password': (
            secrets.get('KAFKA_SALS_PASSWORD')
            or secrets.get('KAFKA_SASL_PASSWORD')
            or secrets.get('sasl.password')
        ),
    }

    missing_keys = [key for key, value in secret_values.items() if not value]
    if missing_keys:
        raise RuntimeError(f"Missing Kafka configuration values: {', '.join(missing_keys)}")

    return {
        'bootstrap.servers': secret_values['bootstrap.servers'],
        'security.protocol': 'SASL_SSL',
        'sasl.mechanisms': 'PLAIN',
        'sasl.username': secret_values['sasl.username'],
        'sasl.password': secret_values['sasl.password'],
        'session.timeout.ms': 6000,
    }


def produce_ride_events(**context):
    """Produce ride-hailing telemetry events to Kafka."""
    kafka_config = resolve_kafka_config()
    producer = create_kafka_producer(kafka_config)

    for _ in range(EVENT_COUNT):
        payload = generate_ride_hailing_payload()
        try:
            producer.produce(TOPIC_NAME, payload.encode('utf-8'), on_delivery=delivery_report)
            producer.poll(0)
        except Exception as e:
            logger.error(f"Error producing telemetry event: {e}")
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

dag = DAG (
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
