import io
import json
import logging
import os
from pathlib import Path

import boto3
from fastavro import parse_schema, schemaless_reader, schemaless_writer

logger = logging.getLogger(__name__)


def load_environment_file():
    candidates = []
    env_file = os.getenv('ENV_FILE')
    if env_file:
        candidates.append(env_file)

    cwd_env = os.path.join(os.getcwd(), '.env')
    if cwd_env not in candidates:
        candidates.append(cwd_env)

    root_env = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '.env')
    if root_env not in candidates:
        candidates.append(root_env)

    for candidate in candidates:
        if not os.path.isfile(candidate):
            continue

        with open(candidate, 'r', encoding='utf-8') as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line or line.startswith('#') or '=' not in line:
                    continue
                key, value = line.split('=', 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"\''))
        return


def get_secret(secret_name, region_name='us-east-1'):
    session = boto3.session.Session()
    client = session.client(service_name='secretsmanager', region_name=region_name)
    try:
        response = client.get_secret_value(SecretId=secret_name)
        return json.loads(response['SecretString'])
    except Exception as exc:
        logger.error(f"Error retrieving secret {secret_name}: {exc}")
        raise


def resolve_kafka_config():
    load_environment_file()

    bootstrap = (
        os.getenv('KAFKA_BOOTSTRAP_SERVERS')
        or os.getenv('KAFKA_BOOTSTRAP_SERVER')
        or os.getenv('bootstrap.servers')
        or 'kafka:9092'
    )

    use_sasl = os.getenv('KAFKA_USE_SASL', 'false').lower() in ('1', 'true', 'yes')
    kafka_config = {'bootstrap.servers': bootstrap}

    if use_sasl:
        username = (
            os.getenv('KAFKA_SALS_USERNAME')
            or os.getenv('KAFKA_SASL_USERNAME')
            or os.getenv('sasl.username')
        )
        password = (
            os.getenv('KAFKA_SALS_PASSWORD')
            or os.getenv('KAFKA_SASL_PASSWORD')
            or os.getenv('sasl.password')
        )

        if not username or not password:
            secrets = get_secret(os.getenv('AWS_SECRET_NAME', 'mic_secrets_v1'))
            username = (
                secrets.get('KAFKA_SALS_USERNAME')
                or secrets.get('KAFKA_SASL_USERNAME')
                or secrets.get('sasl.username')
            )
            password = (
                secrets.get('KAFKA_SALS_PASSWORD')
                or secrets.get('KAFKA_SASL_PASSWORD')
                or secrets.get('sasl.password')
            )

        kafka_config.update(
            {
                'security.protocol': 'SASL_SSL',
                'sasl.mechanisms': 'PLAIN',
                'sasl.username': username,
                'sasl.password': password,
            }
        )

    return kafka_config


def load_avro_schema(schema_path=None):
    if schema_path is None:
        schema_path = os.getenv(
            'AVRO_SCHEMA_FILE',
            os.path.join(os.path.dirname(__file__), '..', 'schemas', 'ride_hailing_event.avsc'),
        )

    schema_file = Path(schema_path)
    with schema_file.open('r', encoding='utf-8') as handle:
        schema = json.load(handle)
    return parse_schema(schema)


def serialize_event(event, schema):
    buffer = io.BytesIO()
    schemaless_writer(buffer, schema, event)
    return buffer.getvalue()


def deserialize_event(payload, schema):
    if payload is None:
        raise ValueError('Empty payload')
    buffer = io.BytesIO(payload)
    return schemaless_reader(buffer, schema)

