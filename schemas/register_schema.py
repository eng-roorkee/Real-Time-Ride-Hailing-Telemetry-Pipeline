import json
import os
import requests


def load_avro_schema(schema_path):
    with open(schema_path, 'r', encoding='utf-8') as handle:
        return json.load(handle)


def register_schema(subject, schema, registry_url):
    payload = {
        'schema': json.dumps(schema)
    }
    response = requests.post(f'{registry_url}/subjects/{subject}/versions', json=payload)
    response.raise_for_status()
    return response.json()


def main():
    registry_url = os.getenv('SCHEMA_REGISTRY_URL', 'http://schema-registry:8081')
    schema_path = os.getenv('SCHEMA_FILE', os.path.join(os.path.dirname(__file__), 'ride_hailing_event.avsc'))
    subject = os.getenv('SCHEMA_SUBJECT', 'ride_hailing_telemetry-value')

    schema = load_avro_schema(schema_path)
    result = register_schema(subject, schema, registry_url)
    print(f'Registered schema subject {subject}: {result}')


if __name__ == '__main__':
    main()
