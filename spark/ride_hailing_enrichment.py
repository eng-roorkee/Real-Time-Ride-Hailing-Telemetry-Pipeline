import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, expr, from_json, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


def build_schema():
    return StructType([
        StructField('event_id', StringType(), False),
        StructField('event_type', StringType(), False),
        StructField('timestamp', StringType(), False),
        StructField('driver_id', StringType(), False),
        StructField('rider_id', StringType(), True),
        StructField('latitude', DoubleType(), False),
        StructField('longitude', DoubleType(), False),
        StructField('city_zone', StringType(), False),
        StructField('vehicle_type', StringType(), False),
        StructField('trip_status', StringType(), False),
        StructField('fare_usd', DoubleType(), True),
        StructField('distance_km', DoubleType(), True),
    ])


def main():
    kafka_bootstrap = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    kafka_topic = os.getenv('KAFKA_TOPIC', 'ride_hailing_telemetry')
    checkpoint_location = os.getenv('SPARK_CHECKPOINT_LOCATION', '/tmp/spark_checkpoint')
    postgres_url = os.getenv('POSTGRES_URL', 'jdbc:postgresql://postgres:5432/airflow')
    postgres_user = os.getenv('POSTGRES_USER', 'airflow')
    postgres_password = os.getenv('POSTGRES_PASSWORD', 'airflow')

    spark = SparkSession.builder.appName('ride_hailing_enrichment').getOrCreate()
    schema = build_schema()

    raw_stream = (
        spark.readStream
        .format('kafka')
        .option('kafka.bootstrap.servers', kafka_bootstrap)
        .option('subscribe', kafka_topic)
        .option('startingOffsets', 'latest')
        .load()
    )

    parsed = (
        raw_stream
        .selectExpr('CAST(value AS STRING) as json_payload')
        .select(from_json(col('json_payload'), schema).alias('payload'))
        .select('payload.*')
        .withColumn('event_time', to_timestamp(col('timestamp')))
        .withColumn('surge_factor', expr("CASE WHEN trip_status = 'trip_completed' AND fare_usd IS NOT NULL THEN LEAST(3.0, CAST(fare_usd / GREATEST(distance_km, 1.0) AS DOUBLE)) ELSE 1.0 END"))
    )

    zone_aggregates = (
        parsed
        .withWatermark('event_time', '2 minutes')
        .groupBy(window(col('event_time'), '1 minute', '30 seconds'), col('city_zone'))
        .agg(
            expr('count(distinct driver_id) as active_drivers'),
            expr('count(distinct rider_id) as active_riders'),
            expr('avg(surge_factor) as avg_surge'),
        )
    )

    query = (
        zone_aggregates
        .selectExpr(
            'window.start as window_start',
            'window.end as window_end',
            'city_zone',
            'active_drivers',
            'active_riders',
            'avg_surge'
        )
        .writeStream
        .outputMode('update')
        .format('console')
        .option('truncate', False)
        .option('checkpointLocation', checkpoint_location)
        .start()
    )

    query.awaitTermination()


if __name__ == '__main__':
    main()
