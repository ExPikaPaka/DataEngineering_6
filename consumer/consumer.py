import csv
import json
import logging
import os
import time
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from minio import Minio
from minio.error import S3Error

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
TOPIC = os.environ.get("KAFKA_TOPIC", "Topic1")
GROUP_ID = os.environ.get("KAFKA_GROUP_ID", "consumer-group-1")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", "/data")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "adminadmin!!")
MINIO_BUCKET = os.environ.get("MINIO_BUCKET", "default")

MONTH_NAMES = {
    1: "january", 2: "february", 3: "march", 4: "april",
    5: "may", 6: "june", 7: "july", 8: "august",
    9: "september", 10: "october", 11: "november", 12: "december",
}

FIELDNAMES = [
    "trip_id", "start_time", "end_time", "bikeid", "tripduration",
    "from_station_id", "from_station_name", "to_station_id",
    "to_station_name", "usertype", "gender", "birthyear",
]


def get_month_year(start_time: str):
    dt = datetime.strptime(start_time[:10], "%Y-%m-%d")
    return dt.month, dt.year


def get_filename(month: int, year: int) -> str:
    return f"{MONTH_NAMES[month]}_{year}.csv"


def wait_for_minio(endpoint, access_key, secret_key, retries=20, delay=5):
    """Retry connecting to MinIO until it is ready."""
    for attempt in range(1, retries + 1):
        try:
            client = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=False)
            client.list_buckets()
            logger.info("MinIO is ready.")
            return client
        except Exception as e:
            logger.warning(
                "Attempt %d/%d: MinIO not ready (%s). Retrying in %ds...",
                attempt, retries, e, delay
            )
            time.sleep(delay)
    raise RuntimeError("Could not connect to MinIO after %d attempts." % retries)


def wait_for_kafka(servers, retries=15, delay=5):
    """Retry connecting to Kafka until brokers are ready."""
    for attempt in range(1, retries + 1):
        try:
            c = KafkaConsumer(bootstrap_servers=servers, api_version=(2, 5, 0))
            c.close()
            logger.info("Kafka brokers are ready.")
            return
        except KafkaError as e:
            logger.warning(
                "Attempt %d/%d: Kafka not ready (%s). Retrying in %ds...",
                attempt, retries, e, delay
            )
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after %d attempts." % retries)


def upload_and_delete(client: Minio, file_path: str, object_name: str):
    """Upload a local file to MinIO and delete it locally on success."""
    try:
        client.fput_object(MINIO_BUCKET, object_name, file_path)
        logger.info("Uploaded  %s  ->  minio://%s/%s", file_path, MINIO_BUCKET, object_name)
        os.remove(file_path)
        logger.info("Deleted local file: %s", file_path)
    except S3Error as e:
        logger.error("MinIO upload failed for %s: %s", object_name, e)


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    minio_client = wait_for_minio(MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY)
    if not minio_client.bucket_exists(MINIO_BUCKET):
        minio_client.make_bucket(MINIO_BUCKET)
        logger.info("Created MinIO bucket: %s", MINIO_BUCKET)

    wait_for_kafka(BOOTSTRAP_SERVERS)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        api_version=(2, 5, 0),
        consumer_timeout_ms=30000,  # stop iterating after 30 s of no messages
    )

    logger.info("Consumer started. Topic=%s, Group=%s", TOPIC, GROUP_ID)

    current_month = None
    current_year = None
    current_file = None
    current_writer = None
    current_filepath = None

    try:
        for message in consumer:
            msg = message.value
            if not msg or not msg.get("start_time"):
                continue

            month, year = get_month_year(msg["start_time"])

            if month != current_month or year != current_year:
                # Close and upload the previous month's file before starting a new one
                if current_file is not None:
                    current_file.close()
                    current_file = None
                    prev_filename = get_filename(current_month, current_year)
                    logger.info(
                        "Month changed (%s -> %s). Uploading %s to MinIO.",
                        get_filename(current_month, current_year),
                        get_filename(month, year),
                        prev_filename,
                    )
                    upload_and_delete(minio_client, current_filepath, prev_filename)

                # Open the new month's CSV file
                current_month = month
                current_year = year
                filename = get_filename(month, year)
                current_filepath = os.path.join(OUTPUT_DIR, filename)
                logger.info("Opening new file: %s", current_filepath)
                current_file = open(current_filepath, "w", newline="", encoding="utf-8")
                current_writer = csv.DictWriter(
                    current_file, fieldnames=FIELDNAMES, extrasaction="ignore"
                )
                current_writer.writeheader()

            current_writer.writerow(msg)

    except Exception as e:
        logger.error("Consumer error: %s", e)
    finally:
        # Upload the last open month file when the consumer stops
        if current_file is not None and not current_file.closed:
            current_file.close()
            logger.info("Uploading final file %s to MinIO.", current_filepath)
            upload_and_delete(
                minio_client,
                current_filepath,
                get_filename(current_month, current_year),
            )
        consumer.close()
        logger.info("Consumer stopped.")


if __name__ == "__main__":
    main()
