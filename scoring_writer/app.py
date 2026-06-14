import json
import logging
import os
import time

import psycopg2
from confluent_kafka import Consumer


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def get_db_config():
    return {
        "host": os.getenv("POSTGRES_HOST", "postgres"),
        "port": os.getenv("POSTGRES_PORT", "5432"),
        "database": os.getenv("POSTGRES_DB", "fraud_db"),
        "user": os.getenv("POSTGRES_USER", "fraud_user"),
        "password": os.getenv("POSTGRES_PASSWORD", "fraud_pass"),
    }


def connect_db():
    while True:
        try:
            return psycopg2.connect(**get_db_config())
        except psycopg2.OperationalError:
            logger.info("PostgreSQL is not ready yet")
            time.sleep(2)


def create_schema(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS scores (
                id BIGSERIAL PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                score DOUBLE PRECISION NOT NULL,
                fraud_flag SMALLINT NOT NULL,
                us_state TEXT,
                merch TEXT,
                cat_id TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
        """)
        cur.execute("ALTER TABLE scores ADD COLUMN IF NOT EXISTS us_state TEXT;")
        cur.execute("ALTER TABLE scores ADD COLUMN IF NOT EXISTS merch TEXT;")
        cur.execute("ALTER TABLE scores ADD COLUMN IF NOT EXISTS cat_id TEXT;")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_scores_created_at ON scores (created_at DESC);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_scores_us_state ON scores (us_state);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_scores_merch ON scores (merch);")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_scores_cat_id ON scores (cat_id);")
        cur.execute("""
            CREATE OR REPLACE VIEW score_events AS
            SELECT
                id,
                transaction_id,
                score,
                fraud_flag,
                us_state,
                merch,
                cat_id,
                created_at
            FROM scores;
        """)
    conn.commit()


def insert_score(conn, data):
    required_keys = {"transaction_id", "score", "fraud_flag"}
    if not required_keys.issubset(data):
        logger.warning("Skip message without required keys: %s", data)
        return

    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO scores (
                transaction_id,
                score,
                fraud_flag,
                us_state,
                merch,
                cat_id
            )
            VALUES (%s, %s, %s, %s, %s, %s);
        """, (
            str(data["transaction_id"]),
            float(data["score"]),
            int(data["fraud_flag"]),
            data.get("us_state"),
            data.get("merch"),
            data.get("cat_id"),
        ))
    conn.commit()


def iter_records(raw_value):
    payload = json.loads(raw_value)
    if isinstance(payload, list):
        yield from payload
        return
    yield payload


def run_consumer():
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    scores_topic = os.getenv("KAFKA_SCORES_TOPIC", "scores")

    consumer = Consumer({
        "bootstrap.servers": kafka_bootstrap_servers,
        "group.id": "scoring-writer",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([scores_topic])

    conn = connect_db()
    create_schema(conn)
    logger.info("Listening to Kafka topic %s", scores_topic)

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                logger.error("Kafka error: %s", message.error())
                continue

            try:
                for record in iter_records(message.value().decode("utf-8")):
                    insert_score(conn, record)
                    logger.info("Saved transaction %s", record.get("transaction_id"))
            except Exception:
                conn.rollback()
                logger.exception("Failed to save scoring result")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    run_consumer()
