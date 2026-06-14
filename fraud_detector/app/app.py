import json
import logging
import os
import sys
import uuid

import pandas as pd
from confluent_kafka import Consumer, Producer

sys.path.append(os.path.abspath("./src"))
from preprocessing import run_preproc
from scorer import make_pred


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    handlers=[logging.StreamHandler()],
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TRANSACTIONS_TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")
SCORES_TOPIC = os.getenv("KAFKA_SCORES_TOPIC", "scores")


def pick_value(data, names):
    for name in names:
        value = data.get(name)
        if value not in (None, ""):
            return str(value)
    return None


def split_payload(payload):
    if isinstance(payload.get("data"), dict):
        transaction_id = payload.get("transaction_id") or str(uuid.uuid4())
        return str(transaction_id), payload["data"]

    transaction_id = payload.get("transaction_id") or str(uuid.uuid4())
    data = {key: value for key, value in payload.items() if key != "transaction_id"}
    return str(transaction_id), data


class ProcessingService:
    def __init__(self):
        self.consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "ml-scorer",
            "auto.offset.reset": "earliest",
        })
        self.producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
        self.consumer.subscribe([TRANSACTIONS_TOPIC])

    def process_message(self, message):
        payload = json.loads(message.value().decode("utf-8"))
        transaction_id, data = split_payload(payload)

        input_df = pd.DataFrame([data])
        processed_df = run_preproc(input_df)
        prediction, _ = make_pred(processed_df, transaction_id)

        result = {
            "transaction_id": transaction_id,
            "score": float(prediction.loc[0, "score"]),
            "fraud_flag": int(prediction.loc[0, "fraud_flag"]),
            "us_state": pick_value(data, ["us_state", "state"]),
            "merch": pick_value(data, ["merch", "merchant", "merchant_name"]),
            "cat_id": pick_value(data, ["cat_id", "category_id", "category"]),
        }

        self.producer.produce(
            SCORES_TOPIC,
            key=transaction_id.encode("utf-8"),
            value=json.dumps(result, ensure_ascii=False).encode("utf-8"),
        )
        self.producer.flush()
        logger.info("Scored transaction %s", transaction_id)

    def run(self):
        logger.info("Listening to Kafka topic %s", TRANSACTIONS_TOPIC)
        while True:
            message = self.consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                logger.error("Kafka error: %s", message.error())
                continue

            try:
                self.process_message(message)
            except Exception:
                logger.exception("Failed to process Kafka message")


if __name__ == "__main__":
    service = ProcessingService()
    try:
        service.run()
    except KeyboardInterrupt:
        logger.info("Scoring service stopped")
    finally:
        service.consumer.close()
