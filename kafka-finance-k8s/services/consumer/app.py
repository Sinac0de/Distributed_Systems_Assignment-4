import json
import os
import re
import threading
import time

import psycopg
from confluent_kafka import Consumer, KafkaError, Producer
from fastapi import FastAPI

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "financial-events")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "financial-events-dlq")
GROUP_ID = os.getenv("CONSUMER_GROUP", "analytics-group")
SERVICE_NAME = os.getenv("SERVICE_NAME", "analytics")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@postgres:5432/finance")
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))

TABLE_NAME = f"processed_{re.sub(r'[^a-z0-9_]', '_', SERVICE_NAME.lower())}"

consumer_conf = {
    "bootstrap.servers": BOOTSTRAP,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
}
consumer = Consumer(consumer_conf)
dlq_producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all", "enable.idempotence": True})

app = FastAPI(title=f"Consumer - {SERVICE_NAME}")
stop_event = threading.Event()
metrics_data = {
    "service": SERVICE_NAME,
    "group": GROUP_ID,
    "processed": 0,
    "duplicates_ignored": 0,
    "dlq_sent": 0,
    "errors": 0,
    "last_partition": None,
    "last_offset": None,
}


def init_db():
    with psycopg.connect(DATABASE_URL, autocommit=True) as conn:
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
                event_id TEXT PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                tx_type TEXT NOT NULL,
                amount NUMERIC(14, 2) NOT NULL,
                risk_flag BOOLEAN NOT NULL DEFAULT FALSE,
                kafka_partition INT NOT NULL,
                kafka_offset BIGINT NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )


def evaluate_event(event: dict) -> dict:
    required = ("event_id", "transaction_id", "account_id", "type", "amount")
    for field in required:
        if field not in event:
            raise ValueError(f"Missing field: {field}")

    amount = float(event["amount"])
    if amount <= 0:
        raise ValueError("Amount must be positive")

    risk_flag = SERVICE_NAME == "fraud" and amount >= 400
    return {
        "event_id": str(event["event_id"]),
        "transaction_id": str(event["transaction_id"]),
        "account_id": str(event["account_id"]),
        "tx_type": str(event["type"]),
        "amount": amount,
        "risk_flag": risk_flag,
    }


def persist_idempotent(record: dict, partition: int, offset: int) -> bool:
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {TABLE_NAME}
                    (event_id, transaction_id, account_id, tx_type, amount, risk_flag, kafka_partition, kafka_offset)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    record["event_id"],
                    record["transaction_id"],
                    record["account_id"],
                    record["tx_type"],
                    record["amount"],
                    record["risk_flag"],
                    partition,
                    offset,
                ),
            )
            inserted = cur.rowcount == 1
        conn.commit()
    return inserted


def send_to_dlq(raw_key, raw_value, reason: str, partition: int, offset: int):
    headers = [
        ("service", SERVICE_NAME.encode("utf-8")),
        ("error_reason", reason[:200].encode("utf-8")),
        ("orig_partition", str(partition).encode("utf-8")),
        ("orig_offset", str(offset).encode("utf-8")),
    ]
    dlq_producer.produce(topic=DLQ_TOPIC, key=raw_key, value=raw_value, headers=headers)
    dlq_producer.flush(timeout=5)
    metrics_data["dlq_sent"] += 1


def consume_loop():
    init_db()
    consumer.subscribe([TOPIC])

    while not stop_event.is_set():
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                metrics_data["errors"] += 1
            continue

        partition = msg.partition()
        offset = msg.offset()
        raw_value = msg.value()
        raw_key = msg.key()

        last_err = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                payload = json.loads(raw_value.decode("utf-8"))
                record = evaluate_event(payload)
                inserted = persist_idempotent(record, partition, offset)
                if inserted:
                    metrics_data["processed"] += 1
                else:
                    metrics_data["duplicates_ignored"] += 1
                metrics_data["last_partition"] = partition
                metrics_data["last_offset"] = offset
                consumer.commit(message=msg, asynchronous=False)
                last_err = None
                break
            except Exception as exc:
                last_err = exc
                metrics_data["errors"] += 1
                time.sleep(0.2 * attempt)

        if last_err is not None:
            send_to_dlq(raw_key, raw_value, str(last_err), partition, offset)
            consumer.commit(message=msg, asynchronous=False)


@app.on_event("startup")
def on_startup():
    threading.Thread(target=consume_loop, daemon=True).start()


@app.on_event("shutdown")
def on_shutdown():
    stop_event.set()
    consumer.close()


@app.get("/healthz")
def healthz():
    return {"status": "ok", "service": SERVICE_NAME, "group": GROUP_ID, "table": TABLE_NAME}


@app.get("/metrics")
def metrics():
    return metrics_data