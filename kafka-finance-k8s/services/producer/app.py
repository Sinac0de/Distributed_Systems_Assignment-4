import json
import os
import random
import threading
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from fastapi import FastAPI
from pydantic import BaseModel

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "financial-events")
INTERVAL_SEC = float(os.getenv("PRODUCE_INTERVAL_SEC", "1.0"))
AUTO_PRODUCE = os.getenv("AUTO_PRODUCE", "true").lower() == "true"

producer_conf = {
    "bootstrap.servers": BOOTSTRAP,
    "acks": "all",
    "enable.idempotence": True,
    "retries": 5,
    "retry.backoff.ms": 250,
}
producer = Producer(producer_conf)

app = FastAPI(title="Financial Event Producer")
stats = {"sent": 0, "errors": 0, "dlq_tests": 0}
stop_event = threading.Event()


class SendRequest(BaseModel):
    account_id: str = "ACC-1001"
    tx_type: str = "DEPOSIT"
    amount: float = 100.0
    event_id: str | None = None
    transaction_id: str | None = None


def delivery_callback(err, msg):
    if err is not None:
        stats["errors"] += 1
    else:
        stats["sent"] += 1


def build_event(account_id: str, tx_type: str, amount: float, event_id: str | None = None, tx_id: str | None = None) -> dict:
    eid = event_id or str(uuid.uuid4())
    return {
        "event_id": eid,
        "transaction_id": tx_id or f"TX-{uuid.uuid4().hex[:10].upper()}",
        "account_id": account_id,
        "type": tx_type,
        "amount": amount,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def send_raw(key: str, payload: bytes):
    producer.produce(topic=TOPIC, key=key.encode("utf-8"), value=payload, callback=delivery_callback)
    producer.flush(timeout=5)


def background_loop():
    accounts = ["ACC-1001", "ACC-1002", "ACC-1003", "ACC-1004", "ACC-1005"]
    types = ["DEPOSIT", "WITHDRAWAL", "TRANSFER"]
    while not stop_event.is_set():
        acc = random.choice(accounts)
        event = build_event(acc, random.choice(types), round(random.uniform(10, 500), 2))
        send_raw(acc, json.dumps(event).encode("utf-8"))
        time.sleep(INTERVAL_SEC)


@app.on_event("startup")
def on_startup():
    if AUTO_PRODUCE:
        threading.Thread(target=background_loop, daemon=True).start()


@app.on_event("shutdown")
def on_shutdown():
    stop_event.set()
    producer.flush(timeout=5)


@app.get("/healthz")
def healthz():
    return {"status": "ok", "bootstrap": BOOTSTRAP, "topic": TOPIC}


@app.get("/metrics")
def metrics():
    return stats


@app.post("/send")
def send_event(req: SendRequest):
    event = build_event(req.account_id, req.tx_type, req.amount, req.event_id, req.transaction_id)
    send_raw(req.account_id, json.dumps(event).encode("utf-8"))
    return {"queued": True, "event_id": event["event_id"], "account_id": req.account_id}


@app.post("/send-invalid")
def send_invalid(account_id: str = "ACC-9999"):
    # Deliberately malformed JSON to trigger retries and DLQ isolation.
    send_raw(account_id, b"{invalid-json-payload")
    stats["dlq_tests"] += 1
    return {"queued": True, "mode": "invalid_json", "account_id": account_id}