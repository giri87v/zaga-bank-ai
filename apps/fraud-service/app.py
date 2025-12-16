from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer
import json, threading
from model import fraud_score

app = FastAPI()

# ✅ CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

latest = []


def consume():
    consumer = KafkaConsumer(
        "transactions",
        bootstrap_servers="kafka:9092",
        group_id="fraud-detector",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode())
    )

    for msg in consumer:
        txn = msg.value
        score = fraud_score(txn)

        if score > 0.7:
            latest.append({
                "txn_id": txn["txn_id"],
                "score": score,
                "decision": "BLOCK"
            })


@app.on_event("startup")
def start_consumer():
    threading.Thread(target=consume, daemon=True).start()


@app.get("/frauds")
def frauds():
    return latest[-20:]
