from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer
import json, threading
from model import anomaly_score

app = FastAPI()

# ✅ CORS FIX
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # allow dashboard
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

anomalies = []


def consume():
    consumer = KafkaConsumer(
        "transactions",
        bootstrap_servers="kafka:9092",
        group_id="anomaly-detector",
        auto_offset_reset="earliest",   # 👈 critical for demo
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode())
    )

    for msg in consumer:
        txn = msg.value
        score = anomaly_score(txn)

        if score > 0.8:
            anomalies.append({
                "entity": txn["customer_id"],
                "score": score
            })


@app.on_event("startup")
def start_consumer():
    threading.Thread(target=consume, daemon=True).start()


@app.get("/anomalies")
def get_anomalies():
    return anomalies[-20:]
