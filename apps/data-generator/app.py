import json
import time
import random
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable, KafkaError

# ----------------------------
# Kafka Configs
# ----------------------------
KAFKA_BROKER = "kafka:9092"
TOPIC_NAME = "transactions"
MAX_RETRIES = 20
RETRY_DELAY = 2  # seconds

# ----------------------------
# Connect to Kafka Producer
# ----------------------------
for attempt in range(MAX_RETRIES):
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda v: json.dumps(v).encode()
        )
        print("✅ Connected to Kafka!")
        break
    except NoBrokersAvailable:
        print(f"Kafka not ready, retrying ({attempt+1}/{MAX_RETRIES})...")
        time.sleep(RETRY_DELAY)
else:
    print("❌ Failed to connect to Kafka after retries, exiting.")
    exit(1)

# ----------------------------
# Transaction Generator Configs
# ----------------------------
channels = ["UPI", "CARD", "IMPS", "NEFT"]
merchants = ["Amazon", "Flipkart", "Swiggy", "Zomato", "BigBasket", "Myntra"]
geos = ["BLR", "MUM", "DEL", "HYD", "CHE", "KOL"]

# Customer profile: usual channels & geo
customer_profiles = {
    f"CUST{i}": {
        "usual_channels": random.sample(channels, 2),
        "usual_geo": random.choice(geos)
    }
    for i in range(100, 1000)
}

# ----------------------------
# Transaction Generator Function
# ----------------------------
def generate_txn():
    cust_id = f"CUST{random.randint(100, 999)}"
    profile = customer_profiles[cust_id]

    amount = random.randint(10, 50000)
    channel = random.choice(profile["usual_channels"])
    geo = profile["usual_geo"]
    merchant = random.choice(merchants)

    txn = {
        "txn_id": f"TXN{random.randint(10000, 99999)}",
        "customer_id": cust_id,
        "amount": amount,
        "channel": channel,
        "merchant": merchant,
        "geo": geo,
        "timestamp": time.time(),
        "is_fraud": False
    }

    # Fraud injection
    fraud_prob = 0.08
    if burst_mode:
        fraud_prob = 0.2

    if random.random() < fraud_prob:
        fraud_type = random.choice(["high_amount", "wrong_channel", "wrong_geo", "merchant_anomaly"])
        if fraud_type == "high_amount":
            txn["amount"] *= random.randint(5, 20)
        elif fraud_type == "wrong_channel":
            txn["channel"] = random.choice([c for c in channels if c not in profile["usual_channels"]])
        elif fraud_type == "wrong_geo":
            txn["geo"] = random.choice([g for g in geos if g != profile["usual_geo"]])
        elif fraud_type == "merchant_anomaly":
            txn["merchant"] = random.choice([m for m in merchants if m != merchant])
        txn["is_fraud"] = True

    return txn

# ----------------------------
# Main Loop
# ----------------------------
burst_mode = False

while True:
    # Randomly trigger a burst
    if not burst_mode and random.random() < 0.05:
        burst_mode = True
        burst_end_time = time.time() + random.randint(5, 15)
        print(">> BURST START <<")

    if burst_mode and time.time() > burst_end_time:
        burst_mode = False
        print(">> BURST END <<")

    txn = generate_txn()

    # Send to Kafka with retry
    for attempt in range(MAX_RETRIES):
        try:
            producer.send(TOPIC_NAME, txn)
            producer.flush()
            break
        except KafkaError as e:
            print(f"Kafka send failed: {e} (retry {attempt+1}/{MAX_RETRIES})")
            time.sleep(RETRY_DELAY)
    else:
        print("❌ Failed to send transaction after retries, skipping...")

    # Sleep less during bursts to simulate traffic spike
    time.sleep(0.05 if burst_mode else 0.5)
