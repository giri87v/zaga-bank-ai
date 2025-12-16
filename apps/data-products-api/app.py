from fastapi import FastAPI
import psycopg2

app = FastAPI()

@app.get("/health")
def health():
    return {"status": "Data Products OK"}

@app.get("/products")
def products():
    return [
        "Fraud Risk Score",
        "Customer Risk Profile",
        "Merchant Health Index",
        "Live Alerts"
    ]
