def anomaly_score(txn):
    if txn["amount"] > 80000:
        return 0.9
    return 0.1
