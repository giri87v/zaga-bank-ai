def fraud_score(txn):
    score = 0
    if txn["amount"] > 100000:
        score += 0.7
    if txn["channel"] == "CARD":
        score += 0.2
    return min(score, 1.0)
