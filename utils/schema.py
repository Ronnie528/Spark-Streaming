import json
from typing import Mapping


def csv_row_to_json(row: Mapping[str, str]) -> str:
    transaction = {
        "transaction_id": row["transaction_id"],
        "user_id": row["user_id"],
        "amount": float(row["amount"]),
        "timestamp": row["timestamp"],
    }
    return json.dumps(transaction)
