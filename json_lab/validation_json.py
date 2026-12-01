
import math
from datetime import datetime


def validate_event(event):

    if not isinstance(event, dict):
        raise ValueError("Expected a JSON object")

    if "conversion_error" in event:
        raise ValueError(event["conversion_error"])

    transaction_id = event["transaction_id"]
    user_id = event["user_id"]
    amount = event["amount"]

    schema_version = event.get("schema_version", 1)

    if type(transaction_id) is not int:
        raise ValueError("Transaction ID must be an integer")

    if transaction_id <= 0:
        raise ValueError("Invalid transaction ID")

    if type(user_id) is not int:
        raise ValueError("User ID must be an integer")

    if user_id <= 0:
        raise ValueError("Invalid user ID")

    if type(amount) not in (int, float):
        raise ValueError("Amount must be numeric")

    if not math.isfinite(amount) or amount < 0:
        raise ValueError("Invalid transaction amount")

    # Versions 1 and 2 require a timestamp.
    # Version 3 deliberately makes it optional.
    if schema_version == 3:
        timestamp = event.get("timestamp")
    else:
        timestamp = event["timestamp"]

        if timestamp is None:
            raise ValueError("Missing timestamp")

    if timestamp is not None:

        if not isinstance(timestamp, str):
            raise ValueError("Timestamp must be a string")

        datetime.fromisoformat(timestamp)

    return transaction_id
