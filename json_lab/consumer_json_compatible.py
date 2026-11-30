
from kafka import KafkaConsumer
import json
import sys
import math
from datetime import datetime

TOPIC = "transactions-json"

group_id = sys.argv[1] if len(sys.argv) > 1 else "compatible-group"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    group_id=group_id,
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

print(f"Consumer group: {group_id}")

try:
    for message in consumer:

        try:
            event = json.loads(
                message.value.decode("utf-8")
            )

            transaction_id = event["transaction_id"]
            user_id = event["user_id"]
            amount = event["amount"]

            timestamp = event.get("timestamp")
            currency = event.get("currency", "UNKNOWN")
            schema_version = event.get("schema_version", 1)

            if type(transaction_id) is not int:
                raise ValueError("Invalid transaction ID")

            if type(user_id) is not int:
                raise ValueError("Invalid user ID")

            if type(amount) not in (int, float):
                raise ValueError("Invalid amount")

            if not math.isfinite(amount):
                raise ValueError("Non-finite amount")

            if timestamp is not None:
                datetime.fromisoformat(timestamp)

            print(
                f"Partition: {message.partition} | "
                f"Offset: {message.offset} | "
                f"Transaction: {transaction_id} | "
                f"User: {user_id} | "
                f"Amount: {amount} | "
                f"Timestamp: {timestamp} | "
                f"Currency: {currency} | "
                f"Schema: {schema_version}"
            )

        except (ValueError, KeyError, TypeError) as error:
            print(f"Invalid event: {message.value}")
            print(f"Error: {error}")

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
