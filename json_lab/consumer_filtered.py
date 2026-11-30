
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "transactions-filtered",
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    group_id="filtered-consumer-group",
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

print("Waiting for filtered transactions...")

try:
    for message in consumer:

        event = json.loads(
            message.value.decode("utf-8")
        )

        print(
            f"Partition: {message.partition} | "
            f"Offset: {message.offset} | "
            f"Transaction: {event['transaction_id']} | "
            f"Amount: {event['amount']}"
        )

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
