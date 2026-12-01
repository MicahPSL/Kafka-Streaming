
from kafka import KafkaConsumer
from validation_json import validate_event
import json
import sys

TOPIC = "transactions-json-dirty"

group_id = (
    sys.argv[1] if len(sys.argv) > 1
    else "dirty-json-group"
)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    group_id=group_id,
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

seen_ids = set()
valid_count = 0
invalid_count = 0

print(f"Consumer group: {group_id}")
print("Waiting for dirty JSON events...")

try:
    for message in consumer:

        location = (
            f"Partition: {message.partition} | "
            f"Offset: {message.offset}"
        )

        try:

            event = json.loads(
                message.value.decode("utf-8")
            )

            transaction_id = validate_event(event)

            if transaction_id in seen_ids:
                raise ValueError("Duplicate transaction ID")

            seen_ids.add(transaction_id)

            valid_count += 1

            print(f"VALID | {location} | {event}")

        except (ValueError, KeyError, TypeError) as error:

            invalid_count += 1

            print(f"INVALID | {location}")
            print(f"Raw event: {message.value}")
            print(f"Reason: {error}")

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:

    print(f"Valid records: {valid_count}")
    print(f"Invalid records: {invalid_count}")

    consumer.close()
