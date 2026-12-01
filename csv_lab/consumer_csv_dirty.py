
from kafka import KafkaConsumer
from datetime import datetime
import csv
import math
import sys

TOPIC = "transactions-csv-dirty"

group_id = (
    sys.argv[1] if len(sys.argv) > 1
    else "dirty-csv-group"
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


def validate_row(raw):

    row = next(csv.reader([raw], strict=True))

    if len(row) != 4:
        raise ValueError(
            f"Expected 4 columns, received {len(row)}"
        )

    transaction_id = int(row[0])
    user_id = int(row[1])
    amount = float(row[2])
    timestamp = row[3]

    if transaction_id <= 0:
        raise ValueError("Invalid transaction ID")

    if user_id <= 0:
        raise ValueError("Invalid user ID")

    if not math.isfinite(amount) or amount < 0:
        raise ValueError("Invalid transaction amount")

    datetime.fromisoformat(timestamp)

    if transaction_id in seen_ids:
        raise ValueError("Duplicate transaction ID")

    seen_ids.add(transaction_id)


print(f"Consumer group: {group_id}")
print("Waiting for dirty CSV events...")

try:
    for message in consumer:

        raw = message.value.decode("utf-8")

        location = (
            f"Partition: {message.partition} | "
            f"Offset: {message.offset}"
        )

        try:
            validate_row(raw)

            valid_count += 1

            print(f"VALID | {location} | {raw}")

        except (ValueError, TypeError, csv.Error) as error:

            invalid_count += 1

            print(f"INVALID | {location} | {raw}")
            print(f"Reason: {error}")

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    print(f"Valid records: {valid_count}")
    print(f"Invalid records: {invalid_count}")

    consumer.close()
