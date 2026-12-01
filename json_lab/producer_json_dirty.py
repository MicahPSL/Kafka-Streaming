
from kafka import KafkaProducer
import json
import time
import sys

TOPIC = "transactions-json-dirty"

producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    acks="all",
    max_block_ms=10000,
    value_serializer=lambda event: json.dumps(
        event, allow_nan=False
    ).encode("utf-8")
)

sent = 0
rejected = 0

try:

    partitions = sorted(producer.partitions_for(TOPIC))

    with open(sys.argv[1], encoding="utf-8-sig") as file:

        for i, line in enumerate(file):

            try:

                event = json.loads(line)

                if not isinstance(event, dict):
                    raise ValueError(
                        "Expected a JSON object"
                    )

                # Verify that serialization is valid
                json.dumps(event, allow_nan=False)

            except (ValueError, TypeError) as error:

                rejected += 1

                print(f"REJECTED LINE: {i + 1}")
                print(f"Reason: {error}")

                continue

            metadata = producer.send(
                TOPIC,
                value=event,
                partition=partitions[i % len(partitions)]
            ).get(timeout=10)

            sent += 1

            print(
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset} | "
                f"Event: {event}"
            )

            time.sleep(0.5)

except KeyboardInterrupt:
    print("Producer stopped.")

finally:

    print(f"Sent: {sent}")
    print(f"Rejected: {rejected}")

    producer.close()
