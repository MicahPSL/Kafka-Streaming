
from kafka import KafkaProducer
import json
import time
import sys

TOPIC = "transactions-json"

producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    acks="all",
    max_block_ms=10000,
    value_serializer=lambda event: json.dumps(
        event, allow_nan=False
    ).encode("utf-8")
)

json_file = sys.argv[1]
partitions = sorted(producer.partitions_for(TOPIC))

print("Available partitions:", partitions)

try:
    with open(json_file, encoding="utf-8") as file:
        for i, line in enumerate(file):

            event = json.loads(line)

            metadata = producer.send(
                TOPIC,
                value=event,
                partition=partitions[i % len(partitions)]
            ).get(timeout=10)

            print(
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset} | "
                f"Event: {event}"
            )

            time.sleep(0.5)

except KeyboardInterrupt:
    print("Producer stopped.")

finally:
    producer.close()
