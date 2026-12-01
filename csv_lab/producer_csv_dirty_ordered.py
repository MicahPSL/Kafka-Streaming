
from kafka import KafkaProducer
import time
import sys

TOPIC = "transactions-dirty-ordering"

producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    acks="all",
    max_block_ms=10000
)

csv_file = sys.argv[1]
partitions = sorted(producer.partitions_for(TOPIC))

print("Available partitions:", partitions)

try:
    with open(csv_file, encoding="utf-8-sig") as file:
        next(file)  # Skip CSV header

        for i, line in enumerate(file):
            row = line.rstrip("\r\n")

            metadata = producer.send(
                TOPIC,
                value=row.encode("utf-8"),
                partition=partitions[i % len(partitions)] 
            ).get(timeout=10)

            print(
                f"Row: {i} | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset} | "
                f"Value: {row}"
            )

            time.sleep(0.5)

except KeyboardInterrupt:
    print("Producer stopped.")

finally:
    producer.close()
