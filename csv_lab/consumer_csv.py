
from kafka import KafkaConsumer
import sys

group = sys.argv[1] if len(sys.argv) > 1 else "csv-group"

consumer = KafkaConsumer(
    "transactions-csv",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id=group
)

try:
    for message in consumer:
        print(
            f"Partition: {message.partition} | "
            f"Offset: {message.offset} | "
            f"Value: {message.value.decode('utf-8')}"
        )
except KeyboardInterrupt:
    print("Consumer stopped")
finally:
    consumer.close()
