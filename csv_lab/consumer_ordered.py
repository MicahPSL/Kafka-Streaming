
from kafka import KafkaConsumer
import sys

TOPIC = "transactions-ordering"

group_id = sys.argv[1] if len(sys.argv) > 1 else "csv-group"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    group_id=group_id,
    auto_offset_reset="earliest",
    enable_auto_commit=True
)

print("Consumer group:", group_id)
print("Waiting for messages...")

try:
    for message in consumer:
        print(
            f"Group: {group_id} | "
            f"Partition: {message.partition} | "
            f"Offset: {message.offset} | "
            f"Value: {message.value.decode('utf-8')}"
        )

except KeyboardInterrupt:
    print("Consumer stopped.")

finally:
    consumer.close()
