
from kafka import KafkaProducer
import time
import sys

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    acks="all"
)
print("Available partitions:", producer.partitions_for("transactions-csv"))

topic = "transactions-csv"
csv_file = sys.argv[1]

try:
    with open(csv_file, encoding="utf-8-sig") as file:
        header = next(file)

        for line in file:
            message = line.rstrip("\r\n")

            result = producer.send(
                topic,
                value=message.encode("utf-8")
            ).get(timeout=10)

            print(
                f"Sent: {message} | "
                f"Partition: {result.partition} | "
                f"Offset: {result.offset}"
            )

            time.sleep(0.5)
finally:
    producer.close()
