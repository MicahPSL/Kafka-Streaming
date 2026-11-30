
from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import TopicPartition, OffsetAndMetadata
import json
import math

INPUT_TOPIC = "transactions-json"
OUTPUT_TOPIC = "transactions-filtered"

consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    group_id="json-filter-group",
    auto_offset_reset="earliest",
    enable_auto_commit=False
)

producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    acks="all",
    max_block_ms=10000,
    value_serializer=lambda event: json.dumps(
        event, allow_nan=False
    ).encode("utf-8")
)

forwarded = 0
filtered = 0
invalid = 0


def commit_message(message):
    partition = TopicPartition(
        message.topic,
        message.partition
    )

    consumer.commit({
        partition: OffsetAndMetadata(
            message.offset + 1, ""
        )
    })


print("Stream processor started.")

try:
    for message in consumer:

        try:
            event = json.loads(
                message.value.decode("utf-8")
            )

            amount = event["amount"]

            if type(amount) not in (int, float):
                raise ValueError("Amount must be numeric")

            if not math.isfinite(amount):
                raise ValueError("Invalid amount")

        except (ValueError, KeyError, TypeError) as error:
            invalid += 1
            print(f"Invalid event: {error}")
            commit_message(message)
            continue

        if amount >= 300:

            metadata = producer.send(
                OUTPUT_TOPIC,
                value=event
            ).get(timeout=10)

            forwarded += 1

            print(
                f"FORWARDED: {event} | "
                f"Output partition: {metadata.partition} | "
                f"Output offset: {metadata.offset}"
            )

        else:
            filtered += 1
            print(f"FILTERED OUT: {event}")

        commit_message(message)

except KeyboardInterrupt:
    print("Processor stopped.")

finally:
    print(f"Forwarded: {forwarded}")
    print(f"Filtered out: {filtered}")
    print(f"Invalid: {invalid}")

    producer.close()
    consumer.close()
