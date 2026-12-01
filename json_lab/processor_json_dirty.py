
from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import TopicPartition, OffsetAndMetadata
from validation_json import validate_event
import json

INPUT_TOPIC = "transactions-json-dirty"
OUTPUT_TOPIC = "transactions-json-dirty-filtered"
REJECTED_TOPIC = "transactions-json-rejected"

consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers="127.0.0.1:9093",
    api_version=(3, 6, 0),
    group_id="dirty-json-filter-group",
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

seen_ids = set()

forwarded = 0
filtered = 0
rejected = 0


def commit_message(message):

    partition = TopicPartition(
        message.topic,
        message.partition
    )

    consumer.commit({
        partition: OffsetAndMetadata(
            message.offset + 1,
            "",
            -1
        )
    })


print("Dirty JSON processor started.")

try:
    for message in consumer:

        raw = message.value.decode(
            "utf-8", errors="replace"
        )

        try:

            event = json.loads(raw)

            transaction_id = validate_event(event)

            if transaction_id in seen_ids:
                raise ValueError("Duplicate transaction ID")

        except (ValueError, KeyError, TypeError) as error:

            rejected_event = {
                "raw_message": raw,
                "error": str(error),
                "source_topic": message.topic,
                "partition": message.partition,
                "offset": message.offset
            }

            producer.send(
                REJECTED_TOPIC,
                value=rejected_event
            ).get(timeout=10)

            rejected += 1

            print(f"REJECTED: {rejected_event}")

            commit_message(message)

            continue

        if event["amount"] >= 300:

            producer.send(
                OUTPUT_TOPIC,
                value=event
            ).get(timeout=10)

            forwarded += 1

            print(f"FORWARDED: {event}")

        else:

            filtered += 1

            print(f"FILTERED OUT: {event}")

        seen_ids.add(transaction_id)

        commit_message(message)

except KeyboardInterrupt:
    print("Processor stopped.")

finally:

    print(f"Forwarded: {forwarded}")
    print(f"Filtered out: {filtered}")
    print(f"Rejected: {rejected}")

    producer.close()
    consumer.close()
