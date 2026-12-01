
import csv
import json
import math

input_file = "../csv_lab/data/transactions_dirty.csv"
output_file = "data/transactions_dirty.jsonl"

count = 0


def convert_number(value, converter):

    if value is None or value.strip() == "":
        return None

    try:
        converted = converter(value)

        if isinstance(converted, float):
            if not math.isfinite(converted):
                return value

        return converted

    except ValueError:
        # Preserve incorrect values for later validation
        return value


with open(
    input_file,
    encoding="utf-8-sig",
    newline=""
) as source:

    reader = csv.reader(source)

    header = next(reader)

    with open(
        output_file,
        "w",
        encoding="utf-8"
    ) as target:

        for row in reader:

            if len(row) != 4:

                event = {
                    "raw_row": row,
                    "conversion_error": (
                        f"Expected 4 columns, received {len(row)}"
                    )
                }

            else:

                event = {
                    "transaction_id": convert_number(
                        row[0], int
                    ),
                    "user_id": convert_number(
                        row[1], int
                    ),
                    "amount": convert_number(
                        row[2], float
                    ),
                    "timestamp": row[3] or None
                }

            target.write(
                json.dumps(event, allow_nan=False) + "\n"
            )

            count += 1

print(f"Converted {count} records.")
print(f"Output file: {output_file}")
