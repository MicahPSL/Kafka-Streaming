
import csv
import json

input_file = "../csv_lab/data/transactions.csv"
output_file = "./data/transactions.jsonl"

count = 0

with open(input_file, encoding="utf-8-sig", newline="") as source:
    reader = csv.DictReader(source)

    with open(output_file, "w", encoding="utf-8") as target:
        for row in reader:
            event = {
                "transaction_id": int(row["transaction_id"]),
                "user_id": int(row["user_id"]),
                "amount": float(row["amount"]),
                "timestamp": row["timestamp"]
            }

            target.write(json.dumps(event, allow_nan=False) + "\n")
            count += 1

print(f"Converted {count} transactions.")
print(f"Output file: {output_file}")
