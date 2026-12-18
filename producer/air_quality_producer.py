import csv
import json
import random
import time
from kafka import KafkaProducer



KAFKA_SERVER = "localhost:9092"
TOPIC = "air_quality"
DATASET_PATH = "data/cleaned/air_quality_cleaned.csv"
STREAM_DELAY = 2  # seconds between records



producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value:
        json.dumps(value).encode("utf-8")
)




with open(DATASET_PATH, "r", encoding="utf-8") as file:
    rows = list(csv.DictReader(file))


print()
print("=" * 65)
print("        AIR QUALITY STREAM PRODUCER")
print("=" * 65)
print(f"Kafka Server : {KAFKA_SERVER}")
print(f"Kafka Topic  : {TOPIC}")
print(f"Records      : {len(rows)}")
print(f"Delay        : {STREAM_DELAY} seconds")
print("Mode         : RANDOMIZED DATASET REPLAY")
print("=" * 65)
print()


try:

    replay_number = 1

    while True:

        # Shuffle the actual dataset records
        random.shuffle(rows)

        print()
        print("-" * 65)
        print(f"Starting Dataset Replay #{replay_number}")
        print("Records have been randomized.")
        print("-" * 65)
        print()

        for count, row in enumerate(rows, start=1):

            data = {
                "city": row["city"],
                "location": row["location"],
                "date": row["date"],
                "pm25": float(row["pm25"]),
                "pm10": float(row["pm10"]),
                "o3": float(row["o3"]),
                "no2": float(row["no2"]),
                "so2": float(row["so2"]),
                "co": float(row["co"])
            }

            producer.send(
                TOPIC,
                value=data
            )

            print(
                f"Sent {count:04d} | "
                f"{data['city']} | "
                f"{data['location']} | "
                f"PM2.5: {data['pm25']}"
            )

            time.sleep(STREAM_DELAY)

        print()
        print("=" * 65)
        print(f"Dataset Replay #{replay_number} Completed")
        print("Reshuffling dataset and restarting...")
        print("=" * 65)

        replay_number += 1


except KeyboardInterrupt:

    print()
    print("=" * 65)
    print("Stopping producer...")
    print("=" * 65)


finally:

    producer.flush()
    producer.close()

    print("Kafka producer closed.")