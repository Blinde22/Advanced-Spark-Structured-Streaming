# Write your kafka producer code here

import time
from pathlib import Path
from kafka import KafkaProducer

TOPIC = "sensor-events"
CSV_PATH = Path(__file__).resolve().parent.parent / "data" / "events_dirty.json"


def main():
    producer = KafkaProducer(
        bootstrap_servers="127.0.0.1:9092"
    )

    with open(CSV_PATH, "r", encoding="utf-8") as file:
        for line in file:
            event = line.strip()

            if not event:
                continue

            producer.send(
                TOPIC,
                value=event.encode("utf-8")
            ).get(timeout=10)

            print(f"Sent: {event}")
            time.sleep(0.05)

    producer.close()
    print("All events sent!")


if __name__ == "__main__":
    main()
