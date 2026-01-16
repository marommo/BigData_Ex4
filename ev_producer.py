import csv
import json
from kafka import KafkaProducer


KAFKA_BROKER_URL = "localhost:9092"
KAFKA_TOPIC = "ev_cars_topic"


CSV_FILE_PATH = "/home/marom/pyspark/input/Electric_Vehicle_Population_Data.csv"

def main():

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER_URL,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    with open(CSV_FILE_PATH, newline="", encoding="utf-8") as csvfile:
        reader = csv.DictReader(csvfile)
        row_count = 0
        for row in reader:
          
            producer.send(KAFKA_TOPIC, value=row)
            row_count += 1
            if row_count % 1000 == 0:
                print(f"Sent {row_count} records...")

    producer.flush()
    print(f"Finished sending {row_count} records to topic '{KAFKA_TOPIC}'.")

if __name__ == "__main__":
    main()
