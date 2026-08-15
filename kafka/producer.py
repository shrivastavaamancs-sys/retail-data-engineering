import csv
import json
import time
from kafka import KafkaProducer

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "retail-sales"
CSV_FILE = r".\data\retail_data.csv"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

print("Kafka Producer started...")

with open(CSV_FILE, mode="r", encoding="utf-8", errors="ignore") as file:
    reader = csv.DictReader(file)

    for row in reader:
        producer.send(TOPIC_NAME, value=row)

        print(
            f"Sent: Invoice={row['Invoice']} | "
            f"StockCode={row['StockCode']}"
        )

        

producer.flush()
producer.close()

print("All records sent successfully!")