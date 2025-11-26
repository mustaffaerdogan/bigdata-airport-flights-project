import os, time, csv
from kafka import KafkaProducer

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "flights"

producer = KafkaProducer(bootstrap_servers=KAFKA)

with open("/app/data/flights.csv", "r", encoding="utf-8") as f:
    reader = csv.reader(f)
    headers = next(reader)  # başlık satırı varsa
    for row in reader:
        # örnek: csv'yi json string'e çevirmek istersin; burada basit CSV string
        message = ",".join(row)
        producer.send(TOPIC, message.encode("utf-8"))
        time.sleep(0.05)  # veri akış hızı (micro-batch hissetmek için)
producer.flush()
print("Done producing")
