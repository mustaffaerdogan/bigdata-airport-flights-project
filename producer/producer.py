import os
import time
import csv
import json
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = "flights"

# CSV kolonları (flights.csv header'ına göre)
COLUMNS = [
    "id", "year", "month", "day", "dep_time", "sched_dep_time", "dep_delay",
    "arr_time", "sched_arr_time", "arr_delay", "carrier", "flight", "tailnum",
    "origin", "dest", "air_time", "distance", "hour", "minute", "time_hour", "name"
]

# Kafka bağlantısı için retry mekanizması
MAX_RETRIES = 30
RETRY_DELAY = 5

producer = None
for attempt in range(MAX_RETRIES):
    try:
        print(f"Kafka'ya bağlanılıyor... (deneme {attempt + 1}/{MAX_RETRIES})")
        producer = KafkaProducer(
            bootstrap_servers=KAFKA,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print("Kafka bağlantısı başarılı!")
        break
    except NoBrokersAvailable:
        print(f"Kafka henüz hazır değil, {RETRY_DELAY} saniye bekleniyor...")
        time.sleep(RETRY_DELAY)

if producer is None:
    print("HATA: Kafka'ya bağlanılamadı!")
    exit(1)

print(f"Starting producer, reading from /app/data/flights.csv")
print(f"Sending to Kafka topic: {TOPIC}")

try:
    with open("/app/data/flights.csv", "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)  # DictReader kullanarak kolon isimleriyle oku
        count = 0
        for row in reader:
            # NaN değerleri None'a çevir
            flight_data = {}
            for col in COLUMNS:
                value = row.get(col, "")
                if value == "" or value.lower() == "nan":
                    flight_data[col] = None
                else:
                    # Sayısal değerleri dönüştürmeyi dene
                    try:
                        if "." in value:
                            flight_data[col] = float(value)
                        else:
                            flight_data[col] = int(value)
                    except ValueError:
                        flight_data[col] = value
            
            producer.send(TOPIC, flight_data)
            count += 1
            
            if count % 1000 == 0:
                print(f"Sent {count} messages...")
            
            time.sleep(0.05)  # veri akış hızı (micro-batch hissetmek için)
    
    producer.flush()
    print(f"Done producing. Total messages sent: {count}")
    
except FileNotFoundError:
    print("ERROR: /app/data/flights.csv not found!")
    exit(1)
except Exception as e:
    print(f"ERROR: {e}")
    exit(1)
