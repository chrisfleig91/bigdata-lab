# Wichtig über pip installieren
# python <= v3.11: pip install kafka-python
# python >= v3.12: pip install kafka-python-ng 
import json
import random
import time
from kafka import KafkaProducer
from datetime import datetime

# Konfiguration
TOPIC = 'traffic-raw-json'
BOOTSTRAP_SERVERS = 'localhost:9092'

# spezifischer Serializer für JSON Daten, wird dem Kafka Producer für die Erkennung der Daten mitgegeben
def json_serializer(data):
    return json.dumps(data).encode('utf-8')

producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP_SERVERS],
    value_serializer=json_serializer
)

print(f"Starte die Datengenerierung für Topic: {TOPIC}...")

try:
    while True:
        # Erzeuge Sensordaten
        data = {
            "sensor_id": f"SENSOR_{random.randint(1, 10)}",
            "car_count": random.randint(1, 5),
            "avg_speed": round(random.uniform(20.0, 60.0), 2),
            "status": random.choice(["Green", "Yellow", "Red"]),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        print(f"Sende: {data}...")
        producer.send(TOPIC, data)
        time.sleep(1)
except KeyboardInterrupt:
    print(f"Erfolgreich gesendet!")
finally:
    producer.close()