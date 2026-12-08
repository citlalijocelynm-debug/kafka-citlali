import json, random, time
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

while True:
    mensaje = {
        "sensor_id": random.choice(sensores),
        "temperatura": round(random.uniform(15, 38), 1),
        "timestamp": datetime.now().isoformat()
    }
    producer.send('telemetria-bruta', mensaje)
    print("Enviado:", mensaje)
    time.sleep(1)


