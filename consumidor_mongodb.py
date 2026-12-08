import json, os
from kafka import KafkaConsumer
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/iot_db")

client = MongoClient(MONGO_URI)
coleccion = client["iot_db"]["alertas_temperatura"]

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='grupo-mongo',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for msg in consumer:
    coleccion.insert_one(msg.value)
    print("Guardado en MongoDB:", msg.value)


