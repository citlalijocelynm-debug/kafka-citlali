import json, os
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/iot_db")

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

client = MongoClient(MONGO_URI)
coleccion = client["iot_db"]["telemetria_iot"]

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='grupo-iot',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for msg in consumer:
    datos = msg.value
    info = sensores_info.get(datos["sensor_id"])
    if not info:
        continue
    documento = {
        "sensor_id": datos["sensor_id"],
        "temperatura": datos["temperatura"],
        "ubicacion": info["ubicacion"],
        "responsable": info["responsable"],
        "timestamp": datetime.now().isoformat()
    }
    coleccion.insert_one(documento)
    print("Guardado:", documento)


