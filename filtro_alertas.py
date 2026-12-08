import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    group_id='grupo-filtro',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

for msg in consumer:
    datos = msg.value
    if datos["temperatura"] > 30:
        producer.send('alertas-criticas', datos)
        print("ALERTA >30:", datos)
    else:
        print("Descartado:", datos)


