# Kafka — Práctica: telemetría IoT, pipeline y Spark

Práctica de Apache Kafka con Docker, Python y Spark Structured Streaming.
Kafka corre en local con KRaft (`apache/kafka:3.7.0`, puerto `9092`) y MongoDB en local (`mongodb://localhost:27017/iot_db`).

## Requisitos

- Docker y Docker Compose
- Python 3.12, Java 11 o 17
- `pip install kafka-python-ng pymongo pyspark==3.5.0 pandas`

## Arranque rápido

```bash
docker compose up -d
docker run -d --name mongo-1 -p 27017:27017 mongo:7
python3 -m venv venv
source venv/bin/activate
pip install kafka-python-ng pymongo pyspark==3.5.0 pandas
export MONGO_URI='mongodb://localhost:27017/iot_db'
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

Crear los topics:

```bash
docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic telemetria-iot --partitions 3 --replication-factor 1
docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic telemetria-bruta --partitions 3 --replication-factor 1
docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic alertas-criticas --partitions 3 --replication-factor 1
```

## Actividad 1 — Enriquecimiento de datos en vuelo

- `productor_iot.py`: publica cada 2 s en el topic `telemetria-iot` un JSON con solo `sensor_id` (S-01 a S-04) y `temperatura` (15-38 °C).
- `consumidor_iot.py`: lee `telemetria-iot`, enriquece cada mensaje con `ubicacion` y `responsable` según el sensor (S-01 Invernadero Norte / Ana, S-02 Invernadero Sur / Pedro, S-03 Almacén Semillas / Laura, S-04 Zona de Cuarentena / Marc), añade `timestamp` y lo guarda en MongoDB, colección `telemetria_iot`.

## Actividad 2 — Pipeline de dos topics

- `productor_sensor.py`: publica cada 1 s en `telemetria-bruta` un JSON con `sensor_id`, `temperatura` (15-38 °C) y `timestamp`.
- `filtro_alertas.py`: es consumidor y productor a la vez. Lee `telemetria-bruta` y solo republica en `alertas-criticas` los mensajes con `temperatura > 30`; los demás los descarta.
- `consumidor_mongodb.py`: lee solo `alertas-criticas` y guarda cada mensaje en MongoDB, colección `alertas_temperatura`. Por eso esa colección solo contiene temperaturas mayores a 30 °C.

## Actividad 3 — Análisis con Spark Structured Streaming

Requiere que el pipeline de la Actividad 2 esté corriendo.

- `analisis_spark.py`: lee `alertas-criticas` en tiempo real con Spark Structured Streaming y calcula, en ventanas de 30 segundos, la temperatura media por sensor (`temp_media`). Muestra el resultado en consola con `outputMode("complete")` y un trigger cada 10 segundos.
- `guardar_spark.py`: lee `alertas-criticas` con Spark y guarda los lotes en MongoDB con `foreachBatch`, en la colección `alertas_spark`. Imprime `✅ Batch guardado en MongoDB` o `⏳ Batch vacío`. Nota: usa `collect()` en lugar de `toPandas()` porque `toPandas()` falla en Python 3.12 (PySpark 3.5 necesita `distutils`, eliminado en Python 3.12).

## Archivos

- `docker-compose.yml`: Kafka en modo KRaft, contenedor `kafka-1`, puerto `9092`.
- `productor_iot.py`, `consumidor_iot.py`: Actividad 1.
- `productor_sensor.py`, `filtro_alertas.py`, `consumidor_mongodb.py`: Actividad 2.
- `analisis_spark.py`, `guardar_spark.py`: Actividad 3.

> README listo.

