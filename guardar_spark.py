import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/iot_db")
client = MongoClient(MONGO_URI)
coleccion = client["iot_db"]["alertas_spark"]

schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("timestamp", StringType(), True),
])

spark = SparkSession.builder \
    .appName("GuardarSpark") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.mongodb.spark:mongo-spark-connector_2.12:10.2.1") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df_raw = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "latest") \
    .load()

df = df_raw.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", col("timestamp").cast("timestamp"))

def guardar_batch(batch_df, batch_id):
    # toPandas() falla en Python 3.12 por falta de distutils, collect() es equivalente
    rows = batch_df.collect()
    if not rows:
        print("⏳ Batch vacío")
        return
    docs = []
    for r in rows:
        d = r.asDict()
        if d.get("timestamp") is not None:
            d["timestamp"] = str(d["timestamp"])
        docs.append(d)
    coleccion.insert_many(docs)
    print("✅ Batch guardado en MongoDB")

query = df.writeStream \
    .foreachBatch(guardar_batch) \
    .outputMode("append") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()


