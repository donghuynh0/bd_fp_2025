from kafka import KafkaProducer
import json
import time
import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

# load env vars
load_dotenv()
HADOOP_NAMENODE = os.getenv('HADOOP_NAMENODE')
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS')
KAFKA_INPUT_TOPIC = os.getenv('KAFKA_INPUT_TOPIC')
SPARK_MASTER_URL = os.getenv('SPARK_MASTER_URL')

# initialize Spark
spark = SparkSession.builder \
    .appName("Kafka_Producer") \
    .master(SPARK_MASTER_URL) \
    .getOrCreate()

# read data from hadopp
test_data = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{HADOOP_NAMENODE}/data/test/*.csv")

# initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# send data to Kafka
for row in test_data.collect():
    data = {
        'feature1': float(row['feature1']),
        'feature2': float(row['feature2']),
        'feature3': float(row['feature3']),
        'feature4': float(row['feature4'])
    }
    
    producer.send(KAFKA_INPUT_TOPIC, value=data)
    print(f"Sent: {data}")
    time.sleep(1)

producer.flush()
producer.close()
spark.stop()
print("Streaming completed!")