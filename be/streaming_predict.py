from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark.sql.functions import from_json, col, to_json, struct
from pyspark.sql.types import StructType, StructField, DoubleType
import os
from dotenv import load_dotenv

# load env vars
load_dotenv()
SPARK_MASTER_URL = os.getenv('SPARK_MASTER_URL')
HADOOP_NAMENODE = os.getenv('HADOOP_NAMENODE')
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS')
KAFKA_INPUT_TOPIC = os.getenv('KAFKA_INPUT_TOPIC')
KAFKA_OUTPUT_TOPIC = os.getenv('KAFKA_OUTPUT_TOPIC')

# initialize Spark
spark = SparkSession.builder \
    .appName("Streaming_Prediction") \
    .master(SPARK_MASTER_URL) \
    .getOrCreate()

# load model from hadoop
model = PipelineModel.load(f"{HADOOP_NAMENODE}/data/model")

# schema for incoming data
schema = StructType([
    StructField("feature1", DoubleType()),
    StructField("feature2", DoubleType()),
    StructField("feature3", DoubleType()),
    StructField("feature4", DoubleType()),
])

# read from Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("subscribe", KAFKA_INPUT_TOPIC) \
    .load()

# parse json to schema
parsed_df = df.select(from_json(col("value").cast("string"), schema).alias("data")).select("data.*")

# predict
predictions = model.transform(parsed_df)

# parse out to json 
output_df = predictions.select(
    to_json(struct("feature1", "feature2", "feature3", "feature4", "prediction")).alias("value")
)

# write to Kafka
query = output_df.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
    .option("topic", KAFKA_OUTPUT_TOPIC) \
    .option("checkpointLocation", f"{HADOOP_NAMENODE}/data/checkpoint") \
    .start()

query.awaitTermination()