from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
import os
from dotenv import load_dotenv

# load enn vars
load_dotenv()
SPARK_MASTER_URL = os.getenv('SPARK_MASTER_URL')
HADOOP_NAMENODE = os.getenv('HADOOP_NAMENODE')

# initialize Spark
spark = SparkSession.builder \
    .appName("Train_ML_Model") \
    .master(SPARK_MASTER_URL) \
    .getOrCreate()

# load train data from hadoop
train_data = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{HADOOP_NAMENODE}/data/train/*.csv")

# extract features and vetorize 
feature_cols = [col for col in train_data.columns if col != 'target']
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

# create model
rf = RandomForestClassifier(labelCol="target", featuresCol="features", numTrees=100)

pipeline = Pipeline(stages=[assembler, rf])

# train
model = pipeline.fit(train_data)

# upload model to hadoop
model.write().overwrite().save(f"{HADOOP_NAMENODE}/data/model")

print("Model trained and saved to Hadoop successfully!")
spark.stop()