import pandas as pd
from sklearn.datasets import load_iris
from sklearn.model_selection import train_test_split
import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
import json

# Load environment variables
load_dotenv()
HADOOP_NAMENODE = os.getenv('HADOOP_NAMENODE')
SPARK_MASTER_URL = os.getenv('SPARK_MASTER_URL')

# Initialize Spark - connect to remote master
spark = SparkSession.builder \
    .appName("Prepare_Data") \
    .master(SPARK_MASTER_URL) \
    .config("spark.submit.deployMode", "cluster") \
    .getOrCreate()

# load dataset
iris = load_iris()
df = pd.DataFrame(iris.data, columns=['feature1', 'feature2', 'feature3', 'feature4'])
df['target'] = iris.target

# class names mapping
class_mapping = {
    'class_names': iris.target_names.tolist(),
    'target_mapping': {int(i): name for i, name in enumerate(iris.target_names)}
}

# save to hadoop
mapping_df = spark.createDataFrame([{'data': json.dumps(class_mapping)}])
mapping_df.coalesce(1).write.mode('overwrite').text(f"{HADOOP_NAMENODE}/data/class_mapping")

# 7/3
train_df, test_df = train_test_split(df, test_size=0.3, random_state=42)

# convert to Spark DataFrames
train_spark = spark.createDataFrame(train_df)
test_spark = spark.createDataFrame(test_df)

# upload to hadoop
train_spark.coalesce(1).write.mode('overwrite').option('header', 'true').csv(f"{HADOOP_NAMENODE}/data/train")
test_spark.coalesce(1).write.mode('overwrite').option('header', 'true').csv(f"{HADOOP_NAMENODE}/data/test")



print(f"Train: {len(train_df)} rows")
print(f"Test: {len(test_df)} rows")
print("Data uploaded to Hadoop successfully!")

spark.stop()