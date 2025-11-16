from flask import Flask, render_template, jsonify
from kafka import KafkaConsumer
import json
import os
from dotenv import load_dotenv
import threading
from collections import deque

# load env vars
load_dotenv()
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS')
KAFKA_INPUT_TOPIC = os.getenv('KAFKA_INPUT_TOPIC')
KAFKA_OUTPUT_TOPIC = os.getenv('KAFKA_OUTPUT_TOPIC')
HADOOP_NAMENODE = os.getenv('HADOOP_NAMENODE')
SPARK_MASTER_URL = os.getenv('SPARK_MASTER_URL')

app = Flask(__name__)

# store recent data
input_data_store = deque(maxlen=50)
prediction_data_store = deque(maxlen=50)

# load class names from Hadoop
def load_class_mapping():
    spark = SparkSession.builder \
            .appName("Load_Class_Mapping") \
            .master(SPARK_MASTER_URL) \
            .getOrCreate()
        
    mapping_df = spark.read.text(f"{HADOOP_NAMENODE}/data/class_mapping")
    mapping_json = mapping_df.first()[0]
    mapping = json.loads(mapping_json)
    
    spark.stop()
    return mapping['class_names']

class_names = load_class_mapping()

def consume_input_data():
    consumer = KafkaConsumer(
        KAFKA_INPUT_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='latest'
    )
    
    for message in consumer:
        data = message.value
        data['timestamp'] = message.timestamp
        input_data_store.append(data)

def consume_predictions():
    consumer = KafkaConsumer(
        KAFKA_OUTPUT_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='latest'
    )
    
    for message in consumer:
        data = message.value
        data['timestamp'] = message.timestamp
        
        # map prediction to class name
        data['class_name'] = class_names[int(data['prediction'])]
        
        prediction_data_store.append(data)

# creates and starts threads 
input_thread = threading.Thread(target=consume_input_data, daemon=True)
prediction_thread = threading.Thread(target=consume_predictions, daemon=True)
input_thread.start()
prediction_thread.start()

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/input_data')
def get_input_data():
    return jsonify(list(input_data_store))

@app.route('/api/predictions')
def get_predictions():
    return jsonify(list(prediction_data_store))

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5001, debug=True)