from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
import time
import os
from dotenv import load_dotenv

load_dotenv()
PROJECT_DIR = os.getenv('PROJECT_DIR')

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'ml_pipeline',
    default_args=default_args,
    description='ML Pipeline with Kafka, Spark and Hadoop',
    schedule=None,  
    catchup=False,
)

# Task 1: Prepare and upload data to Hadoop
prepare_data = BashOperator(
    task_id='prepare_data',
    bash_command=f'cd {PROJECT_DIR} && python3 be/prepare_data.py',
    dag=dag,
)

# Task 2: Train model with Spark
train_model = BashOperator(
    task_id='train_model',
    bash_command=f'cd {PROJECT_DIR} && python3 be/train_model.py',
    dag=dag,
)

# Task 3: Start Kafka producer
start_producer = BashOperator(
    task_id='start_producer',
    bash_command=f'cd {PROJECT_DIR} && python3 be/kafka_producer.py &',
    dag=dag,
)

# Task 4: Start Spark streaming prediction
streaming_predict = BashOperator(
    task_id='streaming_predict',
    bash_command=f'cd {PROJECT_DIR} && python3 be/streaming_predict.py &',
    dag=dag,
)

# Wait for streaming to process
def wait_streaming():
    time.sleep(60)

wait_streaming_task = PythonOperator(
    task_id='wait_streaming',
    python_callable=wait_streaming,
    dag=dag,
)

prepare_data >> train_model >> start_producer >> streaming_predict >> wait_streaming_task


# # Task 1: Start Hadoop
# start_hadoop_namenode = BashOperator(
#     task_id='start_hadoop_namenode',
#     bash_command='ssh msi@192.168.1.23 "cd /home/msi/bd/hadoop && docker compose -f docker-compose.namenode.yml up -d"',
#     dag=dag,
# )

# start_hadoop_datanode = BashOperator(
#     task_id='start_hadoop_datanode',
#     bash_command='ssh msi@192.168.1.23 "cd /home/msi/bd/hadoop && docker compose -f docker-compose.datanode.yml up -d"',
#     dag=dag,
# )

# # Task 2: Start Spark
# start_spark_master = BashOperator(
#     task_id='start_spark_master',
#     bash_command='ssh msi@192.168.1.23 "cd /home/msi/bd/spark && docker compose up -d spark-master"',
#     dag=dag,
# )

# start_spark_worker = BashOperator(
#     task_id='start_spark_worker',
#     bash_command='ssh msi@192.168.1.23 "cd /home/msi/bd/spark && docker compose up -d spark-worker"',
#     dag=dag,
# )

# # Task 3: Start Kafka
# start_kafka = BashOperator(
#     task_id='start_kafka',
#     bash_command='ssh msi@192.168.1.100 "cd /home/msi/bd/kafka && docker compose up -d"',
#     dag=dag,
# )

# # Wait for services to be ready
# def wait_services():
#     time.sleep(30)

# wait_services_task = PythonOperator(
#     task_id='wait_services',
#     python_callable=wait_services,
#     dag=dag,
# )

# # Task 4: Prepare and upload data to Hadoop
# prepare_data = BashOperator(
#     task_id='prepare_data',
#     bash_command=f'cd {PROJECT_DIR} && python3 prepare_data.py',
#     dag=dag,
# )

# # Task 5: Train model with Spark
# train_model = BashOperator(
#     task_id='train_model',
#     bash_command=f'cd {PROJECT_DIR} && python3 be/train_model.py',
#     dag=dag,
# )

# # Task 6: Start Kafka producer (streaming simulation)
# start_producer = BashOperator(
#     task_id='start_producer',
#     bash_command=f'cd {PROJECT_DIR} && python3 be/kafka_producer.py &',
#     dag=dag,
# )

# # Task 7: Start Spark streaming prediction
# streaming_predict = BashOperator(
#     task_id='streaming_predict',
#     bash_command=f'cd {PROJECT_DIR} && python3 be/streaming_predict.py &',
#     dag=dag,
# )

# # Wait for streaming to process
# def wait_streaming():
#     time.sleep(60)

# wait_streaming_task = PythonOperator(
#     task_id='wait_streaming',
#     python_callable=wait_streaming,
#     dag=dag,
# )

# [start_hadoop_namenode, start_hadoop_datanode, start_spark_master, start_spark_worker, start_kafka] >> wait_services_task >> prepare_data >> train_model >> start_producer >> streaming_predict >> wait_streaming_task