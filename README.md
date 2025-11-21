# ML Pipeline with Kafka, Spark, Hadoop & Airflow

Real-time machine learning pipeline for Iris flower classification using distributed systems.

## Architecture

```
┌──────────┐     ┌────────┐     ┌───────┐     ┌────────┐
│  Hadoop  │────▶│ Spark  │────▶│ Kafka │────▶│  Web   │
│  (HDFS)  │     │   ML   │     │Stream │     │  App   │
└──────────┘     └────────┘     └───────┘     └────────┘
      ▲               │              ▲              │
      │               ▼              │              ▼
      │          ┌─────────┐         │         Real-time
      └──────────│ Airflow │─────────┘        Monitoring
                 │   DAG   │
                 └─────────┘
```

## Tech Stack

- **Hadoop**: Distributed data storage (HDFS)
- **Spark**: ML model training & streaming predictions
- **Kafka**: Real-time data streaming
- **Airflow**: Pipeline orchestration
- **Flask**: Web monitoring dashboard

## Project Structure

```
├── .env                    
├── requirements.txt                 
├── app.py                  
├── be/
│   ├── train_model.py 
│   ├── explore.ipynb 
│   ├── ml_pipeline_dag.py
│   ├── prepare_data.py  
│   ├── kafka_producer.py
│   └── streaming_predict.py
└── templates/
    └── index.html         
```

## Setup

```bash
# Generate SSH key if you don't have one
ssh-keygen -t rsa -b 4096

# Copy SSH key to each machine
ssh-copy-id labsit-09@192.168.80.53  
ssh-copy-id donghuynh0@192.168.80.55  
ssh-copy-id donghuynh0@192.168.80.57
ssh-copy-id labsit23@192.168.80.87
```

### 1. Start External Services


**Hadoop, Kafka, Spark**
```bash
# Start
docker compose up -d
```

### 2. Configure Airflow

```bash
# Install dependencies
pip install -r requirements.txt

# Start Airflow
docker compose up -d
```

## Usage

### 1. Run ML Pipeline
- Access Airflow: http://localhost:8080
- Login: admin/admin123
- Enable and trigger DAG: `ml_pipeline`

### 2. Monitor Real-time Results
```bash
python app.py
```

## Pipeline Tasks

1. **start_hadoop**: Start Hadoop Docker services
2. **start_spark**: Start Spark Docker services
3. **start_kafka**: Start Kafka Docker services
4. **wait_services**: Wait for all services to be ready (30s)
5. **prepare_data**: Upload Iris dataset to Hadoop HDFS
6. **train_model**: Train RandomForest classifier with Spark ML
7. **start_producer**: Stream test data from HDFS to Kafka
8. **streaming_predict**: Real-time predictions with Spark Streaming
9. **wait_streaming**: Wait for streaming to complete (60s)

## Data Flow

1. Dataset split (70/30) → Stored in Hadoop HDFS
2. Spark reads train data from HDFS → Trains model → Saves to HDFS
3. Producer reads stream data from HDFS → Sends to Kafka topic
4. Spark Streaming reads from Kafka → Predicts → Writes predictions back to Kafka
5. Web app monitors both Kafka topics → Displays real-time dashboard

## Monitoring

- **Airflow**: http://localhost:8080
- **Dashboard**: http://localhost:5000 

## Configuration

Update `.env` with your network IPs:


## Key Features

- **No Local Storage**: All data stored in Hadoop HDFS
- **Distributed Processing**: Spark handles ML training and streaming
- **Real-time Pipeline**: Kafka streams data for instant predictions
- **Automated Orchestration**: Airflow manages entire workflow
- **Live Monitoring**: Web dashboard shows streaming predictions
