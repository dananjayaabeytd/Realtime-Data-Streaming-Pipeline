# Real-Time Data Streaming Pipeline

A comprehensive real-time data streaming and processing pipeline that demonstrates modern data engineering practices using Apache Kafka, Apache Spark, Apache Airflow, and Cassandra.

## 🏗️ Architecture Overview

This project implements a complete real-time data pipeline that:

1. **Data Ingestion**: Fetches random user data from an external API
2. **Stream Processing**: Uses Apache Kafka for real-time data streaming
3. **Workflow Orchestration**: Employs Apache Airflow for task scheduling and management
4. **Stream Analytics**: Processes data with Apache Spark Streaming
5. **Data Storage**: Persists processed data in Apache Cassandra

## 🔧 Technologies Used

### Core Technologies

- **Apache Kafka**: Distributed streaming platform for real-time data feeds
- **Apache Spark**: Unified analytics engine for large-scale data processing
- **Apache Airflow**: Platform for workflow orchestration and scheduling
- **Apache Cassandra**: NoSQL database for handling large amounts of data
- **Python**: Primary programming language
- **Docker & Docker Compose**: Containerization and orchestration

### Python Libraries

- **PySpark**: Python API for Apache Spark
- **Kafka-Python**: Python client for Apache Kafka
- **Cassandra-Driver**: Python driver for Apache Cassandra
- **Requests**: HTTP library for API calls
- **Apache Airflow**: Workflow management system

## 📊 Data Flow

```
External API → Airflow DAG → Kafka Producer → Kafka Topic → Spark Streaming → Cassandra
```

### Detailed Flow:

1. **Data Source**: Random user data from `https://randomuser.me/api/`
2. **Airflow DAG**: Scheduled task fetches and formats user data
3. **Kafka Producer**: Sends formatted data to `users_created` topic
4. **Kafka Broker**: Manages the message queue and distribution
5. **Spark Streaming**: Consumes messages from Kafka in real-time
6. **Data Transformation**: Spark processes and structures the data
7. **Cassandra Storage**: Final storage in `spark_streams.created_users` table

## 🗂️ Project Structure

```
data-en-1/
├── dags/
│   └── kafka_stream.py          # Airflow DAG for data ingestion
├── script/
│   └── entrypoint.sh           # Airflow initialization script
├── artifacts/                  # Spark artifacts and checkpoints
├── docker-compose.yml          # Multi-service container orchestration
├── requirements.txt            # Python dependencies
├── spark_stream.py            # Spark streaming application
└── README.md                  # Project documentation
```

## 🚀 Quick Start

### Prerequisites

- Docker and Docker Compose installed
- Python 3.9+ (for local development)
- At least 8GB RAM available for containers

### 1. Clone and Setup

```bash
git clone <repository-url>
cd data-en-1
```

### 2. Start Infrastructure Services

```bash
# Start all services using Docker Compose
docker-compose up -d

# Wait for services to be healthy (check with)
docker-compose ps
```

### 3. Verify Service Status

- **Kafka Control Center**: http://localhost:9021
- **Airflow Web UI**: http://localhost:8080 (admin/admin)
- **Spark Master UI**: http://localhost:9090

### 4. Set Up Python Environment (Local Development)

```bash
# Create virtual environment
python -m venv .venv

# Activate virtual environment
# Windows:
.venv\Scripts\activate
# Linux/Mac:
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 5. Run the Streaming Application

```bash
# Ensure all Docker services are running
python spark_stream.py
```

## 🔧 Configuration Details

### Kafka Configuration

- **Bootstrap Servers**: `localhost:9092`
- **Topic**: `users_created`
- **Zookeeper**: `localhost:2181`

### Cassandra Configuration

- **Host**: `localhost:9042`
- **Keyspace**: `spark_streams`
- **Table**: `created_users`

### Spark Configuration

- **Application Name**: `SparkDataStreaming`
- **Checkpoint Location**: `/tmp/checkpoint`
- **Required Packages**:
  - Cassandra Connector: `com.datastax.spark:spark-cassandra-connector_2.13:3.4.1`
  - Kafka Connector: `org.apache.spark:spark-sql-kafka-0-10_2.13:3.4.1`

### Airflow Configuration

- **Web UI**: http://localhost:8080
- **Default Credentials**: admin/admin
- **Schedule**: Daily execution
- **DAG**: `user_automation`

## 📋 Services Overview

### Docker Services

| Service           | Port | Purpose                  |
| ----------------- | ---- | ------------------------ |
| Zookeeper         | 2181 | Kafka coordination       |
| Kafka Broker      | 9092 | Message streaming        |
| Schema Registry   | 8081 | Schema management        |
| Control Center    | 9021 | Kafka monitoring         |
| Airflow Webserver | 8080 | Workflow management UI   |
| Spark Master      | 9090 | Spark cluster management |
| Cassandra         | 9042 | Data storage             |
| PostgreSQL        | 5432 | Airflow metadata         |

## 🎯 Key Features

### Data Ingestion (Airflow DAG)

- Fetches random user data from external API
- Formats and structures data consistently
- Publishes to Kafka topic every minute
- Scheduled for daily execution

### Stream Processing (Spark)

- Real-time consumption from Kafka
- Schema validation and data transformation
- Fault-tolerant processing with checkpointing
- Direct integration with Cassandra

### Data Storage (Cassandra)

- Distributed NoSQL storage
- Optimized for write-heavy workloads
- Automatic table and keyspace creation
- UUID-based primary keys

## 🐛 Troubleshooting

### Common Issues

1. **Port Conflicts**

   ```bash
   # Check if ports are in use
   netstat -an | findstr "9092\|8080\|9042"
   ```

2. **Docker Services Not Starting**

   ```bash
   # Check service logs
   docker-compose logs [service-name]

   # Restart specific service
   docker-compose restart [service-name]
   ```

3. **Spark Connection Issues**

   - Ensure Kafka and Cassandra services are healthy
   - Check if required JARs are downloaded
   - Verify network connectivity between containers

4. **Airflow DAG Not Appearing**
   - Check DAG syntax: `python dags/kafka_stream.py`
   - Verify file permissions
   - Refresh Airflow UI

### Service Health Checks

```bash
# Check all container status
docker-compose ps

# Test Kafka connectivity
docker exec broker kafka-topics --bootstrap-server localhost:9092 --list

# Test Cassandra connectivity
docker exec cassandra cqlsh -e "DESCRIBE KEYSPACES;"
```

## 📈 Monitoring

### Kafka Monitoring

- Access Confluent Control Center at http://localhost:9021
- Monitor topic throughput, consumer lag, and broker health

### Spark Monitoring

- Spark Master UI: http://localhost:9090
- Monitor job execution, stages, and resource usage

### Airflow Monitoring

- Web UI: http://localhost:8080
- Track DAG runs, task status, and execution logs

## 🔄 Data Schema

### User Data Structure

```json
{
  "id": "UUID",
  "first_name": "string",
  "last_name": "string",
  "gender": "string",
  "address": "string",
  "post_code": "string",
  "email": "string",
  "username": "string",
  "dob": "string",
  "registered_date": "string",
  "phone": "string",
  "picture": "string"
}
```

## 🛠️ Development

### Adding New Features

1. Modify the Airflow DAG in `dags/kafka_stream.py`
2. Update Spark processing logic in `spark_stream.py`
3. Extend Cassandra schema if needed

### Testing

```bash
# Test individual components
python -c "from dags.kafka_stream import get_data; print(get_data())"

# Validate Spark job locally
python spark_stream.py
```

## 📝 License

This project is for educational and demonstration purposes.

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Commit your changes
4. Push to the branch
5. Create a Pull Request

---

**Note**: This pipeline is designed for learning purposes. For production use, consider additional configurations for security, monitoring, and scalability.
