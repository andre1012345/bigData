# Real-Time Volcano Monitoring
## A Big Data Streaming Pipeline for Volcanic Risk Detection

[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat&logo=apache-kafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?style=flat&logo=apache-spark&logoColor=white)](https://spark.apache.org/)
[![Hadoop](https://img.shields.io/badge/Hadoop-66CCFF?style=flat&logo=apache-hadoop&logoColor=black)](https://hadoop.apache.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=flat&logo=streamlit&logoColor=white)](https://streamlit.io/)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)

---

## Overview

Volcano observatories face a critical challenge: sifting through continuous, high-frequency sensor data to detect rising risk before critical escalation. This project implements a real-time streaming pipeline designed to provide clear, actionable insights from noisy, fast-moving environmental sensor streams.

**Pipeline Flow**: Kafka → Spark Structured Streaming → HDFS (Parquet) → Streamlit

The system processes synthetic volcano sensor data in real-time, computes risk scores based on weighted aggregations, and provides operators with immediate visibility into volcanic activity status through an interactive dashboard.

---

## Table of Contents

- [How It Works](#how-it-works)
- [System Architecture](#system-architecture)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Initial Setup](#initial-setup)
- [Running the System](#running-the-system)
- [System Components](#system-components)
- [Understanding Kafka Partitions](#understanding-kafka-partitions)
- [Understanding Checkpoints](#understanding-checkpoints)
- [Reset & Clean Start](#reset--clean-start)
- [Performance Tuning](#performance-tuning)
- [Troubleshooting](#troubleshooting)
- [Monitoring & Validation](#monitoring--validation)

---

## How It Works

The pipeline consists of three main components with different lifecycles:

1. **Producer** (`volcano_project/kafka/producer.py`): Generates synthetic volcano observations and publishes them to Kafka topic `volcano_observations`

2. **Spark Streaming Job** (`volcano_project/spark/volcano_streaming.py`): A long-running background process that:
   - Reads from Kafka continuously
   - Aggregates each micro-batch (default trigger: 60 seconds) into per-volcano averages
   - Computes a normalized `risk_score` in `[0, 1]` (+ `is_alert`)
   - Writes results as Parquet files to HDFS at `hdfs://namenode:8020/volcano/risk`

3. **Streamlit Dashboard** (`volcano_project/spark/volcano_dashboard.py`): An interactive UI that reads Parquet data from HDFS and displays the latest micro-batch output (with a manual refresh button)

**Why separate files?** The streaming job runs forever in the background, while the dashboard is an interactive UI process (separate container with its own lifecycle).

---

## System Architecture

```
┌──────────────────┐
│  Kafka Producer  │  volcano_project/kafka/producer.py
│  (Synthetic Data)│  Publishes to: volcano_observations
└────────┬─────────┘
         │
         ▼
┌──────────────────┐      ┌──────────────────────────┐      ┌──────────────────┐
│   Kafka Cluster  │─────▶│  Spark Streaming Job     │─────▶│  Hadoop (HDFS)   │
│   (Ingestion)    │      │  volcano_streaming.py    │      │    (Storage)     │
│   2 Brokers      │      │  - Windowed aggregation  │      │  /volcano/risk   │
│   ZooKeeper      │      │  - Risk computation      │      │  (Parquet files) │
└──────────────────┘      └──────────────────────────┘      └────────┬─────────┘
                                                                      │
                                                                      ▼
                                                           ┌──────────────────┐
                                                           │    Streamlit     │
                                                           │  volcano_        │
                                                           │  dashboard.py    │
                                                           │  localhost:8501  │
                                                           └──────────────────┘
```

---

## Project Structure

```
bigData/
├── docker-spark/
│   ├── docker-compose.yml          # Spark cluster (master + 2 workers)
│   └── Dockerfile
├── hadoop-environment/
│   ├── docker-compose.yml          # HDFS cluster (namenode + datanodes)
│   └── config/
├── kafka-docker/
│   ├── docker-compose.yml          # Kafka cluster (2 brokers + ZooKeeper)
│   └── kafka-init/                 # Topic creation service
└── volcano_project/
    ├── docker-compose.yml          # Producer + Dashboard services
    ├── kafka/
    │   ├── producer.py             # Event generator
    │   └── requirements.txt
    └── spark/
        ├── volcano_streaming.py    # Spark Structured Streaming job
        ├── volcano_dashboard.py    # Streamlit dashboard
        └── requirements.txt
```

**Key Insight**: Each component (Spark, Hadoop, Kafka, Application) has its own `docker-compose.yml`, enforcing modular design and independent lifecycle management.

---

## Prerequisites

### System Requirements
- **Memory**: Minimum 8GB RAM (16GB recommended)
- **CPU**: Multi-core recommended
- **Disk**: At least 20GB free space
- **OS**: Linux, macOS, or Windows with WSL2

### Software
- **Docker**: Version 20.10+
- **Docker Compose**: Version 2.0+
- **Python**: 3.8+ (optional, for local producer testing)

### Resource Management

This demo runs **Spark + Hadoop + Kafka (multi-container)** and can overwhelm laptops/desktops if Docker uses "all resources".

**Quick fixes if your PC struggles**:
- Reduce producer load: Edit `volcano_project/docker-compose.yml` and increase `EVENT_INTERVAL_SECONDS` (e.g., `2`) and/or reduce `N_VOLCANOES` (e.g., `3`)
- Cap container resources: Compose files include `cpus`/`mem_limit` defaults (override via env vars like `KAFKA_BROKER_MEM_LIMIT=768m`)
- Fewer Spark tasks: Set `SHUFFLE_PARTITIONS=4` when running streaming job
- Fewer Kafka partitions: Reduce `KAFKA_PARTITIONS` (default `20`)

---

## Initial Setup

Run from the repo root (the folder containing `docker-spark/`, `kafka-docker/`, `hadoop-environment/`, `volcano_project/`):

### 1. Create Shared Docker Network

```bash
docker network inspect volcano_network >/dev/null 2>&1 || docker network create volcano_network
```

All stacks connect to this network, enabling cross-stack communication via stable service names.

### 2. Start Docker Services (4 folders)

Start in this order:

```bash
cd docker-spark && docker compose up -d
cd ../hadoop-environment && docker compose up -d
cd ../kafka-docker && docker compose up -d
cd ../volcano_project && docker compose up -d
cd ..
```

**Wait ~30-60 seconds** for services to initialize before proceeding.

### 3. Verify Services

```bash
docker ps --format 'table {{.Names}}\t{{.Status}}'
```

You should see containers for:
- Spark: `spark-master`, `spark-worker-1`, `spark-worker-2`
- Hadoop: `namenode`, `datanode1`, `datanode2`, `datanode3` (plus `resourcemanager`, `nodemanager1`, `historyserver`)
- Kafka: `broker-1`, `broker-2`, `zookeeper`, `kafka-init` (exited)
- Application: `volcano-producer`, `volcano-dashboard`

**Note**: `kafka-init` is a one-shot job that creates the topic—it's expected to show `Exited (0)`.

### 4. Important: Data Persistence

HDFS data persists across container restarts via Docker volumes. For presentations/demos, remember to clean HDFS data before each run to show fresh real-time trends (see [Reset & Clean Start](#reset--clean-start)).

---

## Running the System

### Important: Clean Start for Real-Time Visualization

This project is designed to demonstrate **real-time processing** and risk trend visualization. For the best demo experience (especially for presentations), you should start with a clean slate each time you run the system.

**Why?** If you restart without clearing data, the dashboard will show:
- Old Parquet files from previous runs mixed with new data
- Confusing timestamps (old data from yesterday + new data from today)
- Risk trends that don't reflect the current simulation

**Recommended workflow before each demo**:

```bash
# 1. Stop any running streaming jobs (Ctrl+C in spark-submit terminal)

# 2. Clean HDFS data and checkpoints
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -rm -r -f /volcano/risk
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -rm -r -f /volcano/checkpoints/risk_simple

# 3. Now start fresh (Steps 1-3 below)
```

This ensures the dashboard shows **accurate, real-time trend evolution** for all 10 volcanoes from the moment you start the simulation.

---

### Step 1: Start the Producer

**Option A** (Recommended): Run in Docker (same network/DNS as Kafka):

```bash
cd volcano_project && docker compose up -d volcano-producer
docker logs -f volcano-producer
```

You should see logs like:
```
Connected to Kafka at `broker-1:9092,broker-2:9092`; producing to topic `volcano_observations`
```

**Option B**: Run locally with Python (uses host ports `29092/29093`):

```bash
cd volcano_project/kafka
python3 -m pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS=localhost:29092,localhost:29093 python3 producer.py
```

**Environment Variables**:
- `EVENT_INTERVAL_SECONDS`: Delay between events (default: `0.5`)
- `N_VOLCANOES`: Number of volcanoes to simulate (default: `10`)
- `PRODUCER_KEY_MODE`: Set to `none` to spread load across all partitions (default: key by `volcano_id`)

### Step 2: Start Spark Streaming Job

This is the "connector" that reads Kafka and writes Parquet to HDFS:

```bash
docker exec -it spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  /volcano_project/spark/volcano_streaming.py
```

**Keep this terminal running**. The command stays running until you stop it (Ctrl+C). Check the Spark UI to confirm the application is active.

**Batch duration (micro-batch interval)**: by default, the streaming job processes and writes one output “batch” every **60 seconds** (Spark `processingTime` trigger). Increasing this interval reduces the number of batch executions (lower scheduling overhead) but also makes the dashboard update less frequently.

**Environment Variables**:
- `SHUFFLE_PARTITIONS`: Number of Spark shuffle partitions (default: `10`, reduce to `4-10` for lower-end machines)
- `STARTING_OFFSETS`: Where to start reading (`earliest` or `latest`, default: `latest`)
- `TRIGGER_INTERVAL`: Micro-batch interval (default: `60 seconds`, Spark `processingTime`, e.g. `60 seconds` or `1 minute`)

Example (set batch duration to 5 seconds):
```bash
docker exec -it spark-master env TRIGGER_INTERVAL="5 seconds" /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  /volcano_project/spark/volcano_streaming.py
```

### Step 3: Open the Dashboard

Navigate to:
```
http://localhost:8501
```

**Features**:
- Real-time volcano status overview
- Trend plot (risk score over time)
- Manual refresh button (useful for demos)

**If dashboard says "risk path does not exist"**: The Spark job hasn't written Parquet yet. Wait ~1 minute and refresh.

---

## System Components

### 1. Kafka Cluster (Ingestion Layer)

**Services**:
- `broker-1`, `broker-2`: Kafka brokers
- `zookeeper`: Cluster coordination
- `kafka-init`: One-shot topic creation

**Topic Configuration**:
- **Name**: `volcano_observations`
- **Partitions**: 20 (default, configurable via `KAFKA_PARTITIONS`)
- **Replication Factor**: 2

**Key Design**: Messages are keyed by `volcano_id` to ensure all events for a volcano go to the same partition, preserving temporal order.

**Kafka UI**: http://localhost:8083 (monitor topics, consumers, partitions)

### 2. Spark Cluster (Processing Layer)

**Services**:
- `spark-master`: Cluster coordinator
- `spark-worker-1`, `spark-worker-2`: Processing workers

**Streaming Job** (`volcano_streaming.py`):
1. Reads from Kafka (`volcano_observations`)
2. Parses JSON payloads
3. Aggregates each micro-batch into per-volcano averages
4. Computes risk score (normalized to `[0,1]`):
   - `risk_score = 0.40×(avg_tremor/5) + 0.35×(avg_so2/20) + 0.25×(avg_temp/120)`
5. Writes Parquet to `hdfs://namenode:8020/volcano/risk`

**Checkpoint**: Stores stream state at `hdfs://namenode:8020/volcano/checkpoints/risk_simple`

**Spark UI (Master)**: http://localhost:8085 (cluster status, running apps)

### 3. Hadoop Cluster (Storage Layer)

**Services**:
- `namenode`: HDFS metadata manager
- `datanode1`, `datanode2`, `datanode3`: Data storage

**Output Path**: `/volcano/risk` (Parquet files, partitioned by processing time)

**NameNode UI**: http://localhost:9870 (HDFS health, file browser)

### 4. Producer (Data Source)

Generates synthetic sensor data for N volcanoes with:
- **Seismic tremor** (`tremor`): 0–5 (arbitrary units)
- **SO₂** (`so2`): 0–20 (arbitrary units)
- **Temperature** (`temp`): 50–120 °C

Values are random (seeded for reproducibility).

### 5. Streamlit Dashboard (Visualization)

Reads Parquet from HDFS every N seconds and displays:
- Current risk status per volcano (NORMAL/ELEVATED/CRITICAL)
- Time-series plots of sensor readings
- Risk score trends

**Thresholds**:
- NORMAL: risk_score < WATCH_THRESHOLD (default: `0.49`)
- ELEVATED: WATCH_THRESHOLD ≤ risk_score < ALERT_THRESHOLD (default: `0.70`)
- CRITICAL: risk_score ≥ ALERT_THRESHOLD

---

## Understanding Kafka Partitions

### Why Partitions Matter

Kafka partitions are the unit of parallelism:
- Each partition is consumed by **one Spark executor** at a time
- More partitions = more potential parallelism (up to executor count)

### Default Behavior

In this repo, Kafka topic auto-creation is **disabled** (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`) to avoid race conditions.

The `kafka-init` service creates `volcano_observations` with `KAFKA_PARTITIONS=20` before the producer starts sending.

### Check Current Partition Count

```bash
docker exec -it broker-1 kafka-topics --bootstrap-server broker-1:9092 \
  --describe --topic volcano_observations
```

Output:
```
Topic: volcano_observations   PartitionCount: 20   ReplicationFactor: 2
```

### Increase Partitions (Manual)

If the topic was auto-created with 1 partition:

```bash
docker exec -it broker-1 kafka-topics --bootstrap-server broker-1:9092 \
  --alter --topic volcano_observations --partitions 20
```

**Note**: You can only **increase** partitions, never decrease.

### Re-create Topic from Scratch

```bash
docker exec -it broker-1 kafka-topics --bootstrap-server broker-1:9092 \
  --delete --topic volcano_observations

cd kafka-docker && docker compose up -d --force-recreate kafka-init
```

### Partition Utilization Caveat

More partitions ≠ automatic speedup:
- Producer keys by `volcano_id` (10 IDs by default), so only ~10 partitions are actively used
- Spark throughput is capped by available cores/executors (~4 with 2 workers)
- 20 partitions won't make Spark 5× faster without more executors

**To spread load across all partitions**: Set `PRODUCER_KEY_MODE=none` (messages distributed round-robin).

---

## Understanding Checkpoints

Spark Structured Streaming uses a **checkpoint directory** to store:
- **Kafka offsets**: Which messages have been processed
- **Query metadata**: Stream ID, configuration
- **State**: For stateful operations (if any)

**Checkpoint Location**: `hdfs://namenode:8020/volcano/checkpoints/risk_simple`

### Why This Matters

- **Restart with checkpoint**: Streaming job resumes from last processed offset (no reprocessing)
- **Delete checkpoint**: Spark treats it as a new stream, uses `STARTING_OFFSETS` (default: `latest`)

### When to Delete Checkpoint

Delete if you want to:
- Reprocess all Kafka history (set `STARTING_OFFSETS=earliest`)
- Fix corrupted checkpoint state
- Change incompatible streaming logic

```bash
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -rm -r -f /volcano/checkpoints/risk_simple
```

---

## Reset & Clean Start

### For Presentations & Demos (Recommended Workflow)

Since this project visualizes **real-time risk trends**, you should reset data before each demonstration to show clean, accurate trend evolution.

**Quick reset before presenting**:

```bash
# 1. Stop streaming job (Ctrl+C in spark-submit terminal)

# 2. Clean HDFS
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -rm -r -f /volcano/risk
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -rm -r -f /volcano/checkpoints/risk_simple

# 3. (Optional) Delete old Kafka messages by re-creating the topic
# Stop the producer briefly to avoid send errors while the topic is deleted/re-created.
docker stop volcano-producer
docker exec -it broker-1 kafka-topics --bootstrap-server broker-1:9092 \
  --delete --topic volcano_observations
cd kafka-docker && docker compose up -d --force-recreate kafka-init
docker start volcano-producer

# 4. Restart streaming job
docker exec -it spark-master env STARTING_OFFSETS=latest /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  /volcano_project/spark/volcano_streaming.py
```

This ensures your dashboard displays real-time trends starting from the current moment, making it easy to demonstrate how risk scores evolve over time for all 10 volcanoes.

**If topic deletion fails** (some Kafka configs disable it): wipe Kafka volumes (deletes all topics/history):
```bash
cd kafka-docker && docker compose down -v && docker compose up -d
```

### Troubleshooting: Dashboard Shows "Old" Timestamps

**Symptom**: After restarting the project, dashboard shows data from previous days/hours mixed with current data.

**Cause**: Old Parquet files still in HDFS, or streaming job resuming from checkpoint.

**Solution**: Follow the "Quick reset before presenting" steps above.

### Full Wipe (Nuclear Option)

Deletes **all HDFS data** (volumes):

```bash
cd hadoop-environment && docker compose down -v && docker compose up -d
```

---

## Performance Tuning

### If PC Struggles / Crashes

1. **Reduce producer load**:
   ```yaml
   # volcano_project/docker-compose.yml
   environment:
     EVENT_INTERVAL_SECONDS: "2"  # Increase from 0.5
     N_VOLCANOES: "3"             # Reduce from 10
   ```

2. **Cap container memory**:
   ```yaml
   # Example: kafka-docker/docker-compose.yml
   services:
     broker-1:
       mem_limit: 768m
   ```

3. **Reduce Spark shuffle partitions**:
   ```bash
   docker exec -it spark-master env SHUFFLE_PARTITIONS=4 /spark/bin/spark-submit ...
   ```

4. **Reduce Kafka partitions**:
   ```yaml
   # kafka-docker/docker-compose.yml (kafka-init service)
   environment:
     KAFKA_PARTITIONS: "10"  # Reduce from 20
   ```

### Kafka Optimization

```properties
# Increase throughput (broker config)
batch.size=32768
linger.ms=10
compression.type=snappy
```

### Spark Optimization

```python
# In volcano_streaming.py or as env vars
spark.conf.set("spark.sql.shuffle.partitions", "10")  # Match Kafka partitions
spark.conf.set("spark.streaming.kafka.maxRatePerPartition", "1000")
```

---

## Troubleshooting

### 1. Spark Streaming Fails: "Can't open file '/volcano_project/...'"

**Cause**: The `volcano_project/` bind mount is missing inside Spark containers.

**Solution**: Recreate Spark containers:
```bash
cd docker-spark && docker compose down && docker compose up -d
```

### 2. Spark Crashes: "HDFSStateStore / minReplication / excluded"

**Cause**: Streaming job can't write checkpoint/state to HDFS.

**Solutions**:

- **Reduce shuffle partitions**:
  ```bash
  docker exec -it spark-master env SHUFFLE_PARTITIONS=10 /spark/bin/spark-submit ...
  ```

- **Reset checkpoint**:
  ```bash
  docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -rm -r -f /volcano/checkpoints/risk_simple
  ```

### 3. Producer Logs: "Kafka not ready, retrying in 5s..."

**Cause**: Producer started before Kafka was ready, or Kafka containers aren't running.

**Solution**:

1. Verify Kafka is running:
   ```bash
   docker ps --format 'table {{.Names}}\t{{.Status}}' | egrep 'broker-|zookeeper'
   ```

2. Restart Kafka stack:
   ```bash
   cd kafka-docker && docker compose up -d
   ```

The producer will auto-connect once Kafka is ready (logs go quiet after connection).

### 4. Dashboard Says "Risk path does not exist"

**Cause**: Spark streaming job hasn't written any Parquet yet.

**Solution**: Wait ~1 minute after starting the streaming job, then refresh the dashboard.

### 5. "I can't access ZooKeeper at http://localhost:2181"

**Explanation**: ZooKeeper is **not** an HTTP service—it uses a binary TCP protocol, so browsers won't work.

**Alternative**: Use Kafka UI at http://localhost:8083 (no direct ZooKeeper access needed for this demo).

### 6. No Data in Dashboard / Empty Plots

**Debug Steps**:

```bash
# 1. Check producer is running and sending events
docker logs volcano-producer

# 2. Verify Kafka has data
docker exec broker-1 kafka-console-consumer \
  --bootstrap-server broker-1:9092 \
  --topic volcano_observations \
  --max-messages 10

# 3. Check Spark streaming job
docker logs spark-master | tail -50

# 4. Verify HDFS has Parquet files
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -ls /volcano/risk
```

### 7. Out of Memory Errors

**Solutions**:
- Increase Docker Desktop memory allocation (Preferences → Resources)
- Reduce `N_VOLCANOES` and increase `EVENT_INTERVAL_SECONDS`
- Add `mem_limit` to compose files
- Reduce `SHUFFLE_PARTITIONS`

---

## Monitoring & Validation

### Health Checks

```bash
# Kafka topic list
docker exec broker-1 kafka-topics --bootstrap-server broker-1:9092 --list

# HDFS health
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfsadmin -report

# Spark cluster status
docker logs spark-master | grep "Registering worker"

# Producer status
docker logs volcano-producer | tail -20
```

### UIs

- **Spark Master**: http://localhost:8085
- **HDFS NameNode**: http://localhost:9870
- **Kafka UI**: http://localhost:8083
- **Streamlit Dashboard**: http://localhost:8501

### Data Validation

```bash
# List HDFS output
docker exec namenode /opt/hadoop-3.3.6/bin/hdfs dfs -ls -R /volcano/risk

# Sample Parquet contents
docker exec spark-master /spark/bin/spark-shell --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0
# In Spark shell:
spark.read.parquet("hdfs://namenode:8020/volcano/risk").show(10)
```

---

## Acknowledgments

**Presenter**: Andrea Fascì  
**Academic Year**: 2026/2027  
**Course**: Big Data Acquisition

Built entirely on open-source technologies. Inspired by real-world volcano monitoring systems operated by geological observatories worldwide.

---

## References

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Hadoop HDFS Architecture](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)
- [Streamlit Documentation](https://docs.streamlit.io/)

---

**⚠️ Disclaimer**: This system uses synthetically generated data for demonstration purposes. It is **not** intended for actual volcanic hazard monitoring. Real-world volcano monitoring requires calibrated instruments, domain expertise, and adherence to scientific standards.
