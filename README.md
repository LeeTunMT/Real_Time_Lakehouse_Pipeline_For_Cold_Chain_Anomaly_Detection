# Real-Time Lakehouse Pipeline for Cold-Chain Anomaly Detection

This project focuses on designing and implementing a modern **real-time data pipeline** to monitor and detect anomalies in **cold-chain supply systems**.  

The system addresses key challenges such as **low-latency processing**, **data consistency (ACID transactions)**, and **scalability** through a **Real-Time Lakehouse architecture**.

---

# System Architecture

The proposed architecture combines the **Kappa Architecture** (stream-first processing) with the **Medallion Lakehouse Model** for structured data organization.

![Architecture Overview](1_Image_arch/approach_architecture.png)

---

## Lakehouse Architecture

The data storage layer follows the **Lakehouse paradigm**, allowing unified storage for both real-time and analytical workloads while maintaining **ACID guarantees**.

![Lakehouse Architecture](1_Image_arch/lakehouse_arch.png)

---

# Data Pipeline Flow

The system contains two primary processing paths:

- **Hot Path (Real-time Monitoring)**
- **Cold Path (Historical Lakehouse Storage)**

![Pipeline Flow](1_Image_arch/data_pipeline_flow.png)

---

# Detailed System Architecture

The full architecture integrates streaming, storage, query engines, orchestration, and monitoring tools.

![Full Architecture](1_Image_arch/full_detail_architecture.png)

---

# Hot Path – Real-Time Observation

### Ingestion
IoT sensor data (simulated using an **OGC SensorThings-like model**) is streamed into **Apache Kafka (KRaft mode)**.

### Processing
**Apache Flink** consumes the data stream and performs:

- Context enrichment using **Redis**
- Real-time **threshold-based anomaly detection**

### Serving
The processed results are published to Kafka topics:

- `enriched`
- `alerts`

These streams are then consumed by **ClickHouse** for **real-time OLAP analytics** and visualized in **Apache Superset dashboards**.

---

# Cold Path – Lakehouse Storage

### Storage
Raw sensor data and anomaly alerts are written by Flink into **MinIO** in **Apache Iceberg format** (Bronze Layer).

### ETL and Refinement
**Apache Spark (PySpark)** performs transformations following the **Medallion architecture**:

- **Silver Layer**
  - Data cleaning
  - Deduplication
  - Data Quality validation using **Deequ**

- **Gold Layer**
  - Business-level aggregations
  - Analytical tables

### Analytical Query Layer
**Trino** queries the Lakehouse directly via **Hive Metastore**, enabling high-performance analytical queries and BI dashboards.

---

# Dashboard Monitoring

The system provides real-time operational monitoring through interactive dashboards.

![Dashboard](1_Image_arch/dashboard.png)

---

# Tech Stack

| Component | Technology |
|----------|------------|
| Message Broker | Apache Kafka (KRaft Mode) |
| Stream Processing | Apache Flink (Table API & SQL) |
| Batch Processing | Apache Spark (PySpark) |
| Table Format | Apache Iceberg |
| Storage | MinIO (S3-compatible) |
| Metadata | Hive Metastore + PostgreSQL |
| Real-Time OLAP | ClickHouse |
| Query Engine | Trino |
| Orchestration | Dagster |
| Monitoring | Prometheus + Grafana |
| Cache / Lookup | Redis |

---

# Project Structure

```
├── docker-compose.yml
│   └── Deploy the entire data platform using containers
│
├── data-generator/
│   └── IoT sensor data simulation (Mean-Reverting process)
│
├── data-metadata/
│   └── Initialization scripts for iot_context_db (PostgreSQL)
│
├── flink-jobs/
│   └── Flink streaming jobs (Ingestion, Enrichment, Detection)
│
├── spark-jobs/
│   └── ETL jobs implementing Medallion layers (Bronze → Silver → Gold)
│
├── flink-jars/
│   └── Connector libraries (Kafka, Iceberg, S3, PostgreSQL)
│
├── spark-jars/
│   └── Spark dependencies (Iceberg, Deequ)
│
├── hive-config/
│   └── core-site.xml and hive-site.xml configuration
│
├── trino-config/
│   └── Catalog configuration for ClickHouse, Iceberg, and Kafka
│
├── 1_Image_arch/
│   └── Architecture diagrams and dashboard screenshots
│
└── *.Dockerfile
    └── Custom container images for Flink, Hive, Spark
```

---

# Data Flow

### Context Data (IoT Context)

IoT metadata is stored in **PostgreSQL (`iot_context_db`)**, including six core entities based on the **OGC SensorThings model**:

- Sensor
- Thing
- Location
- Observation
- Datastream
- FeatureOfInterest

This metadata is synchronized into **Redis** to enable **low-latency lookup during Flink stream processing**.

---

### Stream Processing Jobs

**Job 1**
```
Kafka Raw → Iceberg Bronze
```

**Job 2**

```
Kafka Raw → Enrichment + Anomaly Detection → Kafka Enriched / Alerts
```

**Job 3**

```
Kafka Alerts → Iceberg Bronze
```

---

### Batch Processing

**Dagster** orchestrates scheduled **Spark jobs** to process:

**Silver Layer**
- Deduplication
- Data quality validation (Deequ)

**Gold Layer**
- Business aggregations
- Analytical datasets

---

# System Monitoring

Operational metrics are monitored via **Prometheus + Grafana**, including:

- Kafka **consumer lag**
- Flink **resource utilization**
- Pipeline **throughput**
- System **availability**

This ensures stable pipeline operations.

---

# Experimental Results

The system demonstrates strong performance under the experimental environment:

| Metric | Result |
|------|------|
| Data Freshness | < 1 second (sensor → dashboard) |
| Throughput | > 20,000 events/sec |
| Consistency | Exactly-once processing + ACID transactions |
| System Availability | 99.99% uptime |

---

# Key Contributions

- Real-time anomaly detection for **cold-chain logistics**
- Unified **streaming + lakehouse architecture**
- Integration of **Flink, Iceberg, Spark, Trino, ClickHouse**
- **Low-latency enrichment** via Redis
- **Data quality validation** using Deequ
- Full pipeline observability with **Prometheus & Grafana**

---

# Future Improvements

- Machine learning–based anomaly detection
- Auto-scaling streaming cluster
- Advanced data governance and lineage
- Integration with real IoT edge devices

---

# License

This project is released for **research and educational purposes**.