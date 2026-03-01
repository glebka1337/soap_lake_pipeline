<div align="center">

# End-to-End E-commerce Data Pipeline

**A scalable, reliable infrastructure for streaming clickstream data processing, analytics, and visualization.**

[![Python](https://img.shields.io/badge/Python-3.10-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://python.org)
[![Apache Kafka](https://img.shields.io/badge/Kafka-7.4-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![ClickHouse](https://img.shields.io/badge/ClickHouse-Latest-FFCC01?style=for-the-badge&logo=clickhouse&logoColor=black)](https://clickhouse.com)
[![dbt](https://img.shields.io/badge/dbt--core-1.7-FF694B?style=for-the-badge&logo=dbt&logoColor=white)](https://getdbt.com)
[![Airflow](https://img.shields.io/badge/Airflow-2.8-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white)](https://airflow.apache.org)
[![MinIO](https://img.shields.io/badge/MinIO-Latest-C72C48?style=for-the-badge&logo=minio&logoColor=white)](https://minio.io)
[![Metabase](https://img.shields.io/badge/Metabase-Latest-509EE3?style=for-the-badge&logo=metabase&logoColor=white)](https://metabase.com)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)](https://docker.com)

</div>

---

## 📋 Project Description

This project provides a robust, end-to-end data pipeline designed for an e-commerce platform. It handles the continuous ingestion of clickstream events, ensures reliable archiving, builds scalable OLAP tables, and automates analytical data modeling. The entire infrastructure is containerized and managed via Docker Compose, demonstrating modern DataOps practices, idempotency, and fault tolerance.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    EG["Event Generator<br/>(Python)"] -->|Produces| K["Apache Kafka"]

    subgraph Batch/Archive
        K -->|Consumer 1| D["Python S3 Dumper"]
        D -->|Batches| S3["MinIO<br/>(Data Lake / Raw Archive)"]
    end

    subgraph Streaming/OLAP
        K -->|Consumer 2| CH["ClickHouse"]
        CH -->|"Kafka Engine"| MV["Materialized View"]
        MV -->|"Inserts"| MT["MergeTree Table"]
    end

    subgraph Data Transformation
        MT --> STG["dbt Staging"]
        STG --> MART["dbt Marts"]
    end

    subgraph Orchestration
        AF["Apache Airflow<br/>(via Astronomer Cosmos)"] -.->|Orchestrates| STG
    end

    subgraph Visualization
        MART --> MB["Metabase"]
    end

    style EG fill:#3776AB,color:#fff,stroke:none
    style K fill:#231F20,color:#fff,stroke:none
    style D fill:#3776AB,color:#fff,stroke:none
    style S3 fill:#C72C48,color:#fff,stroke:none
    style CH fill:#FFCC01,color:#000,stroke:none
    style MV fill:#FFCC01,color:#000,stroke:none
    style MT fill:#FFCC01,color:#000,stroke:none
    style STG fill:#FF694B,color:#fff,stroke:none
    style MART fill:#FF694B,color:#fff,stroke:none
    style AF fill:#017CEE,color:#fff,stroke:none
    style MB fill:#509EE3,color:#fff,stroke:none
```

---

## 💡 Key Features

*   **Streaming & Batching:** Implements a Lambda-like architecture, separating the hot analytical path (real-time ingestion into ClickHouse) from the cold storage path (batched archiving to MinIO for re-processing).
*   **Data Modeling:** Leverages `dbt` to transform raw event streams into analytical models, including transposing events into flat, session-level sales funnel marts.
*   **Observability:** Utilizes `astronomer-cosmos` to dynamically map `dbt` models into granular Airflow DAG tasks, providing visibility into individual transformation steps rather than treating `dbt` as a black box.
*   **Infrastructure as Code (IaC):** Employs automated initialization scripts to transparently configure Airflow connections and performs Zero-Touch Provisioning for Metabase via its REST API, eliminating manual UI configuration upon startup.

---

## 🛠️ Technology Stack

*   **Apache Kafka:** Distributed message broker ensuring at-least-once delivery for the clickstream events.
*   **ClickHouse:** Decoupled columnar OLAP database utilizing its native Kafka engine for real-time data ingestion.
*   **dbt (Data Build Tool):** SQL-based transformation engine used for structuring data into staging layers and business marts.
*   **Apache Airflow:** Workflow orchestration tool responsible for scheduling and executing the `dbt` transformation DAGs.
*   **MinIO:** S3-compatible object storage acting as the raw data lake/archive.
*   **Metabase:** Business Intelligence tool providing dashboards built directly on top of the ClickHouse analytical marts.
*   **Docker Compose:** Containerization platform used to define and run the entire multi-container infrastructure locally.

---

## 🚀 Quickstart

### Step 1: Configuration

Clone the repository and set up the required environment variables:

```bash
cp .env.example .env
```
*Note: Review and populate the `.env` file with appropriate passwords and credentials before proceeding.*

### Step 2: Deployment

The complete infrastructure can be provisioned using the provided `Makefile`:

```bash
make up
```

### Step 3: Accessing Services

Once the containers are healthy, the following user interfaces are available:

| Service | Address | Default Login | Default Password |
|---|---|---|---|
| **Airflow** | [localhost:8080](http://localhost:8080) | `admin` | `admin_secret_rules` |
| **MinIO** | [localhost:9003](http://localhost:9003) | `tyler_durden` | `project_mayhem_1999` |
| **Metabase** | [localhost:3000](http://localhost:3000) | `admin@paperstreet.com` | `project_mayhem_1999` |

*Note: Metabase is automatically provisioned and pre-configured to connect to ClickHouse upon initial startup.*
