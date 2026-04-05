# 🚀 Data Engineering Assignment 2

## 📌 Overview

This project implements an end-to-end data engineering pipeline using Delta Lake, Apache Spark, ScyllaDB, and Apache Airflow.

The pipeline handles data generation, storage, transformation, and loading into a NoSQL database, all orchestrated using Airflow in a Dockerized environment.

---

## 🏗️ Architecture

Data Generation → Delta Lake → Spark ETL → ScyllaDB
↑
Airflow Orchestration

---

## 🛠️ Tech Stack

* Apache Spark
* Delta Lake
* ScyllaDB
* Apache Airflow
* Docker

---

## ⚙️ Setup Instructions

### 1️⃣ Start Services

```bash
docker-compose up -d
```

### 2️⃣ Load Data into Delta Lake

```bash
docker exec -it spark-master-a2 /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.1.0 --conf spark.jars.ivy=/tmp/.ivy /scripts/load_to_delta.py
```

### 3️⃣ Run Spark Transformation

```bash
docker exec -it spark-master-a2 /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.1.0 --conf spark.jars.ivy=/tmp/.ivy /scripts/spark_job.py
```

### 4️⃣ Load Data into ScyllaDB

```bash
docker exec -it spark-master-a2 bash -c "export PYTHONPATH=/usr/local/lib/python3.8/dist-packages && /opt/spark/bin/spark-submit --packages io.delta:delta-spark_2.12:3.1.0 --conf spark.jars.ivy=/tmp/.ivy /scripts/load_to_scylla.py"
```

---

## 📊 Data Processing Steps

* Deduplication of transactions
* Filtering invalid records (amount ≤ 0)
* Extracting transaction_date from timestamp
* Aggregating daily totals per customer

---

## 📥 Sample Input

```
transaction_id,customer_id,amount,timestamp,merchant
abc123,C1001,120.50,2025-11-30T10:00:00Z,STORE_1
```

---

## 📤 Sample Output

```
customer_id | transaction_date | daily_total
--------------------------------------------
C1001       | 2025-11-30       | 450.20
```

---

## 🗄️ ScyllaDB Schema

```sql
CREATE TABLE daily_customer_totals (
    customer_id TEXT,
    transaction_date DATE,
    daily_total FLOAT,
    PRIMARY KEY (customer_id, transaction_date)
);
```

---

## 🔁 Delta Lake Features

* ACID transactions
* Versioning support
* Time travel queries
* Transaction history tracking

---

## 🌐 Airflow

Access UI:
http://localhost:8091

Login:

* Username: admin
* Password: admin

DAG Name:
etl_pipeline_assignment2

---

## 🎥 Demo Video

(Add your video link here) : https://drive.google.com/file/d/1JxIlbfEC33SkdidSv3zY9Aor9SRHMgno/view?usp=drive_link

---

## ⚠️ Troubleshooting

* Airflow scheduler may not trigger automatically due to SQLite limitations
* Cassandra driver issue resolved using PYTHONPATH
* Ensure Docker Desktop is running before executing commands

---

## 💡 Key Learnings

* Built a complete ETL pipeline
* Worked with Delta Lake versioning
* Integrated Spark with ScyllaDB
* Handled real-world debugging issues

---

## 🏁 Conclusion

This project demonstrates a complete data engineering workflow from raw data ingestion to processed data storage using modern tools and containerized deployment.
