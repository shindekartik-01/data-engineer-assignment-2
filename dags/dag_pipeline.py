from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

# Define DAG
with DAG(
    dag_id="etl_pipeline_assignment2",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False
) as dag:

    # -------------------------------
    # Task 1: Load to Delta Lake
    # -------------------------------
    load_delta = BashOperator(
        task_id="load_to_delta",
        bash_command="""
        docker exec spark-master-a2 /opt/spark/bin/spark-submit \
        --packages io.delta:delta-spark_2.12:3.1.0 \
        --conf spark.jars.ivy=/tmp/.ivy \
        /scripts/load_to_delta.py
        """
    )

    # -------------------------------
    # Task 2: Spark Transformation
    # -------------------------------
    transform = BashOperator(
        task_id="spark_transformation",
        bash_command="""
        docker exec spark-master-a2 /opt/spark/bin/spark-submit \
        --packages io.delta:delta-spark_2.12:3.1.0 \
        --conf spark.jars.ivy=/tmp/.ivy \
        /scripts/spark_job.py
        """
    )

    # -------------------------------
    # Task 3: Load to ScyllaDB
    # -------------------------------
    load_scylla = BashOperator(
        task_id="load_to_scylla",
        bash_command="""
        docker exec spark-master-a2 /opt/spark/bin/spark-submit \
        --packages io.delta:delta-spark_2.12:3.1.0 \
        --conf spark.jars.ivy=/tmp/.ivy \
        /scripts/load_to_scylla.py
        """
    )

    # -------------------------------
    # Task Dependencies
    # -------------------------------
    load_delta >> transform >> load_scylla