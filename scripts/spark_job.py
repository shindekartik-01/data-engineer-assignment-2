from pyspark.sql import SparkSession
from cassandra.cluster import Cluster

# Create Spark session with Delta
spark = SparkSession.builder \
    .appName("Load to Scylla") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Read transformed data
df = spark.read.format("delta").load("/opt/spark/delta-lake/customer_transactions")

print("Checking data before insert...")
df.show(5)

# Connect to Scylla
cluster = Cluster(["scylla-a2"])
session = cluster.connect()

# Use keyspace
session.execute("USE test_keyspace")

# Insert data
for row in df.collect():
    session.execute(
        """
        INSERT INTO daily_customer_totals (customer_id, transaction_date, daily_total)
        VALUES (%s, %s, %s)
        """,
        (row["customer_id"], row["transaction_date"], float(row["daily_total"]))
    )

print("Data inserted into Scylla")

spark.stop()