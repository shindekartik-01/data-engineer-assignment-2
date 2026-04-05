from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, sum
from cassandra.cluster import Cluster

# -------------------------------
# Step 1: Spark Session
# -------------------------------
spark = SparkSession.builder \
    .appName("Load to ScyllaDB") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# -------------------------------
# Step 2: Read from Delta
# -------------------------------
delta_path = "/opt/spark/delta-lake/customer_transactions"

df = spark.read.format("delta").load(delta_path)

# -------------------------------
# Step 3: Transform (same as before)
# -------------------------------
df = df.dropDuplicates(["transaction_id"])
df = df.filter(col("amount") > 0)
df = df.withColumn("transaction_date", to_date(col("timestamp")))

result = df.groupBy("customer_id", "transaction_date") \
    .agg(sum("amount").alias("daily_total"))

result.show(5)

# -------------------------------
# Step 4: Connect to ScyllaDB
# -------------------------------
print("🔌 Connecting to ScyllaDB...")

cluster = Cluster(["scylla-a2"])   # container name
session = cluster.connect()

# -------------------------------
# Step 5: Create Keyspace
# -------------------------------
session.execute("""
CREATE KEYSPACE IF NOT EXISTS test_keyspace
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
""")

session.set_keyspace("test_keyspace")

# -------------------------------
# Step 6: Create Table
# -------------------------------
session.execute("""
CREATE TABLE IF NOT EXISTS daily_customer_totals (
  customer_id TEXT,
  transaction_date DATE,
  daily_total FLOAT,
  PRIMARY KEY (customer_id, transaction_date)
);
""")

# -------------------------------
# Step 7: Insert Data
# -------------------------------
print("📥 Inserting data into ScyllaDB...")

for row in result.collect():
    session.execute("""
        INSERT INTO daily_customer_totals (customer_id, transaction_date, daily_total)
        VALUES (%s, %s, %s)
    """, (row.customer_id, row.transaction_date, float(row.daily_total)))

print("✅ Data successfully loaded into ScyllaDB")

# -------------------------------
# Close connection
# -------------------------------
cluster.shutdown()
spark.stop()