from pyspark.sql import SparkSession
from delta.tables import DeltaTable

# Create Spark session with Delta support
spark = SparkSession.builder \
    .appName("Load to Delta") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# -------------------------------
# Step 1: Read CSV
# -------------------------------
print("Reading CSV data...")

df = spark.read.csv(
    "/opt/spark/data/transactions.csv",
    header=True,
    inferSchema=True
)

df.show(5)

# -------------------------------
# Step 2: Write to Delta Lake
# -------------------------------
print("Writing data to Delta Lake...")

delta_path = "/opt/spark/delta-lake/customer_transactions"

df.write.format("delta") \
    .mode("overwrite") \
    .save(delta_path)

print("Data loaded into Delta Lake")

# -------------------------------
# Step 3: Delta Table History
# -------------------------------
print("Showing Delta Table History...")

delta_table = DeltaTable.forPath(spark, delta_path)
delta_table.history().show(truncate=False)

# -------------------------------
# Step 4: Time Travel (OLD VERSION)
# -------------------------------
print("Reading old version (version 0)...")

old_df = spark.read.format("delta") \
    .option("versionAsOf", 0) \
    .load(delta_path)

old_df.show(5)

# -------------------------------
# Stop Spark (LAST)
# -------------------------------
spark.stop()