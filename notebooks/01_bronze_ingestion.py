# Databricks notebook source
SRC = "/Volumes/workspace/retail/raw/final_project_retail"
display(dbutils.fs.ls(f"{SRC}/transactions"))
print("transactions:", spark.read.parquet(f"{SRC}/transactions/").count())
for f in ["products", "stores", "returns"]:
    print(f, spark.read.parquet(f"{SRC}/{f}.parquet").count())

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone

# Path to the raw source files
SRC = "/Volumes/workspace/retail/raw/final_project_retail"

# Use the workspace catalog
spark.sql("USE CATALOG workspace")

# Create the Bronze schema
spark.sql("CREATE SCHEMA IF NOT EXISTS retail_bronze")

# Keep the session time zone in UTC to avoid date and hour shifts
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Generate a batch ID shared by all four Bronze tables for this ingestion run
BATCH_ID = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")

print("Bronze schema ready")
print("Batch ID:", BATCH_ID)

# COMMAND ----------

# Read all eight quarterly transaction files and capture source paths
transactions_raw = (
    spark.read.parquet(f"{SRC}/transactions/")
    .select("*", F.col("_metadata.file_path").alias("_source_file"))
)

# Add ingestion metadata and partition columns without filtering any rows
transactions_bronze = (
    transactions_raw
    .withColumn("_ingest_timestamp", F.current_timestamp())
    .withColumn("_batch_id", F.lit(BATCH_ID))
    .withColumn("year", F.year("InvoiceDate"))
    .withColumn("month", F.month("InvoiceDate"))
)

# Preview the data and inspect the schema
display(transactions_bronze.limit(5))
transactions_bronze.printSchema()

# COMMAND ----------

# Append transactions to a Delta table partitioned by year and month
(    transactions_bronze.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .partitionBy("year", "month")
    .saveAsTable("workspace.retail_bronze.transactions"))

# Verify the saved table's row count
bronze_count = spark.table(
    "workspace.retail_bronze.transactions").count()

print("Bronze transactions row count:", bronze_count)

assert bronze_count == 987739, ( f"Expected 987739 rows, but found {bronze_count}")

# COMMAND ----------

expected_counts = {"products": 624, "stores": 63, "returns": 73617}

for name, expected in expected_counts.items():
    # Read source data and add metadata
    df = spark.read.parquet(f"{SRC}/{name}.parquet").select("*", F.col("_metadata.file_path").alias("_source_file"))
    df = df.withColumn("_ingest_timestamp", F.current_timestamp()).withColumn("_batch_id", F.lit(BATCH_ID))

    # Append to the Bronze Delta table
    table = f"workspace.retail_bronze.{name}"
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)

    # Verify the row count
    actual = spark.table(table).count()
    print(f"{name}: {actual}")
    assert actual == expected, f"{name}: expected {expected}, but found {actual}"

# COMMAND ----------

# Display row counts for all four Bronze tables
names = ["transactions", "products", "stores", "returns"]
counts = [(name, spark.table(f"workspace.retail_bronze.{name}").count()) for name in names]
display(spark.createDataFrame(counts, ["table_name", "row_count"]))

# COMMAND ----------

# Display the Bronze transaction schema
spark.table("workspace.retail_bronze.transactions").printSchema()

# COMMAND ----------

