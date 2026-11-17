# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Set the catalog and time zone, then create the Silver schema
spark.sql("USE CATALOG workspace")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql("CREATE SCHEMA IF NOT EXISTS retail_silver")

# Read the four Bronze tables
txns = spark.table("workspace.retail_bronze.transactions")
products = spark.table("workspace.retail_bronze.products")
stores = spark.table("workspace.retail_bronze.stores")
returns = spark.table("workspace.retail_bronze.returns")

print("Silver setup ready")

# COMMAND ----------

# Record the initial row count
audit = []
before = txns.count()

# Remove non-positive quantities
clean_txns = txns.filter(F.col("Quantity") > 0)
after = clean_txns.count()
audit.append(("1. Quantity > 0", before, after, before - after))

# Remove non-positive prices
before = after
clean_txns = clean_txns.filter(F.col("UnitPrice") > 0)
after = clean_txns.count()
audit.append(("2. UnitPrice > 0", before, after, before - after))

# Keep only transactions from 2024 and 2025
before = after
clean_txns = clean_txns.filter(F.year("InvoiceDate").isin(2024, 2025))
after = clean_txns.count()
audit.append(("3. Valid invoice year", before, after, before - after))

# Retain guest transactions and add a flag
clean_txns = clean_txns.withColumn("is_guest", F.col("CustomerID").isNull())

# Display the quality audit and guest count
display(spark.createDataFrame(audit, ["step", "rows_before", "rows_after", "rows_removed"]))
print("Guest transactions retained:", clean_txns.filter(F.col("is_guest")).count())

# COMMAND ----------

# Aggregate returns by invoice and product before joining
returns_agg = returns.groupBy("OriginalInvoiceNo", "StockCode").agg(
    F.sum("Quantity").alias("returned_qty"),
    F.count("*").alias("return_events"))

# Join aggregated returns to cleaned transactions
unified = clean_txns.join(returns_agg, (clean_txns.InvoiceNo == returns_agg.OriginalInvoiceNo) & (clean_txns.StockCode == returns_agg.StockCode), "left")
unified = unified.withColumn("returned_quantity", F.coalesce("returned_qty", F.lit(0)))
unified = unified.withColumn("net_quantity", F.col("Quantity") - F.col("returned_quantity"))
unified = unified.withColumn("is_return", F.col("returned_qty").isNotNull())

# Remove duplicate and unnecessary join columns
unified = unified.drop(returns_agg.StockCode).drop("OriginalInvoiceNo")

# Verify that the join preserves row counts and net quantities are valid
assert unified.count() == clean_txns.count(), "Fan-out: row count changed after the join"
assert unified.filter("net_quantity < 0").count() == 0, "Returned more units than sold"

# Preview sales with multiple return events
display(unified.filter("return_events > 1").select(
    "InvoiceNo", "StockCode", F.col("Quantity").alias("gross_qty"),
    "returned_qty", F.col("net_quantity").alias("net_qty"), "return_events"
).limit(5))

# COMMAND ----------

# Get distinct keys of retained sales
sale_keys = clean_txns.select("InvoiceNo", "StockCode").distinct()

# Find return events with no matching retained sale
orphan_returns = returns.join(sale_keys, (returns.OriginalInvoiceNo == sale_keys.InvoiceNo) & (returns.StockCode == sale_keys.StockCode), "left_anti")

# Count orphan return events and affected invoice-product pairs
orphan_event_count = orphan_returns.count()
orphan_pair_count = orphan_returns.select("OriginalInvoiceNo", "StockCode").distinct().count()
print("Orphan return events:", orphan_event_count)
print("Orphan invoice-product pairs:", orphan_pair_count)

# COMMAND ----------

# Trim all string columns
products_clean = products
for name, dtype in products_clean.dtypes:
    if dtype == "string":
        products_clean = products_clean.withColumn(name, F.trim(F.col(name)))

# Convert LastUpdated to a date
products_clean = products_clean.withColumn("LastUpdated", F.to_date("LastUpdated"))

# Keep the latest record for each product
product_window = Window.partitionBy("StockCode").orderBy(F.col("LastUpdated").desc_nulls_last())
products_clean = products_clean.withColumn("_rn", F.row_number().over(product_window))
products_clean = products_clean.filter(F.col("_rn") == 1).drop("_rn")

# Verify uniqueness and inspect categories
print("Products before:", products.count())
print("Products after:", products_clean.count())
assert products_clean.count() == products_clean.select("StockCode").distinct().count(), "Duplicate product keys"
display(products_clean.select("Category").distinct().orderBy("Category"))

# COMMAND ----------

# Trim all string columns
stores_clean = stores
for name, dtype in stores_clean.dtypes:
    if dtype == "string":
        stores_clean = stores_clean.withColumn(name, F.trim(F.col(name)))

# Standardize region names and convert dates
stores_clean = stores_clean.withColumn("Region", F.initcap(F.lower("Region")))
stores_clean = stores_clean.withColumn("LastUpdated", F.to_date("LastUpdated"))
stores_clean = stores_clean.withColumn("OpenDate", F.to_date("OpenDate"))

# Keep the latest record for each store
store_window = Window.partitionBy("StoreID").orderBy(F.col("LastUpdated").desc_nulls_last())
stores_clean = stores_clean.withColumn("_rn", F.row_number().over(store_window))
stores_clean = stores_clean.filter(F.col("_rn") == 1).drop("_rn")

# Verify store keys and inspect regions
print("Stores before:", stores.count())
print("Stores after:", stores_clean.count())
assert stores_clean.count() == stores_clean.select("StoreID").distinct().count(), "Duplicate store keys"
display(stores_clean.groupBy("Region").count().orderBy("Region"))
assert stores_clean.select("Region").distinct().count() == 5, "Expected exactly 5 regions"

# COMMAND ----------

# Find sales with no matching product
product_keys = products_clean.select("StockCode").distinct()
unmatched_sales = unified.join(product_keys, "StockCode", "left_anti")

# Count affected sales lines and distinct product codes
unmatched_sales_count = unmatched_sales.count()
unmatched_sku_count = unmatched_sales.select("StockCode").distinct().count()
print("Sales lines without a product match:", unmatched_sales_count)
print("Distinct unmatched product codes:", unmatched_sku_count)

# Inspect unmatched product codes
display(unmatched_sales.groupBy("StockCode").count().orderBy(F.desc("count")))

# COMMAND ----------

# Collect counts for quality checks
sales_count = unified.count()
guest_count = unified.filter(F.col("is_guest")).count()
products_before, products_after = products.count(), products_clean.count()
stores_before, stores_after = stores.count(), stores_clean.count()
returns_before = returns.count()

# Combine transaction filters with other quality decisions
quality_rows = [(step, before, after, removed, "Drop invalid rows") for step, before, after, removed in audit]
quality_rows += [
    ("Guest sales", sales_count, sales_count, guest_count, "Retain; flag is_guest"),
    ("Unmatched product sales", sales_count, sales_count, unmatched_sales_count, "Retain; product attributes will be NULL"),
    ("Product deduplication", products_before, products_after, products_before - products_after, "Keep latest LastUpdated"),
    ("Store deduplication", stores_before, stores_after, stores_before - stores_after, "Keep latest LastUpdated"),
    ("Orphan return events", returns_before, returns_before - orphan_event_count, orphan_event_count, "Exclude from sales integration")
]
quality_audit = spark.createDataFrame(quality_rows, ["check", "rows_before", "rows_after", "affected_rows", "action"])
display(quality_audit)

# COMMAND ----------

# Save cleaned data as Silver Delta tables
silver_tables = {"unified_txns": unified, "products": products_clean, "stores": stores_clean}
expected_counts = {"unified_txns": 981011, "products": 600, "stores": 60}

for name, df in silver_tables.items():
    table = f"workspace.retail_silver.{name}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

    # Verify the saved row count
    actual = spark.table(table).count()
    print(f"{table}: {actual}")
    assert actual == expected_counts[name], f"Unexpected row count: {actual}"

# COMMAND ----------

