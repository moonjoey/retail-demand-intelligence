# Databricks notebook source
spark.table("workspace.retail_silver.unified_txns").printSchema()
display(spark.table("workspace.retail_silver.unified_txns").limit(10))

# COMMAND ----------

spark.table("workspace.retail_silver.products").printSchema()
spark.table("workspace.retail_silver.stores").printSchema()

# COMMAND ----------

display(spark.table("workspace.retail_silver.products").limit(5))
display(spark.table("workspace.retail_silver.stores").limit(5))

# COMMAND ----------

from pyspark.sql import functions as F

# Keep invoice timestamps in UTC as required
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Create Gold schema
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.retail_gold")

txns = spark.table("workspace.retail_silver.unified_txns").alias("t")
products = spark.table("workspace.retail_silver.products").alias("p")
stores = spark.table("workspace.retail_silver.stores").alias("s")

# COMMAND ----------

gold_base = (
    txns
    .join(products, F.col("t.StockCode") == F.col("p.StockCode"), "left")
    .join(stores, F.col("t.StoreID") == F.col("s.StoreID"), "left")
    .select(
        "t.*",

        "p.Description",
        "p.Category",
        "p.UnitCost",
        "p.ListPrice",
        "p.ReorderPoint",
        "p.StockOnHand",
        "p.IsActive",

        "s.StoreName",
        "s.City",
        "s.State",
        "s.Region",
        "s.StoreType",
        "s.SquareFeet",
        "s.OpenDate"
    )
)

# COMMAND ----------

retail_analytics = (
    gold_base

    # Temporal
    .withColumn("invoice_date", F.to_date("InvoiceDate"))
    .withColumn("invoice_year", F.year("InvoiceDate"))
    .withColumn("invoice_month", F.month("InvoiceDate"))
    .withColumn("invoice_month_name", F.date_format("InvoiceDate", "MMMM"))

    # Monday = 1, ..., Sunday = 7
    .withColumn(
        "invoice_dayofweek",
        ((F.dayofweek("InvoiceDate") + 5) % 7) + 1
    )

    .withColumn("invoice_hour", F.hour("InvoiceDate"))

    .withColumn(
        "day_type",
        F.when(F.col("invoice_dayofweek").isin(6, 7), "Weekend")
         .otherwise("Weekday")
    )

    # Financial
    .withColumn(
        "revenue",
        F.round(F.col("net_quantity") * F.col("UnitPrice"), 2)
    )

    .withColumn(
        "gross_revenue",
        F.round(F.col("Quantity") * F.col("UnitPrice"), 2)
    )

    # Return flags
    .withColumn(
        "has_partial_return",
        F.col("is_return") &
        (F.col("returned_quantity") < F.col("Quantity"))
    )

    .withColumn(
        "fully_returned",
        F.col("is_return") &
        (F.col("returned_quantity") == F.col("Quantity"))
    )

    # Inventory flag — preserve NULL if either input is NULL
    .withColumn(
        "at_reorder_point",
        F.when(
            F.col("StockOnHand").isNull() |
            F.col("ReorderPoint").isNull(),
            F.lit(None).cast("boolean")
        ).otherwise(
            F.col("StockOnHand") <= F.col("ReorderPoint")
        )
    )
)

# COMMAND ----------

silver_count = txns.count()
gold_base_count = gold_base.count()
gold_count = retail_analytics.count()

print(f"Silver unified_txns: {silver_count:,}")
print(f"Gold base: {gold_base_count:,}")
print(f"Retail analytics: {gold_count:,}")

assert gold_base_count == silver_count, \
    f"Join fan-out detected: {gold_base_count:,} != {silver_count:,}"

assert gold_count == silver_count, \
    f"Unexpected row count change: {gold_count:,} != {silver_count:,}"

# COMMAND ----------

(
    retail_analytics
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.retail_gold.retail_analytics")
)

# COMMAND ----------

print(
    "retail_analytics:",
    spark.table("workspace.retail_gold.retail_analytics").count()
)

# COMMAND ----------

store_monthly = (
    spark.table("workspace.retail_gold.retail_analytics")
    .groupBy(
        "StoreID",
        "StoreName",
        "Region",
        "StoreType",
        "invoice_year",
        "invoice_month"
    )
    .agg(
        F.round(F.sum("revenue"), 2).alias("monthly_revenue"),
        F.round(
            F.sum(F.col("is_return").cast("int")) / F.count("*"),
            4
        ).alias("return_rate")
    )
)

# COMMAND ----------

regional_median = (
    store_monthly
    .groupBy(
        "Region",
        "invoice_year",
        "invoice_month"
    )
    .agg(
        F.expr(
            "percentile_approx(monthly_revenue, 0.5)"
        ).alias("regional_median_revenue")
    )
)

# COMMAND ----------

store_performance = (
    store_monthly
    .join(
        regional_median,
        on=["Region", "invoice_year", "invoice_month"],
        how="left"
    )
    .withColumn(
        "vs_regional_median_pct",
        F.round(
            (F.col("monthly_revenue") - F.col("regional_median_revenue"))
            / F.col("regional_median_revenue") * 100,
            2
        )
    )
)

# COMMAND ----------

display(
    store_performance
    .orderBy("invoice_year", "invoice_month", "Region", "StoreID")
    .limit(20)
)

# COMMAND ----------

(
    store_performance
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.retail_gold.store_performance")
)

# COMMAND ----------

print(
    "store_performance:",
    spark.table("workspace.retail_gold.store_performance").count()
)

# COMMAND ----------

from pyspark.sql.window import Window

weekly_category = (
    spark.table("workspace.retail_gold.retail_analytics")
    .filter(F.col("Category").isNotNull())
    .withColumn(
        "week_start",
        F.to_date(F.date_trunc("week", F.col("InvoiceDate")))
    )
    .groupBy(
        "Category",
        "week_start"
    )
    .agg(
        F.round(F.sum("revenue"), 2).alias("weekly_revenue"),
        F.sum("net_quantity").alias("weekly_units")
    )
)

# COMMAND ----------

w4 = (
    Window
    .partitionBy("Category")
    .orderBy("week_start")
    .rowsBetween(-3, 0)
)

category_trends = (
    weekly_category
    .withColumn(
        "rolling_4wk_avg_revenue",
        F.round(F.avg("weekly_revenue").over(w4), 2)
    )
    .withColumn(
        "rolling_4wk_avg_units",
        F.round(F.avg("weekly_units").over(w4), 2)
    )
)

# COMMAND ----------

display(
    category_trends
    .orderBy("Category", "week_start")
    .limit(20)
)

# COMMAND ----------

(
    category_trends
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("workspace.retail_gold.category_trends")
)

# COMMAND ----------

print(
    "category_trends:",
    spark.table("workspace.retail_gold.category_trends").count()
)

# COMMAND ----------

# Display the Gold retail analytics schema
spark.table("workspace.retail_gold.retail_analytics").printSchema()

# COMMAND ----------

# Display 10 rows from the Gold retail analytics table
display(
    spark.table("workspace.retail_gold.retail_analytics")
    .select(
        "InvoiceNo",
        "StockCode",
        "Quantity",
        "returned_quantity",
        "net_quantity",
        "invoice_date",
        "invoice_hour",
        "day_type",
        "revenue",
        "gross_revenue",
        "is_return",
        "has_partial_return",
        "fully_returned",
        "at_reorder_point"
    )
    .limit(10)
)

# COMMAND ----------

q1 = spark.sql("""
SELECT
    Channel,
    COUNT(*) AS lines,
    SUM(net_quantity) AS units,
    ROUND(SUM(revenue), 2) AS revenue,
    ROUND(
        SUM(revenue) / SUM(SUM(revenue)) OVER() * 100,
        1
    ) AS pct
FROM workspace.retail_gold.retail_analytics
GROUP BY Channel
ORDER BY revenue DESC
""")

display(q1)

# COMMAND ----------

q2 = spark.sql("""
SELECT
    invoice_year,
    invoice_month,
    invoice_month_name,
    ROUND(SUM(revenue), 2) AS monthly_revenue
FROM workspace.retail_gold.retail_analytics
GROUP BY
    invoice_year,
    invoice_month,
    invoice_month_name
ORDER BY
    invoice_year,
    invoice_month
""")

display(q2)

# COMMAND ----------

q3 = spark.sql("""
SELECT
    invoice_hour,
    Channel,
    COUNT(*) AS transactions,
    ROUND(SUM(revenue), 2) AS revenue
FROM workspace.retail_gold.retail_analytics
GROUP BY
    invoice_hour,
    Channel
ORDER BY
    invoice_hour,
    Channel
""")

display(q3)

# COMMAND ----------

q4 = spark.sql("""
SELECT
    Category,
    ROUND(SUM(revenue), 2) AS revenue,
    SUM(net_quantity) AS units
FROM workspace.retail_gold.retail_analytics
WHERE Category IS NOT NULL
GROUP BY Category
ORDER BY revenue DESC
LIMIT 10
""")

display(q4)

# COMMAND ----------

q5 = spark.sql("""
SELECT
    Region,
    StoreType,
    ROUND(SUM(monthly_revenue), 2) AS revenue
FROM workspace.retail_gold.store_performance
GROUP BY
    Region,
    StoreType
ORDER BY
    Region,
    StoreType
""")

display(q5)

# COMMAND ----------

q6 = spark.sql("""
SELECT
    Category,
    Channel,
    ROUND(
        SUM(CAST(is_return AS INT)) / COUNT(*),
        4
    ) AS return_rate
FROM workspace.retail_gold.retail_analytics
WHERE Category IS NOT NULL
GROUP BY
    Category,
    Channel
ORDER BY
    return_rate DESC
""")

display(q6)

# COMMAND ----------

q7 = spark.sql("""
SELECT
    DATE_TRUNC('week', week_start) AS wk,
    Category,
    ROUND(SUM(weekly_revenue), 2) AS revenue
FROM workspace.retail_gold.category_trends
WHERE Category = 'Gifts & Seasonal'
GROUP BY
    DATE_TRUNC('week', week_start),
    Category
ORDER BY
    wk
""")

display(q7)

# COMMAND ----------

q8 = spark.sql("""
SELECT
    StockCode,
    Description,
    Category,
    ReorderPoint,
    SUM(net_quantity) AS net_sold
FROM workspace.retail_gold.retail_analytics
WHERE at_reorder_point = TRUE
GROUP BY
    StockCode,
    Description,
    Category,
    ReorderPoint
ORDER BY
    net_sold ASC
LIMIT 20
""")

display(q8)

# COMMAND ----------

q9 = spark.sql("""
SELECT
    a.invoice_month,
    a.invoice_month_name,
    ROUND(a.r, 2) AS rev_2024,
    ROUND(b.r, 2) AS rev_2025,
    ROUND((b.r - a.r) / a.r * 100, 1) AS yoy_pct
FROM (
    SELECT
        invoice_month,
        invoice_month_name,
        SUM(revenue) AS r
    FROM workspace.retail_gold.retail_analytics
    WHERE invoice_year = 2024
    GROUP BY
        invoice_month,
        invoice_month_name
) a
JOIN (
    SELECT
        invoice_month,
        SUM(revenue) AS r
    FROM workspace.retail_gold.retail_analytics
    WHERE invoice_year = 2025
    GROUP BY
        invoice_month
) b
ON a.invoice_month = b.invoice_month
ORDER BY
    a.invoice_month
""")

display(q9)

# COMMAND ----------

# =========================
# App CSV Exports
# =========================

EXPORT = "/Volumes/workspace/retail/raw/app_exports"
dbutils.fs.mkdirs(EXPORT)

# COMMAND ----------

# App Export 1: Revenue by year, month, and channel

channel_month = spark.sql("""
SELECT
    invoice_year,
    invoice_month,
    Channel,
    ROUND(SUM(revenue), 2) AS revenue
FROM workspace.retail_gold.retail_analytics
GROUP BY
    invoice_year,
    invoice_month,
    Channel
ORDER BY
    invoice_year,
    invoice_month,
    Channel
""")

display(channel_month)

channel_month.toPandas().to_csv(
    f"{EXPORT}/channel_month.csv",
    index=False
)

# COMMAND ----------

# App Export 2: Revenue by year, hour, and channel

hour_channel = spark.sql("""
SELECT
    invoice_year,
    invoice_hour,
    Channel,
    ROUND(SUM(revenue), 2) AS revenue
FROM workspace.retail_gold.retail_analytics
GROUP BY
    invoice_year,
    invoice_hour,
    Channel
ORDER BY
    invoice_year,
    invoice_hour,
    Channel
""")

display(hour_channel)

hour_channel.toPandas().to_csv(
    f"{EXPORT}/hour_channel.csv",
    index=False
)

# COMMAND ----------

# App Export 3: Revenue by year and category

category_revenue = spark.sql("""
SELECT
    invoice_year,
    Category,
    ROUND(SUM(revenue), 2) AS revenue
FROM workspace.retail_gold.retail_analytics
WHERE Category IS NOT NULL
GROUP BY
    invoice_year,
    Category
ORDER BY
    invoice_year,
    revenue DESC
""")

display(category_revenue)

category_revenue.toPandas().to_csv(
    f"{EXPORT}/category_revenue.csv",
    index=False
)

# COMMAND ----------

# App Export 4: Store performance by year, region, and store type

store_performance_export = spark.sql("""
SELECT
    invoice_year,
    Region,
    StoreType,
    ROUND(SUM(monthly_revenue), 2) AS revenue
FROM workspace.retail_gold.store_performance
GROUP BY
    invoice_year,
    Region,
    StoreType
ORDER BY
    invoice_year,
    Region,
    StoreType
""")

display(store_performance_export)

store_performance_export.toPandas().to_csv(
    f"{EXPORT}/store_performance.csv",
    index=False
)

# COMMAND ----------

# App Export 5: Return rate by year, category, and channel

return_rate_export = spark.sql("""
SELECT
    invoice_year,
    Category,
    Channel,
    ROUND(
        SUM(CAST(is_return AS INT)) / COUNT(*),
        4
    ) AS return_rate,
    SUM(CAST(is_return AS INT)) AS returned_lines,
    COUNT(*) AS total_lines
FROM workspace.retail_gold.retail_analytics
WHERE Category IS NOT NULL
GROUP BY
    invoice_year,
    Category,
    Channel
ORDER BY
    invoice_year,
    Category,
    Channel
""")

display(return_rate_export)

return_rate_export.toPandas().to_csv(
    f"{EXPORT}/return_rate.csv",
    index=False
)

# COMMAND ----------

# App Export 6: Weekly revenue for Gifts & Seasonal

weekly_anomaly = spark.sql("""
SELECT
    week_start,
    Category,
    ROUND(weekly_revenue, 2) AS revenue
FROM workspace.retail_gold.category_trends
WHERE Category = 'Gifts & Seasonal'
ORDER BY
    week_start
""")

display(weekly_anomaly)

weekly_anomaly.toPandas().to_csv(
    f"{EXPORT}/weekly_anomaly.csv",
    index=False
)

# COMMAND ----------

# App Export 7: Monthly revenue by year

monthly_revenue = spark.sql("""
SELECT
    invoice_year,
    invoice_month,
    invoice_month_name,
    ROUND(SUM(revenue), 2) AS revenue
FROM workspace.retail_gold.retail_analytics
GROUP BY
    invoice_year,
    invoice_month,
    invoice_month_name
ORDER BY
    invoice_year,
    invoice_month
""")

display(monthly_revenue)

monthly_revenue.toPandas().to_csv(
    f"{EXPORT}/monthly_revenue.csv",
    index=False
)

# COMMAND ----------

spark.table("workspace.retail_gold.retail_analytics").printSchema()

# COMMAND ----------

required_cols = [
    "invoice_year",
    "invoice_month",
    "Channel",
    "InvoiceNo",
    "CustomerID"
]

gold_cols = spark.table(
    "workspace.retail_gold.retail_analytics"
).columns

for col in required_cols:
    print(f"{col}: {'EXISTS' if col in gold_cols else 'MISSING'}")

# COMMAND ----------

kpi_monthly = spark.sql("""
SELECT
    invoice_year,
    invoice_month,
    Channel,
    COUNT(DISTINCT InvoiceNo) AS orders
FROM workspace.retail_gold.retail_analytics
GROUP BY
    invoice_year,
    invoice_month,
    Channel
ORDER BY
    invoice_year,
    invoice_month,
    Channel
""")

display(kpi_monthly)
kpi_monthly.toPandas().to_csv(
    f"{EXPORT}/kpi_monthly.csv",
    index=False
)

# COMMAND ----------

kpi_yearly = spark.sql("""
SELECT
    invoice_year,
    COUNT(DISTINCT CustomerID) AS customers
FROM workspace.retail_gold.retail_analytics
GROUP BY invoice_year
ORDER BY invoice_year
""")

display(kpi_yearly)
kpi_yearly.toPandas().to_csv(
    f"{EXPORT}/kpi_yearly.csv",
    index=False
)