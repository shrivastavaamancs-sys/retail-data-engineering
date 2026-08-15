import os
import csv

# ============================================================
# HADOOP CONFIG
# ============================================================

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"

# ============================================================
# PYSPARK IMPORTS
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    sum as spark_sum,
    count,
    when,
    round as spark_round
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

# ============================================================
# SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("RetailDataEngineering")
    .master("local[*]")
    .config(
        "spark.hadoop.fs.file.impl",
        "org.apache.hadoop.fs.RawLocalFileSystem"
    )
    .config(
        "spark.hadoop.hadoop.home.dir",
        r"C:\hadoop"
    )
    .config(
        "spark.hadoop.hadoop.native.lib",
        "false"
    )
    .config(
        "spark.hadoop.io.native.lib.available",
        "false"
    )
    .config(
        "spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs",
        "false"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ============================================================
# PATHS
# ============================================================

input_path = r".\data\retail_data.csv"

output_dir = r".\data\output\retail_processed"

output_file = os.path.join(
    output_dir,
    "retail_processed.csv"
)

# ============================================================
# CREATE OUTPUT DIRECTORY USING PYTHON
# ============================================================

os.makedirs(output_dir, exist_ok=True)

# ============================================================
# SCHEMA
# ============================================================

schema = StructType([
    StructField("Invoice", StringType(), True),
    StructField("StockCode", StringType(), True),
    StructField("Description", StringType(), True),
    StructField("Quantity", StringType(), True),
    StructField("InvoiceDate", StringType(), True),
    StructField("Price", StringType(), True),
    StructField("CustomerID", StringType(), True),
    StructField("Country", StringType(), True)
])

# ============================================================
# 1. EXTRACT
# ============================================================

print("\n===== READING CSV =====")

df = (
    spark.read
    .option("header", "true")
    .schema(schema)
    .csv(input_path)
)

# ============================================================
# 2. TRANSFORM
# ============================================================

print("\n===== TRANSFORMING DATA =====")

clean_df = (
    df
    .withColumn(
        "Quantity",
        col("Quantity").cast("integer")
    )
    .withColumn(
        "Price",
        col("Price").cast("double")
    )
    .withColumn(
        "CustomerID",
        col("CustomerID").cast("double")
    )
    .withColumn(
        "InvoiceDate",
        to_timestamp("InvoiceDate")
    )
    .withColumn(
        "Revenue",
        spark_round(
            col("Quantity") * col("Price"),
            2
        )
    )
)

# ============================================================
# 3. DATA QUALITY
# ============================================================

print("\n===== DATA QUALITY REPORT =====")

quality_df = clean_df.select(

    count("*").alias("total_records"),

    spark_sum(
        when(col("Invoice").isNull(), 1)
        .otherwise(0)
    ).alias("null_invoice"),

    spark_sum(
        when(col("StockCode").isNull(), 1)
        .otherwise(0)
    ).alias("null_stockcode"),

    spark_sum(
        when(col("Quantity").isNull(), 1)
        .otherwise(0)
    ).alias("null_quantity"),

    spark_sum(
        when(col("Price").isNull(), 1)
        .otherwise(0)
    ).alias("null_price"),

    spark_sum(
        when(col("Quantity") < 0, 1)
        .otherwise(0)
    ).alias("negative_quantity"),

    spark_sum(
        when(col("Price") < 0, 1)
        .otherwise(0)
    ).alias("negative_price")
)

quality_df.show(truncate=False)

# ============================================================
# 4. SAMPLE TRANSFORMED DATA
# ============================================================

print("\n===== SAMPLE TRANSFORMED DATA =====")

clean_df.show(
    10,
    truncate=False
)

# ============================================================
# 5. COUNTRY SALES ANALYTICS
# ============================================================

print("\n===== COUNTRY SALES ANALYTICS =====")

analytics_df = (
    clean_df
    .groupBy("Country")
    .agg(
        count("*").alias("TotalOrders"),
        spark_sum("Quantity").alias("TotalQuantity"),
        spark_sum("Revenue").alias("TotalRevenue")
    )
    .withColumn(
        "TotalRevenue",
        spark_round(col("TotalRevenue"), 2)
    )
    .orderBy(
        col("TotalRevenue").desc()
    )
)

analytics_df.show(
    20,
    truncate=False
)

# ============================================================
# 6. TOTAL RECORDS
# ============================================================

print("\n===== TOTAL RECORDS =====")

total_records = clean_df.count()

print("Total records:", total_records)

# ============================================================
# 7. SAVE PROCESSED DATA
# ============================================================

print("\n===== SAVING PROCESSED DATA =====")

# Convert Spark DataFrame to Python rows.
# Dataset has only 20,000 records, so this is safe for this project.

rows = clean_df.collect()

# Column names
columns = clean_df.columns

# Write using Python CSV module.
# This avoids Windows Hadoop NativeIO write issue.

with open(
    output_file,
    mode="w",
    newline="",
    encoding="utf-8-sig"
) as file:

    writer = csv.writer(file)

    # Header
    writer.writerow(columns)

    # Data
    for row in rows:
        writer.writerow([
            row[column]
            for column in columns
        ])

print("\n===== PROCESSED CSV CREATED =====")

print("Output file:")
print(output_file)

# ============================================================
# 8. VERIFY OUTPUT FILE
# ============================================================

print("\n===== VERIFYING OUTPUT =====")

if os.path.exists(output_file):

    file_size = os.path.getsize(output_file)

    print("SUCCESS: Output file exists")
    print("File size:", file_size, "bytes")
    print("Records written:", len(rows))

else:

    print("ERROR: Output file was not created")

# ============================================================
# 9. PIPELINE COMPLETE
# ============================================================

print("\n===== PIPELINE COMPLETED SUCCESSFULLY =====")

# ============================================================
# STOP SPARK - ONLY ONCE
# ============================================================

spark.stop()