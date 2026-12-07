import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql.functions import col, trim, initcap

# 1. Initialize Glue Job
args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# 2. S3 Input and Output Paths
SOURCE_PATH = "s3://ecommerceorderdata/raw /orders/order.csv"
TARGET_PATH = "s3://ecommerceorderdata/clean/order/"

# 3. Read CSV File
df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(SOURCE_PATH)
)

print("Original Records:", df.count())

# 4. Clean City Names
df = df.withColumn(
    "city",
    initcap(trim(col("city")))
)

# 5. Clean Customer Names
df = df.withColumn(
    "customer_name",
    trim(col("customer_name"))
)

# 6. Convert Data Types
df = df.withColumn(
    "order_id",
    col("order_id").cast("integer")
)

df = df.withColumn(
    "amount",
    col("amount").cast("double")
)

# 7. Remove Invalid Records
df = df.filter(
    col("order_id").isNotNull()
    & col("customer_name").isNotNull()
    & (trim(col("customer_name")) != "")
    & col("city").isNotNull()
    & (trim(col("city")) != "")
    & col("amount").isNotNull()
)

# 8. Remove Duplicate Orders
df = df.dropDuplicates(["order_id"])

print("Clean Records:", df.count())

# 9. Save Clean Data as Parquet
df.write \
    .mode("overwrite") \
    .format("parquet") \
    .save(TARGET_PATH)

print("ETL PIPELINE COMPLETED SUCCESSFULLY")

# 10. Commit Glue Job
job.commit()
