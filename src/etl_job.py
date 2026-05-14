import json
import os

from pyspark.sql import SparkSession

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

with open(os.path.join(BASE_DIR, "config", "db_config.json")) as f:
    db = json.load(f)

OJDBC_CANDIDATES = [
    "C:/spark/jars/ojdbc8.jar",
    "C:/Users/hp/Downloads/ojdbc8/ojdbc8.jar",
    "C:/sqldeveloper/jdbc/lib/ojdbc11.jar",
]
OJDBC_JAR = next((p for p in OJDBC_CANDIDATES if os.path.exists(p)), None)

builder = SparkSession.builder.appName("XMLtoOracleETL")
if OJDBC_JAR:
    builder = builder.config("spark.jars", f"file:///{OJDBC_JAR}")
else:
    raise FileNotFoundError("No Oracle JDBC jar found. Place ojdbc8.jar in C:/spark/jars/")

spark = builder.getOrCreate()

df = spark.read.option("multiLine", "true").json(os.path.join(BASE_DIR, "data", "output.json"))

df.printSchema()
df.show(5)

customer = df["Root"]["Customers"]["Customer"]
transformed_df = df.select(
    customer["@CustomerID"].alias("CUSTOMERID"),
    customer["CompanyName"].alias("COMPANYNAME"),
    customer["FullAddress"]["City"].alias("CITY"),
    customer["FullAddress"]["Country"].alias("COUNTRY")
)

transformed_df.write \
    .format("jdbc") \
    .option("url", db["url"]) \
    .option("dbtable", db["dbtable"]) \
    .option("user", db["user"]) \
    .option("password", db["password"]) \
    .mode("append") \
    .save()

print("ETL job completed successfully!")

spark.stop()
