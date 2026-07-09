import os

# Base Directories
DATA_BASE_DIR = "/opt/spark/data"

# Raw Data Paths
RAW_DIR = os.path.join(DATA_BASE_DIR, "raw")
RAW_NYC_TAXI_DIR = os.path.join(RAW_DIR, "nyc_taxi")
RAW_OPENFOODFACTS_DIR = os.path.join(RAW_DIR, "openfoodfacts")
TAXI_ZONE_LOOKUP_PATH = os.path.join(RAW_DIR, "taxi_zone_lookup.csv")

# Lakehouse Medallion Paths
LAKEHOUSE_DIR = os.path.join(DATA_BASE_DIR, "lakehouse")
BRONZE_DIR = os.path.join(LAKEHOUSE_DIR, "bronze")
SILVER_DIR = os.path.join(LAKEHOUSE_DIR, "silver")
GOLD_DIR = os.path.join(LAKEHOUSE_DIR, "gold")

# Individual Table Paths
BRONZE_TAXI_PATH = os.path.join(BRONZE_DIR, "nyc_taxi")
BRONZE_FOOD_PATH = os.path.join(BRONZE_DIR, "openfoodfacts")

SILVER_TAXI_PATH = os.path.join(SILVER_DIR, "nyc_taxi")
SILVER_FOOD_PATH = os.path.join(SILVER_DIR, "openfoodfacts")

GOLD_TAXI_PATH = os.path.join(GOLD_DIR, "trips_by_borough_hour")
GOLD_FOOD_PATH = os.path.join(GOLD_DIR, "food_by_nutrition")

# Spark Configuration for Delta Lake
SPARK_CONF = {
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.jars.packages": "io.delta:delta-spark_2.12:3.1.0",
    "spark.sql.sources.default": "delta",
    "spark.databricks.delta.schema.autoMerge.enabled": "true"
}
