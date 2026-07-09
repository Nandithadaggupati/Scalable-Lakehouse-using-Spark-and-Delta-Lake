import os
import shutil
import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    """Provides a local SparkSession with Delta Lake configured for testing."""
    builder = SparkSession.builder \
        .appName("DeltaLakeUnitTests") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0") \
        .config("spark.sql.sources.default", "delta") \
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "2")
        
    spark_session = builder.getOrCreate()
    yield spark_session
    spark_session.stop()

@pytest.fixture(scope="session", autouse=True)
def clean_test_directories():
    """Cleans up the test data directories after all tests have completed."""
    test_data_dir = "/opt/spark/data/test_lakehouse"
    if os.path.exists(test_data_dir):
        shutil.rmtree(test_data_dir)
    yield
    if os.path.exists(test_data_dir):
        try:
            shutil.rmtree(test_data_dir)
        except Exception as e:
            print(f"Error cleaning up test directory: {e}")
