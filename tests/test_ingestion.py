import os
import shutil
from datetime import datetime
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType, DoubleType
from src.ingestion import ingest_taxi_to_bronze

def test_ingest_taxi_to_bronze(spark):
    """
    Tests that raw taxi parquet files are correctly ingested into Bronze Delta tables,
    metadata columns are appended, and the data is partitioned by ingestion_date.
    """
    test_raw_dir = "/opt/spark/data/test_lakehouse/raw/nyc_taxi"
    test_bronze_path = "/opt/spark/data/test_lakehouse/bronze/nyc_taxi"
    
    # Ensure directories are clean
    if os.path.exists(test_raw_dir):
        shutil.rmtree(test_raw_dir)
    if os.path.exists(test_bronze_path):
        shutil.rmtree(test_bronze_path)
        
    os.makedirs(test_raw_dir, exist_ok=True)
    
    # 1. Create a small mock raw parquet file
    schema = StructType([
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("fare_amount", DoubleType(), True)
    ])
    
    mock_data = [
        (1, datetime(2026, 3, 1, 10, 0), datetime(2026, 3, 1, 10, 15), 4, 7, 12.5),
        (2, datetime(2026, 3, 1, 11, 0), datetime(2026, 3, 1, 11, 20), 13, 142, 18.0)
    ]
    
    df_mock = spark.createDataFrame(mock_data, schema=schema)
    mock_file_path = os.path.join(test_raw_dir, "mock_trips_1.parquet")
    df_mock.coalesce(1).write.parquet(mock_file_path)
    
    # 2. Run Ingestion function
    ingested = ingest_taxi_to_bronze(spark, test_raw_dir, test_bronze_path)
    assert ingested is True
    
    # 3. Verify target Bronze Delta table was created
    assert os.path.exists(test_bronze_path)
    assert os.path.exists(os.path.join(test_bronze_path, "_delta_log"))
    
    # 4. Load and verify columns and metadata
    df_bronze = spark.read.format("delta").load(test_bronze_path)
    assert "ingestion_timestamp" in df_bronze.columns
    assert "source_file_path" in df_bronze.columns
    assert "ingestion_date" in df_bronze.columns
    
    # Verify row counts
    assert df_bronze.count() == 2
    
    # Verify that the directory structure contains the partition key
    partition_dirs = [d for d in os.listdir(test_bronze_path) if d.startswith("ingestion_date=")]
    assert len(partition_dirs) >= 1
    
    # 5. Verify Idempotency (running again on same file does not re-ingest)
    ingested_again = ingest_taxi_to_bronze(spark, test_raw_dir, test_bronze_path)
    assert ingested_again is False
    assert df_bronze.count() == 2  # Count should remain static
