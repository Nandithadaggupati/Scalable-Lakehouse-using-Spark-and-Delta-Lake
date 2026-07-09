import os
import shutil
from datetime import datetime
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
from src.transformation import process_silver_food

def test_silver_upsert_and_schema_evolution(spark):
    """
    1. Verifies that the Silver MERGE operation correctly handles upserts:
       updates existing records on key match and inserts new records without duplicates.
    2. Verifies that Delta Lake schema evolution is handled gracefully:
       adding a new column to the source data propagates to the Silver table without crashing.
    """
    test_bronze_path = "/opt/spark/data/test_lakehouse/bronze/openfoodfacts"
    test_silver_path = "/opt/spark/data/test_lakehouse/silver/openfoodfacts"
    
    # Clean up test directories
    if os.path.exists(test_bronze_path):
        shutil.rmtree(test_bronze_path)
    if os.path.exists(test_silver_path):
        shutil.rmtree(test_silver_path)

    # Define initial schema representing Bronze format
    bronze_schema = StructType([
        StructField("code", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("main_category", StringType(), True),
        StructField("nutriscore_score", IntegerType(), True),
        StructField("nutriscore_grade", StringType(), True),
        StructField("sugars_100g", DoubleType(), True),
        StructField("ingestion_timestamp", TimestampType(), True),
        StructField("source_file_path", StringType(), True)
    ])

    # --- PART 1: Initial Ingest (Insert) ---
    initial_bronze_data = [
        # code, product_name, main_category, nutriscore, grade, sugar, ingestion_timestamp, source
        ("1111", "Choc Bar", "Sugary snacks", 18, "d", 42.0, datetime(2026, 3, 1, 10, 0), "file_1.jsonl"),
        ("2222", "Apple", "Fruit", -4, "a", 10.3, datetime(2026, 3, 1, 10, 0), "file_1.jsonl"),
        # Intra-batch duplicate (same code, earlier timestamp - should be discarded)
        ("1111", "Choc Bar Old", "Sugary snacks", 20, "e", 45.0, datetime(2026, 3, 1, 9, 0), "file_1.jsonl"),
    ]
    
    df_initial = spark.createDataFrame(initial_bronze_data, schema=bronze_schema)
    df_initial.write.format("delta").save(test_bronze_path)
    
    # Process Bronze -> Silver (First Run)
    process_silver_food(spark, test_bronze_path, test_silver_path)
    
    # Assertions for initial ingest
    df_silver = spark.read.format("delta").load(test_silver_path)
    assert df_silver.count() == 2
    
    # Verify product_name for "1111" is the latest one ("Choc Bar")
    choc_bar = df_silver.filter(col("code") == "1111").collect()[0]
    assert choc_bar.product_name == "Choc Bar"
    assert choc_bar.nutriscore_score == 18

    # --- PART 2: Incremental Merge (Upsert) ---
    # Update "1111" (with newer timestamp), and insert a new product "3333"
    updated_bronze_data = [
        ("1111", "Choc Bar Updated", "Sugary snacks", 15, "d", 38.0, datetime(2026, 3, 1, 12, 0), "file_2.jsonl"),
        ("3333", "Banana", "Fruit", -3, "a", 12.0, datetime(2026, 3, 1, 12, 0), "file_2.jsonl")
    ]
    
    # We overwrite the Bronze table to simulate the next micro-batch of data landing in Bronze
    df_update = spark.createDataFrame(updated_bronze_data, schema=bronze_schema)
    df_update.write.format("delta").mode("overwrite").save(test_bronze_path)
    
    # Process Bronze -> Silver (Second Run)
    process_silver_food(spark, test_bronze_path, test_silver_path)
    
    # Verify upsert results
    df_silver_after_merge = spark.read.format("delta").load(test_silver_path)
    # Total unique codes should now be 3 (Banana added, Choc Bar updated, Apple remains)
    assert df_silver_after_merge.count() == 3
    
    # Verify "1111" was updated in place and no duplicates were introduced
    choc_bar_updated = df_silver_after_merge.filter(col("code") == "1111").collect()[0]
    assert choc_bar_updated.product_name == "Choc Bar Updated"
    assert choc_bar_updated.sugars_100g == 38.0
    
    # Verify "2222" (Apple) remains unchanged
    apple = df_silver_after_merge.filter(col("code") == "2222").collect()[0]
    assert apple.product_name == "Apple"

    # --- PART 3: Schema Evolution ---
    # Inject a new column "allergen_info" into the Bronze data
    evolved_schema = StructType(bronze_schema.fields + [
        StructField("allergen_info", StringType(), True)
    ])
    
    evolved_bronze_data = [
        ("3333", "Banana Evolved", "Fruit", -3, "a", 12.0, datetime(2026, 3, 1, 14, 0), "file_3.jsonl", "None"),
        ("4444", "Peanuts", "Nuts", 5, "c", 4.0, datetime(2026, 3, 1, 14, 0), "file_3.jsonl", "Contains Peanuts")
    ]
    
    df_evolved = spark.createDataFrame(evolved_bronze_data, schema=evolved_schema)
    # Overwrite Bronze with evolved data
    df_evolved.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(test_bronze_path)
    
    # Process Bronze -> Silver (Third Run)
    # This should execute without errors, and add the new column 'allergen_info' to the Silver table
    process_silver_food(spark, test_bronze_path, test_silver_path)
    
    # Verify the Silver Delta Table schema updated correctly
    df_silver_evolved = spark.read.format("delta").load(test_silver_path)
    assert "allergen_info" in df_silver_evolved.columns
    assert df_silver_evolved.count() == 4  # (Choc Bar, Apple, Banana, Peanuts)
    
    # Verify the new data has the new column populated
    peanuts = df_silver_evolved.filter(col("code") == "4444").collect()[0]
    assert peanuts.allergen_info == "Contains Peanuts"
    
    # Verify existing data has NULL/None for the new column
    apple_evolved = df_silver_evolved.filter(col("code") == "2222").collect()[0]
    assert apple_evolved.allergen_info is None
