import os
from delta.tables import DeltaTable
from pyspark.sql.functions import col, sha2, concat_ws, coalesce, lit, row_number
from pyspark.sql.window import Window
from pyspark.sql.types import StringType, IntegerType, DoubleType, TimestampType

# Type mappings for data quality enforcement
taxi_type_mapping = {
    "VendorID": IntegerType(),
    "tpep_pickup_datetime": TimestampType(),
    "tpep_dropoff_datetime": TimestampType(),
    "passenger_count": IntegerType(),
    "trip_distance": DoubleType(),
    "RatecodeID": IntegerType(),
    "store_and_fwd_flag": StringType(),
    "PULocationID": IntegerType(),
    "DOLocationID": IntegerType(),
    "payment_type": IntegerType(),
    "fare_amount": DoubleType(),
    "extra": DoubleType(),
    "mta_tax": DoubleType(),
    "tip_amount": DoubleType(),
    "tolls_amount": DoubleType(),
    "improvement_surcharge": DoubleType(),
    "total_amount": DoubleType(),
    "congestion_surcharge": DoubleType(),
    "airport_fee": DoubleType()
}

food_type_mapping = {
    "code": StringType(),
    "product_name": StringType(),
    "main_category": StringType(),
    "nutriscore_score": IntegerType(),
    "nutriscore_grade": StringType(),
    "sugars_100g": DoubleType(),
    "proteins_100g": DoubleType(),
    "fat_100g": DoubleType(),
    "energy_100g": DoubleType()
}

def clean_and_cast_df(df, type_mapping):
    """
    Casts columns to strict types specified in the type_mapping dictionary.
    Leaves any extra columns intact to support schema evolution.
    """
    for col_name, col_type in type_mapping.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, col(col_name).cast(col_type))
    return df

def process_silver_taxi(spark, bronze_path, silver_path):
    """
    Ingests Bronze Taxi data, generates a surrogate key (trip_id), cleans/casts columns,
    deduplicates records, and merges incrementally into the Silver Delta table.
    """
    print(f"Loading Bronze Taxi table from {bronze_path}...")
    bronze_df = spark.read.format("delta").load(bronze_path)
    
    # 1. Generate surrogate primary key: trip_id (SHA-256)
    bronze_df = bronze_df.withColumn("trip_id", sha2(concat_ws("||", 
        coalesce(col("VendorID"), lit("")),
        coalesce(col("tpep_pickup_datetime"), lit("")),
        coalesce(col("tpep_dropoff_datetime"), lit("")),
        coalesce(col("PULocationID"), lit(""))
    ), 256))
    
    # 2. Null Handling: Drop rows with missing critical primary identifiers
    bronze_df = bronze_df.dropna(subset=["VendorID", "tpep_pickup_datetime", "PULocationID"])
    
    # 3. Apply type casting on conformed columns
    cleaned_df = clean_and_cast_df(bronze_df, taxi_type_mapping)
    
    # 4. Deduplicate intra-batch (keep the latest row for each trip_id based on ingestion_timestamp)
    window_spec = Window.partitionBy("trip_id").orderBy(col("ingestion_timestamp").desc())
    deduped_df = cleaned_df.withColumn("row_num", row_number().over(window_spec)) \
                           .filter(col("row_num") == 1) \
                           .drop("row_num")
                           
    # 5. Merge into Silver table
    delta_log_exists = os.path.exists(os.path.join(silver_path, "_delta_log"))
    if delta_log_exists:
        print(f"Target Silver table exists. Performing MERGE for Taxi data into {silver_path}...")
        silver_table = DeltaTable.forPath(spark, silver_path)
        silver_table.alias("target") \
                    .merge(deduped_df.alias("source"), "target.trip_id = source.trip_id") \
                    .whenMatchedUpdateAll() \
                    .whenNotMatchedInsertAll() \
                    .execute()
    else:
        print(f"Target Silver table does not exist. Initializing Taxi table at {silver_path}...")
        os.makedirs(silver_path, exist_ok=True)
        deduped_df.write.format("delta") \
                   .option("mergeSchema", "true") \
                   .save(silver_path)
                   
    print("Silver Taxi processing completed.")

def process_silver_food(spark, bronze_path, silver_path):
    """
    Ingests Bronze Food data, cleans/casts columns, deduplicates records,
    and merges incrementally into the Silver Delta table.
    """
    print(f"Loading Bronze Food table from {bronze_path}...")
    bronze_df = spark.read.format("delta").load(bronze_path)
    
    # 1. Null Handling: Drop rows with missing product code (primary key)
    bronze_df = bronze_df.dropna(subset=["code"])
    
    # 2. Apply type casting on conformed columns
    cleaned_df = clean_and_cast_df(bronze_df, food_type_mapping)
    
    # 3. Deduplicate intra-batch (keep the latest row for each product code based on ingestion_timestamp)
    window_spec = Window.partitionBy("code").orderBy(col("ingestion_timestamp").desc())
    deduped_df = cleaned_df.withColumn("row_num", row_number().over(window_spec)) \
                           .filter(col("row_num") == 1) \
                           .drop("row_num")
                           
    # 4. Merge into Silver table
    delta_log_exists = os.path.exists(os.path.join(silver_path, "_delta_log"))
    if delta_log_exists:
        print(f"Target Silver table exists. Performing MERGE for Food data into {silver_path}...")
        silver_table = DeltaTable.forPath(spark, silver_path)
        silver_table.alias("target") \
                    .merge(deduped_df.alias("source"), "target.code = source.code") \
                    .whenMatchedUpdateAll() \
                    .whenNotMatchedInsertAll() \
                    .execute()
    else:
        print(f"Target Silver table does not exist. Initializing Food table at {silver_path}...")
        os.makedirs(silver_path, exist_ok=True)
        deduped_df.write.format("delta") \
                   .option("mergeSchema", "true") \
                   .save(silver_path)
                   
    print("Silver Food processing completed.")
