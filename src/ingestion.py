import os
import glob
from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_timestamp, input_file_name, to_date, substring_index

def get_new_files(spark, raw_dir, search_pattern, bronze_path):
    """
    Scans the raw directory and filters out files that have already been ingested into
    the Bronze Delta table based on whether the file's basename is a substring of
    any existing source_file_path.
    """
    # Find all matching files/directories in the raw directory
    all_files = glob.glob(os.path.join(raw_dir, search_pattern))
    if not all_files:
        return []

    # Check for already ingested files in the Delta table
    delta_log_exists = os.path.exists(os.path.join(bronze_path, "_delta_log"))
    
    if delta_log_exists:
        try:
            existing_df = spark.read.format("delta").load(bronze_path)
            # Retrieve all distinct source file paths from the table
            existing_paths = [row.source_file_path for row in existing_df.select("source_file_path").distinct().collect()]
            
            new_files = []
            for f in all_files:
                basename = os.path.basename(f)
                # Check if this basename is contained in any already ingested file paths
                already_ingested = any(basename in p for p in existing_paths)
                if not already_ingested:
                    new_files.append(f)
            return new_files
        except Exception as e:
            print(f"Warning: Could not read existing Bronze table at {bronze_path}: {e}. Ingesting all files.")
            return all_files
            
    return all_files

def ingest_taxi_to_bronze(spark, raw_dir, bronze_path):
    """Ingests new NYC Taxi Parquet files into Bronze Delta table."""
    print(f"Checking for new Taxi files in {raw_dir}...")
    new_files = get_new_files(spark, raw_dir, "*.parquet", bronze_path)
    
    if not new_files:
        print("No new Taxi files to ingest.")
        return False
        
    print(f"Ingesting {len(new_files)} new Taxi file(s): {[os.path.basename(f) for f in new_files]}")
    
    # Read the raw parquet files
    df = spark.read.parquet(*new_files)
    
    # Add metadata columns
    df_bronze = df.withColumn("ingestion_timestamp", current_timestamp()) \
                  .withColumn("source_file_path", input_file_name()) \
                  .withColumn("ingestion_date", to_date(col("ingestion_timestamp")))
                  
    # Write to bronze delta table, append mode, partitioned by ingestion_date
    df_bronze.write.format("delta") \
             .mode("append") \
             .partitionBy("ingestion_date") \
             .save(bronze_path)
             
    print(f"Successfully ingested Taxi files to Bronze Delta table at {bronze_path}")
    return True

def ingest_food_to_bronze(spark, raw_dir, bronze_path):
    """Ingests new OpenFoodFacts JSONL files into Bronze Delta table."""
    print(f"Checking for new Food files in {raw_dir}...")
    new_files = get_new_files(spark, raw_dir, "*.jsonl", bronze_path)
    
    if not new_files:
        print("No new Food files to ingest.")
        return False
        
    print(f"Ingesting {len(new_files)} new Food file(s): {[os.path.basename(f) for f in new_files]}")
    
    # Read raw JSONL files
    df = spark.read.json(*new_files)
    
    # Add metadata columns
    df_bronze = df.withColumn("ingestion_timestamp", current_timestamp()) \
                  .withColumn("source_file_path", input_file_name()) \
                  .withColumn("ingestion_date", to_date(col("ingestion_timestamp")))
                  
    # Write to bronze delta table, append mode, partitioned by ingestion_date
    df_bronze.write.format("delta") \
             .mode("append") \
             .partitionBy("ingestion_date") \
             .save(bronze_path)
             
    print(f"Successfully ingested Food files to Bronze Delta table at {bronze_path}")
    return True
