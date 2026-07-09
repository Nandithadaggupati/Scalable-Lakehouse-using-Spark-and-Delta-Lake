import os
from pyspark.sql.functions import col, hour, count, avg, unix_timestamp, coalesce, lit

def run_gold_taxi_aggregation(spark, silver_taxi_path, lookup_csv_path, gold_taxi_path):
    """
    Reads Silver Taxi data and joins it with the taxi zone lookup CSV.
    Aggregates metrics by Borough and pickup hour, writing the results to the Gold Delta table.
    """
    print(f"Reading Silver Taxi from {silver_taxi_path}...")
    silver_df = spark.read.format("delta").load(silver_taxi_path)
    
    print(f"Reading Taxi Zone lookup from {lookup_csv_path}...")
    lookup_df = spark.read.option("header", "true").csv(lookup_csv_path)
    
    # Perform join and aggregations
    print("Aggregating Taxi metrics by Borough and hour...")
    joined_df = silver_df.join(lookup_df, silver_df.PULocationID == lookup_df.LocationID, "left")
    
    gold_df = joined_df.groupBy(
        coalesce(col("Borough"), lit("Unknown")).alias("Borough"),
        hour(col("tpep_pickup_datetime")).alias("pickup_hour")
    ).agg(
        count("trip_id").alias("total_trips"),
        avg("fare_amount").alias("average_fare"),
        # Calculate duration in seconds
        avg(
            unix_timestamp(col("tpep_dropoff_datetime")) - unix_timestamp(col("tpep_pickup_datetime"))
        ).alias("average_trip_duration_seconds")
    )
    
    # Save Gold Table (full overwrite recalculation)
    print(f"Writing Gold Taxi table to {gold_taxi_path}...")
    os.makedirs(gold_taxi_path, exist_ok=True)
    gold_df.write.format("delta") \
           .mode("overwrite") \
           .option("mergeSchema", "true") \
           .save(gold_taxi_path)
           
    print("Gold Taxi aggregation completed.")

def run_gold_food_aggregation(spark, silver_food_path, gold_food_path):
    """
    Reads Silver Food data. Aggregates average nutriscore and sugar content by category,
    limiting to the top 10 categories with the highest average sugar content, and writes to Gold Delta table.
    """
    print(f"Reading Silver Food from {silver_food_path}...")
    silver_df = spark.read.format("delta").load(silver_food_path)
    
    print("Aggregating Food metrics by product category...")
    gold_df = silver_df.groupBy(
        coalesce(col("main_category"), lit("Unknown")).alias("main_category")
    ).agg(
        avg("nutriscore_score").alias("average_nutritional_score"),
        avg("sugars_100g").alias("average_sugars_100g")
    ).orderBy(col("average_sugars_100g").desc()) \
     .limit(10)
     
    # Save Gold Table (full overwrite recalculation)
    print(f"Writing Gold Food table to {gold_food_path}...")
    os.makedirs(gold_food_path, exist_ok=True)
    gold_df.write.format("delta") \
           .mode("overwrite") \
           .option("mergeSchema", "true") \
           .save(gold_food_path)
           
    print("Gold Food aggregation completed.")

def optimize_tables(spark, silver_taxi_path, silver_food_path, gold_taxi_path, gold_food_path):
    """
    Executes Delta Lake OPTIMIZE command with ZORDER BY on Silver and Gold tables
    to compact files and sort them based on highly queried columns.
    """
    print("Executing physical Delta Lake storage optimizations...")
    
    try:
        # Silver Taxi: Compact and Z-Order by pickup time and location ID
        print(f"Optimizing Silver Taxi table: {silver_taxi_path}...")
        spark.sql(f"OPTIMIZE delta.`{silver_taxi_path}` ZORDER BY (tpep_pickup_datetime, PULocationID)")
    except Exception as e:
        print(f"Error optimizing Silver Taxi: {e}")
        
    try:
        # Silver Food: Compact and Z-Order by product code and category
        print(f"Optimizing Silver Food table: {silver_food_path}...")
        spark.sql(f"OPTIMIZE delta.`{silver_food_path}` ZORDER BY (code, main_category)")
    except Exception as e:
        print(f"Error optimizing Silver Food: {e}")
        
    try:
        # Gold Taxi: Compact and Z-Order by Borough
        print(f"Optimizing Gold Taxi table: {gold_taxi_path}...")
        spark.sql(f"OPTIMIZE delta.`{gold_taxi_path}` ZORDER BY (Borough)")
    except Exception as e:
        print(f"Error optimizing Gold Taxi: {e}")
        
    try:
        # Gold Food: Compact and Z-Order by main_category
        print(f"Optimizing Gold Food table: {gold_food_path}...")
        spark.sql(f"OPTIMIZE delta.`{gold_food_path}` ZORDER BY (main_category)")
    except Exception as e:
        print(f"Error optimizing Gold Food: {e}")
        
    print("Storage optimization process finished.")
