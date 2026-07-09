import sys
from pyspark.sql import SparkSession

import config
import mock_data_generator
import ingestion
import transformation
import aggregation

def get_spark_session(app_name="Scalable Lakehouse Pipeline"):
    """Initializes and returns a SparkSession configured for Delta Lake."""
    builder = SparkSession.builder \
        .appName(app_name)
        
    # Apply Delta Lake specific spark configurations
    for key, value in config.SPARK_CONF.items():
        builder = builder.config(key, value)
        
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def main():
    print("=" * 60)
    print("Starting Scalable Lakehouse Pipeline Execution")
    print("=" * 60)

    # 1. Initialize Spark Session
    spark = get_spark_session()
    
    try:
        # 2. Mock Data Generation (if raw directories are empty/missing)
        mock_data_generator.generate_all(spark, config)
        
        # 3. Bronze Ingestion
        print("\n--- Phase 1: Ingesting Raw Data to Bronze Layer ---")
        taxi_ingested = ingestion.ingest_taxi_to_bronze(spark, config.RAW_NYC_TAXI_DIR, config.BRONZE_TAXI_PATH)
        food_ingested = ingestion.ingest_food_to_bronze(spark, config.RAW_OPENFOODFACTS_DIR, config.BRONZE_FOOD_PATH)
        
        # 4. Silver Transformation (Merge / Upsert)
        print("\n--- Phase 2: Transforming Bronze to Silver Layer (MERGE) ---")
        transformation.process_silver_taxi(spark, config.BRONZE_TAXI_PATH, config.SILVER_TAXI_PATH)
        transformation.process_silver_food(spark, config.BRONZE_FOOD_PATH, config.SILVER_FOOD_PATH)
        
        # 5. Gold Aggregation
        print("\n--- Phase 3: Aggregating Silver to Gold Layer ---")
        aggregation.run_gold_taxi_aggregation(
            spark, config.SILVER_TAXI_PATH, config.TAXI_ZONE_LOOKUP_PATH, config.GOLD_TAXI_PATH
        )
        aggregation.run_gold_food_aggregation(
            spark, config.SILVER_FOOD_PATH, config.GOLD_FOOD_PATH
        )
        
        # 6. Physical Table Optimizations (OPTIMIZE & ZORDER)
        print("\n--- Phase 4: Running Delta Physical Optimizations ---")
        aggregation.optimize_tables(
            spark, 
            config.SILVER_TAXI_PATH, 
            config.SILVER_FOOD_PATH, 
            config.GOLD_TAXI_PATH, 
            config.GOLD_FOOD_PATH
        )
        
        print("\n" + "=" * 60)
        print("Scalable Lakehouse Pipeline Completed Successfully")
        print("=" * 60)
        
    except Exception as e:
        print(f"\nPipeline Execution FAILED: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)
        
    finally:
        # Clean up Spark resources
        spark.stop()

if __name__ == "__main__":
    main()
