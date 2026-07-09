import os
import shutil
from datetime import datetime
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
from src.aggregation import run_gold_taxi_aggregation, run_gold_food_aggregation

def test_gold_aggregations(spark):
    """
    Tests that Silver data is correctly aggregated into Gold tables.
    """
    test_silver_taxi = "/opt/spark/data/test_lakehouse/silver/nyc_taxi"
    test_lookup_csv = "/opt/spark/data/test_lakehouse/raw/taxi_zone_lookup.csv"
    test_gold_taxi = "/opt/spark/data/test_lakehouse/gold/trips_by_borough_hour"
    
    test_silver_food = "/opt/spark/data/test_lakehouse/silver/openfoodfacts"
    test_gold_food = "/opt/spark/data/test_lakehouse/gold/food_by_nutrition"

    # Clean directories
    for p in [test_silver_taxi, test_gold_taxi, test_silver_food, test_gold_food]:
        if os.path.exists(p):
            shutil.rmtree(p)
    os.makedirs(os.path.dirname(test_lookup_csv), exist_ok=True)

    # 1. Setup Mock Silver Taxi Table
    taxi_schema = StructType([
        StructField("trip_id", StringType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("ingestion_timestamp", TimestampType(), True)
    ])
    
    # 2 trips in PULocationID=4 (Alphabet City -> Manhattan) at 10:00 AM (15 mins duration and 10 mins duration)
    # 1 trip in PULocationID=5 (Arden Heights -> Staten Island) at 11:00 AM (30 mins duration)
    taxi_data = [
        ("trip1", 4, datetime(2026, 3, 1, 10, 0), datetime(2026, 3, 1, 10, 15), 10.0, datetime(2026, 3, 1, 10, 0)),
        ("trip2", 4, datetime(2026, 3, 1, 10, 5), datetime(2026, 3, 1, 10, 15), 15.0, datetime(2026, 3, 1, 10, 0)),
        ("trip3", 5, datetime(2026, 3, 1, 11, 0), datetime(2026, 3, 1, 11, 30), 20.0, datetime(2026, 3, 1, 10, 0))
    ]
    spark.createDataFrame(taxi_data, schema=taxi_schema).write.format("delta").save(test_silver_taxi)

    # 2. Setup Mock Lookup CSV
    with open(test_lookup_csv, "w", encoding="utf-8") as f:
        f.write("LocationID,Borough,Zone,service_zone\n")
        f.write("4,Manhattan,Alphabet City,Yellow Zone\n")
        f.write("5,Staten Island,Arden Heights,Boro Zone\n")

    # Run Taxi Aggregation
    run_gold_taxi_aggregation(spark, test_silver_taxi, test_lookup_csv, test_gold_taxi)

    # Verify Taxi Gold Table
    df_gold_taxi = spark.read.format("delta").load(test_gold_taxi)
    assert df_gold_taxi.count() == 2  # Manhattan at 10, Staten Island at 11
    
    manhattan_row = df_gold_taxi.filter(col("Borough") == "Manhattan").collect()[0]
    assert manhattan_row.pickup_hour == 10
    assert manhattan_row.total_trips == 2
    assert manhattan_row.average_fare == 12.5
    # average duration: (15 mins + 10 mins)/2 = 12.5 mins = 750 seconds
    assert manhattan_row.average_trip_duration_seconds == 750.0

    staten_row = df_gold_taxi.filter(col("Borough") == "Staten Island").collect()[0]
    assert staten_row.pickup_hour == 11
    assert staten_row.total_trips == 1
    assert staten_row.average_fare == 20.0
    assert staten_row.average_trip_duration_seconds == 1800.0

    # 3. Setup Mock Silver Food Table
    food_schema = StructType([
        StructField("code", StringType(), True),
        StructField("main_category", StringType(), True),
        StructField("nutriscore_score", IntegerType(), True),
        StructField("sugars_100g", DoubleType(), True),
        StructField("ingestion_timestamp", TimestampType(), True)
    ])
    
    # Let's write 12 categories to verify it limits to top 10 by sugar
    food_data = []
    for i in range(12):
        category = f"Category_{i:02d}"
        # We increase sugar as index increases. Category_11 will have highest sugar (55.0)
        # Nutriscore will also be index * 2
        food_data.append((f"c_{i}", category, i * 2, float(i * 5), datetime(2026, 3, 1, 10, 0)))
        
    spark.createDataFrame(food_data, schema=food_schema).write.format("delta").save(test_silver_food)

    # Run Food Aggregation
    run_gold_food_aggregation(spark, test_silver_food, test_gold_food)

    # Verify Food Gold Table
    df_gold_food = spark.read.format("delta").load(test_gold_food)
    # Must limit to top 10
    assert df_gold_food.count() == 10
    
    # First row must be Category_11 (highest sugar = 55.0)
    top_row = df_gold_food.collect()[0]
    assert top_row.main_category == "Category_11"
    assert top_row.average_sugars_100g == 55.0
    assert top_row.average_nutritional_score == 22.0
    
    # Check that Category_00 and Category_01 (lowest sugar) are NOT in the top 10
    categories_in_top_10 = [row.main_category for row in df_gold_food.collect()]
    assert "Category_00" not in categories_in_top_10
    assert "Category_01" not in categories_in_top_10
