import os
import json
import csv
import random
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, TimestampType

def generate_taxi_zone_lookup(target_path):
    """Generates a CSV file containing mock taxi zone lookups."""
    os.makedirs(os.path.dirname(target_path), exist_ok=True)
    if os.path.exists(target_path):
        return

    zones = [
        (1, "EWR", "Newark Airport", "EWR"),
        (2, "Queens", "Jamaica Bay", "Boro Zone"),
        (3, "Bronx", "Allerton/Pelham Gardens", "Boro Zone"),
        (4, "Manhattan", "Alphabet City", "Yellow Zone"),
        (5, "Staten Island", "Arden Heights", "Boro Zone"),
        (7, "Queens", "Astoria", "Boro Zone"),
        (13, "Manhattan", "Battery Park City", "Yellow Zone"),
        (48, "Manhattan", "Clinton East", "Yellow Zone"),
        (79, "Manhattan", "East Village", "Yellow Zone"),
        (138, "Queens", "LaGuardia Airport", "Airports"),
        (142, "Manhattan", "Lincoln Square East", "Yellow Zone"),
        (148, "Manhattan", "Lower East Side", "Yellow Zone"),
        (161, "Manhattan", "Midtown Center", "Yellow Zone"),
        (162, "Manhattan", "Midtown East", "Yellow Zone"),
        (170, "Manhattan", "Murray Hill", "Yellow Zone"),
        (186, "Manhattan", "Penn Station/Clinton West", "Yellow Zone"),
        (230, "Manhattan", "Times Sq/Theater District", "Yellow Zone"),
        (234, "Manhattan", "Union Sq", "Yellow Zone"),
        (263, "Manhattan", "Yorkville West", "Yellow Zone")
    ]

    with open(target_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        writer.writerows(zones)
    print(f"Generated taxi zone lookup at: {target_path}")

def generate_food_jsonl(target_dir, filename, count=100):
    """Generates a JSONL file with mock OpenFoodFacts records."""
    os.makedirs(target_dir, exist_ok=True)
    target_path = os.path.join(target_dir, filename)
    if os.path.exists(target_path):
        return

    categories = [
        "Sugary snacks", "Beverages", "Dairy desserts", "Plant-based foods", 
        "Meats", "Cereals and potatoes", "Fish Meat Eggs", "Salty snacks"
    ]
    
    nutri_grades = ["a", "b", "c", "d", "e"]

    with open(target_path, "w", encoding="utf-8") as f:
        for i in range(count):
            code = f"500011261{i:04d}"
            product_name = f"Mock Product {i}"
            category = random.choice(categories)
            nutriscore_score = random.randint(-15, 40)
            
            # Simple grading logic
            if nutriscore_score <= -1:
                grade = "a"
            elif nutriscore_score <= 2:
                grade = "b"
            elif nutriscore_score <= 10:
                grade = "c"
            elif nutriscore_score <= 18:
                grade = "d"
            else:
                grade = "e"
                
            sugar = round(random.uniform(0.0, 60.0), 2)
            # High sugar for sugary snacks/desserts
            if category in ["Sugary snacks", "Dairy desserts"]:
                sugar = round(random.uniform(30.0, 80.0), 2)
                
            record = {
                "code": code,
                "product_name": product_name,
                "main_category": category,
                "nutriscore_score": nutriscore_score,
                "nutriscore_grade": grade,
                "sugars_100g": sugar,
                "proteins_100g": round(random.uniform(0.0, 20.0), 2),
                "fat_100g": round(random.uniform(0.0, 40.0), 2),
                "energy_100g": round(random.uniform(0.0, 2500.0), 1)
            }
            f.write(json.dumps(record) + "\n")
    print(f"Generated mock OpenFoodFacts data at: {target_path}")

def generate_taxi_parquet(spark, target_dir, filename, count=100):
    """Generates a parquet directory/file with mock NYC Taxi trip records."""
    os.makedirs(target_dir, exist_ok=True)
    target_path = os.path.join(target_dir, filename)
    if os.path.exists(target_path):
        return

    # Schema matching raw NYC taxi data types
    schema = StructType([
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", IntegerType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("RatecodeID", IntegerType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("payment_type", IntegerType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("airport_fee", DoubleType(), True)
    ])

    data = []
    base_time = datetime(2026, 3, 1, 10, 0, 0)
    location_ids = [1, 2, 3, 4, 5, 7, 13, 48, 79, 138, 142, 148, 161, 162, 170, 186, 230, 234, 263]

    for i in range(count):
        vendor = random.choice([1, 2])
        pickup = base_time + timedelta(hours=random.randint(0, 720), minutes=random.randint(0, 59))
        duration = timedelta(minutes=random.randint(5, 60))
        dropoff = pickup + duration
        
        puloc = random.choice(location_ids)
        doloc = random.choice(location_ids)
        
        dist = round(random.uniform(0.5, 25.0), 2)
        fare = round(2.5 + dist * 2.0, 2)
        tip = round(fare * random.choice([0.0, 0.15, 0.20]), 2)
        total = round(fare + tip + 0.5 + 0.5 + 0.3 + 2.5, 2)
        
        row = (
            vendor, pickup, dropoff, random.randint(1, 4), dist, 1, "N",
            puloc, doloc, random.choice([1, 2]), fare, 0.5, 0.5, tip, 0.0,
            0.3, total, 2.5, 0.0
        )
        data.append(row)

    df = spark.createDataFrame(data, schema=schema)
    # Write to a single file partition to simulate raw input file
    df.coalesce(1).write.mode("overwrite").parquet(target_path)
    print(f"Generated mock NYC Taxi parquet at: {target_path}")

def generate_all(spark, config):
    """Wrapper to generate all raw data if not present."""
    print("Checking if raw datasets exist. If not, they will be generated...")
    generate_taxi_zone_lookup(config.TAXI_ZONE_LOOKUP_PATH)
    generate_food_jsonl(config.RAW_OPENFOODFACTS_DIR, "products_batch_1.jsonl", 150)
    generate_taxi_parquet(spark, config.RAW_NYC_TAXI_DIR, "yellow_trips_batch_1.parquet", 150)
    print("Mock raw datasets verification/generation complete.")
