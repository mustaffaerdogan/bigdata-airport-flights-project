from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when, isnan, isnull
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, TimestampType
)

# Spark Session oluştur
spark = SparkSession.builder \
    .appName("FlightDelayStream") \
    .config("spark.sql.adaptive.enabled", "true") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("Spark Session created successfully")

# JSON Schema - flights.csv kolonlarına göre
flight_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("day", IntegerType(), True),
    StructField("dep_time", DoubleType(), True),
    StructField("sched_dep_time", IntegerType(), True),
    StructField("dep_delay", DoubleType(), True),
    StructField("arr_time", DoubleType(), True),
    StructField("sched_arr_time", IntegerType(), True),
    StructField("arr_delay", DoubleType(), True),
    StructField("carrier", StringType(), True),
    StructField("flight", IntegerType(), True),
    StructField("tailnum", StringType(), True),
    StructField("origin", StringType(), True),
    StructField("dest", StringType(), True),
    StructField("air_time", DoubleType(), True),
    StructField("distance", IntegerType(), True),
    StructField("hour", IntegerType(), True),
    StructField("minute", IntegerType(), True),
    StructField("time_hour", StringType(), True),
    StructField("name", StringType(), True)
])

# Kafka'dan oku
print("Reading from Kafka topic 'flights'...")
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "flights") \
    .option("startingOffsets", "earliest") \
    .load()

# JSON string'i parse et
raw = df.selectExpr("CAST(value AS STRING) as json_string")

# JSON'dan struct'a çevir
parsed = raw.select(
    from_json(col("json_string"), flight_schema).alias("flight_data")
).select("flight_data.*")

# Null değerleri temizle ve basit hesaplamalar yap
processed = parsed.select(
    col("id"),
    col("year"),
    col("month"),
    col("day"),
    col("dep_time"),
    col("sched_dep_time"),
    col("dep_delay"),
    col("arr_time"),
    col("sched_arr_time"),
    col("arr_delay"),
    col("carrier"),
    col("flight"),
    col("tailnum"),
    col("origin"),
    col("dest"),
    col("air_time"),
    col("distance"),
    col("hour"),
    col("minute"),
    col("time_hour"),
    col("name"),
    # Delay hesaplamaları
    when(col("arr_delay").isNull(), 0).otherwise(col("arr_delay")).alias("delay_minutes"),
    when(col("arr_delay") > 0, 1).otherwise(0).alias("is_delayed")
)

print("Schema:")
processed.printSchema()

# HDFS'e yaz (micro-batch -> parquet)
hdfs_path = "hdfs://hadoop-namenode:8020/flights/parquet"

print(f"Writing to HDFS: {hdfs_path}")

hdfs_query = processed.writeStream \
    .format("parquet") \
    .option("path", hdfs_path) \
    .option("checkpointLocation", "/tmp/checkpoints/flights") \
    .trigger(processingTime="30 seconds") \
    .outputMode("append") \
    .start()

# MSSQL'e yaz (foreachBatch) - Sadece yeni kayıtları yaz (duplicate filter)
def write_to_mssql(batch_df, batch_id):
    try:
        record_count = batch_df.count()
        if record_count == 0:
            return
        
        print(f"Processing batch {batch_id} for MSSQL ({record_count} records)...")
        
        jdbc_url = "jdbc:sqlserver://mssql:1433;databaseName=master;encrypt=true;trustServerCertificate=true"
        table = "dbo.FlightStream"
        props = {
            "user": "sa",
            "password": "YourStrong!Passw0rd",
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        }
        
        # Mevcut ID'leri veritabanından oku
        existing_ids_df = spark.read.jdbc(
            url=jdbc_url,
            table=f"(SELECT DISTINCT id FROM {table}) as existing_ids",
            properties=props
        )
        
        # Sadece yeni kayıtları filtrele (mevcut olmayan ID'ler)
        new_records = batch_df.join(existing_ids_df, on="id", how="left_anti")
        new_count = new_records.count()
        
        if new_count == 0:
            print(f"Batch {batch_id}: No new records to insert (all {record_count} already exist)")
            return
        
        # Sadece yeni kayıtları yaz
        new_records.write.jdbc(
            url=jdbc_url, 
            table=table, 
            mode="append", 
            properties=props
        )
        print(f"Batch {batch_id}: Inserted {new_count} new records (skipped {record_count - new_count} duplicates)")
    except Exception as e:
        print(f"Error writing batch {batch_id} to MSSQL: {e}")

print("Setting up MSSQL writer...")
mssql_query = processed.writeStream \
    .foreachBatch(write_to_mssql) \
    .option("checkpointLocation", "/tmp/checkpoints/mssql") \
    .trigger(processingTime="30 seconds") \
    .outputMode("append") \
    .start()

# NOT: Airport istatistikleri artık dbo.AirportStats view'ı ile FlightStream'den
# gerçek zamanlı hesaplanıyor. Ayrı bir summary tablosuna yazma gerekmiyor.

print("Streaming started. Waiting for data...")
print("HDFS query and MSSQL query are running...")
print("Airport stats available via dbo.AirportStats view")

# Her iki stream'i de bekle
hdfs_query.awaitTermination()
mssql_query.awaitTermination()
