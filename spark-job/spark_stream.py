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

# MSSQL'e yaz (foreachBatch)
def write_to_mssql(batch_df, batch_id):
    try:
        if batch_df.count() == 0:
            return
        
        print(f"Writing batch {batch_id} to MSSQL ({batch_df.count()} records)...")
        
        jdbc_url = "jdbc:sqlserver://mssql:1433;databaseName=master;encrypt=true;trustServerCertificate=true"
        table = "dbo.FlightStream"
        props = {
            "user": "sa",
            "password": "YourStrong!Passw0rd",
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        }
        
        batch_df.write.jdbc(
            url=jdbc_url, 
            table=table, 
            mode="append", 
            properties=props
        )
        print(f"Batch {batch_id} written successfully")
    except Exception as e:
        print(f"Error writing batch {batch_id} to MSSQL: {e}")

print("Setting up MSSQL writer...")
mssql_query = processed.writeStream \
    .foreachBatch(write_to_mssql) \
    .option("checkpointLocation", "/tmp/checkpoints/mssql") \
    .trigger(processingTime="30 seconds") \
    .outputMode("append") \
    .start()

# Airport Summary Analytics - Aggregation eklendi
def write_airport_summary(batch_df, batch_id):
    try:
        if batch_df.count() == 0:
            return
        
        print(f"Calculating airport analytics for batch {batch_id}...")
        
        from pyspark.sql.functions import count, avg, max as spark_max, min as spark_min, sum as spark_sum, current_date
        
        # Origin havalimanı bazında aggregation
        origin_summary = batch_df.groupBy("origin").agg(
            count("*").alias("total_flights"),
            avg("arr_delay").alias("avg_delay"),
            spark_max("arr_delay").alias("max_delay"),
            spark_min("arr_delay").alias("min_delay"),
            spark_sum(when(col("is_delayed") == 0, 1).otherwise(0)).alias("on_time_count"),
            spark_sum(col("is_delayed")).alias("delayed_count")
        )
        
        # On-time yüzdesini hesapla
        from pyspark.sql.functions import round as spark_round
        origin_summary = origin_summary.withColumn(
            "on_time_percentage",
            spark_round((col("on_time_count") / col("total_flights")) * 100, 2)
        ).withColumn(
            "date",
            current_date()
        ).withColumnRenamed("origin", "airport_code")
        
        jdbc_url = "jdbc:sqlserver://mssql:1433;databaseName=master;encrypt=true;trustServerCertificate=true"
        table = "dbo.AirportSummary"
        props = {
            "user": "sa",
            "password": "YourStrong!Passw0rd",
            "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
        }
        
        # Önce mevcut kayıtları sil (aynı gün için)
        origin_summary.write.jdbc(
            url=jdbc_url,
            table=table,
            mode="append",
            properties=props
        )
        print(f"Airport summary for batch {batch_id} written successfully ({origin_summary.count()} airports)")
        
    except Exception as e:
        print(f"Error writing airport summary for batch {batch_id}: {e}")

print("Setting up Airport Summary Analytics writer...")
summary_query = processed.writeStream \
    .foreachBatch(write_airport_summary) \
    .option("checkpointLocation", "/tmp/checkpoints/airport_summary") \
    .trigger(processingTime="60 seconds") \
    .outputMode("append") \
    .start()

print("Streaming started. Waiting for data...")
print("HDFS query, MSSQL query, and Airport Analytics are running...")

# Her üç stream'i de bekle
hdfs_query.awaitTermination()
mssql_query.awaitTermination()
summary_query.awaitTermination()
