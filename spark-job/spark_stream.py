from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col
import time

spark = SparkSession.builder.appName("FlightDelayStream").getOrCreate()

# Kafka'dan oku
df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers","kafka:9092") \
    .option("subscribe","flights") \
    .option("startingOffsets","earliest") \
    .load()

# mesajı stringe çevir
raw = df.selectExpr("CAST(value AS STRING) as csv_line")

# Basit parse (CSV kolon sayısına göre). Örnek: virgülle ayır
# Eğer CSV içinde virgül varsa daha sağlam parser gerekir (ör. spark.read.csv statik)
split_cols = split(col("csv_line"), ",")
# örnek: 5 kol varsa
parsed = raw.select(
    split_cols.getItem(0).alias("col0"),
    split_cols.getItem(1).alias("col1"),
    split_cols.getItem(2).alias("col2"),
    split_cols.getItem(3).alias("col3"),
    split_cols.getItem(4).alias("col4")
)

# HDFS'e yaz (micro-batch -> parquet)
hdfs_path = "hdfs://hadoop-namenode:9000/flights/parquet"

hdfs_query = parsed.writeStream \
    .format("parquet") \
    .option("path", hdfs_path) \
    .option("checkpointLocation", "/tmp/checkpoints/flights") \
    .trigger(processingTime="30 seconds") \
    .start()

# Ayrı bir stream: batch olarak micro-batch -> MSSQL (örnek: foreachBatch)
def write_to_mssql(batch_df, batch_id):
    if batch_df.count() == 0:
        return
    jdbc_url = "jdbc:sqlserver://mssql:1433;databaseName=master"
    table = "dbo.FlightStream"
    props = {
        "user": "sa",
        "password": "YourStrong!Passw0rd",
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    }
    batch_df.write.jdbc(url=jdbc_url, table=table, mode="append", properties=props)

mssql_query = parsed.writeStream \
    .foreachBatch(write_to_mssql) \
    .option("checkpointLocation", "/tmp/checkpoints/mssql") \
    .start()

hdfs_query.awaitTermination()
mssql_query.awaitTermination()
