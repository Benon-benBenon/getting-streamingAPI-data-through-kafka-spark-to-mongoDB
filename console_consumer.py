# defining consumer that will take data from kafka to spark
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType

spark = (
    SparkSession.builder
    .appName("WeatherKafkaSpark")
    .config("spark.ui.showConsoleProgress", "false")
    .config("spark.sql.repl.eagerEval.enabled", "true")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.host", "localhost")
    .master("local[*]")
    .config(
    "spark.jars.packages",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.scala-lang:scala-library:2.12.18")
    .getOrCreate()
)


# print("Spark version:", spark.version)
# spark

# Read data from Kafka topic to spark
df = (
    spark
    .readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:29094")
    .option("subscribe", "weather-topic")
    .option("startingOffsets", "latest")  # earliest / latest
    .option("failOnDataLoss", "false")    # prevents crash if Kafka offsets are gone
    .load()
)


# Cast value to string
df_str = df.selectExpr("CAST(value AS STRING) as json_data")
# Define schema
schema = StructType() \
    .add("city", StringType()) \
    .add("temperature", DoubleType()) \
    .add("humidity", IntegerType()) \
    .add("weather", StringType())

# Parse JSON
df_parsed = df_str.select(from_json(col("json_data"), schema).alias("data")).select("data.*")


# # Print to console
# query = (df_parsed
#   .writeStream
#   .outputMode("append")
#   .format("console")
#   .option("truncate", "false")
#   .start()
# )

# query.awaitTermination()


# Define the write function which is responsible to take data from spark to mongodb database.
def write_to_mongo(batch_df, batch_id):
    (
        batch_df.write
        .format("mongodb")
        .option("uri", "mongodb://localhost:27017")
        .option("database", "weather_db")
        .option("collection", "weather_data")
        .mode("append")
        .save()
    )

# Attach streaming sink (for our case is mongodb)
query = (
    df_parsed.writeStream
    .foreachBatch(write_to_mongo)
    .outputMode("append")
    .start()
)

query.awaitTermination()
