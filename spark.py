#!usr/bin/env python3
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, count, window, ceil, to_json, struct
from pyspark.sql.types import StructType, StringType, TimestampType

spark = SparkSession \
	.builder \
	.appName("Spark Session") \
	.config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
	.getOrCreate()

emoji_stream = spark.readStream \
	.format('kafka') \
	.option('kafka.bootstrap.servers', 'localhost:9092') \
	.option('subscribe', 'emoji') \
	.option('startingOffsets', 'latest') \
	.load()

schema = StructType() \
    .add("emoji_type", StringType()) \
    .add("timestamp", TimestampType())

emoji_df = emoji_stream.select(from_json(col("value").cast("string"), schema).alias("data")) \
.select(
    col("data.emoji_type").alias("emoji_type"),
    col("data.timestamp").alias("timestamp")
)

emoji_aggregates = emoji_df \
	.withColumn("emoji_type", col("emoji_type")) \
	.groupBy( window("timestamp", "2 seconds", "2 seconds"), "emoji_type" ) \
	.agg(ceil((count("emoji_type") / 50)).cast("int").alias("scaled_count")) \
	.select(col('window.start').alias('start_time'), col('window.end').alias('end_time'), col("emoji_type"), col("scaled_count")) \
	.select(to_json(struct('*')).alias('value'))

query = emoji_aggregates.writeStream \
.format('kafka') \
.option('topic', 'aggregated_emoji') \
.option('kafka.bootstrap.servers', 'localhost:9092') \
.option("checkpointLocation", "./output/check_point") \
.trigger(processingTime="2 seconds") \
.outputMode("update") \
.start()

query.awaitTermination()
