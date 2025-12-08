from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *


class ProductAnalytics:
    def __init__(self):
        self.spark = SparkSession.builder \
            .master("spark://spark-master:7077") \
            .appName("ProductAnalytics") \
            .config("spark.sql.shuffle.partitions", "2") \
            .getOrCreate()

        self.spark.sparkContext.setLogLevel("WARN")
        self.kafka_bootstrap_servers = "kafka:29092"

    def analyze_product_performance(self):
        """Track top products by views, adds, and purchases"""
        #define schemas
        clickstream_schema = StructType([
            StructField("event_id", StringType()),
            StructField("user_id", StringType()),
            StructField("event_type", StringType()),
            StructField("product_id", StringType()),
            StructField("timestamp", StringType())
        ])

        transaction_schema = StructType([
            StructField("transaction_id", StringType()),
            StructField("product_id", StringType()),
            StructField("product_name", StringType()),
            StructField("total_amount", DoubleType()),
            StructField("timestamp", StringType()),
            StructField("status", StringType())
        ])

        # read clickstream
        clickstream = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers",self.kafka_bootstrap_servers) \
            .option("subscribe", "clickstream") \
            .option("startingOffsets", "earliest") \
            .load() \
            .select(from_json(col("value").cast("string"), clickstream_schema).alias("data")).select("data.*") \
            .withColumn("timestamp", to_timestamp(col("timestamp")))

        # Product engagement (last 10 minutes, sliding window)
        product_engagement  = clickstream.filter(col("product_id").isNotNull()) \
            .withWatermark("timestamp", "5 minutes") \
            .groupby(window(col("timestamp"), "10 minutes", "2 minutes"),
                     col("product_id"), col("event_type")) \
            .agg(count("*").alias("event_count")) \
            .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("product_id"),
            col("event_type"),
            col("event_count"),
        )

        # Display top products
        query = product_engagement \
            .writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", False) \
            .option("checkpointLocation", "/tmp/checkpoint_product_analytics") \
            .trigger(processingTime="15 seconds") \
            .start()
        return query

    def run(self):
        print("📦 Starting Product Analytics...")
        query = self.analyze_product_performance()

        print("\n✨ Product analytics running!")
        print("📊 Showing product engagement metrics every 15 seconds\n")

        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            print("\n🛑 Stopping...")
            query.stop()
            self.spark.stop()

if __name__ == "__main__":
    analytics = ProductAnalytics()
    analytics.run()