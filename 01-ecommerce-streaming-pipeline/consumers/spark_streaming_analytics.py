from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window

class StreamingAnalytics:
    def __init__(self):
        self.spark = SparkSession.builder \
            .master("spark://spark-master:7077") \
            .appName("EcommerceStreamingAnalytics") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint_analytics") \
            .config("spark.sql.shuffle.partitions", "2") \
            .getOrCreate()

        self.spark.sparkContext.setLogLevel("WARN")
        self.kafka_bootstrap_servers = "kafka:29092"
        self.postgres_url = "jdbc:postgresql://postgres:5432/ecommerce"
        self.postgres_properties = {
            "user": "dataeng",
            "password": "dataeng123",
            "driver": "org.postgresql.Driver"
        }

    def define_schemas(self):
        """Define schemas"""
        self.clickstream_schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("session_id", StringType(), False),
            StructField("event_type", StringType(), False),
            StructField("page_url", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("timestamp", StringType(), False),
            StructField("user_agent", StringType(), True),
            StructField("ip_address", StringType(), True),
            StructField("referrer", StringType(), True)
        ])

        self.transaction_schema = StructType([
            StructField("transaction_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("session_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), False),
            StructField("quantity", IntegerType(), False),
            StructField("price", DoubleType(), False),
            StructField("total_amount", DoubleType(), False),
            StructField("payment_method", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("currency", StringType(), True),
            StructField("status", StringType(), False)
        ])

    def read_kafka_stream(self,topic, schema):
        """Read Kafka stream"""
        df = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_bootstrap_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "earliest") \
            .load()

        parsed_df = df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")

        parsed_df = parsed_df.withColumn("timestamp", to_timestamp(col("timestamp")))

        return parsed_df

    def compute_hourly_metrics(self):
        """
        Compute hourly metrics:
        - Total clicks
        - Total transactions
        - Total revenue
        - Unique users
        """
        print("📊 Starting Hourly Metrics Computation...")

        # Read streams
        clickstream_df = self.read_kafka_stream("clickstream", self.clickstream_schema)
        transactions_df = self.read_kafka_stream("transactions", self.transaction_schema)

        # Filter completed transactions
        completed_txns = transactions_df.filter(col("status") == "Completed")

        # Clickstream hourly aggregation
        clickstream_hourly = clickstream_df \
            .withWatermark("timestamp", "10 minutes") \
            .groupBy(window(col("timestamp"), "1 hour", "1 hour")) \
            .agg(count("*").alias("total_clicks"),approx_count_distinct("user_id").alias("unique_users_clicks"))

        # Transactions hourly aggregation
        transactions_hourly = completed_txns \
            .withWatermark("timestamp", "10 minutes") \
            .groupBy(window(col("timestamp"), "1 hour", "1 hour")) \
            .agg(count("*").alias("total_transactions"),
            sum("total_amount").alias("total_revenue"),
            approx_count_distinct("user_id").alias("unique_users_txns"),
            avg("total_amount").alias("avg_transaction_value")
        )

        # Join both streams on window
        combined_metrics = clickstream_hourly.join(
            transactions_hourly,
            clickstream_hourly.window == transactions_hourly.window,
            "full_outer"
        ).select(
            coalesce(clickstream_hourly.window, transactions_hourly.window).alias("window"),
            coalesce(col("total_clicks"), lit(0)).alias("total_clicks"),
            coalesce(col("unique_users_clicks"), lit(0)).alias("unique_users_clicks"),
            coalesce(col("total_transactions"), lit(0)).alias("total_transactions"),
            coalesce(col("total_revenue"), lit(0.0)).alias("total_revenue"),
            coalesce(col("unique_users_txns"), lit(0)).alias("unique_users_txns"),
            coalesce(col("avg_transaction_value"), lit(0.0)).alias("avg_transaction_value")
        ).select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("total_clicks"),
            col("unique_users_clicks"),
            col("total_transactions"),
            col("total_revenue"),
            col("unique_users_txns"),
            col("avg_transaction_value"),
            current_timestamp().alias("computed_at")
        )

        # Write to PostgreSQL
        query = combined_metrics \
            .writeStream \
            .outputMode("append") \
            .foreachBatch(lambda batch_df, batch_id:
                          self.write_metrics_to_postgres(batch_df, batch_id)
                          ) \
            .option("checkpointLocation", "/tmp/checkpoint_analytics/hourly_metrics") \
            .trigger(processingTime="30 seconds") \
            .start()

        return query

    def compute_realtime_dashboard(self):
        """
        Real-time dashboard metrics (last 5 minutes)
        """
        print("📈 Starting Real-time Dashboard...")

        clickstream_df = self.read_kafka_stream("clickstream", self.clickstream_schema)
        transactions_df = self.read_kafka_stream("transactions", self.transaction_schema)

        # Last 5 minutes metrics
        realtime_clicks = clickstream_df \
            .withWatermark("timestamp", "1 minute") \
            .groupBy(
            window(col("timestamp"), "5 minutes", "1 minute"),
            col("event_type")
        ) \
            .agg(
            count("*").alias("event_count")
        )

        # Console output for monitoring
        query = realtime_clicks \
            .writeStream \
            .outputMode("update") \
            .format("console") \
            .option("truncate", False) \
            .option("checkpointLocation", "/tmp/checkpoint_analytics/realtime_dashboard") \
            .trigger(processingTime="10 seconds") \
            .start()

        return query

    def write_metrics_to_postgres(self, batch_df, batch_id):
        """Write metrics to PostgreSQL"""
        if batch_df.count() > 0:
            # Upsert logic (insert or update)
            batch_df.write \
                .jdbc(
                url=self.postgres_url,
                table="hourly_metrics",
                mode="append",
                properties=self.postgres_properties
            )
            print(f"✅ Batch {batch_id}: Wrote {batch_df.count()} hourly metrics")

            # Show sample
            print("Sample metrics:")
            batch_df.select("window_start", "window_end", "total_clicks",
                            "total_transactions", "total_revenue").show(5, truncate=False)

    def run(self):
        """Run analytics pipeline"""
        print("🚀 Starting Streaming Analytics Pipeline...")

        self.define_schemas()

        # Start queries
        metrics_query = self.compute_hourly_metrics()
        dashboard_query = self.compute_realtime_dashboard()

        print("\n✨ Analytics streams are running!")
        print("📊 Spark UI: http://localhost:4040")
        print("💾 Metrics → PostgreSQL: hourly_metrics table")
        print("📈 Dashboard → Console output\n")

        try:
            metrics_query.awaitTermination()
            dashboard_query.awaitTermination()
        except KeyboardInterrupt:
            print("\n🛑 Stopping analytics...")
            metrics_query.stop()
            dashboard_query.stop()
            self.spark.stop()
            print("✅ Stopped successfully!")

if __name__ == "__main__":
    analytics = StreamingAnalytics()
    analytics.run()