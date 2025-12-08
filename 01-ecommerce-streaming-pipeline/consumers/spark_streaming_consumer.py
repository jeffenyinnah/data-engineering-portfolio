from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os


class EcommerceStreamProcessor:
    def __init__(self):
        """Initialize Spark Session with Kafka support"""
        self.spark = SparkSession.builder \
            .appName("EcommerceStreamingPipeline") \
            .master("spark://spark-master:7077") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/checkpoint") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
            .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
            .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
            .config("spark.hadoop.fs.s3a.path.style.access", "true") \
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
            .getOrCreate()

        self.spark.sparkContext.setLogLevel("WARN")

        # Kafka configuration
        self.kafka_bootstrap_servers = "kafka:29092"

        # PostgreSQL configuration
        self.postgres_url = "jdbc:postgresql://postgres:5432/ecommerce"
        self.postgres_properties = {
            "user": "dataeng",
            "password": "dataeng123",
            "driver": "org.postgresql.Driver"
        }

    def define_schemas(self):
        """Define schemas for each event type"""

        # Clickstream schema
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

        # Transaction schema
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

        # Inventory schema
        self.inventory_schema = StructType([
            StructField("update_id", StringType(), False),
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), False),
            StructField("quantity_change", IntegerType(), False),
            StructField("current_stock", IntegerType(), False),
            StructField("warehouse_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("update_type", StringType(), False)
        ])

    def read_kafka_stream(self, topic, schema):
        """Read from Kafka topic and parse JSON"""

        # Read from Kafka
        df = self.spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", self.kafka_bootstrap_servers) \
            .option("subscribe", topic) \
            .option("startingOffsets", "earliest") \
            .load()

        # Parse JSON and apply schema
        parsed_df = df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*")

        # Convert timestamp string to timestamp type
        parsed_df = parsed_df.withColumn(
            "timestamp",
            to_timestamp(col("timestamp"))
        )

        return parsed_df

    def process_clickstream(self):
        """Process clickstream data"""
        print("🔄 Starting Clickstream Processing...")

        clickstream_df = self.read_kafka_stream("clickstream", self.clickstream_schema)

        # Add processing timestamp
        clickstream_df = clickstream_df \
            .withColumn("created_at",current_timestamp()) \
            .withColumn("date", to_date(col("timestamp")))

        # Write to PostgreSQL
        query = clickstream_df \
            .writeStream \
            .outputMode("append") \
            .foreachBatch(lambda batch_df, batch_id:
                          self.write_to_postgres(batch_df, "clickstream", batch_id)
                          ) \
            .option("checkpointLocation", "/tmp/checkpoint/clickstream") \
            .start()

        # Write to Minio Bucket
        s3_query1 = self.write_to_s3(clickstream_df, "clickstream")
        return query, s3_query1

    def process_transactions(self):
        """Process transaction data"""
        print("💳 Starting Transaction Processing...")

        transactions_df = self.read_kafka_stream("transactions", self.transaction_schema)

        # Filter only completed transactions
        completed_transactions = transactions_df.filter(col("status") == "completed")

        # Add processing timestamp
        completed_transactions = completed_transactions.withColumn(
            "created_at",
            current_timestamp()
        ).withColumn("date", to_date(col("timestamp")))

        # Write to PostgreSQL
        query = completed_transactions \
            .writeStream \
            .outputMode("append") \
            .foreachBatch(lambda batch_df, batch_id:
                          self.write_to_postgres(batch_df, "transactions", batch_id)
                          ) \
            .option("checkpointLocation", "/tmp/checkpoint/transactions") \
            .start()

        # Write to minio bucket
        s3_query2 = self.write_to_s3(completed_transactions, "transactions")

        return query, s3_query2

    def process_inventory(self):
        """Process inventory updates"""
        print("📦 Starting Inventory Processing...")

        inventory_df = self.read_kafka_stream("inventory", self.inventory_schema)

        # Add processing timestamp
        inventory_df = inventory_df.withColumn(
            "created_at",
            current_timestamp()
        ).withColumn("date", to_date(col("timestamp")))

        # Write to PostgreSQL
        query = inventory_df \
            .writeStream \
            .outputMode("append") \
            .foreachBatch(lambda batch_df, batch_id:
                          self.write_to_postgres(batch_df, "inventory_updates", batch_id)
                          ) \
            .option("checkpointLocation", "/tmp/checkpoint/inventory") \
            .start()

        # Write to minio bucket
        s3_query3 = self.write_to_s3(inventory_df, "inventory_updates")

        return query, s3_query3

    def write_to_postgres(self, batch_df, table_name, batch_id):
        """Write batch to PostgreSQL"""
        if batch_df.count() > 0:
            # Define columns for each table (excluding S3-specific columns)
            column_mapping = {
                "clickstream": ["event_id", "user_id", "session_id", "event_type",
                                "page_url", "product_id", "timestamp", "user_agent",
                                "ip_address", "referrer", "created_at"],
                "transactions": ["transaction_id", "user_id", "session_id", "product_id",
                                 "product_name", "quantity", "price", "total_amount",
                                 "payment_method", "timestamp", "created_at"],
                "inventory_updates": ["update_id", "product_id", "product_name",
                                      "quantity_change", "current_stock", "warehouse_id",
                                      "timestamp", "created_at"]
            }
            # Select only the columns that should go to PostgreSQL
            if table_name in column_mapping:
                available_columns = [col for col in column_mapping[table_name]
                                     if col in batch_df.columns]
                batch_df = batch_df.select(*available_columns)

            batch_df.write \
                .jdbc(
                url=self.postgres_url,
                table=table_name,
                mode="append",
                properties=self.postgres_properties
            )
            print(f"✅ Batch {batch_id}: Wrote {batch_df.count()} records to {table_name}")

    def write_to_s3(self, batch_df, topic):
        """Archive raw data to S3 in Parquet format"""
        query = batch_df.writeStream \
            .format("parquet") \
            .option("path", f"s3a://data/raw/{topic}/") \
            .option("checkpointLocation", f"/tmp/checkpoint/s3_{topic}") \
            .partitionBy("date") \
            .trigger(processingTime="5 minutes") \
            .outputMode("append") \
            .start()

        print(f"📦 Started S3 archiving for {topic}")
        return query


    def run(self):
        """Run all streaming queries"""
        print("🚀 Starting E-commerce Streaming Pipeline...")

        self.define_schemas()
        # Start all streaming queries
        clickstream_query, s3_query1 = self.process_clickstream()
        transaction_query, s3_query2 = self.process_transactions()
        inventory_query, s3_query3 = self.process_inventory()

        print("\n✨ All streams are running!")
        print("📊 Monitor at: http://localhost:4040 (Spark UI)")
        print("Press Ctrl+C to stop...\n")

        # Store all queries in a list for easier management
        all_queries = [
            clickstream_query,s3_query1,
            transaction_query, s3_query2,
            inventory_query, s3_query3
        ]
        # Wait for termination
        # try:
        #     clickstream_query.awaitTermination()
        #     transaction_query.awaitTermination()
        #     inventory_query.awaitTermination()
        # except KeyboardInterrupt:
        #     print("\n🛑 Stopping streams...")
        #     clickstream_query.stop()
        #     transaction_query.stop()
        #     inventory_query.stop()
        #     self.spark.stop()
        #     print("✅ Stopped successfully!")

        try:
            # Wait for any query to terminate
            self.spark.streams.awaitAnyTermination()
        except KeyboardInterrupt:
            print("\n🛑 Stopping streams...")

            # Stop all queries
            for query in all_queries:
                try:
                    query.stop()
                except Exception as e:
                    print(f"Warning: Error stopping query: {e}")

            self.spark.stop()
            print("✅ Stopped successfully!")


if __name__ == "__main__":
    processor = EcommerceStreamProcessor()
    processor.run()