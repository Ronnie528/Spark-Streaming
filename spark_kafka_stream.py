## Spark Streaming — Kafka to Spark Pipeline (Introduction Lab)

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

def main():
    """
    Main entry point of the Spark Streaming application.
    """

    # TODO 2: Create a SparkSession
    spark = SparkSession.builder \
        .appName("KafkaToSpark") \
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        ) \
        .getOrCreate()


    # TODO 3: Define Kafka connection parameters
    kafka_params = {
        "kafka.bootstrap.servers": os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        ),
        "subscribe": "transactions"
    }


    # TODO 4: Read data from Kafka as a streaming DataFrame
    df = spark \
        .readStream \
        .format("kafka") \
        .options(**kafka_params) \
        .option("startingOffsets", "earliest") \
        .load()


    # TODO 5: Inspect the schema of the streaming DataFrame
    df.printSchema()



    # TODO 6: Convert the Kafka message value from bytes to string
    df = df.select(df["key"].cast("string"), df["value"].cast("string"))



    # TODO 7: Apply a simple transformation
    transaction_schema = StructType([
        StructField("transaction_id", StringType()),
        StructField("user_id", StringType()),
        StructField("amount", DoubleType()),
        StructField("timestamp", StringType()),
    ])
    df = df \
        .filter(col("value").isNotNull()) \
        .withColumn("transaction", from_json(col("value"), transaction_schema)) \
        .filter(col("transaction.amount") > 200) \
        .select("key", "transaction")


    # TODO 8: Write the streaming output
    # TODO 9: Keep the streaming query running
    query = None
    try:
        query = df.writeStream \
            .outputMode("append") \
            .format("console") \
            .start()
        query.awaitTermination()
    except KeyboardInterrupt:
        pass
    finally:
        # TODO 10: Gracefully stop the Spark session
        if query is not None:
            query.stop()
        spark.stop()



if __name__ == "__main__":
    main()
