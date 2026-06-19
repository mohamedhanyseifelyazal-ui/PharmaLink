from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

spark = SparkSession.builder.appName("KafkaSparkStreaming").getOrCreate()


schema = StructType([
    StructField("value", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("timestamp", IntegerType(), True)
])

df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "localhost:9092").option("subscribe", "transaction").load()


json_df = df.selectExpr("CAST(value AS STRING) as json_str").select(from_json(col("json_str"), schema).alias("data")).select("data.*")

query = json_df.writeStream.format("parquet").option("path","hdfs://data/raw/transaction_parquet").option("checkpointLocation","hdfs://data/checkpoint/steaming_to_parquet").start()



query.awaitTermination()