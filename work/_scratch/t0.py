from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = (SparkSession.builder
         .appName("socle")
         .master("spark://spark-master:7077")
         .config("spark.cores.max", "2")
         .config("spark.executor.memory", "2g")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print("spark", spark.version, "master", spark.sparkContext.master)

df = spark.range(5).withColumn("x", F.col("id") * 2)
print("count", df.count())

df.write.mode("overwrite").json("hdfs://namenode:9000/tmp/test_socle")
print("hdfs write ok")
print(spark.read.json("hdfs://namenode:9000/tmp/test_socle").count(), "lignes relues")

k = (spark.read.format("kafka")
     .option("kafka.bootstrap.servers", "kafka:9092")
     .option("subscribe", "weather_stream")
     .option("startingOffsets", "earliest")
     .load())
k.selectExpr("CAST(value AS STRING)").show(truncate=False)
print("kafka batch ok")
spark.stop()
