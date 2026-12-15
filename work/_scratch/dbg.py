from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
spark = (SparkSession.builder.appName("dbg").master("spark://spark-master:7077")
         .config("spark.cores.max","2").config("spark.sql.session.timeZone","UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
b = (spark.read.format("kafka").option("kafka.bootstrap.servers","kafka:9092")
     .option("subscribe","weather_stream").option("startingOffsets","earliest").load())
v = b.selectExpr("CAST(value AS STRING) v")
v.show(5, truncate=False)
S = StructType([StructField("temperature", DoubleType()), StructField("event_time", StringType()),
                StructField("windspeed", DoubleType()), StructField("windspeed_unit", StringType())])
v.select(F.from_json("v", S).alias("m")).select("m.*").show(5, truncate=False)
spark.stop()
