from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("01_check").getOrCreate()
P = "/home/leon/advdb/parquet"
for n in ["business", "review", "user", "glove", "acs"]:
    print("COUNT", n, spark.read.parquet(f"{P}/{n}").count())
spark.read.parquet(f"{P}/review").printSchema()
spark.read.parquet(f"{P}/acs").show(3)
