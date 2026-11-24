from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *

RAW = "/home/leon/advdb/raw"
OUT = "/home/leon/advdb/parquet"
spark = SparkSession.builder.appName("00_convert").getOrCreate()

business_schema = StructType([
    StructField("business_id", StringType()), StructField("name", StringType()),
    StructField("address", StringType()), StructField("city", StringType()),
    StructField("state", StringType()), StructField("postal_code", StringType()),
    StructField("latitude", DoubleType()), StructField("longitude", DoubleType()),
    StructField("stars", DoubleType()), StructField("review_count", LongType()),
    StructField("is_open", LongType()), StructField("attributes", StringType()),
    StructField("categories", StringType()), StructField("hours", StringType()),
])
review_schema = StructType([
    StructField("review_id", StringType()), StructField("user_id", StringType()),
    StructField("business_id", StringType()), StructField("stars", DoubleType()),
    StructField("useful", LongType()), StructField("funny", LongType()),
    StructField("cool", LongType()), StructField("text", StringType()),
    StructField("date", StringType()),
])
user_schema = StructType([
    StructField("user_id", StringType()), StructField("review_count", LongType()),
    StructField("yelping_since", StringType()), StructField("elite", StringType()),
    StructField("friends", StringType()), StructField("fans", LongType()),
    StructField("average_stars", DoubleType()),
])

# Yelp
spark.read.schema(business_schema).json(f"{RAW}/yelp_academic_dataset_business.json") \
    .write.mode("overwrite").parquet(f"{OUT}/business")
(spark.read.schema(review_schema).json(f"{RAW}/yelp_academic_dataset_review.json")
    .withColumn("year", F.year(F.to_timestamp("date")))
    .repartition("year")
    .write.mode("overwrite").partitionBy("year").parquet(f"{OUT}/review"))
spark.read.schema(user_schema).json(f"{RAW}/yelp_academic_dataset_user.json") \
    .write.mode("overwrite").parquet(f"{OUT}/user")

# GloVe
parts = F.split("value", " ")
(spark.read.text(f"{RAW}/glove.6B.100d.txt")
    .select(parts[0].alias("word"),
            F.transform(F.slice(parts, 2, 100), lambda x: x.cast("float")).alias("vec"))
    .filter(F.size("vec") == 100)
    .write.mode("overwrite").parquet(f"{OUT}/glove"))

# ACS (zcta ως STRING)
(spark.read.option("header", True).option("delimiter", ";")
    .schema("zcta STRING, median_household_income LONG, population LONG")
    .csv(f"{RAW}/acs_zcta.csv")
    .write.mode("overwrite").parquet(f"{OUT}/acs"))
spark.stop()
