import sys, time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *

variant, rep = sys.argv[1], sys.argv[2]
P = "/home/leon/advdb"
REVIEW_JSON = f"{P}/raw/yelp_academic_dataset_review.json"
REVIEW_PQ = f"{P}/parquet/review"
review_schema = StructType([
    StructField("review_id", StringType()), StructField("user_id", StringType()),
    StructField("business_id", StringType()), StructField("stars", DoubleType()),
    StructField("useful", LongType()), StructField("funny", LongType()),
    StructField("cool", LongType()), StructField("text", StringType()),
    StructField("date", StringType()),
])
spark = SparkSession.builder.appName(f"part0_{variant}_{rep}").getOrCreate()

t0 = time.time()
if variant == "json_infer":
    df = spark.read.json(REVIEW_JSON)
    q = df.groupBy(F.year(F.to_timestamp("date")).alias("year")).agg(F.avg("stars").alias("avg_stars"))
elif variant == "json_schema":
    df = spark.read.schema(review_schema).json(REVIEW_JSON)
    q = df.groupBy(F.year(F.to_timestamp("date")).alias("year")).agg(F.avg("stars").alias("avg_stars"))
else:
    df = spark.read.parquet(REVIEW_PQ)
    q = df.groupBy("year").agg(F.avg("stars").alias("avg_stars"))
rows = q.orderBy("year").collect()
dt = time.time() - t0
print(f"RESULT {variant} rep={rep} seconds={dt:.2f} rows={len(rows)}")
with open(f"{P}/results/part0_timing.csv", "a") as f:
    f.write(f"{variant},{rep},{dt:.2f}\n")
spark.stop()
