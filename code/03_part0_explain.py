from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *
P = "/home/leon/advdb"
review_schema = StructType([
    StructField("review_id", StringType()), StructField("user_id", StringType()),
    StructField("business_id", StringType()), StructField("stars", DoubleType()),
    StructField("useful", LongType()), StructField("funny", LongType()),
    StructField("cool", LongType()), StructField("text", StringType()),
    StructField("date", StringType()),
])
spark = SparkSession.builder.appName("part0_explain").getOrCreate()

def build(df, ycol, filtered):
    d = df.withColumn("y", ycol)
    if filtered:
        d = d.filter(F.col("y") >= 2017)
    return d.groupBy("y").agg(F.avg("stars").alias("avg_stars"))

jy = F.year(F.to_timestamp("date"))
variants = {
    "json_infer":  (spark.read.json(f"{P}/raw/yelp_academic_dataset_review.json"), jy),
    "json_schema": (spark.read.schema(review_schema).json(f"{P}/raw/yelp_academic_dataset_review.json"), jy),
    "parquet":     (spark.read.parquet(f"{P}/parquet/review"), F.col("year")),
}
for name, (df, ycol) in variants.items():
    for filtered in (False, True):
        print(f"\n===== {name} | filter year>=2017: {filtered} =====")
        build(df, ycol, filtered).explain(mode="formatted")
spark.stop()
