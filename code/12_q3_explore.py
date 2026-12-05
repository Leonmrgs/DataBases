# Query 3 - διερεύνηση δεδομένων: τύποι στηλών, ανωμαλίες στο elite, ορφανές εγγραφές.
# Χρήση: spark-submit ... 12_q3_explore.py
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("q3_explore").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)

lines = []


def out(*a):
    s = " ".join(str(x) for x in a)
    print(s)
    lines.append(s)


user = spark.read.parquet(f"{BASE}/parquet/user")
review = spark.read.parquet(f"{BASE}/parquet/review")
business = spark.read.parquet(f"{BASE}/parquet/business")

out("user schema:", user.schema.simpleString())
out("review schema:", review.schema.simpleString())
out("business schema:", business.schema.simpleString())

n_user = user.count()
out("users:", n_user, "distinct user_id:", user.select("user_id").distinct().count())

out("yelping_since sample:", [str(r[0]) for r in user.select("yelping_since").limit(3).collect()])
out("yelping_since null:", user.filter(F.col("yelping_since").isNull()).count())
ts = user.select(F.expr("try_cast(yelping_since AS TIMESTAMP)").alias("ts"))
out("yelping_since not castable to timestamp:", ts.filter("ts IS NULL").count())
yrs = (user.select(F.expr("year(try_cast(yelping_since AS TIMESTAMP))").alias("y"))
       .groupBy("y").count().orderBy("y").collect())
out("users per signup year:", [(r["y"], r["count"]) for r in yrs])

elite = user.select("user_id", "elite")
out("elite null:", elite.filter(F.col("elite").isNull()).count(),
    "| elite empty string:", elite.filter(F.col("elite") == "").count())
tok = (elite.filter(F.col("elite").isNotNull())
       .select("user_id", F.explode(F.split("elite", ",")).alias("t"))
       .withColumn("t", F.trim("t")))
lens = tok.groupBy(F.length("t").alias("len")).count().orderBy("len").collect()
out("elite token length distribution:", [(r["len"], r["count"]) for r in lens])
odd = (tok.filter(~F.col("t").rlike("^[0-9]{4}$")).groupBy("t").count()
       .orderBy(F.desc("count")).limit(20).collect())
out("elite tokens that are not 4 digits (token, count):", [(r["t"], r["count"]) for r in odd])
short_pat = "(^|,)[0-9]{1,3}(,|$)"
out("users with a short (1-3 digit) elite token:", elite.filter(F.col("elite").rlike(short_pat)).count())
out("raw elite examples with short token:",
    [r["elite"] for r in elite.filter(F.col("elite").rlike(short_pat)).limit(10).collect()])
ey = (tok.filter(F.col("t").rlike("^[0-9]{4}$")).groupBy("t").count().orderBy("t").collect())
out("valid elite years (year, count):", [(r["t"], r["count"]) for r in ey])

out("reviews total:", review.count())
out("reviews whose user_id is not in user:",
    review.join(user.select("user_id"), "user_id", "left_anti").count())
out("reviews whose business_id is not in business:",
    review.join(business.select("business_id"), "business_id", "left_anti").count())
out("users with no review in review.json:",
    user.join(review.select("user_id"), "user_id", "left_anti").count())

with open(f"{RES}/q3_explore.txt", "w") as f:
    f.write("\n".join(lines) + "\n")
spark.stop()
