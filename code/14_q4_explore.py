# Query 4 - διερεύνηση δεδομένων: ανοιχτά εστιατόρια PA, συντεταγμένες, ταχυδρομικοί κώδικες, διπλότυπες θέσεις.
# Χρήση: spark-submit ... 14_q4_explore.py
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("q4_explore").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)

lines = []


def out(*a):
    s = " ".join(str(x) for x in a)
    print(s)
    lines.append(s)


business = spark.read.parquet(f"{BASE}/parquet/business")
out("business schema:", business.schema.simpleString())
out("business total:", business.count())

pa = business.filter(F.col("state") == "PA")
out("PA businesses:", pa.count())
out("is_open values in PA (value, count):",
    [(r["is_open"], r["count"]) for r in pa.groupBy("is_open").count().orderBy("is_open").collect()])
op = pa.filter(F.col("is_open").try_cast("int") == 1)
out("PA open:", op.count())

sub = op.filter(F.col("categories").contains("Restaurants"))
toks = F.transform(F.split("categories", ","), lambda t: F.trim(t))
exact = op.filter(F.array_contains(toks, "Restaurants"))
out("PA open, categories contains 'Restaurants' (substring):", sub.count())
out("PA open, categories has the exact token 'Restaurants':", exact.count())
extra = (sub.join(exact.select("business_id"), "business_id", "left_anti")
         .select("categories").limit(5).collect())
out("substring but not exact token (examples):", [r["categories"] for r in extra])

r = sub
n = r.count()
out("SELECTED SET n =", n)
out("null counts (business_id, latitude, longitude, postal_code, stars):",
    r.select(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in
               ["business_id", "latitude", "longitude", "postal_code", "stars"]]).collect()[0].asDict())
out("distinct business_id:", r.select("business_id").distinct().count())

pl = r.groupBy(F.length("postal_code").alias("len")).count().orderBy("len").collect()
out("postal_code length distribution:", [(x["len"], x["count"]) for x in pl])
odd = (r.filter(~F.col("postal_code").rlike("^[0-9]{5}$")).select("postal_code").limit(10).collect())
out("postal_code not 5 digits (examples):", [x["postal_code"] for x in odd])
out("distinct postal codes:", r.select("postal_code").distinct().count())
top = r.groupBy("postal_code").count().orderBy(F.desc("count")).limit(10).collect()
out("top 10 postal codes (code, count):", [(x["postal_code"], x["count"]) for x in top])

mm = r.agg(F.min("latitude"), F.max("latitude"), F.min("longitude"), F.max("longitude")).collect()[0]
out("lat min/max, lon min/max:", tuple(mm))
box = r.filter((F.col("latitude") < 39.5) | (F.col("latitude") > 42.5) |
               (F.col("longitude") < -80.6) | (F.col("longitude") > -74.6))
out("restaurants outside a PA bounding box:", box.count())

dup = r.groupBy("latitude", "longitude").count().filter("count > 1")
out("coordinate pairs shared by more than one restaurant:", dup.count(),
    "| restaurants involved:", dup.agg(F.sum("count")).collect()[0][0])

out("ESTIMATES: n*n =", n * n, "| n*(n-1) =", n * (n - 1), "| neighbours kept = 5*n =", 5 * n)

with open(f"{RES}/q4_explore.txt", "w") as f:
    f.write("\n".join(lines) + "\n")
