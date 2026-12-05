# Query 2: για κάθε πολιτεία με >= 1000 επιχειρήσεις, οι 3 κατηγορίες με την υψηλότερη μέση βαθμολογία
# (>= 500 κριτικές στην πολιτεία). Εμφανίζονται: πλήθος κριτικών, μέση βαθμολογία, % 5 αστέρων.
# Χρήση: spark-submit ... 11_q2.py <api> <rep>
#   api: df | sql | explain      rep: 1,2,3 (το rep=1 γράφει και τα αποτελέσματα/explain σε αρχεία)
import contextlib
import io
import os
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

api, rep = sys.argv[1], sys.argv[2]
spark = SparkSession.builder.appName(f"q2_{api}_{rep}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)


def explain_str(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def build_df():
    business = spark.read.parquet(f"{BASE}/parquet/business").select("business_id", "state", "categories")
    review = spark.read.parquet(f"{BASE}/parquet/review").select("business_id", "stars")
    big_states = business.groupBy("state").count().filter(F.col("count") >= 1000).select("state")
    biz = business.join(big_states, "state", "left_semi")
    rc = (review.join(biz, "business_id")
          .withColumn("category", F.explode(F.split("categories", ",")))
          .withColumn("category", F.trim("category"))
          .select("state", "category", "stars"))
    agg = (rc.groupBy("state", "category")
           .agg(F.count("*").alias("n"),
                F.avg("stars").alias("avg_stars"),
                (100.0 * F.avg(F.when(F.col("stars") == 5, 1.0).otherwise(0.0))).alias("pct5"))
           .filter(F.col("n") >= 500))
    w = Window.partitionBy("state").orderBy(F.col("avg_stars").desc(), F.col("n").desc(), F.col("category"))
    return (agg.withColumn("rn", F.row_number().over(w))
            .filter(F.col("rn") <= 3)
            .select("state", "category", "n",
                    F.round("avg_stars", 2).alias("avg_stars"),
                    F.round("pct5", 1).alias("pct5"), "rn")
            .orderBy("state", "rn"))


SQL_Q2 = """
WITH big AS (
  SELECT state FROM business GROUP BY state HAVING COUNT(*) >= 1000
), biz AS (
  SELECT business_id, state, categories FROM business WHERE state IN (SELECT state FROM big)
), rc AS (
  SELECT b.state, trim(c) AS category, r.stars
  FROM review r JOIN biz b ON r.business_id = b.business_id
  LATERAL VIEW explode(split(b.categories, ',')) t AS c
), agg AS (
  SELECT state, category, COUNT(*) AS n, AVG(stars) AS avg_stars,
         100.0D * AVG(CASE WHEN stars = 5 THEN 1.0D ELSE 0.0D END) AS pct5
  FROM rc GROUP BY state, category HAVING COUNT(*) >= 500
)
SELECT state, category, n, ROUND(avg_stars, 2) AS avg_stars, ROUND(pct5, 1) AS pct5, rn
FROM (
  SELECT *, row_number() OVER (PARTITION BY state ORDER BY avg_stars DESC, n DESC, category) AS rn
  FROM agg
)
WHERE rn <= 3
ORDER BY state, rn
"""


def build_sql():
    spark.read.parquet(f"{BASE}/parquet/business").createOrReplaceTempView("business")
    spark.read.parquet(f"{BASE}/parquet/review").createOrReplaceTempView("review")
    return spark.sql(SQL_Q2)


if api == "explain":
    out = []
    for name, df in (("DataFrame", build_df()), ("SQL", build_sql())):
        out.append(f"===== {name} API =====")
        out.append(explain_str(df))
    with open(f"{RES}/q2_explain.txt", "w") as f:
        f.write("\n".join(out))
    print("\n".join(out))
    spark.stop()
    sys.exit(0)

df = build_df() if api == "df" else build_sql()
before = explain_str(df) if rep == "1" else ""
t0 = time.perf_counter()
rows = df.collect()
secs = time.perf_counter() - t0
print(f"TIMING api={api} rep={rep} seconds={secs:.2f} rows={len(rows)}")

with open(f"{RES}/q2_timing.csv", "a") as f:
    f.write(f"{api},{rep},{secs:.2f},{len(rows)}\n")
if rep == "1":
    with open(f"{RES}/q2_result_{api}.txt", "w") as f:
        f.write("\n".join(str(tuple(r)) for r in rows) + "\n")
    with open(f"{RES}/q2_explain_run_{api}.txt", "w") as f:
        f.write("===== BEFORE execution =====\n" + before +
                "\n===== AFTER execution (final AQE plan) =====\n" + explain_str(df))
spark.stop()
