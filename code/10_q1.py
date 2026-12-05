# Query 1: κριτικές 2015-2021 με >= 1 ψήφο useful, κατηγορίες μήκους κειμένου.
# Χρήση: spark-submit ... 10_q1.py <variant> <api> <rep> [hold_seconds]
#   variant: nocache | cache | fullcache | explain
#   api    : df | sql
#   rep    : αριθμός επανάληψης (1,2,3)
#   hold   : προαιρετικά, δευτερόλεπτα αναμονής στο τέλος (για screenshot του Storage tab)
import os
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

variant, api, rep = sys.argv[1], sys.argv[2], sys.argv[3]
hold = int(sys.argv[4]) if len(sys.argv) > 4 else 0

spark = (SparkSession.builder
         .appName(f"q1_{api}_{variant}_{rep}")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

BASE = os.path.expanduser("~/advdb")
REVIEW = f"{BASE}/parquet/review"
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)


# ---------------------------------------------------------------- DataFrame API
def build_df(review, cache_filtered):
    """Επιστρέφει (filtered, a, b). Το filtered κρατά μόνο τις στήλες που χρειάζονται."""
    filtered = (review
                .filter(F.col("year").between(2015, 2021) & (F.col("useful") >= 1))
                .select("year", "stars", "useful", F.length("text").alias("len")))
    if cache_filtered:
        filtered = filtered.cache()
    cat_id = (F.when(F.col("len") < 250, 1)
               .when(F.col("len") < 750, 2)
               .when(F.col("len") < 2000, 3)
               .otherwise(4))
    cat = (F.when(F.col("cat_id") == 1, "Σύντομη")
            .when(F.col("cat_id") == 2, "Μεσαία")
            .when(F.col("cat_id") == 3, "Εκτενής")
            .otherwise("Πολύ εκτενής"))
    cats = filtered.withColumn("cat_id", cat_id).withColumn("cat", cat)
    a = (cats.groupBy("cat_id", "cat")
         .agg(F.count("*").alias("n"),
              F.round(F.avg("stars"), 4).alias("avg_stars"),
              F.round(F.avg("useful"), 4).alias("avg_useful"))
         .orderBy(F.desc("avg_useful")))
    per = cats.groupBy("year", "cat_id", "cat").agg(F.count("*").alias("n"))
    w = Window.partitionBy("year")
    b = (per.withColumn("pct", F.round(100.0 * F.col("n") / F.sum("n").over(w), 2))
         .select("year", "cat", "n", "pct", "cat_id")
         .orderBy("year", "cat_id"))
    return filtered, a, b


# ---------------------------------------------------------------------- SQL API
CAT_SQL = """CASE WHEN len < 250 THEN 1 WHEN len < 750 THEN 2
                  WHEN len < 2000 THEN 3 ELSE 4 END"""
CAT_NAME_SQL = """CASE cat_id WHEN 1 THEN 'Σύντομη' WHEN 2 THEN 'Μεσαία'
                  WHEN 3 THEN 'Εκτενής' ELSE 'Πολύ εκτενής' END"""

SQL_FILTERED = """SELECT year, stars, useful, length(text) AS len
                  FROM {src}
                  WHERE year BETWEEN 2015 AND 2021 AND useful >= 1"""

SQL_A = f"""
SELECT cat, n, avg_stars, avg_useful FROM (
  SELECT cat_id, {CAT_NAME_SQL} AS cat, COUNT(*) AS n,
         ROUND(AVG(stars), 4) AS avg_stars, ROUND(AVG(useful), 4) AS avg_useful
  FROM (SELECT *, {CAT_SQL} AS cat_id FROM filtered_q1) GROUP BY cat_id
) ORDER BY avg_useful DESC
"""

SQL_B = f"""
SELECT year, cat, n, ROUND(100.0 * n / SUM(n) OVER (PARTITION BY year), 2) AS pct, cat_id
FROM (
  SELECT year, cat_id, {CAT_NAME_SQL} AS cat, COUNT(*) AS n
  FROM (SELECT *, {CAT_SQL} AS cat_id FROM filtered_q1) GROUP BY year, cat_id
) ORDER BY year, cat_id
"""


def prepare_sql(cache_filtered, cache_all):
    """Δημιουργεί τα views. Το CACHE TABLE είναι eager. Επιστρέφει το χρόνο προετοιμασίας."""
    spark.read.parquet(REVIEW).createOrReplaceTempView("review_q1")
    src = "review_q1"
    t0 = time.perf_counter()
    if cache_all:
        spark.sql("CACHE TABLE review_all_q1 AS SELECT * FROM review_q1")
        src = "review_all_q1"
    if cache_filtered:
        spark.sql("CACHE TABLE filtered_q1 AS " + SQL_FILTERED.format(src=src))
    else:
        spark.sql("CREATE OR REPLACE TEMP VIEW filtered_q1 AS " + SQL_FILTERED.format(src=src))
    return time.perf_counter() - t0


def storage_report():
    try:
        infos = spark.sparkContext._jsc.sc().getRDDStorageInfo()
        for i in infos:
            print(f"STORAGE name={i.name()} level={i.storageLevel().description()} "
                  f"cached_parts={i.numCachedPartitions()}/{i.numPartitions()} "
                  f"mem_MiB={i.memSize() / 2**20:.1f} disk_MiB={i.diskSize() / 2**20:.1f}")
    except Exception as e:  # μόνο ενημερωτικό
        print("STORAGE report failed:", e)


# ------------------------------------------------------------------------- main
def run_df():
    full = variant == "fullcache"
    review = spark.read.parquet(REVIEW)
    if full:
        review = review.cache()
    filtered, a, b = build_df(review, cache_filtered=(variant == "cache"))

    t_prep = 0.0
    if variant == "cache":
        t0 = time.perf_counter()
        filtered.write.format("noop").mode("overwrite").save()  # υλοποιεί την cache
        t_prep = time.perf_counter() - t0
    elif full:
        t0 = time.perf_counter()
        review.write.format("noop").mode("overwrite").save()
        t_prep = time.perf_counter() - t0
    t0 = time.perf_counter(); ra = a.collect(); t_a = time.perf_counter() - t0
    t0 = time.perf_counter(); rb = b.collect(); t_b = time.perf_counter() - t0
    return t_prep, t_a, t_b, ra, rb


def run_sql():
    t_prep = prepare_sql(cache_filtered=(variant == "cache"), cache_all=(variant == "fullcache"))
    t0 = time.perf_counter(); ra = spark.sql(SQL_A).collect(); t_a = time.perf_counter() - t0
    t0 = time.perf_counter(); rb = spark.sql(SQL_B).collect(); t_b = time.perf_counter() - t0
    return t_prep, t_a, t_b, ra, rb


if variant == "explain":
    # explain και στις δύο APIs, χωρίς και με cache (η cache δεν εκτελείται εδώ)
    import contextlib
    import io

    def explain_str(df):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            df.explain(mode="formatted")
        return buf.getvalue()

    out = []
    for cached in (False, True):
        _, a, b = build_df(spark.read.parquet(REVIEW), cache_filtered=cached)
        out.append(f"===== DataFrame API, cache={cached}: (a) =====")
        out.append(explain_str(a))
        out.append(f"===== DataFrame API, cache={cached}: (b) =====")
        out.append(explain_str(b))
    spark.read.parquet(REVIEW).createOrReplaceTempView("review_q1")
    spark.sql("CREATE OR REPLACE TEMP VIEW filtered_q1 AS " + SQL_FILTERED.format(src="review_q1"))
    for name, q in (("(a)", SQL_A), ("(b)", SQL_B)):
        out.append(f"===== SQL API, no cache: {name} =====")
        out.append(explain_str(spark.sql(q)))
    with open(f"{RES}/q1_explain.txt", "w") as f:
        f.write("\n".join(out))
    print("\n".join(out))
    spark.stop()
    sys.exit(0)

t_prep, t_a, t_b, ra, rb = run_df() if api == "df" else run_sql()
total = t_prep + t_a + t_b

print("RESULT (a):")
for r in ra:
    print("  ", tuple(r))
print("RESULT (b):")
for r in rb:
    print("  ", tuple(r))
print(f"TIMING variant={variant} api={api} rep={rep} prep={t_prep:.2f} a={t_a:.2f} "
      f"b={t_b:.2f} total={total:.2f}")

if rep.isdigit():  # οι εκτελέσεις με rep=hold (screenshot Storage) δεν μπαίνουν στις μετρήσεις
    with open(f"{RES}/q1_timing.csv", "a") as f:
        f.write(f"{variant},{api},{rep},{t_prep:.2f},{t_a:.2f},{t_b:.2f},{total:.2f}\n")
if rep == "1":
    with open(f"{RES}/q1_result_{api}_{variant}.txt", "w") as f:
        f.write("(a)\n" + "\n".join(str(tuple(r)) for r in ra))
        f.write("\n(b)\n" + "\n".join(str(tuple(r)) for r in rb) + "\n")

if variant in ("cache", "fullcache"):
    storage_report()
if hold > 0:
    print(f"HOLD {hold}s: δες το Storage tab στο http://<driver-ip>:4040")
    time.sleep(hold)
spark.stop()
