# Query 3: ανά έτος εγγραφής χρηστών (yelping_since): (α) πλήθος κριτικών, (β) μέση βαθμολογία,
# (γ) μέση «αυστηρότητα» review.stars - business.stars, (δ) % κριτικών που γράφτηκαν σε έτος που ο
# συντάκτης ήταν elite, (ε) πλήθος χρηστών χωρίς καμία κριτική (anti-join).
# Χρήση: spark-submit ... 13_q3.py <api> <strategy> <rep> [sample]
#   api: df | sql | explain      strategy: default | broadcast | merge | shuffle_hash | replicate_nl | all
#   rep: 1,2,3 (το rep=1 γράφει και αποτελέσματα/τελικό πλάνο)      sample: προαιρετικό κλάσμα δείγματος
# Το hint αφορά το join review ⨝ user. Το AQE ρυθμίζεται από το spark-submit (spark.sql.adaptive.enabled).
import contextlib
import io
import os
import re
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

api, strategy, rep = sys.argv[1], sys.argv[2], sys.argv[3]
sample = float(sys.argv[4]) if len(sys.argv) > 4 else None
spark = SparkSession.builder.appName(f"q3_{api}_{strategy}_{rep}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)

HINTS = {"default": None, "broadcast": "BROADCAST", "merge": "MERGE",
         "shuffle_hash": "SHUFFLE_HASH", "replicate_nl": "SHUFFLE_REPLICATE_NL"}


def explain_str(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def read(name):
    d = spark.read.parquet(f"{BASE}/parquet/{name}")
    return d.sample(sample, 42) if sample else d


# ---------------------------------------------------------------- DataFrame API
def build_df(strat):
    review = read("review").select("user_id", "business_id", F.col("stars").alias("rs"),
                                   F.col("year").alias("ry"))
    business = spark.read.parquet(f"{BASE}/parquet/business").select("business_id", F.col("stars").alias("bs"))
    # elite: λίστα ετών. Κρατώνται μόνο τα 4ψήφια tokens· το "20,20" (δύο tokens "20") αντιστοιχεί στο 2020.
    toks = F.transform(F.split("elite", ","), lambda t: F.trim(t))
    valid = F.transform(F.filter(toks, lambda t: t.rlike("^[0-9]{4}$")), lambda t: t.cast("int"))
    fix = F.when(F.array_contains(toks, F.lit("20")), F.array(F.lit(2020))).otherwise(F.array().cast("array<int>"))
    user = read("user").select("user_id",
                               F.year(F.col("yelping_since").try_cast("timestamp")).alias("signup_year"),
                               F.array_union(valid, fix).alias("elite_years"))
    u = user if HINTS[strat] is None else user.hint(HINTS[strat])
    ru = review.join(u, "user_id").join(business, "business_id")
    main = ru.groupBy("signup_year").agg(
        F.count("*").alias("n_reviews"),
        F.avg("rs").alias("avg_stars"),
        F.avg(F.col("rs") - F.col("bs")).alias("avg_strictness"),
        (100.0 * F.avg(F.when(F.coalesce(F.array_contains("elite_years", F.col("ry")), F.lit(False)), 1.0)
                       .otherwise(0.0))).alias("pct_elite"))
    nore = (user.join(review.select("user_id"), "user_id", "left_anti")
            .groupBy("signup_year").agg(F.count("*").alias("users_without_reviews")))
    return (main.join(nore, "signup_year", "full_outer")
            .select("signup_year",
                    F.coalesce("n_reviews", F.lit(0)).alias("n_reviews"),
                    F.round("avg_stars", 4).alias("avg_stars"),
                    F.round("avg_strictness", 4).alias("avg_strictness"),
                    F.round("pct_elite", 2).alias("pct_elite"),
                    F.coalesce("users_without_reviews", F.lit(0)).alias("users_without_reviews"))
            .orderBy("signup_year"))


# ---------------------------------------------------------------- SQL API
SQL_Q3 = """
SELECT coalesce(m.signup_year, e.signup_year) AS signup_year,
       coalesce(m.n_reviews, 0) AS n_reviews,
       round(m.avg_stars, 4) AS avg_stars,
       round(m.avg_strictness, 4) AS avg_strictness,
       round(m.pct_elite, 2) AS pct_elite,
       coalesce(e.users_without_reviews, 0) AS users_without_reviews
FROM (
  SELECT {hint} u.signup_year AS signup_year, count(*) AS n_reviews, avg(r.rs) AS avg_stars,
         avg(r.rs - b.bs) AS avg_strictness,
         100.0D * avg(CASE WHEN coalesce(array_contains(u.elite_years, r.ry), false) THEN 1.0D ELSE 0.0D END) AS pct_elite
  FROM rv r JOIN uv u ON r.user_id = u.user_id JOIN bv b ON r.business_id = b.business_id
  GROUP BY u.signup_year
) m
FULL OUTER JOIN (
  SELECT u.signup_year AS signup_year, count(*) AS users_without_reviews
  FROM uv u
  WHERE NOT EXISTS (SELECT 1 FROM rv r WHERE r.user_id = u.user_id)
  GROUP BY u.signup_year
) e ON m.signup_year = e.signup_year
ORDER BY signup_year
"""

VIEWS = [
    "CREATE OR REPLACE TEMP VIEW rv AS "
    "SELECT user_id, business_id, stars AS rs, year AS ry FROM review_raw",
    "CREATE OR REPLACE TEMP VIEW bv AS SELECT business_id, stars AS bs FROM business_raw",
    "CREATE OR REPLACE TEMP VIEW uv AS "
    "SELECT user_id, year(try_cast(yelping_since AS TIMESTAMP)) AS signup_year, "
    "array_union("
    "  transform(filter(transform(split(elite, ','), t -> trim(t)), t -> t RLIKE '^[0-9]{4}$'), t -> CAST(t AS INT)), "
    "  CASE WHEN array_contains(transform(split(elite, ','), t -> trim(t)), '20') "
    "       THEN array(2020) ELSE CAST(array() AS ARRAY<INT>) END) AS elite_years "
    "FROM user_raw",
]


def build_sql(strat):
    read("review").createOrReplaceTempView("review_raw")
    read("user").createOrReplaceTempView("user_raw")
    spark.read.parquet(f"{BASE}/parquet/business").createOrReplaceTempView("business_raw")
    for v in VIEWS:
        spark.sql(v)
    h = HINTS[strat]
    return spark.sql(SQL_Q3.format(hint="" if h is None else f"/*+ {h}(u) */"))


build = build_df if api == "df" else build_sql
label = strategy + (f"_s{sample}" if sample else "")

if api == "explain":
    out = []
    strats = list(HINTS) if strategy == "all" else [strategy]
    summary = []
    for s in strats:
        for name, fn in (("DataFrame", build_df), ("SQL", build_sql)):
            txt = explain_str(fn(s))
            out.append(f"===== {name} API, strategy={s} =====\n{txt}")
            joins = [m.group(1).strip() for ln in txt.splitlines()
                     if (m := re.match(r"^[\s:+\-|]*((?:\w*Join\w*|CartesianProduct)[^()]*?)\s*\(\d+\)\s*$", ln))]
            summary.append(f"{name:9s} {s:13s} " + " | ".join(dict.fromkeys(joins)))
    with open(f"{RES}/q3_explain.txt", "w") as f:
        f.write("===== SUMMARY =====\n" + "\n".join(summary) + "\n\n" + "\n".join(out))
    print("\n".join(summary))
    spark.stop()
    sys.exit(0)

df = build(strategy)
aqe = spark.conf.get("spark.sql.adaptive.enabled")
aqe_tag = "on" if aqe == "true" else "off"
before = explain_str(df) if rep == "1" else ""
status, rows, err = "OK", [], ""
t0 = time.perf_counter()
try:
    rows = df.collect()
except Exception as e:  # π.χ. OutOfMemoryError σε BROADCAST
    status, err = "FAILED", str(e)
secs = time.perf_counter() - t0
print(f"TIMING api={api} strategy={label} aqe={aqe_tag} rep={rep} seconds={secs:.2f} rows={len(rows)} status={status}")

with open(f"{RES}/q3_timing.csv", "a") as f:
    f.write(f"{api},{label},{aqe_tag},{rep},{secs:.2f},{len(rows)},{status}\n")
if status == "FAILED":
    with open(f"{RES}/q3_error_{api}_{label}_aqe{aqe_tag}_{rep}.txt", "w") as f:
        f.write(err[:6000])
elif rep == "1":
    base = f"{api}_{label}_aqe{aqe_tag}"
    with open(f"{RES}/q3_result_{base}.txt", "w") as f:
        f.write("\n".join(str(tuple(r)) for r in rows) + "\n")
    try:
        after = explain_str(df)
    except Exception as e:
        after = f"(explain after execution failed: {e})"
    with open(f"{RES}/q3_explain_run_{base}.txt", "w") as f:
        f.write("===== BEFORE execution =====\n" + before + "\n===== AFTER execution =====\n" + after)
spark.stop()
