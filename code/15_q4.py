# Query 4: για κάθε ανοιχτό εστιατόριο της PA, τα 5 πλησιέστερα άλλα (haversine) και στατιστικά ανά ταχυδρομικό κώδικα.
# Χρήση: spark-submit ... 15_q4.py <variant> <rep> [parts] [tag]
#   variant: cross     = (α) χωρίς NEAREST BY: join χωρίς κλειδί + row_number() <= 5
#            nn        = (β) EXACT NEAREST 6 BY DISTANCE struct(απόσταση, self_flag, business_id)  (το 1ο είναι το ίδιο το εστιατόριο)
#            nn_plain  = (β) όπως nn αλλά το κριτήριο είναι μόνο η απόσταση (ισοβαθμίες αυθαίρετες)
#            explain   = γράφει τα πλάνα και των τριών, χωρίς εκτέλεση
#   rep: 0 = warm-up (δεν μετράει), 1,2,3 = μετρήσεις (το rep=1 γράφει αποτελέσματα και τελικό πλάνο)
#   parts: προαιρετικό REPARTITION του αριστερού σκέλους (0 = όχι)      tag: ετικέτα ρύθμισης για το CSV
import contextlib
import io
import os
import re
import sys
import time

from pyspark.sql import SparkSession

variant, rep = sys.argv[1], sys.argv[2]
parts = int(sys.argv[3]) if len(sys.argv) > 3 else 0
tag = sys.argv[4] if len(sys.argv) > 4 else "base"

spark = (SparkSession.builder.appName(f"q4_{variant}_{tag}_{rep}")
         .config("spark.sql.crossJoin.enabled", "true").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)

K = 5
HAV = ("2 * 6371.0 * asin(sqrt(least(1.0, "
       "pow(sin(radians({b}.latitude - {a}.latitude) / 2), 2) + "
       "cos(radians({a}.latitude)) * cos(radians({b}.latitude)) * "
       "pow(sin(radians({b}.longitude - {a}.longitude) / 2), 2))))")


def hav(a="a", b="b"):
    return HAV.format(a=a, b=b)


def explain_str(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def prepare():
    spark.read.parquet(f"{BASE}/parquet/business").createOrReplaceTempView("business_raw")
    spark.sql("CREATE OR REPLACE TEMP VIEW r AS "
              "SELECT business_id, postal_code, latitude, longitude, stars FROM business_raw "
              "WHERE state = 'PA' AND try_cast(is_open AS INT) = 1 AND categories LIKE '%Restaurants%'")
    hint = f"/*+ REPARTITION({parts}) */ " if parts > 0 else ""
    spark.sql(f"CREATE OR REPLACE TEMP VIEW a AS SELECT {hint}* FROM r")
    spark.sql("CREATE OR REPLACE TEMP VIEW b AS SELECT * FROM r")


# Τελικό aggregate (κοινό και στις δύο εκδοχές): ένα ROLLUP δίνει και τη γραμμή «σύνολο» με τον Pearson.
FINAL = """
SELECT postal_code, count(*) AS n, avg(avg_d) AS avg_nn_distance_km, avg(stars) AS avg_stars,
       avg(avg_nn_stars) AS avg_nn_stars, try_divide(covar_pop(stars, avg_nn_stars), stddev_pop(stars) * stddev_pop(avg_nn_stars)) AS pearson,
       min(k) AS k_min, max(k) AS k_max, grouping(postal_code) AS is_total
FROM per_r GROUP BY ROLLUP(postal_code)
ORDER BY is_total, n DESC, postal_code
"""


def build(v):
    prepare()
    if v == "cross":
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW per_r AS
            SELECT business_id, postal_code, stars, avg(d) AS avg_d, avg(nn_stars) AS avg_nn_stars, count(*) AS k
            FROM (
              SELECT a.business_id, a.postal_code, a.stars, b.stars AS nn_stars, {hav()} AS d,
                     row_number() OVER (PARTITION BY a.business_id
                                        ORDER BY {hav()}, b.business_id) AS rn
              FROM a JOIN b ON a.business_id <> b.business_id) t
            WHERE rn <= {K}
            GROUP BY business_id, postal_code, stars""")
    else:
        rank = (f"struct({hav()}, CASE WHEN a.business_id = b.business_id THEN 0 ELSE 1 END, b.business_id)"
                if v == "nn" else hav())
        spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW per_r AS
            SELECT a.business_id, a.postal_code, a.stars, avg({hav()}) AS avg_d,
                   avg(b.stars) AS avg_nn_stars, count(*) AS k
            FROM a JOIN b EXACT NEAREST {K + 1} BY DISTANCE {rank}
            WHERE a.business_id <> b.business_id
            GROUP BY a.business_id, a.postal_code, a.stars""")
    return spark.sql(FINAL)


if variant == "explain":
    out, summ = [], []
    for v in ("cross", "nn", "nn_plain"):
        try:
            txt = explain_str(build(v))
        except Exception as e:
            txt = f"(explain failed: {e})"
        out.append(f"===== variant={v} =====\n{txt}")
        ops = [m.group(1).strip() for ln in txt.splitlines()
               if (m := re.match(r"^[\s:+\-|]*((?:\w*Join\w*|CartesianProduct|Window\w*|\w*Aggregate\w*|Exchange|Sort|"
                                 r"\w*NearestBy\w*|\w*TakeOrdered\w*)[^()]*?)\s*\(\d+\)\s*$", ln))]
        summ.append(f"{v:9s} " + " | ".join(dict.fromkeys(ops)))
    with open(f"{RES}/q4_explain.txt", "w") as f:
        f.write("===== SUMMARY =====\n" + "\n".join(summ) + "\n\n" + "\n".join(out))
    print("\n".join(summ))
    spark.stop()
    sys.exit(0)

df = build(variant)
aqe = "on" if spark.conf.get("spark.sql.adaptive.enabled") == "true" else "off"
before = explain_str(df) if rep == "1" else ""
status, rows, err = "OK", [], ""
t0 = time.perf_counter()
try:
    rows = df.collect()
except Exception as e:
    status, err = "FAILED", str(e)
secs = time.perf_counter() - t0
print(f"TIMING variant={variant} tag={tag} parts={parts} aqe={aqe} rep={rep} seconds={secs:.2f} rows={len(rows)} status={status}")
with open(f"{RES}/q4_timing.csv", "a") as f:
    f.write(f"{variant},{tag},{parts},{aqe},{rep},{secs:.2f},{len(rows)},{status}\n")

base = f"{variant}_{tag}"
if status == "FAILED":
    with open(f"{RES}/q4_error_{base}_{rep}.txt", "w") as f:
        f.write(err[:6000])
elif rep == "1":
    def fmt(x):
        return f"{x:.6f}" if isinstance(x, float) else str(x)
    with open(f"{RES}/q4_result_{base}.txt", "w") as f:
        f.write("postal_code,n,avg_nn_distance_km,avg_stars,avg_nn_stars,pearson,k_min,k_max,is_total\n")
        for r in rows:
            f.write(",".join(fmt(x) for x in tuple(r)) + "\n")
    try:
        after = explain_str(df)
    except Exception as e:
        after = f"(explain after execution failed: {e})"
    with open(f"{RES}/q4_explain_run_{base}.txt", "w") as f:
        f.write("===== BEFORE execution =====\n" + before + "\n===== AFTER execution =====\n" + after)
spark.stop()
