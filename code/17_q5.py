# Query 5: οικονομικό προφίλ ταχυδρομικών κωδικών. Ανοιχτά εστιατόρια ΟΛΩΝ των πολιτειών ανά postal_code (>= 20)
# και συσχέτιση του διάμεσου εισοδήματος (ACS) με: (α) εστιατόρια ανά 1.000 κατοίκους, (β) μέσο RestaurantsPriceRange2,
# (γ) μέσες εβδομαδιαίες ώρες λειτουργίας, (δ) μέσο stars των κριτικών 2017-2019. Pearson για όλους, top-10 και bottom-10.
# Χρήση: spark-submit ... 17_q5.py <run|explain|diag> <rep> <tag>
#   run:     χρονομετρούμενη εκτέλεση (rep=0 προθέρμανση, δεν μετράει· rep=1 γράφει αποτέλεσμα και τελικό πλάνο)
#   explain: πλάνο πριν την εκτέλεση       diag: ποσοτικά στοιχεία (αποκλεισμοί, ACS, πίνακες zip), δεν χρονομετρείται
import contextlib
import io
import os
import sys
import time

from pyspark.sql import SparkSession

mode = sys.argv[1]
rep = sys.argv[2] if len(sys.argv) > 2 else "0"
tag = sys.argv[3] if len(sys.argv) > 3 else "base"

BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)

spark = SparkSession.builder.appName(f"q5_{mode}_{tag}_{rep}").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
for t in ("business", "review", "acs"):
    spark.read.parquet(f"{BASE}/parquet/{t}").createOrReplaceTempView(t)


def explain_str(df):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    return buf.getvalue()


def as_variant(col):
    """Η στήλη διαβάζεται ως VARIANT: αν είναι ήδη variant μένει όπως είναι, αλλιώς try_parse_json."""
    t = spark.table("business").schema[col].dataType.simpleString().lower()
    return col if t.startswith("variant") else f"try_parse_json({col})"


# ---- ώρες λειτουργίας: "11:0-0:0" -> διάρκεια σε ώρες. Αν κλείσιμο <= άνοιγμα, το κλείσιμο είναι την επόμενη μέρα (άρα "0:0-0:0" = 24 ώρες)
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
PAT = "^([0-9]+):([0-9]+)-([0-9]+):([0-9]+)$"


def mins(s, i, j):
    return (f"(try_cast(regexp_extract({s}, '{PAT}', {i}) AS INT) * 60 + "
            f"try_cast(regexp_extract({s}, '{PAT}', {j}) AS INT))")


def day_hours(s):
    o, c = mins(s, 1, 2), mins(s, 3, 4)
    return f"coalesce((CASE WHEN {c} <= {o} THEN {c} + 1440 - {o} ELSE {c} - {o} END) / 60, 0)"


DAY_ARRAY = "array(" + ", ".join(f"try_variant_get(hrs, '$.{d}', 'string')" for d in DAYS) + ")"
WEEKLY = ("CASE WHEN hrs IS NULL THEN NULL ELSE "
          f"aggregate(transform({DAY_ARRAY}, s -> {day_hours('s')}), CAST(0 AS DOUBLE), (acc, x) -> acc + x) END")

CTES = f"""
rest AS (
  SELECT business_id, trim(postal_code) AS pc, {as_variant('attributes')} AS attr, {as_variant('hours')} AS hrs
  FROM business
  WHERE try_cast(is_open AS INT) = 1 AND categories LIKE '%Restaurants%'
),
rest5 AS (
  SELECT business_id, pc,
         try_cast(try_variant_get(attr, '$.RestaurantsPriceRange2', 'string') AS INT) AS price_raw,
         {WEEKLY} AS weekly_hours
  FROM rest
  WHERE pc RLIKE '^[0-9]{{5}}$'
),
zc AS (
  SELECT pc, count(*) AS n_rest,
         avg(CASE WHEN price_raw BETWEEN 1 AND 4 THEN price_raw END) AS avg_price,
         avg(weekly_hours) AS avg_hours
  FROM rest5
  GROUP BY pc
  HAVING count(*) >= 20
),
rv AS (
  SELECT business_id, sum(CAST(stars AS DOUBLE)) AS s, count(*) AS c
  FROM review
  WHERE year BETWEEN 2017 AND 2019
  GROUP BY business_id
),
zr AS (
  SELECT r.pc, sum(rv.s) / sum(rv.c) AS avg_stars, sum(rv.c) AS n_rev
  FROM rest5 r JOIN rv ON r.business_id = rv.business_id
  GROUP BY r.pc
),
acs_ok AS (
  SELECT zcta, median_household_income AS income, population
  FROM acs
  WHERE median_household_income >= 0 AND population > 0
),
final AS (
  SELECT zc.pc AS zcta, a.income, a.population, zc.n_rest,
         zc.n_rest * 1000 / a.population AS density,
         zc.avg_price AS price, zc.avg_hours AS hours, zr.avg_stars AS stars, zr.n_rev
  FROM zc JOIN acs_ok a ON zc.pc = a.zcta
          LEFT JOIN zr ON zc.pc = zr.pc
)"""

METRICS = ["density", "price", "hours", "stars"]


def corr(m):
    # Pearson ανά ζεύγη (αγνοεί zip όπου λείπει η μετρική). try_divide: αποφεύγει DIVIDE_BY_ZERO υπό ANSI αν η διασπορά είναι 0.
    return (f"try_divide(covar_pop(income, {m}), "
            f"stddev_pop(CASE WHEN {m} IS NOT NULL THEN income END) * stddev_pop({m}))")


SELECT_METRICS = ",\n       ".join(f"count({m}) AS n_{m}, {corr(m)} AS r_{m}" for m in METRICS)

Q_RUN = f"""
WITH {CTES},
ranked AS (
  SELECT *, row_number() OVER (ORDER BY income DESC, zcta ASC) AS rn_top,
            row_number() OVER (ORDER BY income ASC, zcta ASC) AS rn_bot
  FROM final
)
SELECT scope, count(*) AS n_zips,
       {SELECT_METRICS}
FROM ranked
LATERAL VIEW explode(array_compact(array('all',
                                         CASE WHEN rn_top <= 10 THEN 'top10' END,
                                         CASE WHEN rn_bot <= 10 THEN 'bottom10' END))) t AS scope
GROUP BY scope
ORDER BY CASE scope WHEN 'all' THEN 0 WHEN 'top10' THEN 1 ELSE 2 END
"""


def fmt(v):
    return f"{v:.6f}" if isinstance(v, float) else str(v)


# ------------------------------------------------------------------ explain
if mode == "explain":
    txt = explain_str(spark.sql(Q_RUN))
    with open(f"{RES}/q5_explain.txt", "w") as f:
        f.write(txt)
    print(txt)
    spark.stop()
    sys.exit(0)

# ------------------------------------------------------------------ diag
if mode == "diag":
    out = []

    def show(title, sql):
        lines = [f"--- {title}"]
        try:
            df = spark.sql(sql)
            lines.append("    " + " | ".join(df.columns))
            for r in df.collect():
                lines.append("    " + " | ".join(fmt(v) for v in r))
        except Exception as e:
            lines.append("    ERROR: " + str(e)[:400])
        txt = "\n".join(lines)
        print(txt)
        out.append(txt)

    show("ACS: ειδικοί κωδικοί (αρνητικό = λείπει), top-coded 250001, 2499",
         """SELECT count(*) AS n, count(DISTINCT zcta) AS n_zcta,
                   count_if(median_household_income < 0) AS neg_income, count_if(population < 0) AS neg_pop,
                   count_if(population = 0) AS zero_pop,
                   count_if(median_household_income = 250001) AS inc_250001,
                   count_if(median_household_income = 2499) AS inc_2499,
                   count_if(median_household_income >= 0 AND population > 0) AS valid
            FROM acs""")
    show("Αποκλεισμός επιχειρήσεων (ανοιχτά εστιατόρια όλων των πολιτειών, πριν το όριο των 20)",
         f"""WITH {CTES.split('rest5 AS')[0].rstrip().rstrip(',')}
             SELECT count(*) AS open_restaurants,
                    count_if(NOT coalesce(r.pc RLIKE '^[0-9]{{5}}$', false)) AS excl_format_or_empty,
                    count_if(coalesce(r.pc RLIKE '^[0-9]{{5}}$', false) AND a.zcta IS NULL) AS excl_no_acs_match,
                    count_if(a.zcta IS NOT NULL AND NOT (a.median_household_income >= 0 AND a.population > 0)) AS excl_acs_special,
                    count_if(a.zcta IS NOT NULL AND a.median_household_income >= 0 AND a.population > 0) AS matched_valid
             FROM rest r LEFT JOIN acs a ON r.pc = a.zcta""")
    show("Zip με >= 20 εστιατόρια: αποκλεισμοί λόγω ACS",
         f"""WITH {CTES.split('zc AS')[0].rstrip().rstrip(',')},
             zc0 AS (SELECT pc, count(*) AS n_rest FROM rest5 GROUP BY pc HAVING count(*) >= 20)
             SELECT count(*) AS zips_ge20,
                    count_if(a.zcta IS NULL) AS no_acs_match,
                    count_if(a.zcta IS NOT NULL AND NOT (a.median_household_income >= 0 AND a.population > 0)) AS acs_special,
                    count_if(a.median_household_income >= 0 AND a.population > 0) AS used,
                    count_if(a.median_household_income = 250001) AS inc_250001,
                    count_if(a.median_household_income = 2499) AS inc_2499,
                    sum(CASE WHEN a.median_household_income >= 0 AND a.population > 0 THEN n_rest END) AS restaurants_used
             FROM zc0 LEFT JOIN acs a ON zc0.pc = a.zcta""")
    show("Σύνοψη τελικού πίνακα ανά zip",
         f"""WITH {CTES}
             SELECT count(*) AS zips, count(price) AS with_price, count(hours) AS with_hours, count(stars) AS with_stars,
                    sum(n_rest) AS restaurants, sum(n_rev) AS reviews_2017_19,
                    min(income) AS min_income, max(income) AS max_income,
                    min(density) AS min_density, max(density) AS max_density,
                    min(price) AS min_price, max(price) AS max_price,
                    min(hours) AS min_hours, max(hours) AS max_hours,
                    min(stars) AS min_stars, max(stars) AS max_stars
             FROM final""")
    cols = ("zcta, income, population, n_rest, round(density, 3) AS density, round(price, 3) AS price, "
            "round(hours, 2) AS hours, round(stars, 3) AS stars, n_rev")
    show("10 zip με το υψηλότερο εισόδημα", f"WITH {CTES} SELECT {cols} FROM final ORDER BY income DESC, zcta ASC LIMIT 10")
    show("10 zip με το χαμηλότερο εισόδημα", f"WITH {CTES} SELECT {cols} FROM final ORDER BY income ASC, zcta ASC LIMIT 10")
    show("RestaurantsPriceRange2: έγκυρο 1..4 / άλλο / λείπει (όλα τα ανοιχτά εστιατόρια)",
         f"""WITH {CTES.split('rest5 AS')[0].rstrip().rstrip(',')}
             SELECT CASE WHEN try_cast(try_variant_get(attr, '$.RestaurantsPriceRange2', 'string') AS INT) BETWEEN 1 AND 4 THEN 'int 1..4'
                         WHEN try_variant_get(attr, '$.RestaurantsPriceRange2', 'string') IS NULL THEN 'missing/null'
                         ELSE 'other' END AS price_class, count(*) AS n
             FROM rest GROUP BY 1 ORDER BY 1""")
    show("hours: τιμές ημέρας (όλα τα ανοιχτά εστιατόρια με hours)",
         f"""WITH {CTES.split('rest5 AS')[0].rstrip().rstrip(',')},
             d AS (SELECT explode({DAY_ARRAY}) AS s FROM rest WHERE hrs IS NOT NULL)
             SELECT count(s) AS day_values,
                    count_if(NOT (s RLIKE '{PAT}')) AS bad_format,
                    count_if(s = '0:0-0:0') AS full_24h,
                    count_if(s RLIKE '{PAT}' AND split(s, '-')[0] = split(s, '-')[1] AND s <> '0:0-0:0') AS equal_nonzero,
                    count_if(s RLIKE '{PAT}' AND split(s, '-')[0] <> split(s, '-')[1]) AS normal
             FROM d""")
    show("variant_explode ως table function", "SELECT * FROM variant_explode(parse_json('{\"a\":\"1\",\"b\":\"2\"}'))")
    show("variant_explode ως generator στο SELECT", "SELECT variant_explode(parse_json('{\"a\":\"1\",\"b\":\"2\"}'))")
    with open(f"{RES}/q5_diag.txt", "w") as f:
        f.write("\n".join(out) + "\n")
    spark.stop()
    sys.exit(0)

# ------------------------------------------------------------------ run (χρονομετρούμενο)
df = spark.sql(Q_RUN)
aqe = "on" if spark.conf.get("spark.sql.adaptive.enabled") == "true" else "off"
before = explain_str(df) if rep == "1" else ""
status, rows, err = "OK", [], ""
t0 = time.perf_counter()
try:
    rows = df.collect()
except Exception as e:
    status, err = "FAILED", str(e)
secs = time.perf_counter() - t0
print(f"TIMING tag={tag} aqe={aqe} rep={rep} seconds={secs:.2f} rows={len(rows)} status={status}")

with open(f"{RES}/q5_timing.csv", "a") as f:
    f.write(f"{tag},{aqe},{rep},{secs:.2f},{len(rows)},{status}\n")
if status == "FAILED":
    with open(f"{RES}/q5_error_{tag}_{rep}.txt", "w") as f:
        f.write(err[:6000])
elif rep == "1":
    with open(f"{RES}/q5_result_{tag}.txt", "w") as f:
        f.write(" | ".join(df.columns) + "\n")
        f.write("\n".join(" | ".join(fmt(v) for v in r) for r in rows) + "\n")
    try:
        after = explain_str(df)
    except Exception as e:
        after = f"(explain after execution failed: {e})"
    with open(f"{RES}/q5_explain_run_{tag}.txt", "w") as f:
        f.write("===== BEFORE execution =====\n" + before + "\n===== AFTER execution =====\n" + after)
spark.stop()
