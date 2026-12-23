# Query 5 - διερεύνηση δεδομένων: ACS (ειδικοί κωδικοί, 250001), ταχυδρομικοί κώδικες, attributes/hours ως VARIANT.
# Χρήση: spark-submit ... 16_q5_explore.py   (γράφει results/q5_explore.txt)
import os

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("q5_explore").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)
lines = []


def out(*a):
    s = " ".join(str(x) for x in a)
    print(s)
    lines.append(s)


def q(title, sql, n=30):
    out(f"--- {title}")
    try:
        rows = spark.sql(sql).limit(n).collect()
        for r in rows:
            out("   ", tuple(r))
        if not rows:
            out("    (no rows)")
    except Exception as e:
        out("    ERROR:", str(e)[:400].replace("\n", " "))


def c(cond):
    return f"sum(CASE WHEN {cond} THEN 1 ELSE 0 END)"


# ---------------------------------------------------------------- ACS
acs = spark.read.parquet(f"{BASE}/parquet/acs")
out("ACS schema:", acs.schema.simpleString())
acs.createOrReplaceTempView("acs_raw")
spark.sql("CREATE OR REPLACE TEMP VIEW acs_c AS SELECT zcta, try_cast(median_household_income AS BIGINT) AS inc, "
          "try_cast(population AS BIGINT) AS pop FROM acs_raw")
q("ACS counts", f"""SELECT count(*) n, count(DISTINCT zcta) distinct_zcta, {c('length(zcta) <> 5')} bad_len,
    {c('inc IS NULL')} inc_null, {c('inc < 0')} inc_neg, {c('pop IS NULL')} pop_null, {c('pop < 0')} pop_neg,
    {c('pop = 0')} pop_zero, {c('inc = 250001')} inc_250001, {c('inc = 2499')} inc_2499,
    {c('inc IS NOT NULL AND inc >= 0 AND pop IS NOT NULL AND pop > 0')} valid FROM acs_c""")
q("ACS negative income values", "SELECT inc, count(*) FROM acs_c WHERE inc < 0 GROUP BY inc ORDER BY 2 DESC")
q("ACS negative population values", "SELECT pop, count(*) FROM acs_c WHERE pop < 0 GROUP BY pop ORDER BY 2 DESC")
q("ACS leading-zero zcta example", "SELECT zcta, inc, pop FROM acs_c WHERE zcta LIKE '0%' ORDER BY zcta LIMIT 3")
spark.sql("CREATE OR REPLACE TEMP VIEW acs_ok AS SELECT * FROM acs_c WHERE inc IS NOT NULL AND inc >= 0 "
          "AND pop IS NOT NULL AND pop > 0")

# ---------------------------------------------------------------- εστιατόρια (όλες οι πολιτείες)
spark.read.parquet(f"{BASE}/parquet/business").createOrReplaceTempView("business")
spark.sql("CREATE OR REPLACE TEMP VIEW rest AS SELECT business_id, state, postal_code, stars, attributes, hours "
          "FROM business WHERE try_cast(is_open AS INT) = 1 AND categories LIKE '%Restaurants%'")
q("open restaurants (all states)", "SELECT count(*) FROM rest")
q("open restaurants by state (top 12)", "SELECT state, count(*) FROM rest GROUP BY state ORDER BY 2 DESC", 12)
q("postal_code format", """SELECT CASE WHEN postal_code IS NULL THEN 'null' WHEN postal_code = '' THEN 'empty'
    WHEN postal_code RLIKE '^[0-9]{5}$' THEN '5 digits' WHEN postal_code RLIKE '^[0-9]{5}-[0-9]{4}$' THEN 'zip+4'
    ELSE 'other' END AS fmt, count(*) FROM rest GROUP BY 1 ORDER BY 2 DESC""")
q("postal_code 'other' examples", "SELECT postal_code, state, count(*) FROM rest WHERE postal_code IS NOT NULL AND "
  "postal_code <> '' AND NOT postal_code RLIKE '^[0-9]{5}$' GROUP BY 1, 2 ORDER BY 3 DESC", 10)
q("restaurants vs ACS (5-digit codes)", f"""SELECT count(*) n5, {c('a.zcta IS NULL')} no_zcta_match,
    {c('a.zcta IS NOT NULL AND NOT (a.inc IS NOT NULL AND a.inc >= 0 AND a.pop IS NOT NULL AND a.pop > 0)')} matched_invalid,
    {c('a.zcta IS NOT NULL AND a.inc IS NOT NULL AND a.inc >= 0 AND a.pop IS NOT NULL AND a.pop > 0')} matched_valid
    FROM rest r LEFT JOIN acs_c a ON r.postal_code = a.zcta WHERE r.postal_code RLIKE '^[0-9]{{5}}$'""")

spark.sql("""CREATE OR REPLACE TEMP VIEW zipn AS SELECT postal_code, count(*) AS n FROM rest
    WHERE postal_code IS NOT NULL GROUP BY postal_code HAVING count(*) >= 20""")
q("postal codes with >= 20 open restaurants (all / 5-digit / ACS matched / matched valid / matched invalid / unmatched)",
  f"""SELECT count(*) all_codes, {c("z.postal_code RLIKE '^[0-9]{5}$'")} five_digit,
    {c('a.zcta IS NOT NULL')} matched,
    {c('a.zcta IS NOT NULL AND a.inc IS NOT NULL AND a.inc >= 0 AND a.pop IS NOT NULL AND a.pop > 0')} matched_valid,
    {c('a.zcta IS NOT NULL AND NOT (a.inc IS NOT NULL AND a.inc >= 0 AND a.pop IS NOT NULL AND a.pop > 0)')} matched_invalid,
    {c('a.zcta IS NULL')} unmatched FROM zipn z LEFT JOIN acs_c a ON z.postal_code = a.zcta""")
q("... of the valid ones: income 250001 / 2499", f"""SELECT {c('a.inc = 250001')} inc_250001, {c('a.inc = 2499')} inc_2499,
    count(DISTINCT a.inc) distinct_incomes, count(*) n FROM zipn z JOIN acs_ok a ON z.postal_code = a.zcta""")
q("top 12 by income (zcta asc on ties)", """SELECT a.zcta, a.inc, a.pop, z.n FROM zipn z JOIN acs_ok a ON z.postal_code = a.zcta
    ORDER BY a.inc DESC, a.zcta ASC""", 12)
q("bottom 12 by income (zcta asc on ties)", """SELECT a.zcta, a.inc, a.pop, z.n FROM zipn z JOIN acs_ok a ON z.postal_code = a.zcta
    ORDER BY a.inc ASC, a.zcta ASC""", 12)
q("invalid-ACS codes among >=20 (zcta, inc, pop, n)", """SELECT a.zcta, a.inc, a.pop, z.n FROM zipn z JOIN acs_c a
    ON z.postal_code = a.zcta WHERE NOT (a.inc IS NOT NULL AND a.inc >= 0 AND a.pop IS NOT NULL AND a.pop > 0)""")

# ---------------------------------------------------------------- attributes / hours (VARIANT)
q("attributes null/unparseable", f"""SELECT {c('attributes IS NULL')} attr_null,
    {c('attributes IS NOT NULL AND try_parse_json(attributes) IS NULL')} attr_unparseable, count(*) n FROM rest""")
q("RestaurantsPriceRange2 values", """SELECT try_variant_get(try_parse_json(attributes), '$.RestaurantsPriceRange2', 'string') AS pr,
    count(*) FROM rest GROUP BY 1 ORDER BY 2 DESC""")
q("RestaurantsPriceRange2 as int 1..4 / other", """SELECT CASE WHEN try_variant_get(try_parse_json(attributes),
    '$.RestaurantsPriceRange2', 'int') BETWEEN 1 AND 4 THEN 'int 1..4' WHEN try_variant_get(try_parse_json(attributes),
    '$.RestaurantsPriceRange2', 'string') IS NULL THEN 'missing/null' ELSE 'other' END AS k, count(*) FROM rest GROUP BY 1""")
q("hours null/unparseable", f"""SELECT {c('hours IS NULL')} hours_null,
    {c('hours IS NOT NULL AND try_parse_json(hours) IS NULL')} hours_unparseable, count(*) n FROM rest""")
q("hours examples", "SELECT hours FROM rest WHERE hours IS NOT NULL LIMIT 3", 3)
q("hours schema (schema_of_variant_agg)", "SELECT schema_of_variant_agg(try_parse_json(hours)) FROM rest")
q("hours keys (variant_explode)", """SELECT e.key, count(*) FROM (SELECT try_parse_json(hours) AS v FROM rest) t
    LATERAL VIEW variant_explode(t.v) e AS pos, key, value GROUP BY e.key ORDER BY 2 DESC""")
q("hours value formats", """SELECT CASE WHEN s RLIKE '^[0-9]{1,2}:[0-9]{1,2}-[0-9]{1,2}:[0-9]{1,2}$' THEN 'H:M-H:M' ELSE 'other' END AS fmt,
    count(*) FROM (SELECT try_variant_get(e.value, '$', 'string') AS s FROM (SELECT try_parse_json(hours) AS v FROM rest) t
    LATERAL VIEW variant_explode(t.v) e AS pos, key, value) GROUP BY 1""")
q("hours 'other' examples", """SELECT s, count(*) FROM (SELECT try_variant_get(e.value, '$', 'string') AS s FROM
    (SELECT try_parse_json(hours) AS v FROM rest) t LATERAL VIEW variant_explode(t.v) e AS pos, key, value)
    WHERE NOT s RLIKE '^[0-9]{1,2}:[0-9]{1,2}-[0-9]{1,2}:[0-9]{1,2}$' OR s IS NULL GROUP BY s ORDER BY 2 DESC""", 10)
q("hours 24h / equal open-close", """SELECT {z} AS zero_zero, {eq} AS open_eq_close_nonzero FROM (SELECT try_variant_get(e.value, '$', 'string') AS s
    FROM (SELECT try_parse_json(hours) AS v FROM rest) t LATERAL VIEW variant_explode(t.v) e AS pos, key, value)""".format(
    z=c("s = '0:0-0:0'"),
    eq=c("s <> '0:0-0:0' AND split(s, '-')[0] = split(s, '-')[1]")))

# ---------------------------------------------------------------- κριτικές 2017-2019
rev = spark.read.parquet(f"{BASE}/parquet/review")
rev.createOrReplaceTempView("review")
q("review partition column / years", "SELECT year, count(*) FROM review GROUP BY year ORDER BY year", 20)
q("reviews 2017-2019 of open restaurants", """SELECT count(*) FROM review r JOIN rest b ON r.business_id = b.business_id
    WHERE r.year BETWEEN 2017 AND 2019""")

with open(f"{RES}/q5_explore.txt", "w") as f:
    f.write("\n".join(lines) + "\n")
spark.stop()
