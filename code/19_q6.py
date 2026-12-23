# Query 6: πλησιέστερες λέξεις GloVe (α) και πλησιέστερες κατηγορίες Yelp (β) με NEAREST BY.
# Χρήση: 19_q6.py results                 -> αποτελέσματα, διαγνωστικά, σύγκριση με ORDER BY LIMIT
#        19_q6.py explain                 -> πλάνα εκτέλεσης (results/q6_explain.txt)
#        19_q6.py time <variant> <rep>    -> χρονομέτρηση (results/q6_timing.csv)
# variants: nb_pizza, ob_pizza, nb_alpha, nb_beta
import contextlib
import io
import os
import sys
import time

from pyspark.sql import SparkSession

BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
WORDS = ["pizza", "sushi", "coffee", "vegan", "museum"]
K_WORD = 10   # γείτονες ανά λέξη στο (α)
K_CAT = 5     # κατηγορίες ανά λέξη στο (β)


def q_view(words):
    inlist = ", ".join(f"'{w}'" for w in words)
    return f"(SELECT word, vec FROM glove WHERE word IN ({inlist})) q"


def sql_nb_words(words):
    """(α) NEAREST BY με k+1 γείτονες και αφαίρεση της ίδιας της λέξης."""
    order = "sim DESC, neighbor" if len(words) == 1 else "word, sim DESC, neighbor"
    return f"""SELECT word, neighbor, sim FROM (
  SELECT q.word AS word, n.word AS neighbor, vector_cosine_similarity(q.vec, n.vec) AS sim
  FROM {q_view(words)}
  JOIN glove n EXACT NEAREST {K_WORD + 1} BY SIMILARITY vector_cosine_similarity(q.vec, n.vec))
WHERE neighbor <> word
ORDER BY {order}"""


def sql_ob(word):
    """(α) για μία λέξη με ORDER BY ... LIMIT, χωρίς NEAREST BY."""
    return f"""SELECT q.word AS word, n.word AS neighbor, vector_cosine_similarity(q.vec, n.vec) AS sim
FROM (SELECT word, vec FROM glove WHERE word = '{word}') q
CROSS JOIN glove n
WHERE n.word <> q.word
ORDER BY sim DESC, neighbor
LIMIT {K_WORD}"""


CATS_CTE = """cats AS (
  SELECT trim(c) AS cat, count(DISTINCT business_id) AS n
  FROM (SELECT business_id, explode(split(categories, ',')) AS c FROM business WHERE categories IS NOT NULL)
  WHERE trim(c) <> ''
  GROUP BY trim(c)),
cw AS (
  SELECT cat, n, explode(filter(split(lower(cat), '[^a-z]+'), w -> w <> '')) AS word FROM cats),
catvec AS (
  SELECT cw.cat AS cat, cw.n AS n, CAST(vector_avg(g.vec) AS ARRAY<FLOAT>) AS vec
  FROM cw JOIN glove g ON cw.word = g.word
  GROUP BY cw.cat, cw.n)"""


def sql_beta():
    """(β) διάνυσμα ανά κατηγορία = vector_avg των λέξεων του ονόματος; 5 πλησιέστερες κατηγορίες ανά λέξη."""
    return f"""WITH {CATS_CTE}
SELECT q.word AS word, c.cat AS category, c.n AS businesses,
       vector_cosine_similarity(q.vec, c.vec) AS sim
FROM {q_view(WORDS)}
JOIN catvec c EXACT NEAREST {K_CAT} BY SIMILARITY vector_cosine_similarity(q.vec, c.vec)"""


SQLS = {
    "nb_pizza": lambda: sql_nb_words(["pizza"]),
    "ob_pizza": lambda: sql_ob("pizza"),
    "nb_alpha": lambda: sql_nb_words(WORDS),
    "nb_beta": sql_beta,
}


def explain_text(spark, sql, mode):
    return spark.sql(f"EXPLAIN {mode} " + sql).collect()[0][0]


def captured_explain(df, mode):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def rank_rows(rows, key_col):
    """Ταξινόμηση ανά λέξη (σειρά της εκφώνησης), φθίνουσα ομοιότητα, και αρίθμηση rank."""
    idx = {w: i for i, w in enumerate(WORDS)}
    rows = sorted(rows, key=lambda r: (idx[r["word"]], -r["sim"], r[key_col]))
    out, last, rk = [], None, 0
    for r in rows:
        rk = rk + 1 if r["word"] == last else 1
        last = r["word"]
        out.append((r, rk))
    return out


def mode_results(spark):
    os.makedirs(RES, exist_ok=True)
    # (α) με NEAREST BY
    a_rows = spark.sql(sql_nb_words(WORDS)).collect()
    a_ranked = rank_rows(a_rows, "neighbor")
    with open(f"{RES}/q6_result_alpha.txt", "w") as f:
        f.write("word | rank | neighbor | similarity\n")
        for r, rk in a_ranked:
            f.write(f"{r['word']} | {rk} | {r['neighbor']} | {r['sim']:.4f}\n")
    # επαλήθευση: ORDER BY LIMIT για κάθε λέξη δίνει τους ίδιους γείτονες
    lines = ["--- (α) σύγκριση NEAREST BY με ORDER BY LIMIT, ανά λέξη"]
    for w in WORDS:
        nb = [(r["neighbor"], r["sim"]) for r, _ in a_ranked if r["word"] == w]
        ob_rows = spark.sql(sql_ob(w)).collect()
        ob = [(r["neighbor"], r["sim"]) for r in ob_rows]
        same_order = [x[0] for x in nb] == [x[0] for x in ob]
        maxdiff = max(abs(x[1] - y[1]) for x, y in zip(nb, ob)) if len(nb) == len(ob) else float("nan")
        lines.append(f"{w}: rows nb={len(nb)} ob={len(ob)} same_neighbors_same_order={same_order} max_abs_sim_diff={maxdiff:.2e}")
    # (β)
    b_rows = spark.sql(sql_beta()).collect()
    b_ranked = rank_rows(b_rows, "category")
    with open(f"{RES}/q6_result_beta.txt", "w") as f:
        f.write("word | rank | category | businesses | similarity\n")
        for r, rk in b_ranked:
            f.write(f"{r['word']} | {rk} | {r['category']} | {r['businesses']} | {r['sim']:.4f}\n")
    # διαγνωστικά κατηγοριών
    base = f"WITH {CATS_CTE}"
    n_cat = spark.sql(f"{base} SELECT count(*) FROM cats").collect()[0][0]
    n_vec = spark.sql(f"{base} SELECT count(*) FROM catvec").collect()[0][0]
    unc = spark.sql(f"{base} SELECT cats.cat AS cat, cats.n AS n FROM cats LEFT ANTI JOIN catvec ON cats.cat = catvec.cat "
                    "ORDER BY n DESC, cat").collect()
    lines.append("--- (β) κατηγορίες και διανύσματα")
    lines.append(f"categories_total={n_cat} with_vector={n_vec} without_vector={len(unc)}")
    lines.append(f"business_category_pairs_in_uncovered={sum(r['n'] for r in unc)}")
    bs = spark.sql(f"""{base},
unc AS (SELECT cats.cat AS cat FROM cats LEFT ANTI JOIN catvec ON cats.cat = catvec.cat),
bc AS (SELECT business_id, trim(c) AS cat
       FROM (SELECT business_id, explode(split(categories, ',')) AS c FROM business WHERE categories IS NOT NULL)
       WHERE trim(c) <> ''),
per AS (SELECT bc.business_id AS business_id, count(*) AS n_cat, count(unc.cat) AS n_unc
        FROM bc LEFT JOIN unc ON bc.cat = unc.cat GROUP BY bc.business_id)
SELECT count(*) AS businesses_with_categories, count_if(n_unc > 0) AS with_uncovered_category,
       count_if(n_unc = n_cat) AS all_categories_uncovered
FROM per""").collect()[0]
    lines.append(f"businesses_with_categories={bs[0]} with_at_least_one_uncovered_category={bs[1]} "
                 f"with_all_categories_uncovered={bs[2]}")
    nb_null = spark.sql("SELECT count(*) FROM business WHERE categories IS NULL").collect()[0][0]
    lines.append(f"businesses_with_null_categories={nb_null}")
    single = spark.sql(f"""{base} SELECT count_if(exists(filter(split(lower(cat), '[^a-z]+'), w -> w <> ''),
                                                       w -> length(w) = 1)) FROM cats""").collect()[0][0]
    s_in = spark.sql("SELECT count(*) FROM glove WHERE word = 's'").collect()[0][0]
    lines.append(f"categories_with_single_letter_token={single} glove_contains_word_s={s_in}")
    lines.append("--- κατηγορίες χωρίς διάνυσμα (όλες), cat | businesses")
    for r in unc:
        lines.append(f"{r['cat']} | {r['n']}")
    with open(f"{RES}/q6_diag.txt", "w") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


def mode_explain(spark):
    os.makedirs(RES, exist_ok=True)
    parts = []
    for title, sql, mode in (
        ("NEAREST BY, μία λέξη (pizza) - EXTENDED", sql_nb_words(["pizza"]), "EXTENDED"),
        ("ORDER BY LIMIT, μία λέξη (pizza) - EXTENDED", sql_ob("pizza"), "EXTENDED"),
        ("NEAREST BY, (α) με τις 5 λέξεις - FORMATTED", sql_nb_words(WORDS), "FORMATTED"),
        ("NEAREST BY, (β) κατηγορίες - FORMATTED", sql_beta(), "FORMATTED"),
    ):
        parts.append("=" * 100 + f"\n{title}\n" + "=" * 100 + "\n--- SQL\n" + sql + "\n--- PLAN\n"
                     + explain_text(spark, sql, mode) + "\n")
    with open(f"{RES}/q6_explain.txt", "w") as f:
        f.write("\n".join(parts))
    print("EXPLAIN_DONE")


def mode_time(spark, variant, rep):
    os.makedirs(RES, exist_ok=True)
    df = spark.sql(SQLS[variant]())
    status = "OK"
    t0 = time.perf_counter()
    try:
        rows = df.collect()
    except Exception as e:  # noqa: BLE001
        rows, status = [], "ERR " + str(e)[:80].replace(",", ";").replace("\n", " ")
    dt = time.perf_counter() - t0
    with open(f"{RES}/q6_timing.csv", "a") as f:
        f.write(f"{variant},{rep},{dt:.2f},{len(rows)},{status}\n")
    if rep == 1 and status == "OK":
        with open(f"{RES}/q6_explain_run_{variant}.txt", "w") as f:
            f.write(captured_explain(df, "formatted"))
    print(f"{variant} rep={rep} {dt:.2f}s rows={len(rows)} {status}")


def main():
    mode = sys.argv[1]
    name = "q6_" + "_".join(sys.argv[1:])
    spark = SparkSession.builder.appName(name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.crossJoin.enabled", "true")
    spark.read.parquet(f"{BASE}/parquet/glove").createOrReplaceTempView("glove")
    spark.read.parquet(f"{BASE}/parquet/business").createOrReplaceTempView("business")
    if mode == "results":
        mode_results(spark)
    elif mode == "explain":
        mode_explain(spark)
    elif mode == "time":
        mode_time(spark, sys.argv[2], int(sys.argv[3]))
    else:
        raise SystemExit("mode?")
    spark.stop()


if __name__ == "__main__":
    main()
