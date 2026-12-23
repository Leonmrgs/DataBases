# Q6 εξερεύνηση: λεξιλόγιο GloVe, κατηγορίες Yelp, κάλυψη λέξεων, δοκιμή vector_avg και NEAREST BY.
# Χρήση: spark-submit ... 18_q6_explore.py     Γράφει results/q6_explore.txt
import os
import time

from pyspark.sql import SparkSession

BASE = os.path.expanduser("~/advdb")
RES = f"{BASE}/results"
os.makedirs(RES, exist_ok=True)
spark = SparkSession.builder.appName("q6_explore").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.crossJoin.enabled", "true")
spark.read.parquet(f"{BASE}/parquet/glove").createOrReplaceTempView("glove")
spark.read.parquet(f"{BASE}/parquet/business").createOrReplaceTempView("business")

out = []


def fmt(v):
    return f"{v:.6f}" if isinstance(v, float) else str(v)


def show(title, sql, limit=40):
    lines = [f"--- {title}"]
    t0 = time.perf_counter()
    try:
        df = spark.sql(sql)
        rows = df.collect()
        dt = time.perf_counter() - t0
        lines.append("    " + " | ".join(df.columns) + f"      [{dt:.2f} s, {len(rows)} rows]")
        for r in rows[:limit]:
            lines.append("    " + " | ".join(fmt(v) for v in r))
    except Exception as e:
        lines.append("    ERROR: " + str(e)[:500])
    txt = "\n".join(lines)
    print(txt)
    out.append(txt)


show("glove schema", "SELECT * FROM glove LIMIT 0")
print(spark.table("glove").schema.simpleString())
show("GloVe: πλήθος, μοναδικές λέξεις, διαστάσεις, μηδενικά διανύσματα",
     """SELECT count(*) AS n, count(DISTINCT word) AS n_distinct, count_if(word IS NULL) AS null_word,
               count_if(vec IS NULL) AS null_vec, min(size(vec)) AS min_dim, max(size(vec)) AS max_dim,
               count_if(aggregate(vec, CAST(0 AS DOUBLE), (a, x) -> a + x * x) = 0) AS zero_norm
        FROM glove""")
show("Οι λέξεις του (α) στο λεξιλόγιο",
     "SELECT word, size(vec) AS dim FROM glove WHERE word IN ('pizza','sushi','coffee','vegan','museum') ORDER BY word")
show("GloVe: λέξεις μόνο a-z / άλλες (σημεία στίξης, αριθμοί)",
     "SELECT count_if(word RLIKE '^[a-z]+$') AS alpha_only, count_if(NOT (word RLIKE '^[a-z]+$')) AS other FROM glove")
show("business.categories: null, κενά, μη-ASCII",
     """SELECT count(*) AS n_business, count_if(categories IS NULL) AS null_categories,
               count_if(trim(categories) = '') AS empty_categories, count_if(categories RLIKE '[^ -~]') AS non_ascii
        FROM business""")

CATS = """cats AS (
  SELECT trim(c) AS cat, count(*) AS n
  FROM (SELECT explode(split(categories, ',')) AS c FROM business WHERE categories IS NOT NULL)
  GROUP BY trim(c))"""
show("Κατηγορίες: πλήθος, αναθέσεις, κενές, μη-ASCII, με χαρακτήρες εκτός γραμμάτων/κενού",
     f"""WITH {CATS}
         SELECT count(*) AS n_categories, count_if(cat = '') AS empty, sum(n) AS total_assignments,
                count_if(cat RLIKE '[^ -~]') AS non_ascii, count_if(cat RLIKE '[^A-Za-z ]') AS has_nonletter
         FROM cats""")
show("Οι 12 συχνότερες κατηγορίες", f"WITH {CATS} SELECT cat, n FROM cats ORDER BY n DESC, cat LIMIT 12")
show("Κατηγορίες με χαρακτήρες εκτός γραμμάτων/κενού (15 συχνότερες)",
     f"WITH {CATS} SELECT cat, n FROM cats WHERE cat RLIKE '[^A-Za-z ]' ORDER BY n DESC, cat LIMIT 15")
show("Πιθανά θραύσματα από κόμμα μέσα σε όνομα κατηγορίας (π.χ. Wine & Spirits)",
     f"WITH {CATS} SELECT cat, n FROM cats WHERE cat IN ('Beer','Wine & Spirits','Beer, Wine & Spirits','Wine','Spirits') ORDER BY cat")

PAT_ASCII = "[^a-z]+"
PAT_UNI = "[^\\\\p{L}]+"
for label, pat in (("ASCII [^a-z]+", PAT_ASCII), ("Unicode [^\\p{L}]+", PAT_UNI)):
    show(f"Κατηγορίες χωρίς διάνυσμα, διαχωρισμός με {label}",
         f"""WITH {CATS},
             cw AS (SELECT cat, n, explode_outer(filter(split(lower(cat), '{pat}'), w -> w <> '')) AS word FROM cats),
             cv AS (SELECT cw.cat, cw.n, count(cw.word) AS n_words, count(g.word) AS n_in_vocab
                    FROM cw LEFT JOIN glove g ON cw.word = g.word GROUP BY cw.cat, cw.n)
             SELECT count(*) AS n_categories, count_if(n_words = 0) AS no_words,
                    count_if(n_words > 0 AND n_in_vocab = 0) AS words_none_in_vocab,
                    count_if(n_in_vocab = 0) AS no_vector, sum(CASE WHEN n_in_vocab = 0 THEN n END) AS businesses_in_those_categories
             FROM cv""")
show("Παραδείγματα κατηγοριών χωρίς διάνυσμα (ASCII), 15 συχνότερες",
     f"""WITH {CATS},
         cw AS (SELECT cat, n, explode_outer(filter(split(lower(cat), '{PAT_ASCII}'), w -> w <> '')) AS word FROM cats),
         cv AS (SELECT cw.cat, cw.n, count(g.word) AS n_in_vocab FROM cw LEFT JOIN glove g ON cw.word = g.word GROUP BY cw.cat, cw.n)
         SELECT cat, n FROM cv WHERE n_in_vocab = 0 ORDER BY n DESC, cat LIMIT 15""")
show("vector_avg: δοκιμή στην κατηγορία «Coffee & Tea»",
     f"""WITH w AS (SELECT 'Coffee & Tea' AS cat, explode(filter(split(lower('Coffee & Tea'), '{PAT_ASCII}'), x -> x <> '')) AS word)
         SELECT cat, count(*) AS n_words, size(vector_avg(g.vec)) AS dim FROM w JOIN glove g ON w.word = g.word GROUP BY cat""")

Q_ONE = "(SELECT word, vec FROM glove WHERE word = 'pizza') q"
show("NEAREST BY: 11 πλησιέστεροι της «pizza» (το πρώτο είναι η ίδια)",
     f"""SELECT q.word AS word, n.word AS neighbor, vector_cosine_similarity(q.vec, n.vec) AS sim
         FROM {Q_ONE} JOIN glove n EXACT NEAREST 11 BY SIMILARITY vector_cosine_similarity(q.vec, n.vec)
         ORDER BY sim DESC, neighbor""")
show("ORDER BY ... LIMIT: 11 πλησιέστεροι της «pizza»",
     f"""SELECT q.word AS word, n.word AS neighbor, vector_cosine_similarity(q.vec, n.vec) AS sim
         FROM {Q_ONE} CROSS JOIN glove n ORDER BY sim DESC, neighbor LIMIT 11""")

with open(f"{RES}/q6_explore.txt", "w") as f:
    f.write("\n".join(out) + "\n")
print("EXPLORE_DONE")
spark.stop()
