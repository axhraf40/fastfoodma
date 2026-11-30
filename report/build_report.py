"""Construit report/rapport.html a partir des sorties (outputs/*.json, *.txt) et des captures,
puis Edge headless l'imprime en PDF (report/rapport.pdf) :

  python report/build_report.py
  msedge --headless --print-to-pdf=report/rapport.pdf report/rapport.html
"""
import html
import json
import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "outputs")


def j(name, default=None):
    p = os.path.join(OUT, name)
    return json.load(open(p, encoding="utf-8")) if os.path.exists(p) else (default if default is not None else {})


def txt(name, default=""):
    p = os.path.join(OUT, name)
    return open(p, encoding="utf-8", errors="replace").read() if os.path.exists(p) else default


def esc(s):
    return html.escape(str(s))


def table(rows, cols, headers=None, fmt=None):
    fmt = fmt or {}
    h = "".join(f"<th>{esc(c)}</th>" for c in (headers or cols))
    body = ""
    for r in rows:
        tds = ""
        for c in cols:
            v = r.get(c)
            if c in fmt and v is not None:
                v = fmt[c](v)
            tds += f"<td>{esc(v)}</td>"
        body += f"<tr>{tds}</tr>"
    return f"<table><thead><tr>{h}</tr></thead><tbody>{body}</tbody></table>"


def pre(s, cls=""):
    return f'<pre class="{cls}">{esc(s)}</pre>'


def img(name, caption, width="100%"):
    p = os.path.join(ROOT, "report", name)
    if not os.path.exists(p):
        return f'<p class="missing">[capture manquante : {esc(name)}]</p>'
    return f'<figure><img src="{name}" style="width:{width}"><figcaption>{esc(caption)}</figcaption></figure>'


money = lambda v: f"{v:,.2f}".replace(",", " ")
sec = lambda v: f"{v:.2f} s"

p1, p2, p3, bench = j("part1_cluster.json"), j("part2_rdd.json"), j("part3_sql.json"), j("part3_bench.json")
p5a, p5b = j("part5_verify_avant_redemarrage.json"), j("part5_verify_apres_redemarrage.json")
p6, p6c = j("part6_graphframes.json"), j("part6_compare.json")
restart = j("part5_restart_proof.json")

CSS = """
@page { size: A4; margin: 13mm 12mm 13mm 12mm; }
body { font-family: 'Segoe UI', Arial, sans-serif; font-size: 9.2pt; line-height: 1.38; color: #1d2330; }
h1 { font-size: 17pt; margin: 0 0 2pt; color: #12306b; }
h2 { font-size: 12.5pt; color: #12306b; border-bottom: 1.5px solid #12306b; padding-bottom: 2pt; margin: 12pt 0 5pt; break-after: avoid; }
h3 { font-size: 10pt; margin: 8pt 0 3pt; color: #23407e; break-after: avoid; }
p { margin: 3pt 0; text-align: justify; }
ul { margin: 2pt 0 4pt 14pt; padding: 0; } li { margin: 1pt 0; }
table { border-collapse: collapse; margin: 4pt 0; font-size: 8.3pt; break-inside: avoid; }
th, td { border: 1px solid #c9d1e0; padding: 2pt 5pt; text-align: left; }
th { background: #e8eef9; }
pre { background: #f5f7fb; border: 1px solid #dde3ee; padding: 4pt 6pt; font-size: 7pt; line-height: 1.22;
      white-space: pre-wrap; word-break: break-all; margin: 4pt 0; break-inside: avoid; }
code { font-family: Consolas, monospace; font-size: 8.3pt; background: #f1f3f8; padding: 0 2px; }
figure { margin: 5pt 0; text-align: center; break-inside: avoid; }
figure img { border: 1px solid #ccd; }
figcaption { font-size: 7.8pt; color: #555; margin-top: 2pt; }
.two { display: flex; gap: 8pt; } .two > * { flex: 1; min-width: 0; }
.meta { color: #555; font-size: 8.5pt; margin-bottom: 6pt; }
.note { background: #fff8e6; border-left: 3px solid #e0a400; padding: 3pt 6pt; margin: 4pt 0; }
.missing { color: #b00; }
.pb { break-before: page; }
"""


def build():
    s = []
    a = s.append
    a(f"<html><head><meta charset='utf-8'><title>Rapport FastFood.ma</title><style>{CSS}</style></head><body>")
    a("<h1>FastFood.ma : pipeline temps réel Spark / Kafka et analyse de graphes</h1>")
    a("<div class='meta'>Projet Écosystème Big Data 2, 5ème année EMSI, 2026-2027. Code, docker-compose et README : "
      "dépôt Git du binôme. Toutes les valeurs ci-dessous proviennent des exécutions réelles (dossier <code>outputs/</code>).</div>")

    # ------------------------------------------------------------------ Partie 1
    a("<h2>1. Mise en place du cluster et positionnement</h2>")
    a("<p>La pile est décrite dans <code>docker-compose.yml</code> : Kafka 3.8 en mode KRaft (topic <code>orders</code>, 3 partitions, "
      "créé par <code>kafka-init</code>), MinIO (bucket <code>lake</code>, créé par <code>minio-init</code>), un Spark Master et deux "
      "Workers Spark 3.5.3 (2 cœurs, 1,5 Go chacun) et un conteneur Jupyter qui héberge le driver PySpark. Une seule image "
      "(<code>docker/spark/Dockerfile</code>) est utilisée pour le Master, les Workers et Jupyter : Python, Java et les jars "
      "(Kafka, S3A, Delta, GraphFrames) sont ainsi identiques côté driver et côté executors.</p>")
    if p1:
        a(table([{"k": k, "v": p1.get(k)} for k in ["spark_version", "master", "app_name", "default_parallelism", "executor_hosts", "bucket_lake_exists"]],
                ["k", "v"], ["Propriété (SparkSession)", "Valeur obtenue"]))
    a("<div class='two'>" + img("captures/p1_spark_master_ui.png", "Spark Master UI : 2 Workers ALIVE, 4 cœurs") +
      img("captures/p1_minio_bucket.png", "Console MinIO : bucket lake") + "</div>")
    a("<h3>Rôles dans notre déploiement</h3><ul>"
      "<li><b>Driver</b> : le processus <code>spark-submit</code> lancé dans le conteneur <code>jupyter</code> (mode client). Il exécute notre "
      "programme, construit le DAG, le découpe en stages et tâches et les planifie ; il garde l'état des requêtes streaming.</li>"
      "<li><b>Cluster Manager</b> : le Spark Master standalone (<code>spark://spark-master:7077</code>). Il connaît les ressources des Workers "
      "et alloue les executors aux applications (<code>spark.cores.max</code>, <code>spark.executor.memory</code>).</li>"
      "<li><b>Executors</b> : un JVM par Worker et par application (<code>spark-worker-1</code>, <code>spark-worker-2</code>). Ils exécutent les tâches, "
      "gardent les partitions en cache et écrivent dans MinIO via S3A.</li>"
      "<li><b>SparkContext</b> (porté par la SparkSession) : point d'entrée qui se connecte au Master, crée les RDD/DataFrames et "
      "communique avec les executors ; <code>sc.defaultParallelism</code> = 4 = somme des cœurs alloués.</li></ul>")
    a("<h3>Deux limites de MapReduce/Hadoop corrigées par Spark</h3><ul>"
      "<li><b>Écriture disque entre chaque étape</b> : un job MapReduce matérialise ses résultats sur HDFS, une chaîne filtre → agrégat → jointure → "
      "classement coûte donc plusieurs jobs et passages disque. Spark garde les données intermédiaires en mémoire (<code>cache()</code> de "
      "<code>delivered</code> réutilisé par 3 calculs en Partie 2) et optimise tout le DAG d'un coup.</li>"
      "<li><b>Batch uniquement, forte latence</b> : MapReduce ne sait pas traiter un flux continu. Le suivi des commandes et des retards "
      "par ville exige du quasi temps réel : Structured Streaming lit Kafka par micro-batches de quelques secondes avec la même API que le batch.</li></ul>")

    # ------------------------------------------------------------------ Partie 2
    a("<h2>2. Traitement batch avec SparkCore (RDD)</h2>")
    a(f"<p><code>producer.py --mode file --n 50000</code> a produit {p2.get('total_events', '?')} événements (8 au 15/11/2026, ~5 % de retards et ~2 % de doublons), "
      "copiés dans <code>lake/bronze/history/</code>. Le fichier est lu par <code>sc.textFile()</code> puis <code>map(json.loads)</code>, filtré sur "
      "<code>DELIVERED</code>, et agrégé par ville : <code>reduceByKey</code> pour le CA et <code>aggregateByKey((0.0, 0), …)</code> qui calcule somme et "
      "nombre en un seul passage pour le panier moyen. Le top 5 utilise <code>takeOrdered(5, key=-n)</code>.</p>")
    if p2:
        a("<div class='two'><div>" + table(p2["ca_panier_par_ville"], ["city", "ca_mad", "nb_livrees", "panier_moyen"],
                                         ["Ville", "CA (MAD)", "Livrées", "Panier moyen"], {"ca_mad": money}) +
          "</div><div>" + table(p2["top5_restaurants"], ["restaurant_id", "nb_livrees"], ["Top 5 restaurants", "Commandes livrées"]) + "</div></div>")
        a("<h3>Lineage et évaluation paresseuse</h3>" + pre(p2["lineage_avg_basket"]))
    a("<p><b>Transformations (lazy)</b> : <code>textFile, map, filter, reduceByKey, aggregateByKey, mapValues</code> (et <code>cache</code>, qui ne fait que marquer le RDD). "
      "Elles ne font que construire le graphe de RDD. <b>Actions</b> : <code>count, collect, takeOrdered</code> ; chacune déclenche un job.</p>")
    a("<div class='two'>" + img("captures/p2_dag_job1_reduceByKey.png", "DAG du job reduceByKey (CA par ville) : 2 stages") +
      img("captures/p2_stages.png", "Stages de l'application Partie 2") + "</div>")
    a("<p><b>Stages et shuffle.</b> Chaque job qui contient un <code>reduceByKey</code>/<code>aggregateByKey</code> comporte 2 stages "
      "(4 jobs : count = 1 stage, puis 3 jobs à 2 stages). Le premier stage lit et parse le fichier, applique filter/map et une "
      "<i>pré-agrégation locale</i> (combiner) par partition ; la frontière de stage correspond au <b>shuffle</b> : les paires (ville, montant) "
      "sont redistribuées par hachage de la clé pour que toutes les valeurs d'une ville arrivent sur la même tâche (Shuffle Write 432 o, "
      "seulement 4 clés grâce à la pré-agrégation). Le second stage fusionne les agrégats partiels.</p>")
    a("<p><b>Tolérance aux pannes.</b> Un RDD ne contient pas les données mais la recette pour les recalculer (le lineage ci-dessus). Si un executor "
      "meurt, Spark recalcule seulement les partitions perdues en rejouant les transformations depuis la source (le fichier dans MinIO) ou depuis "
      "les fichiers de shuffle déjà écrits ; aucune réplication des données intermédiaires n'est nécessaire.</p>")

    # ------------------------------------------------------------------ Partie 3
    a("<h2>3. Spark SQL et DataFrames</h2>")
    a("<p>Les deux fichiers sont lus avec un schéma explicite (<code>StructType</code>, <code>src/common.py</code>) : pas de passe d'inférence, "
      "types garantis (<code>event_time</code> en <code>timestamp</code>). Le CA par ville a été recalculé avec l'API DataFrame puis en SQL "
      f"(<code>createOrReplaceTempView</code> + <code>spark.sql</code>) : résultats identiques à la Partie 2 (égalité vérifiée : {p3.get('df_equals_sql')}).</p>")
    if p3:
        cat = [r for r in p3["ca_categorie_ville"]]
        top_cat = {}
        for r in cat:
            top_cat.setdefault(r["city"], []).append(r)
        rows = [{"city": c, "c1": f"{v[0]['category']} ({money(v[0]['ca_mad'])})", "c2": f"{v[1]['category']} ({money(v[1]['ca_mad'])})",
                 "c3": f"{v[2]['category']} ({money(v[2]['ca_mad'])})"} for c, v in top_cat.items()]
        a("<h3>CA par catégorie et par ville (jointure avec le référentiel, top 3)</h3>" + table(rows, ["city", "c1", "c2", "c3"], ["Ville", "1ère catégorie", "2ème", "3ème"]))
        a(f"<p>Écriture Silver : <code>lake/silver/orders_history/</code> en Parquet partitionné par <code>city</code> ({p3['silver_rows']} lignes, "
          f"{p3['duplicates_removed']} doublons (order_id, status) supprimés, colonnes <code>category</code>, <code>distance_band</code> et <code>date</code> ajoutées).</p>")
    a("<h3>UDF Python contre when/otherwise</h3>")
    if bench:
        a(table([{"m": k, "med": v["median_s"], "runs": ", ".join(map(str, v["runs"]))} for k, v in bench.items()],
                ["m", "med", "runs"], ["Mesure (données en cache)", "Médiane (s)", "5 exécutions (s)"]))
    a("<p>Les deux versions donnent la même répartition (court/moyen/long). La version <code>when/otherwise</code> est plus rapide parce qu'elle reste "
      "une expression Catalyst : elle est compilée par Tungsten (whole-stage codegen) et s'exécute dans la JVM sur le format binaire interne. "
      "L'UDF Python est une boîte noire : le plan contient un opérateur <code>BatchEvalPython</code>, chaque ligne est sérialisée vers un worker Python, "
      "évaluée puis renvoyée, et Catalyst ne peut ni la simplifier ni pousser de filtre au travers.</p>")
    a("<h3>explain(True) de la jointure : plans logiques, Catalyst et stratégie physique</h3>")
    ex = txt("part3_explain.txt")
    m = re.search(r"== Optimized Logical Plan ==.*?(?=== Physical Plan ==)", ex, re.S)
    ph = re.search(r"== Physical Plan ==.*?(?=\n\n)", ex, re.S)
    a(pre((m.group(0) if m else "") + (ph.group(0) if ph else "")))
    a("<ul><li><b>Plan logique analysé</b> : jointure <code>Join Inner (restaurant_id = restaurant_id)</code> entre le filtre <code>status = DELIVERED</code> et la projection du référentiel, "
      "puis <code>Aggregate [city, category]</code> et <code>Sort</code>.</li>"
      "<li><b>Plan optimisé par Catalyst</b> : <i>predicate pushdown</i> (<code>isnotnull(restaurant_id)</code> ajouté des deux côtés, filtre poussé dans le <code>FileScan</code> : "
      "<code>PushedFilters: EqualTo(status,DELIVERED)</code>) et <i>column pruning</i> (seules 4 colonnes des commandes et 2 du référentiel sont lues).</li>"
      "<li><b>Stratégie physique</b> : <code>BroadcastHashJoin … BuildRight</code> : le référentiel (200 lignes, &lt; 10 Mo = <code>autoBroadcastJoinThreshold</code>) est diffusé à "
      "chaque executor, la grande table n'est pas shufflée. En forçant le seuil à -1, Spark choisit un <code>SortMergeJoin</code> (deux Exchange + deux Sort).</li></ul>")
    a("<div class='two'>" + img("captures/p3_sql_join_broadcast.png", "Spark UI (SQL) : BroadcastHashJoin, WholeStageCodegen") +
      img("captures/p3_sql_join_sortmerge.png", "Même requête, broadcast désactivé : SortMergeJoin") + "</div>")
    a("<h3>RDD, DataFrame et Dataset</h3>")
    if bench:
        r, d, q = bench.get("rdd_ca_par_ville", {}), bench.get("dataframe_ca_par_ville", {}), bench.get("sql_ca_par_ville", {})
        a(f"<p>Mesures sur le même calcul (CA par ville, données en cache, médiane de 5) : RDD {r.get('median_s')} s, DataFrame {d.get('median_s')} s, SQL {q.get('median_s')} s.</p>")
    a(table([
        {"c": "Typage", "r": "objets Python/JVM quelconques, aucun schéma", "d": "schéma (colonnes typées) vérifié à l'analyse ; lignes non typées à la compilation", "s": "typé à la compilation (Scala/Java seulement)"},
        {"c": "Optimisation", "r": "aucune : on exécute nos lambdas telles quelles", "d": "Catalyst (pushdown, pruning, choix de jointure) + Tungsten (codegen, format binaire)", "s": "Catalyst + Tungsten, mais lambdas opaques"},
        {"c": "PySpark", "r": "chaque ligne passe par un worker Python (sérialisation pickle)", "d": "exécution entièrement dans la JVM tant qu'il n'y a pas d'UDF", "s": "non disponible"},
        {"c": "Usage dans le projet", "r": "Partie 2, GraphX", "d": "Parties 3 à 6", "s": "-"},
    ], ["c", "r", "d", "s"], ["", "RDD", "DataFrame", "Dataset"]))
    a("<p>Le RDD est nettement plus lent en PySpark : <code>json.loads</code> et les lambdas s'exécutent en Python, et l'agrégat n'est pas optimisé ; le "
      "DataFrame et le SQL produisent exactement le même plan physique, d'où des temps équivalents.</p>")

    # ------------------------------------------------------------------ Partie 4
    a("<h2 class='pb'>4. Structured Streaming depuis Kafka</h2>")
    a("<p><code>producer.py --mode kafka --rate 20</code> publie 20 événements/s (clé = <code>order_id</code>, donc toutes les transitions d'une commande vont dans la même partition). "
      "<code>src/part4_streaming.py</code> lit le topic avec <code>readStream.format(\"kafka\")</code>, convertit <code>value</code> avec <code>from_json</code> et le schéma de la Partie 3, "
      "et démarre en parallèle : un sink console <i>append</i> du flux brut, un sink JSON Bronze (<code>lake/bronze/orders_raw/</code>, checkpoint <code>checkpoints/bronze_orders_raw</code>), "
      "un comptage par ville et statut en <i>complete</i> et un agrégat fenêtré de 5 min avec watermark de 10 min.</p>")
    con = txt("part4_console.log")
    batches = re.findall(r"-{40,}\nBatch: \d+\n-{40,}\n(?:\+.*\n)+(?:only showing.*\n)?", con)
    raw = [b for b in batches if "order_id" in b][1:3]
    cnt = [b for b in batches if "|status" in b and "count" in b and "window" not in b][-2:]
    a("<div class='two'><div>" + "".join(pre(b) for b in raw) + "</div><div>" + "".join(pre(b) for b in cnt) + "</div></div>")
    a(img("captures/p4_streaming_queries.png", "Spark UI : requêtes Structured Streaming actives", "80%"))
    late = txt("part4_late_events.log").splitlines()
    acc = [l for l in late if "accepte" in l]
    ign = [l for l in late if "IGNORE" in l]
    prod = [l for l in txt("producer_part4.log").splitlines() if "LATE" in l and "retard_min=1" in l and float(l.split("retard_min=")[1]) > 13]
    prog = [json.loads(l) for l in txt("part4_progress.jsonl").splitlines() if l.strip()]
    dropped = sum(op.get("numRowsDroppedByWatermark", 0) for p in prog if p.get("name") == "p4_watermark_window" for op in p.get("stateOperators", []))
    a("<h3>Watermark de 10 minutes : sort d'un événement arrivé avec 15 minutes de retard</h3>")
    a("<p>Le watermark vaut <code>max(event_time vu) - 10 min</code> et n'avance qu'à la fin de chaque micro-batch. Un événement dont "
      "<code>event_time</code> est inférieur au watermark courant est <b>trop tard</b> : il est écarté par l'opérateur à état (il ne modifie plus aucune fenêtre, "
      "dont l'état a pu être purgé), mais il reste visible dans les sinks sans état (console brute, Bronze). Extraits de nos logs :</p>")
    a(pre("\n".join((prod[:1]) + (ign[:3]) + (acc[-1:]))))
    a(f"<p>Sur l'exécution : {len(ign)} événements reçus après le watermark ont été ignorés par l'agrégat fenêtré et {len(acc)} événements en retard "
      f"(moins de 10 min) ont été acceptés et ont mis à jour leur fenêtre ; la métrique Spark <code>numRowsDroppedByWatermark</code> cumule {dropped} lignes écartées.</p>")
    a("<h3>Modèle d'exécution</h3><ul>"
      "<li><b>Source → transformation → sink (table infinie)</b> : le topic est vu comme une table à laquelle chaque message ajoute une ligne. "
      "La requête est écrite comme une requête batch sur cette table ; Spark l'exécute incrémentalement et écrit dans le sink le résultat (ou sa variation).</li>"
      "<li><b>Micro-batch</b> (<code>trigger(processingTime='10 seconds')</code>, utilisé ici) : toutes les 10 s, Spark lit les nouveaux offsets, exécute un petit job et "
      "commit dans le checkpoint ; latence de l'ordre de la seconde, toutes les opérations (agrégats, jointures, watermark) sont supportées et l'exactly-once est possible. "
      "<b>Continu</b> (<code>trigger(continuous='1 second')</code>) : des tâches longues traitent chaque enregistrement dès son arrivée (latence ~1 ms), mais seulement map/filter "
      "(pas d'agrégation) et garantie at-least-once.</li>"
      "<li><b>Modes de sortie</b> : <i>append</i> écrit seulement les nouvelles lignes définitives (flux brut, fenêtres fermées par le watermark) ; <i>update</i> écrit les lignes "
      "du résultat modifiées depuis le dernier batch (fenêtres en cours) ; <i>complete</i> réécrit toute la table résultat à chaque batch (comptage ville × statut, "
      "possible car le résultat est petit).</li></ul>")

    # ------------------------------------------------------------------ Partie 5
    a("<h2>5. Pipeline de production Spark-Kafka</h2>")
    a("<p><code>src/part5_pipeline.py</code> lit <code>orders</code> depuis le début (<code>startingOffsets=earliest</code> au premier lancement, <code>maxOffsetsPerTrigger=5000</code>), "
      "puis : (1) filtre les clés nulles, pose <code>withWatermark('event_time','10 minutes')</code> et <code>dropDuplicates(['order_id','status'])</code> ; "
      "(2) joint le flux au référentiel statique (jointure stream-static, broadcast) et ajoute <code>distance_band</code> ; (3) écrit le Silver Parquet "
      "<code>lake/silver/orders_clean/</code> partitionné par <code>city</code> et <code>date</code> ; (4) calcule par ville une fenêtre <i>tumbling</i> 10 min (commandes, CA), "
      "une fenêtre <i>sliding</i> 10/5 min (taux d'annulation) et une <code>session_window</code> de 5 min d'inactivité par <code>courier_id</code> ; (5) écrit les KPI tumbling en "
      "Delta Lake dans <code>lake/gold/kpi_city_10min/</code>. Pour obtenir des fenêtres fermées en quelques minutes, le producteur tourne ici avec <code>--accel 5</code> "
      "(l'horloge métier avance 5 fois plus vite ; les retards et doublons sont inchangés).</p>")
    a("<div class='note'>Avec <code>dropDuplicates(['order_id','status'])</code> la clé ne contient pas <code>event_time</code> : l'état de dédoublonnage n'est jamais purgé "
      "(croissance bornée ici par la durée de la démo). En production on utiliserait <code>dropDuplicatesWithinWatermark</code> (Spark 3.5), qui purge l'état au-delà du watermark.</div>")
    for d, label in [(p5b or p5a, "")]:
        if d:
            a("<h3>Gold Delta : relecture batch et DESCRIBE HISTORY</h3>")
            a(table(d.get("gold_sample", [])[:8], ["window_start", "window_end", "city", "nb_commandes", "nb_livrees", "ca_mad", "nb_evenements"],
                    ["Début fenêtre", "Fin", "Ville", "Commandes", "Livrées", "CA (MAD)", "Évén."]))
            hist = d.get("delta_history", [])
            a(table(hist[:6] + ([{"version": "…"}] if len(hist) > 7 else []) + hist[-1:], ["version", "timestamp", "operation", "operationParameters"],
                    ["version", "timestamp", "operation", "operationParameters"],
                    {"operationParameters": lambda v: v[:95]}))
            a(f"<p>La table compte {d.get('gold_rows')} fenêtres (ville × 10 min) et {len(hist)} versions : chaque micro-batch qui ferme des fenêtres produit une "
              "transaction <code>STREAMING UPDATE</code> (mode Append) portant l'identifiant de la requête et l'<code>epochId</code>, ce qui permet à Delta d'ignorer un batch rejoué.</p>")
            for name, cols, hdr in [("cancel_rate_sliding_sample", ["window_start", "window_end", "city", "nb_creees", "nb_annulees", "taux_annulation"], ["Début", "Fin", "Ville", "Créées", "Annulées", "Taux"]),
                                    ("courier_sessions_sample", ["courier_id", "city", "session_start", "session_end", "nb_evenements", "duree_session_min"], ["Livreur", "Ville", "Début session", "Fin", "Évén.", "Durée (min)"])]:
                if d.get(name):
                    a(table(d[name][:5], cols, hdr))
    a("<h3>Offsets, checkpoint et consumer group : arrêt puis reprise</h3>")
    if restart:
        a(f"<p>Protocole : premier lancement ({restart.get('run1')}), arrêt propre (<code>query.stop()</code>), producteur laissé seul pendant 2 minutes, puis redémarrage. "
          "Le premier micro-batch après redémarrage repart exactement des offsets du dernier batch commité avant l'arrêt :</p>")
        a(pre(restart.get("text", "")))
    a(pre(txt("part5_checkpoint_offsets.txt")))
    a(pre(txt("part5_consumer_group_pendant_arret.txt").strip() + "\n\n" + txt("part5_consumer_group_apres.txt").strip()))
    if p5a and p5b:
        a(table([{"t": "Avant redémarrage", "s": p5a["silver_rows"], "d": p5a["silver_distinct_order_status"], "x": p5a["silver_duplicates"], "k": p5a["kafka_total_messages"], "g": p5a["gold_rows"]},
                 {"t": "Après redémarrage", "s": p5b["silver_rows"], "d": p5b["silver_distinct_order_status"], "x": p5b["silver_duplicates"], "k": p5b["kafka_total_messages"], "g": p5b["gold_rows"]}],
                ["t", "s", "d", "x", "k", "g"], ["", "Lignes Silver", "Distinct (order_id, status)", "Doublons", "Messages Kafka", "Fenêtres Gold"]))
    a("<p><b>Lecture.</b> Spark n'utilise pas les offsets commités dans Kafka : il lit les partitions en mode <i>assign</i> et la vérité est dans le checkpoint "
      "(<code>offsets/N</code> écrit <i>avant</i> le batch N, <code>commits/N</code> écrit <i>après</i> son succès). Nous recopions les offsets traités dans le groupe "
      "<code>fastfood-pipeline</code> (listener <code>StreamingQueryListener</code>) uniquement pour l'observabilité : <code>kafka-consumer-groups.sh --describe</code> montre "
      "alors le LAG accumulé pendant l'arrêt puis résorbé après la reprise, et les CURRENT-OFFSET coïncident avec le dernier fichier <code>offsets/</code>.</p>")
    a("<h3>Garantie exactly-once</h3><ul>"
      "<li><b>Source rejouable</b> : Kafka conserve les messages ; un batch est défini par une plage d'offsets fixe, relisible à l'identique.</li>"
      "<li><b>Checkpoint (write-ahead log)</b> : la plage est enregistrée dans <code>offsets/</code> avant traitement, l'état (dédoublonnage, fenêtres) dans <code>state/</code>, "
      "et <code>commits/</code> après succès. Après un crash, Spark rejoue le dernier batch non commité avec exactement la même plage.</li>"
      "<li><b>Sink idempotent ou transactionnel</b> : le sink fichier Parquet ne rend visibles que les fichiers listés dans <code>_spark_metadata</code> pour un batch donné, "
      "et Delta Lake commite chaque batch comme une transaction atomique identifiée par (queryId, epochId) : rejouer le batch N ne l'écrit pas deux fois.</li>"
      "<li><b>Le sink console</b> n'a ni journal ni transaction : un batch rejoué est réaffiché, un affichage interrompu ne peut pas être annulé ; il n'offre donc qu'un "
      "at-least-once, adapté au débogage seulement.</li></ul>")

    # ------------------------------------------------------------------ Partie 6
    a("<h2 class='pb'>6. Analyse de graphes avec GraphX et GraphFrames</h2>")
    if p6:
        a("<p><b>Modèle.</b> À partir des commandes Silver (historique batch + flux streaming, dédoublonnées sur (order_id, status)) et de <code>restaurants.json</code>, "
          "chaque commande est ramenée à une ligne (statut final, livreur, horodatage de création). Sommets : <code>customer:</code>, <code>order:</code>, <code>restaurant:</code>, "
          "<code>courier:</code> (identifiant préfixé par type, pas de collision). Arêtes : <code>customer → order</code> (PLACED), <code>order → restaurant</code> (FROM_RESTAURANT), "
          "<code>order → courier</code> (HANDLED_BY), avec ville, statut final et horodatage.</p>")
        q = p6.get("qualite", {})
        a(table([{"k": "Sommets", "v": p6["nb_sommets"], "d": ", ".join(f"{k}={v}" for k, v in p6["sommets_par_type"].items())},
                 {"k": "Arêtes", "v": p6["nb_aretes"], "d": ", ".join(f"{k}={v}" for k, v in p6["aretes_par_type"].items())},
                 {"k": "Contrôle des clés", "v": "", "d": f"customer null={q.get('customer_null')}, restaurant null={q.get('restaurant_null')}, livreur absent après prise en charge={q.get('courier_null_apres_prise_en_charge')}, restaurants hors référentiel={q.get('restaurants_hors_referentiel')}, arêtes orphelines={p6.get('aretes_orphelines')}"}],
                ["k", "v", "d"], ["", "Nombre", "Détail"]))
        a("<h3>GraphFrames : degrés et motifs</h3><div class='two'><div>" +
          table(p6["top_restaurants"][:5], ["label", "city", "category", "inDegree"], ["Restaurant", "Ville", "Catégorie", "Commandes (inDegree)"]) + "</div><div>" +
          table(p6["top_livreurs"][:5], ["label", "city", "inDegree"], ["Livreur", "Ville", "Commandes (inDegree)"]) + "</div></div>")
        a(f"<p>Motifs <code>find('(c)-[e1]->(o); (o)-[e2]->(r)')</code> filtré sur PLACED/FROM_RESTAURANT : {p6['motif_client_commande_restaurant']} parcours client → commande → restaurant ; "
          f"<code>find('(o)-[e]->(l)')</code> filtré sur HANDLED_BY : {p6['motif_commande_livreur']} parcours commande → livreur.</p>")
        a(table(p6["motifs_par_ville"], ["city", "parcours_client_resto", "clients", "restaurants", "livrees", "annulees", "livreurs", "commandes_par_livreur"],
                ["Ville", "Client→cmd→resto", "Clients", "Restaurants", "Livrées", "Annulées", "Livreurs", "Cmd / livreur"]))
        a("<p><b>Concentrations à vérifier</b> (z-score &gt; 3 dans la ville de l'entité) :</p>" +
          table(p6["concentrations"][:8], ["entite", "city", "id", "n", "zscore"], ["Type", "Ville", "Entité", "Commandes", "z-score"]))
    a(img("figures/p6_livreurs_par_ville.png", "Commandes prises en charge par livreur, par ville (en rouge : livreur très au-dessus de la médiane)"))
    a("<div class='two'>" + img("figures/p6_motif_livreur.png", "Motif client → commande → restaurant / commande → livreur autour du livreur le plus central") +
      img("figures/p6_motifs_par_ville.png", "Lecture par ville des motifs") + "</div>")
    gx = txt("part6_graphx.txt")
    if p6c:
        a("<h3>GraphX (Scala) : degrés, composantes connexes, PageRank</h3>")
        a("<p><code>graphx/GraphXAnalysis.scala</code> relit les mêmes Parquet (<code>gold/graph_analysis/vertices</code>, <code>edges</code>), attribue à chaque identifiant "
          "texte un <code>VertexId</code> Long unique par <code>zipWithUniqueId</code> (pas de hachage, donc pas de collision), joint les arêtes sur cette table de correspondance et crée "
          "<code>Graph(verticesRDD, edgesRDD)</code>. Il calcule <code>degrees/inDegrees/outDegrees</code>, <code>connectedComponents()</code> et <code>pageRank(0.001)</code>.</p>")
        comp = p6c.get("composantes", {})
        a(f"<p>Composantes connexes : {comp.get('nombre')} ; tailles des plus grandes : {comp.get('plus_grandes')}. Une commande relie toujours un client, un restaurant et "
          "souvent un livreur d'une même ville : les villes forment des composantes séparées (aucun client ni livreur partagé entre villes), et les petites composantes "
          "correspondent à des restaurants sans commande.</p>")
        rows = []
        for t, lst in p6c.get("pagerank_top_par_type", {}).items():
            if t != "order":
                rows += [{"t": t, **r} for r in lst[:3]]
        a(table(rows, ["t", "id", "city", "pagerank"], ["Type", "Sommet", "Ville", "PageRank"]))
        c = p6c.get("comparaison", {})
        a("<h3>Comparaison GraphX / GraphFrames (sous-ensemble identique : arêtes de Rabat)</h3>")
        a(table([{"k": "Sommets (GraphFrames / GraphX)", "v": f"{c.get('sommets_graphframes')} / {c.get('sommets_graphx')}"},
                 {"k": "Somme des degrés (GraphFrames / GraphX)", "v": f"{c.get('somme_degres_gf')} / {c.get('somme_degres_gx')}"},
                 {"k": "Sommets dont le degré diffère", "v": f"{c.get('ecarts_degree')} (in : {c.get('ecarts_in')}, out : {c.get('ecarts_out')})"},
                 {"k": "Degrés Rabat : GraphFrames", "v": sec(p6c['timings_graphframes'].get('gf_degrees_subset_rabat', 0))},
                 {"k": "Degrés Rabat : GraphX (construction du graphe exclue)", "v": sec(p6c['timings_graphx'].get('graphx_degrees_subset_rabat', 0))},
                 {"k": "Degrés graphe complet : GraphFrames / GraphX", "v": f"{sec(p6c['timings_graphframes'].get('gf_degrees_full', 0))} / {sec(p6c['timings_graphx'].get('graphx_degrees_full', 0))}"},
                 {"k": "GraphX connectedComponents / pageRank", "v": f"{sec(p6c['timings_graphx'].get('graphx_connected_components', 0))} / {sec(p6c['timings_graphx'].get('graphx_pagerank', 0))}"}],
                ["k", "v"], ["Mesure", "Résultat"]))
        a("<p><b>Différences de programmation.</b> GraphFrames manipule des DataFrames (<code>id</code>, <code>src</code>, <code>dst</code>, identifiants texte libres) : les degrés "
          "sont des <code>groupBy</code> optimisés par Catalyst, les motifs <code>find()</code> sont traduits en jointures, et tout s'écrit en PySpark. GraphX est une API Scala sur RDD : "
          "il impose des <code>VertexId</code> Long (d'où l'étape de correspondance), stocke le graphe partitionné (EdgePartition) et offre le modèle Pregel "
          "(<code>aggregateMessages</code>) sur lequel reposent PageRank et les composantes ; il n'a pas de recherche de motifs déclarative. Les degrés sont identiques "
          "sur le sous-ensemble ; les écarts de temps reflètent surtout la construction des structures (index, jointures) et l'environnement local partagé.</p>")
    a("<h3>Versions et limites d'interprétation</h3>")
    a("<p>GraphFrames <b>0.8.4-spark3.5-s_2.12</b> (dépôt spark-packages, compatible Spark 3.5 / Scala 2.12 ; module Python embarqué dans le jar et ajouté au "
      "<code>PYTHONPATH</code>), GraphX inclus dans Spark 3.5.3 ; checkpoint obligatoire pour certains algorithmes GraphFrames (<code>sc.setCheckpointDir</code>). "
      "Les données sont simulées : le générateur force volontairement un livreur (L-MAR-03) et un client (C-00777) très actifs, que l'analyse retrouve. Une forte centralité "
      "ou un z-score élevé signale une <b>concentration à vérifier</b> (livreur surchargé, client professionnel, restaurant populaire), pas une preuve de fraude ni de retard : "
      "le PageRank d'un restaurant reflète surtout son volume de commandes, et le graphe ne contient ni la durée de livraison ni la géographie fine.</p>")

    # ------------------------------------------------------------------ Lake
    a("<h2>Annexe : contenu du lac (mc ls --recursive local/lake/, extrait)</h2>")
    ls = txt("mc_ls_recursive_lake.txt").splitlines()
    keep, seen = [], {}
    for l in ls:
        k = "/".join(l.split()[-1].split("/")[:3]) if l.strip() else ""
        seen[k] = seen.get(k, 0) + 1
        if seen[k] <= 2:
            keep.append(l)
    summary = "\n".join(f"{k:45s} {v:6d} objets" for k, v in seen.items() if k)
    a(pre(summary))
    a(pre("\n".join(keep[:60])))
    a(img("captures/p5_minio_lake.png", "Console MinIO : couches bronze / silver / gold / checkpoints", "80%"))
    a("</body></html>")
    return "\n".join(s)


if __name__ == "__main__":
    with open(os.path.join(ROOT, "report", "rapport.html"), "w", encoding="utf-8") as f:
        f.write(build())
    print("report/rapport.html ecrit")
