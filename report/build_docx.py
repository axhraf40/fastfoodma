"""Genere report/Rapport_FastFood_BigData.docx dans le style du rapport GymBuddy
(page de garde, styles, en-tete et pied de page repris du modele), a partir des sorties
reelles du projet (outputs/*.json|txt|log) et des captures (report/captures, report/figures).

Usage : python report/build_docx.py <modele.docx>
Ensuite scripts/word_finalize.ps1 met a jour la table des matieres et exporte le PDF via Word.
"""
import io
import json
import os
import re
import shutil
import struct
import sys
import zipfile
from xml.sax.saxutils import escape

from PIL import Image

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "outputs")
TEMPLATE = sys.argv[1] if len(sys.argv) > 1 else "modele.docx"
DEST = os.path.join(ROOT, "report", "Rapport_FastFood_BigData.docx")

STUDENTS = os.environ.get("FF_STUDENTS", "BOUHMALA Achraf").split("|")
SUPERVISOR = os.environ.get("FF_SUPERVISOR", "")


# ----------------------------------------------------------------------------- donnees
def j(name):
    p = os.path.join(OUT, name)
    return json.load(open(p, encoding="utf-8")) if os.path.exists(p) else {}


def txt(name):
    p = os.path.join(OUT, name)
    return open(p, encoding="utf-8", errors="replace").read() if os.path.exists(p) else ""


def fr(v, d=2):
    s = f"{v:,.{d}f}".replace(",", "\u202f").replace(".", ",")
    return s


def n(v):
    return f"{v:,}".replace(",", "\u202f")


P1, P2, P3, BENCH = j("part1_cluster.json"), j("part2_rdd.json"), j("part3_sql.json"), j("part3_bench.json")
P5A, P5B = j("part5_verify_avant_redemarrage.json"), j("part5_verify_apres_redemarrage.json")
P6, P6C = j("part6_graphframes.json"), j("part6_compare.json")

# ----------------------------------------------------------------------------- XML helpers
RPR = '<w:rPr><w:lang w:val="fr-FR"/></w:rPr>'
_bm = [1000]


def run(text, bold=False, italic=False, code=False, size=None):
    props = ""
    if code:
        props += '<w:rFonts w:ascii="Courier New" w:hAnsi="Courier New" w:cs="Courier New"/>'
    if bold:
        props += "<w:b/><w:bCs/>"
    if italic:
        props += "<w:i/><w:iCs/>"
    sz = size or (19 if code else None)
    if sz:
        props += f'<w:sz w:val="{sz}"/><w:szCs w:val="{sz}"/>'
    props += '<w:lang w:val="fr-FR"/>'
    return f'<w:r><w:rPr>{props}</w:rPr><w:t xml:space="preserve">{escape(text)}</w:t></w:r>'


def rich(s):
    """Mini-markup : `code`, **gras**."""
    out = []
    for part in re.split(r"(`[^`]+`|\*\*[^*]+\*\*)", s):
        if not part:
            continue
        if part.startswith("`"):
            out.append(run(part[1:-1], code=True))
        elif part.startswith("**"):
            out.append(run(part[2:-2], bold=True))
        else:
            out.append(run(part))
    return "".join(out)


def para(s, keep=False, line=None):
    """line=None : corps des chapitres (15 pt exact) ; 600 (Resume/Abstract) ou 480 (introduction et conclusion generales)."""
    kn = "<w:keepNext/>" if keep else ""
    sp = f'w:line="{line}" w:lineRule="auto"' if line else 'w:line="300" w:lineRule="exact"'
    return (f'<w:p><w:pPr>{kn}<w:spacing w:after="140" {sp}/><w:jc w:val="both"/>{RPR}</w:pPr>'
            f"{rich(s)}</w:p>")


def bullets(items):
    return "".join(
        f'<w:p><w:pPr><w:pStyle w:val="ListParagraph"/><w:numPr><w:ilvl w:val="0"/><w:numId w:val="{BULLET_NUM}"/></w:numPr>'
        f'<w:spacing w:after="80" w:line="300" w:lineRule="exact"/><w:jc w:val="both"/>{RPR}</w:pPr>{rich(i)}</w:p>' for i in items)


def bookmark(inner):
    _bm[0] += 1
    i = _bm[0]
    return f'<w:bookmarkStart w:id="{i}" w:name="_TocFF{i}"/>{inner}<w:bookmarkEnd w:id="{i}"/>'


_AFTER_CHAPTER = [False]


def h1(title, chapter=None, page_break=True):
    pb = '<w:p><w:r><w:br w:type="page"/></w:r></w:p>' if page_break else ""
    if chapter:
        # page de titre du chapitre : espaceur (saut de page + 230 pt) puis titre centre ;
        # le contenu commence a la page suivante (voir h2)
        _AFTER_CHAPTER[0] = True
        pb = '<w:p><w:pPr><w:pageBreakBefore/><w:spacing w:line="4600" w:lineRule="exact"/></w:pPr></w:p>'
        inner = (f'<w:r><w:rPr><w:sz w:val="48"/><w:szCs w:val="48"/><w:lang w:val="fr-FR"/></w:rPr><w:t>Chapitre {chapter}</w:t></w:r>'
                 f'<w:r><w:rPr><w:sz w:val="48"/><w:szCs w:val="48"/><w:lang w:val="fr-FR"/></w:rPr><w:br/><w:t>{escape(title)}</w:t></w:r>')
        return (pb + '<w:p><w:pPr><w:pStyle w:val="Heading1"/><w:spacing w:before="0" w:after="0" w:line="600" w:lineRule="auto"/>'
                f'<w:jc w:val="center"/><w:rPr><w:sz w:val="48"/><w:szCs w:val="48"/><w:lang w:val="fr-FR"/></w:rPr></w:pPr>{bookmark(inner)}</w:p>')
    return pb + f'<w:p><w:pPr><w:pStyle w:val="Heading1"/>{RPR}</w:pPr>{bookmark(run(title))}</w:p>'


def h2(title):
    pbb = "<w:pageBreakBefore/>" if _AFTER_CHAPTER[0] else ""
    _AFTER_CHAPTER[0] = False
    return f'<w:p><w:pPr><w:pStyle w:val="Heading2"/>{pbb}{RPR}</w:pPr>{bookmark(run(title))}</w:p>'


def plain_title(title):
    return (f'<w:p><w:pPr><w:spacing w:after="300"/>{RPR}</w:pPr><w:r><w:rPr><w:b/><w:bCs/><w:sz w:val="32"/><w:szCs w:val="32"/>'
            f'<w:lang w:val="fr-FR"/></w:rPr><w:t xml:space="preserve">{escape(title)}</w:t></w:r></w:p>')


FIG, TAB = [0], [0]


def caption(kind, text):
    if kind == "fig":
        FIG[0] += 1
        label, style, sp = f"Figure {FIG[0]} : {text}", "Lgendefigure", 'w:after="220"'
    else:
        TAB[0] += 1
        label, style, sp = f"Tableau {TAB[0]} : {text}", "Lgendetableau", 'w:before="80" w:after="220"'
    return f'<w:p><w:pPr><w:pStyle w:val="{style}"/><w:spacing {sp}/><w:jc w:val="center"/>{RPR}</w:pPr>{bookmark(run(label))}</w:p>'


IMAGES = []  # (rid, nom, octets)


def image_xml(path, width_cm, crop=None):
    im = Image.open(path)
    if crop:
        im = im.crop(crop)
    buf = io.BytesIO()
    im.save(buf, "PNG", optimize=True)
    rid = f"rIdFF{len(IMAGES) + 1}"
    name = f"ff_{len(IMAGES) + 1}.png"
    IMAGES.append((rid, name, buf.getvalue()))
    cx = int(width_cm * 360000)
    cy = int(cx * im.height / im.width)
    pid = 3000 + len(IMAGES)
    return (f'<w:drawing><wp:inline distT="0" distB="0" distL="0" distR="0"><wp:extent cx="{cx}" cy="{cy}"/>'
            f'<wp:effectExtent l="0" t="0" r="0" b="0"/><wp:docPr id="{pid}" name="{name}"/><wp:cNvGraphicFramePr>'
            '<a:graphicFrameLocks xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" noChangeAspect="1"/></wp:cNvGraphicFramePr>'
            '<a:graphic xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"><a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">'
            f'<pic:pic xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture"><pic:nvPicPr><pic:cNvPr id="{pid}" name="{name}"/><pic:cNvPicPr/></pic:nvPicPr>'
            f'<pic:blipFill><a:blip r:embed="{rid}"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill><pic:spPr><a:xfrm><a:off x="0" y="0"/>'
            f'<a:ext cx="{cx}" cy="{cy}"/></a:xfrm><a:prstGeom prst="rect"><a:avLst/></a:prstGeom>'
            '<a:ln w="6350"><a:solidFill><a:srgbClr val="BFBFBF"/></a:solidFill></a:ln></pic:spPr></pic:pic></a:graphicData></a:graphic></wp:inline></w:drawing>')


def figure(rel, text, width_cm=15.5, crop=None):
    p = os.path.join(ROOT, "report", rel)
    if not os.path.exists(p):
        return para(f"[capture manquante : {rel}]")
    return (f'<w:p><w:pPr><w:keepNext/><w:spacing w:before="120" w:after="60"/><w:jc w:val="center"/></w:pPr>'
            f'<w:r>{image_xml(p, width_cm, crop)}</w:r></w:p>' + caption("fig", text))


def figures_side(items, text):
    """Deux images cote a cote dans un tableau sans bordure, une seule legende."""
    w = 4535
    cells = ""
    for rel, crop in items:
        p = os.path.join(ROOT, "report", rel)
        cells += (f'<w:tc><w:tcPr><w:tcW w:w="{w}" w:type="dxa"/></w:tcPr><w:p><w:pPr><w:keepNext/><w:jc w:val="center"/></w:pPr>'
                  f'<w:r>{image_xml(p, 7.7, crop)}</w:r></w:p></w:tc>')
    return (f'<w:tbl><w:tblPr><w:tblW w:w="{2 * w}" w:type="dxa"/><w:jc w:val="center"/><w:tblLayout w:type="fixed"/></w:tblPr>'
            f'<w:tblGrid><w:gridCol w:w="{w}"/><w:gridCol w:w="{w}"/></w:tblGrid><w:tr><w:trPr><w:cantSplit/></w:trPr>{cells}</w:tr></w:tbl>'
            + caption("fig", text))


BORDER = ''.join(f'<w:{s} w:val="single" w:sz="4" w:space="0" w:color="8C8C8C"/>' for s in ("top", "left", "bottom", "right"))


def table(headers, rows, widths, text=None, size=20):
    total = sum(widths)

    def cell(v, w, head=False):
        shade = '<w:shd w:val="clear" w:color="auto" w:fill="DCE4EE"/>' if head else ""
        r = run(str(v), bold=head, size=size)
        return (f'<w:tc><w:tcPr><w:tcW w:w="{w}" w:type="dxa"/><w:tcBorders>{BORDER}</w:tcBorders>{shade}<w:vAlign w:val="center"/></w:tcPr>'
                f'<w:p><w:pPr><w:keepNext/><w:spacing w:line="260" w:lineRule="exact"/>{RPR}</w:pPr>{r}</w:p></w:tc>')

    x = (f'<w:tbl><w:tblPr><w:tblW w:w="{total}" w:type="dxa"/><w:jc w:val="center"/><w:tblLayout w:type="fixed"/>'
         '<w:tblCellMar><w:top w:w="60" w:type="dxa"/><w:left w:w="100" w:type="dxa"/><w:bottom w:w="60" w:type="dxa"/><w:right w:w="100" w:type="dxa"/></w:tblCellMar>'
         '</w:tblPr><w:tblGrid>' + "".join(f'<w:gridCol w:w="{w}"/>' for w in widths) + "</w:tblGrid>")
    x += '<w:tr><w:trPr><w:cantSplit/><w:tblHeader/></w:trPr>' + "".join(cell(h, w, True) for h, w in zip(headers, widths)) + "</w:tr>"
    for r in rows:
        x += '<w:tr><w:trPr><w:cantSplit/></w:trPr>' + "".join(cell(v, w) for v, w in zip(r, widths)) + "</w:tr>"
    x += "</w:tbl>"
    return x + (caption("tab", text) if text else '<w:p><w:pPr><w:spacing w:after="60"/></w:pPr></w:p>')


def console(text, title=None, size=15):
    """Sortie console reproduite telle quelle (police a chasse fixe, fond gris clair)."""
    lines = text.rstrip("\n").split("\n")
    ps = ""
    for i, l in enumerate(lines):
        kn = "<w:keepNext/>" if i < len(lines) - 1 and len(lines) < 30 else ""
        ps += (f'<w:p><w:pPr>{kn}<w:spacing w:after="0" w:line="{size * 11}" w:lineRule="exact"/></w:pPr>'
               f'<w:r><w:rPr><w:rFonts w:ascii="Courier New" w:hAnsi="Courier New" w:cs="Courier New"/><w:sz w:val="{size}"/><w:szCs w:val="{size}"/>'
               f'<w:lang w:val="fr-FR"/></w:rPr><w:t xml:space="preserve">{escape(l) or " "}</w:t></w:r></w:p>')
    x = ('<w:tbl><w:tblPr><w:tblW w:w="9071" w:type="dxa"/><w:tblLayout w:type="fixed"/>'
         '<w:tblCellMar><w:top w:w="80" w:type="dxa"/><w:left w:w="120" w:type="dxa"/><w:bottom w:w="80" w:type="dxa"/><w:right w:w="120" w:type="dxa"/></w:tblCellMar>'
         '</w:tblPr><w:tblGrid><w:gridCol w:w="9071"/></w:tblGrid><w:tr><w:tc><w:tcPr><w:tcW w:w="9071" w:type="dxa"/>'
         f'<w:tcBorders>{BORDER}</w:tcBorders><w:shd w:val="clear" w:color="auto" w:fill="F2F4F7"/></w:tcPr>{ps}</w:tc></w:tr></w:tbl>')
    return x + (caption("fig", title) if title else '<w:p><w:pPr><w:spacing w:after="60"/></w:pPr></w:p>')


def cg(name):
    rows = []
    for l in txt(name).splitlines():
        if l.startswith("Consumer group") or not l.strip():
            if l.strip():
                rows.append(l.strip())
            continue
        rows.append("".join(f"{c:<19}" for c in l.split()[:6]).rstrip())
    return chr(10).join(rows)


def toc(instr, title):
    return (plain_title(title) +
            f'<w:p><w:pPr><w:pStyle w:val="TOC1"/><w:spacing w:line="360" w:lineRule="auto"/></w:pPr>'
            f'<w:r><w:fldChar w:fldCharType="begin" w:dirty="true"/></w:r><w:r><w:instrText xml:space="preserve"> {instr} </w:instrText></w:r>'
            '<w:r><w:fldChar w:fldCharType="separate"/></w:r><w:r><w:t>Mettre a jour le champ (F9).</w:t></w:r>'
            '<w:r><w:fldChar w:fldCharType="end"/></w:r></w:p>')


PB = '<w:p><w:r><w:br w:type="page"/></w:r></w:p>'


def rpara(t):
    return para(t, line=600)


def gpara(t):
    return para(t, line=480)
BULLET_NUM = "1"


# ----------------------------------------------------------------------------- contenu
def body():
    b = []
    a = b.append
    tot = P2.get("total_events", 50000)
    ca = {r["city"]: r for r in P2.get("ca_panier_par_ville", [])}

    # ---------------- Resume / Abstract
    a(plain_title("Résumé"))
    a(rpara("FastFood.ma est une plateforme fictive de livraison de repas à Casablanca, Rabat, Marrakech et Tanger. Ce projet construit le "
           "pipeline qui suit ses commandes en continu : un générateur Python publie les changements d'état des commandes dans Kafka, "
           "Spark les traite et les range dans un Data Lake MinIO en trois couches (Bronze en JSON, Silver en Parquet, Gold en Delta Lake)."))
    a(rpara(f"Sur un historique de {n(tot)} événements, nous calculons le chiffre d'affaires et le panier moyen par ville avec l'API RDD, puis avec "
           "les DataFrames et le SQL, et nous lisons les plans produits par Catalyst. En flux, Spark lit 20 événements par seconde, écarte les "
           "doublons et les événements arrivés après le watermark de 10 minutes, calcule des fenêtres tumbling, glissantes et de session, et reprend "
           "après un arrêt au bon offset sans perte ni doublon. Un graphe clients, commandes, restaurants et livreurs est enfin analysé avec "
           "GraphFrames en PySpark et GraphX en Scala."))
    a(PB)
    a(plain_title("Abstract"))
    a(rpara("FastFood.ma is a fictional meal delivery platform operating in Casablanca, Rabat, Marrakech and Tangier. This project builds the "
           "pipeline that tracks its orders continuously: a Python generator publishes order status changes to Kafka, Spark processes them and "
           "stores them in a MinIO data lake with three layers (Bronze as JSON, Silver as Parquet, Gold as Delta Lake)."))
    a(rpara(f"On a history of {tot:,} events we compute revenue and average basket per city with the RDD API, then with DataFrames and SQL, "
           "and we read the plans produced by Catalyst. In streaming mode Spark reads 20 events per second, drops duplicates and events that "
           "arrive after the 10 minute watermark, computes tumbling, sliding and session windows, and resumes after a stop at the right offset "
           "with no loss and no duplicate. A customer, order, restaurant and courier graph is then analysed with GraphFrames in PySpark and "
           "GraphX in Scala."))
    a(PB)
    a(toc('TOC \\o "1-2" \\h \\z \\u', "Table des matières :"))
    a(PB)
    a(toc('TOC \\h \\z \\t "Légende figure,1"', "Liste des figures :"))
    a(PB)
    a(toc('TOC \\h \\z \\t "Légende tableau,1"', "Liste des tableaux :"))

    # ---------------- Introduction generale
    a(h1("Introduction générale"))
    a(gpara("La direction de FastFood.ma veut suivre trois indicateurs par ville et presque en temps réel : le volume de commandes, le chiffre "
           "d'affaires et les retards de livraison. Avec ces chiffres, elle peut déplacer des livreurs vers les zones en tension. Les commandes "
           "arrivent sous forme d'événements JSON (CREATED, PICKED_UP, DELIVERED, CANCELLED) et le générateur imite les défauts d'un vrai flux : "
           "environ 5 % d'événements publiés jusqu'à 15 minutes en retard et environ 2 % de doublons."))
    a(gpara("Le rapport suit les six parties de l'énoncé. Le chapitre 1 décrit le cluster, les chapitres 2 et 3 traitent l'historique en batch, "
           "les chapitres 4 et 5 passent au flux Kafka et le chapitre 6 analyse le graphe des commandes. Le chapitre 7 présente l'interface web "
           "ajoutée pour consulter ces résultats. Les chiffres des chapitres 1 à 6 viennent des exécutions enregistrées dans le dossier `outputs/` du dépôt."))
    a(table(["Partie de l'énoncé", "Fichiers du dépôt", "Chapitre"], [
        ["1. Cluster et positionnement", "docker-compose.yml, src/part1_cluster.py", "1"],
        ["2. SparkCore (RDD)", "producer/producer.py, src/part2_rdd.py", "2"],
        ["3. Spark SQL et DataFrames", "src/part3_sql.py, src/part3_bench.py", "3"],
        ["4. Structured Streaming", "src/part4_streaming.py", "4"],
        ["5. Pipeline de production", "src/part5_pipeline.py, src/part5_verify.py", "5"],
        ["6. GraphX et GraphFrames", "src/part6_graphframes.py, graphx/GraphXAnalysis.scala", "6"],
        ["Ajout : interface web", "interface/app.py, interface/index.html", "7"],
    ], [3000, 4871, 1200], "Correspondance entre l'énoncé, le code et ce rapport"))

    # ---------------- Chapitre 1
    a(h1("Mise en place du cluster", 1))
    a(h2("Introduction"))
    a(para("Ce chapitre décrit l'environnement Docker, vérifie que Spark voit bien ses deux Workers et explique pourquoi Spark convient mieux que "
           "MapReduce à ce projet."))
    a(h2("1.1 Déploiement avec Docker Compose"))
    a(para("Le fichier `docker-compose.yml` démarre Kafka 3.8 en mode KRaft (sans ZooKeeper), MinIO, un Spark Master, deux Spark Workers de 2 cœurs "
           "et 1,5 Go chacun, et un conteneur Jupyter qui héberge le driver PySpark. Deux conteneurs d'initialisation créent le topic `orders` avec "
           "3 partitions et le bucket `lake`. Le Master, les Workers et Jupyter utilisent la même image (`docker/spark/Dockerfile`), construite sur "
           "Spark 3.5.3, Java 17 et Python 3.10, avec les jars Kafka, S3A, Delta Lake 3.2.1 et GraphFrames 0.8.4. Le driver et les executors ont ainsi "
           "les mêmes versions de Python et les mêmes dépendances."))
    if P1:
        a(table(["Propriété", "Valeur obtenue"], [
            ["spark.version", P1["spark_version"]], ["master", P1["master"]], ["appName", P1["app_name"]],
            ["sc.defaultParallelism", P1["default_parallelism"]], ["Executors (hôtes)", ", ".join(P1["executor_hosts"])],
            ["Bucket lake accessible en S3A", "oui" if P1.get("bucket_lake_exists") else "non"]],
            [3500, 5571], "SparkSession connectée à spark://spark-master:7077"))
    a(figure("captures/p1_spark_master_ui.png", "Spark Master UI : deux Workers ALIVE et 4 cœurs", 15.5, (0, 0, 1400, 400)))
    a(figure("captures/p1_minio_bucket.png", "Console MinIO : bucket lake", 12, (250, 90, 1400, 210)))
    a(para("Sur la machine de développement, les ports 8080 et 9000 étaient déjà occupés par d'autres projets. L'interface du Master est donc "
           "publiée sur le port 8090 et la console MinIO sur le port 9101 ; à l'intérieur du réseau Docker, les ports restent 8080, 7077 et 9000."))
    a(h2("1.2 Rôle de chaque composant"))
    a(bullets([
        "**Driver** : le processus `spark-submit` lancé dans le conteneur `jupyter`, en mode client. Il exécute notre programme, construit le DAG, "
        "le découpe en stages et en tâches et garde l'état des requêtes streaming.",
        "**Cluster Manager** : le Master standalone sur `spark://spark-master:7077`. Il connaît les ressources des Workers et attribue des executors "
        "à chaque application selon `spark.cores.max` et `spark.executor.memory`.",
        "**Executors** : un processus JVM par Worker et par application. Ils exécutent les tâches, gardent les partitions en cache et lisent ou "
        "écrivent dans MinIO via S3A.",
        "**SparkContext** : porté par la SparkSession, il se connecte au Master, crée les RDD et les DataFrames et répartit le travail. Sa valeur "
        "`defaultParallelism` vaut 4, la somme des cœurs attribués.",
    ]))
    a(h2("1.3 Deux limites de MapReduce corrigées par Spark"))
    a(para("MapReduce écrit sur HDFS le résultat de chaque job. Notre analyse enchaîne filtre, agrégation, jointure et classement : en MapReduce, cela "
           "ferait plusieurs jobs et autant d'allers-retours disque. Spark garde les résultats intermédiaires en mémoire (le RDD des commandes livrées "
           "est mis en cache et réutilisé par trois calculs en Partie 2) et optimise tout le DAG en une fois."))
    a(para("MapReduce ne traite que des lots. Le suivi des retards par ville demande des résultats toutes les quelques secondes : Structured Streaming "
           "lit Kafka par micro-batches de 10 à 20 secondes avec la même API DataFrame que le batch."))
    a(h2("Conclusion du chapitre"))
    a(para("Le cluster tourne avec deux Workers, Kafka expose le topic `orders` à 3 partitions et MinIO héberge le bucket `lake`. Les chapitres suivants "
           "lancent tous leurs traitements depuis le conteneur Jupyter sur ce cluster."))

    # ---------------- Chapitre 2
    a(h1("Traitement batch avec SparkCore", 2))
    a(h2("Introduction"))
    a(para(f"La commande `producer.py --mode file --n 50000` produit un historique de {n(tot)} événements entre le 8 et le 15 novembre 2026, copié "
           "dans `lake/bronze/history/`. Ce chapitre l'analyse avec l'API bas niveau des RDD."))
    a(h2("2.1 Chiffre d'affaires et panier moyen par ville"))
    a(para("Le fichier est lu avec `sc.textFile()`, chaque ligne est décodée par `json.loads`, puis `filter` garde les commandes DELIVERED. Le chiffre "
           "d'affaires par ville vient de `map` suivi de `reduceByKey`. Pour le panier moyen, `aggregateByKey((0.0, 0), ...)` calcule la somme et le nombre "
           "en un seul passage, puis `mapValues` divise l'une par l'autre."))
    if ca:
        rows = [[c, fr(r["ca_mad"]), n(r["nb_livrees"]), fr(r["panier_moyen"])] for c, r in ca.items()]
        a(table(["Ville", "Chiffre d'affaires (MAD)", "Commandes livrées", "Panier moyen (MAD)"], rows, [2200, 2600, 2100, 2171],
                "Chiffre d'affaires et panier moyen par ville (commandes livrées)"))
        top = P2["top5_restaurants"]
        a(para("Casablanca pèse " + fr(100 * ca["Casablanca"]["ca_mad"] / sum(r["ca_mad"] for r in ca.values()), 1) + " % du chiffre d'affaires, "
               "parce que le générateur y place 80 des 200 restaurants. Le panier moyen reste proche de 147 MAD dans les quatre villes. Le top 5 "
               "des restaurants, obtenu avec `takeOrdered(5, key=lambda kv: -kv[1])`, est : " +
               ", ".join(f"{t['restaurant_id']} ({n(t['nb_livrees'])})" for t in top) + " commandes livrées."))
    a(h2("2.2 Lineage, transformations et actions"))
    if P2:
        a(console(P2["lineage_avg_basket"], "Lineage du RDD du panier moyen (toDebugString)"))
    a(para("`textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey` et `mapValues` sont des transformations : elles ajoutent un nœud au graphe "
           "sans rien calculer. `cache` marque seulement le RDD. `count`, `collect` et `takeOrdered` sont des actions : chacune lance un job. Le lineage "
           "montre aussi les 2 partitions cachées (775 Kio) du RDD décodé, relues par les trois calculs suivants."))
    a(h2("2.3 DAG, stages et shuffle"))
    a(figures_side([("captures/p2_dag_job1_reduceByKey.png", (0, 230, 700, 670)), ("captures/p2_stages.png", (0, 0, 1400, 750))],
                   "DAG du job reduceByKey (2 stages) et liste des stages de l'application"))
    a(para("L'application lance 4 jobs : `count` a un seul stage, les trois autres en ont deux. Le premier stage lit le fichier, applique `map` et "
           "`filter` et pré-agrège les montants dans chaque partition. Ensuite `reduceByKey` doit réunir toutes les valeurs d'une même ville sur la même "
           "tâche : Spark redistribue les paires par hachage de la clé (le shuffle) et c'est là que le DAG se coupe en deux stages. Grâce à la "
           "pré-agrégation, le shuffle n'écrit que 432 octets, soit quatre paires (ville, somme) par partition."))
    a(para("Le lineage sert aussi à la tolérance aux pannes. Un RDD ne stocke pas ses données mais la façon de les recalculer. Si un executor "
           "disparaît, Spark recalcule seulement les partitions perdues en rejouant les transformations depuis le fichier dans MinIO, ou depuis "
           "les fichiers de shuffle déjà écrits, sans répliquer les données intermédiaires."))
    a(h2("Conclusion du chapitre"))
    a(para("L'API RDD donne le contrôle de chaque étape mais laisse à notre charge le parsing, les types et l'ordre des opérations. Le chapitre 3 "
           "refait le même calcul avec les DataFrames et compare les temps."))

    # ---------------- Chapitre 3
    a(h1("Spark SQL et DataFrames", 3))
    a(h2("Introduction"))
    a(para("Ce chapitre relit les mêmes fichiers avec un schéma explicite, refait le calcul en DataFrame et en SQL, joint le référentiel des "
           "restaurants et examine ce que Catalyst fait de la requête."))
    a(h2("3.1 Schéma explicite, DataFrame et SQL"))
    a(para("Les deux fichiers sont lus avec un `StructType` défini dans `src/common.py`, sans inférence : Spark évite une passe de lecture et "
           "`event_time` arrive directement en `timestamp`. Le chiffre d'affaires par ville calculé avec `groupBy().agg()` puis avec "
           "`createOrReplaceTempView` et `spark.sql` donne exactement les valeurs du tableau 2 (égalité vérifiée par le script : "
           f"{'oui' if P3.get('df_equals_sql') else 'non'})."))
    if P3:
        best = {}
        for r in P3["ca_categorie_ville"]:
            best.setdefault(r["city"], []).append(r)
        rows = [[c] + [f"{x['category']} ({fr(x['ca_mad'], 0)})" for x in v[:3]] for c, v in best.items()]
        a(table(["Ville", "1re catégorie (MAD)", "2e catégorie", "3e catégorie"], rows, [1800, 2450, 2400, 2421],
                "Chiffre d'affaires par catégorie et par ville après jointure"))
        a(para(f"Le résultat nettoyé ({n(P3['silver_rows'])} lignes, {n(P3['duplicates_removed'])} doublons (order_id, status) retirés, colonnes "
               "`category`, `distance_band` et `date` ajoutées) est écrit en Parquet dans `lake/silver/orders_history/`, partitionné par `city`."))
    a(h2("3.2 UDF Python et expression when/otherwise"))
    a(para("L'UDF `distance_band(distance_km)` renvoie court (moins de 2 km), moyen (2 à 5 km) ou long (plus de 5 km). La version sans UDF utilise "
           "`when(...).when(...).otherwise(...)`. Les deux donnent la même répartition sur 400 000 lignes (50 000 événements répétés 8 fois)."))
    if BENCH:
        u, w = BENCH["udf_python_400k"]["median_s"], BENCH["when_otherwise_400k"]["median_s"]
        a(para(f"Mesurée cinq fois sur des données en cache, la médiane est de {fr(u)} s pour l'UDF et de {fr(w)} s pour when/otherwise."))
    a(para("L'expression when/otherwise reste dans Catalyst : Tungsten la compile avec le reste du stage (whole-stage codegen) et l'évalue dans la "
           "JVM sur le format binaire interne. L'UDF Python apparaît dans le plan comme un opérateur `BatchEvalPython` : chaque ligne est sérialisée "
           "vers un processus Python puis renvoyée, et Catalyst ne peut ni la simplifier ni pousser un filtre à travers."))
    a(h2("3.3 Plans de la jointure et Catalyst"))
    ex = txt("part3_explain.txt")
    m = re.search(r"== Optimized Logical Plan ==\n(.*?)\n\n== Physical Plan ==\n(.*?)\n\n", ex, re.S)
    if m:
        opt = m.group(1)
        phys = "\n".join(l[:150] + ("…" if len(l) > 150 else "") for l in m.group(2).splitlines())
        a(console("== Optimized Logical Plan ==\n" + opt + "\n\n== Physical Plan ==\n" + phys, "Extrait de explain(True) sur la jointure commandes x restaurants", 13))
    a(bullets([
        "**Plan logique** : un `Join Inner` sur `restaurant_id` entre les commandes filtrées sur DELIVERED et le référentiel, suivi d'un "
        "`Aggregate` sur (city, category) et d'un `Sort`.",
        "**Plan optimisé par Catalyst** : le filtre `status = DELIVERED` et des tests `isnotnull(restaurant_id)` sont poussés dans la lecture du "
        "fichier (`PushedFilters`), et seules 4 colonnes des commandes et 2 du référentiel sont lues (élagage des colonnes).",
        "**Stratégie physique** : `BroadcastHashJoin ... BuildRight`. Le référentiel fait 200 lignes, sous le seuil `autoBroadcastJoinThreshold` "
        "de 10 Mo : Spark l'envoie à chaque executor et ne redistribue pas la grande table. Avec le seuil à -1, Spark choisit un `SortMergeJoin` "
        "avec deux Exchange et deux Sort.",
    ]))
    a(figures_side([("captures/p3_sql_join_broadcast.png", (0, 60, 720, 1290)), ("captures/p3_sql_join_sortmerge.png", (0, 60, 720, 1500))],
                   "Spark UI, onglet SQL : BroadcastHashJoin (gauche) et SortMergeJoin quand le broadcast est désactivé (droite)"))
    a(h2("3.4 RDD, DataFrame et Dataset"))
    rows = [["Typage", "objets quelconques, aucun schéma", "schéma vérifié à l'analyse", "typé à la compilation"],
            ["Optimisation", "aucune, les lambdas sont exécutées telles quelles", "Catalyst et Tungsten", "Catalyst et Tungsten, lambdas opaques"],
            ["En PySpark", "chaque ligne passe par un processus Python", "exécution dans la JVM tant qu'il n'y a pas d'UDF", "non disponible"]]
    if BENCH:
        rows.append(["CA par ville (médiane)", f"{fr(BENCH['rdd_ca_par_ville']['median_s'])} s",
                     f"{fr(BENCH['dataframe_ca_par_ville']['median_s'])} s (SQL : {fr(BENCH['sql_ca_par_ville']['median_s'])} s)", "-"])
    elif P2 and P3:
        rows.append(["CA par ville (1 mesure)", f"{fr(P2['timings_s']['rdd_ca_par_ville'])} s", f"{fr(P3['timings_s']['df_ca_par_ville'])} s", "-"])
    a(table(["", "RDD", "DataFrame", "Dataset (Scala/Java)"], rows, [2000, 2400, 2600, 2071], "Comparaison des trois API"))
    a(para("En PySpark, le RDD paie deux fois : `json.loads` et chaque lambda tournent en Python, et aucun optimiseur ne réordonne les opérations. "
           "Le DataFrame et le SQL produisent le même plan physique, d'où des temps proches. Le Dataset n'existe qu'en Scala et Java."))
    a(h2("Conclusion du chapitre"))
    a(para("Les fichiers Parquet partitionnés par ville sont dans la couche Silver et le plan de la jointure est expliqué. Les chapitres 4 et 5 "
           "reprennent le même schéma pour décoder le flux Kafka."))

    # ---------------- Chapitre 4
    con = txt("part4_console.log")
    late = txt("part4_late_events.log").splitlines()
    ign = [l for l in late if "IGNORE" in l]
    acc = [l for l in late if "accepte" in l]
    prog = [json.loads(l) for l in txt("part4_progress.jsonl").splitlines() if l.strip()]
    dropped = sum(op.get("numRowsDroppedByWatermark", 0) for p in prog if p.get("name") == "p4_watermark_window" for op in p.get("stateOperators", []))
    nb_batches = len(re.findall(r"Batch: \d+", con))
    a(h1("Structured Streaming depuis Kafka", 4))
    a(h2("Introduction"))
    a(para("Le producteur passe en mode Kafka (`--mode kafka --rate 20`, soit 20 événements par seconde, clé = `order_id`) et Spark lit le topic en "
           "continu. Le script `src/part4_streaming.py` a tourné 18 minutes."))
    a(h2("4.1 De Kafka aux colonnes typées"))
    a(para("`spark.readStream.format(\"kafka\")` renvoie une ligne par message avec les colonnes `key`, `value`, `partition`, `offset` et "
           "`timestamp`. La colonne `value` est convertie avec `from_json` et le schéma de la Partie 3. Quatre requêtes démarrent ensuite en "
           "parallèle : le flux brut vers la console en mode append, le JSON brut vers `lake/bronze/orders_raw/` avec le checkpoint "
           "`checkpoints/bronze_orders_raw`, le nombre de commandes par ville et statut en mode complete, et une agrégation par fenêtres de 5 minutes "
           "avec un watermark de 10 minutes."))
    blocks = re.findall(r"-{40,}\nBatch: (\d+)\n-{40,}\n((?:\+.*\n|\|.*\n)+)", con)
    raw = [(bid, t) for bid, t in blocks if "order_id" in t]
    cnt = [(bid, t) for bid, t in blocks if "|status" in t and "window" not in t and "order_id" not in t]
    if len(raw) > 3 and cnt:
        sel = raw[2:4]
        txtc = "\n".join(f"Batch: {bid}\n{t.rstrip()}" for bid, t in sel)
        a(console(txtc, "Sink console en mode append : deux micro-batches successifs du flux brut", 14))
        bid, t = cnt[-1]
        a(console(f"Batch: {bid}\n{t.rstrip()}", "Sink console en mode complete : commandes par ville et par statut", 14))
    a(para(f"Sur l'exécution, la console a affiché {n(nb_batches)} blocs de micro-batches pour les trois requêtes console. La couche Bronze contient "
           "les messages bruts avec leur partition et leur offset Kafka."))
    a(h2("4.2 Watermark et événement en retard de 15 minutes"))
    a(para("Le watermark vaut le plus grand `event_time` déjà vu moins 10 minutes, et il n'avance qu'à la fin d'un micro-batch. Un événement dont "
           "l'`event_time` est plus ancien que le watermark n'est plus pris en compte par l'agrégation : la fenêtre qu'il viserait a pu être "
           "finalisée et son état purgé. Il reste visible dans les sinks sans état, comme la console brute et Bronze."))
    ex_lines = []
    pl = [l for l in txt("producer_part4.log").splitlines() if "LATE" in l]
    if ign:
        oid = re.search(r"order_id=(\S+)", ign[0]).group(1)
        ex_lines += [l for l in pl if oid in l][:1]
        ex_lines += ign[:1]
    ex_lines += acc[-1:]
    if ex_lines:
        a(console("\n".join(l.replace(" -> ", "\n    -> ") for l in ex_lines), "Un événement tardif dans le log du producteur puis dans le log Spark", 14))
    a(para(f"Dans cet exemple, le producteur a retenu la commande pendant près de 14 minutes. Quand Spark la reçoit, le watermark est déjà "
           "postérieur à son `event_time` : l'agrégation l'ignore. Sur les 18 minutes, notre détecteur a journalisé "
           f"{n(len(late))} événements reçus avec plus d'une minute de retard. Il compare chaque événement au dernier watermark publié, ce qui "
           f"n'est qu'une estimation ; le compteur exact est la métrique `numRowsDroppedByWatermark` de Spark, qui donne {n(dropped)} lignes "
           "écartées par l'agrégation fenêtrée sur toute l'exécution."))
    a(h2("4.3 Modèle d'exécution"))
    a(para("Structured Streaming traite le topic comme une table qui grandit : chaque message ajoute une ligne. On écrit la requête comme une "
           "requête batch sur cette table infinie (source, transformations, sink) et Spark l'exécute de façon incrémentale."))
    a(para("En micro-batch, utilisé ici avec `trigger(processingTime=\"10 seconds\")`, Spark lit toutes les 10 secondes les nouveaux offsets, "
           "exécute un petit job et enregistre sa progression dans le checkpoint. La latence est de l'ordre de la seconde et toutes les opérations "
           "sont permises. En traitement continu (`trigger(continuous=\"1 second\")`), des tâches longues traitent chaque message dès son arrivée, "
           "avec une latence de l'ordre de la milliseconde, mais seulement pour des `map` et des `filter`, sans agrégation, et avec une garantie "
           "at-least-once."))
    a(table(["Mode de sortie", "Ce qui est écrit à chaque batch", "Utilisation dans le projet"], [
        ["append", "les nouvelles lignes définitives", "flux brut, Bronze, fenêtres fermées par le watermark (Partie 5)"],
        ["update", "les lignes du résultat modifiées depuis le batch précédent", "fenêtres de 5 minutes en cours"],
        ["complete", "toute la table résultat", "commandes par ville et par statut (16 lignes)"]],
        [1700, 3800, 3571], "Les trois modes de sortie"))
    a(figure("captures/p4_streaming_queries.png", "Spark UI : requêtes Structured Streaming actives pendant la Partie 4", 15.5, (0, 0, 1400, 520)))
    a(h2("Conclusion du chapitre"))
    a(para("Le flux est décodé, archivé en Bronze et agrégé, et le watermark écarte les événements trop tardifs. Le chapitre 5 rend ces résultats "
           "durables avec un dédoublonnage, des fenêtres et une table Delta."))

    # ---------------- Chapitre 5
    a(h1("Pipeline de production Spark-Kafka", 5))
    a(h2("Introduction"))
    a(para("`src/part5_pipeline.py` lit le topic depuis le début avec une limite de 5 000 à 40 000 messages par micro-batch selon le lancement, alimente les couches Silver et "
           "Gold, et s'arrête proprement après une durée donnée pour tester la reprise. Le producteur tourne ici avec `--accel 5` : l'horloge "
           "métier avance cinq fois plus vite, si bien qu'une fenêtre de 10 minutes se ferme en 2 minutes réelles. Les taux de retards et de doublons "
           "ne changent pas."))
    a(h2("5.1 Nettoyage, enrichissement et couche Silver"))
    a(para("Le flux est filtré sur les clés nulles, reçoit `withWatermark(\"event_time\", \"10 minutes\")` puis `dropDuplicates([\"order_id\", "
           "\"status\"])`. Il est ensuite joint au référentiel statique (jointure stream-static avec broadcast), reçoit `distance_band` et `date`, et "
           "s'écrit en Parquet dans `lake/silver/orders_clean/`, partitionné par `city` et `date`. Comme `event_time` ne fait pas partie de la clé de "
           "dédoublonnage, Spark ne purge jamais cet état ; Spark 3.5 propose `dropDuplicatesWithinWatermark` pour borner l'état en production."))
    a(h2("5.2 Fenêtres et couche Gold"))
    a(table(["Fenêtre", "Définition", "Indicateurs", "Sortie"], [
        ["Tumbling", "window(event_time, \"10 minutes\") par ville", "commandes créées, livrées, CA", "Delta : gold/kpi_city_10min"],
        ["Sliding", "window(event_time, \"10 minutes\", \"5 minutes\")", "créées, annulées, taux d'annulation", "Parquet : gold/cancel_rate_sliding"],
        ["Session", "session_window(event_time, \"5 minutes\") par livreur", "début, fin, durée de la session", "Parquet : gold/courier_sessions"]],
        [1300, 3200, 2400, 2171], "Fenêtres calculées par ville et par livreur"))
    v = P5B or P5A
    if v:
        g = v.get("gold_sample", [])[:6]
        a(table(["Début", "Fin", "Ville", "Commandes", "Livrées", "CA (MAD)"],
                [[str(r["window_start"])[5:16], str(r["window_end"])[11:16], r["city"], r["nb_commandes"], r["nb_livrees"], fr(r["ca_mad"])] for r in g],
                [1800, 1000, 1700, 1500, 1300, 1771], "Relecture batch de la table Delta Gold"))
        hist = v.get("delta_history", [])
        hrows = [[h["version"], str(h["timestamp"])[:19], h["operation"], re.sub(r"\s+", " ", str(h["operationParameters"]))[:70]] for h in hist[:4]]
        a(table(["version", "timestamp", "operation", "operationParameters"], hrows, [900, 2000, 2100, 4071],
                f"DESCRIBE HISTORY sur la table Gold (4 versions sur {len(hist)})", size=17))
        a(para(f"La table Gold contient {n(v.get('gold_rows', 0))} fenêtres (ville x 10 minutes) et {len(hist)} versions. Chaque micro-batch qui "
               "ferme des fenêtres crée une transaction `STREAMING UPDATE` en mode Append, qui porte l'identifiant de la requête et le numéro "
               "d'époque. Elle couvre les fenêtres de 13h50 à 14h40 (UTC) : pendant une mise en veille du PC, l'horloge accélérée du producteur a "
               "sauté d'environ dix heures, et les fenêtres suivantes, déjà calculées dans l'état de la requête (121 fenêtres), n'avaient pas encore "
               "été écrites dans Delta au dernier arrêt ; le prochain micro-batch les écrira à partir du checkpoint."))
    a(h2("5.3 Arrêt, reprise et offsets"))
    a(para("Protocole : premier lancement, arrêt de la requête, producteur laissé seul au moins 2 minutes, puis redémarrage avec le même checkpoint. "
           "Pendant l'arrêt, le groupe de consommateurs `fastfood-pipeline` accumule du retard :"))
    a(console(cg("part5_consumer_group_pendant_arret.txt"), "kafka-consumer-groups.sh --describe pendant l'arrêt (colonnes CONSUMER-ID, HOST et CLIENT-ID vides retirées)", 15))
    ck = txt("part5_checkpoint_offsets.txt")
    o3 = re.search(r"== offsets/3.*?\n.*?\n.*?\n(\{\"orders.*?\})", ck, re.S)
    o4 = re.search(r"== offsets/4.*?\n.*?\n.*?\n(\{\"orders.*?\})", ck, re.S)
    if o3 and o4:
        a(console("checkpoints/silver_orders_clean/offsets : 0 1 2 3 4\ncheckpoints/silver_orders_clean/commits : 0 1 2 3\n\n"
                  f"offsets/3 (dernier batch commité) : {o3.group(1)}\noffsets/4 (planifié, non commité) : {o4.group(1)}",
                  "Contenu du checkpoint de la requête Silver au moment de l'arrêt", 14))
    rs = [l for l in txt("part5_run2.log").splitlines() if l.startswith("[silver]")][:2]
    if rs:
        a(console("\n".join(rs), "Premiers micro-batches après le redémarrage", 13))
    a(para("Au moment de l'arrêt, le batch 4 avait été planifié (fichier `offsets/4`) mais pas commité (pas de `commits/4`). Au redémarrage, Spark "
           "rejoue ce batch 4 avec exactement la même plage d'offsets, de 6 614, 6 720 et 6 659 à 8 262, 8 402 et 8 327 selon la partition, puis "
           "le batch 5 commence là où le 4 s'arrête. Aucun message n'est sauté ni lu deux fois."))
    if P5A:
        rows = [["Avant redémarrage", n(P5A["silver_rows"]), n(P5A["silver_distinct_order_status"]), P5A["silver_duplicates"]]]
        if P5B:
            rows.append(["Après redémarrage", n(P5B["silver_rows"]), n(P5B["silver_distinct_order_status"]), P5B["silver_duplicates"]])
        a(table(["Comptage Silver", "Lignes", "Paires (order_id, status) distinctes", "Doublons"], rows, [2400, 1900, 3271, 1500],
                "Comptage avant et après le redémarrage"))
    a(console(cg("part5_consumer_group_apres.txt"), "kafka-consumer-groups.sh --describe après la reprise et le rattrapage : LAG = 0", 15))
    a(para("Un second cas de reprise s'est produit sans le vouloir. Pendant une mise en veille du PC, le DNS interne de Docker n'a plus résolu "
           "le nom `kafka` et les requêtes Gold, glissante et de session se sont arrêtées sur erreur. Relancées plus tard avec le même script, "
           "elles ont repris chacune à partir de leur propre checkpoint, alors que la requête Silver avait déjà avancé : chaque requête garde ses "
           "offsets indépendamment."))
    a(para("Spark ne s'appuie pas sur les offsets commités dans Kafka : il lit les partitions en mode assign et la référence est son checkpoint. "
           "Pour pouvoir utiliser `kafka-consumer-groups.sh`, un `StreamingQueryListener` recopie après chaque batch les offsets traités dans le "
           "groupe `fastfood-pipeline`. Les valeurs CURRENT-OFFSET affichées correspondent au dernier fichier `offsets/` commité."))
    ls = [l.split()[-1] for l in txt("mc_ls_recursive_lake.txt").splitlines() if l.strip()]
    if ls:
        cnt = {}
        for f in ls:
            parts = f.split("/")
            k = "/".join(parts[:2]) + "/"
            cnt[k] = cnt.get(k, 0) + 1
        sample = [l for l in txt("mc_ls_recursive_lake.txt").splitlines() if "kpi_city_10min/_delta_log/00000000000000000000.json" in l or "orders_clean/city=Rabat" in l][:2]
        NL = chr(10)
        a(console(NL.join(f"lake/{k:38s} {v:5d} objets" for k, v in sorted(cnt.items())) + NL + NL + NL.join(sample),
                  "Synthèse de mc ls --recursive local/lake/ : couches Bronze, Silver, Gold et checkpoints", 14))
    a(h2("5.4 Garantie exactly-once"))
    a(bullets([
        "**Source rejouable** : Kafka conserve les messages, et un batch est défini par une plage d'offsets fixe qu'on peut relire à l'identique.",
        "**Checkpoint** : la plage est écrite dans `offsets/` avant le traitement, l'état (dédoublonnage, fenêtres) dans `state/`, et `commits/` "
        "après le succès. Après une panne, Spark rejoue le dernier batch non commité avec la même plage, comme le montre la section 5.3.",
        "**Sink idempotent ou transactionnel** : le sink Parquet ne rend visibles que les fichiers listés dans `_spark_metadata` pour un batch donné, "
        "et Delta Lake commite chaque batch comme une transaction identifiée par la requête et l'époque. Rejouer un batch ne l'écrit pas deux fois.",
        "**Sink console** : il n'a ni journal ni transaction. Un batch rejoué est affiché une seconde fois et un affichage partiel ne peut pas être "
        "annulé : la console ne garantit que l'at-least-once.",
    ]))
    a(h2("Conclusion du chapitre"))
    a(para("La couche Silver ne contient aucun doublon, la table Delta Gold se relit en batch avec son historique, et la reprise après arrêt repart "
           "du bon offset. Le chapitre 6 réutilise les commandes Silver pour construire le graphe."))

    # ---------------- Chapitre 6
    a(h1("Analyse de graphes avec GraphX et GraphFrames", 6))
    a(h2("Introduction"))
    a(para("Ce chapitre relie clients, commandes, restaurants et livreurs dans un même graphe pour repérer les entités qui concentrent l'activité, "
           "avec GraphFrames en PySpark puis GraphX en Scala sur les mêmes fichiers Parquet."))
    a(h2("6.1 Modèle sommets et arêtes"))
    a(para("Les commandes Silver (historique batch et flux) sont dédoublonnées sur (order_id, status) puis ramenées à une ligne par commande : statut "
           "final, livreur, ville et heure de création. Chaque sommet reçoit un identifiant préfixé par son type (`customer:`, `order:`, "
           "`restaurant:`, `courier:`), ce qui évite toute collision entre les quatre catégories."))
    a(table(["Arête", "Source", "Destination", "Attributs"], [
        ["PLACED", "customer", "order", "ville, statut final, horodatage"],
        ["FROM_RESTAURANT", "order", "restaurant", "ville, statut final, horodatage"],
        ["HANDLED_BY", "order", "courier", "ville, statut final, horodatage"]], [2300, 1700, 1800, 3271], "Modèle du graphe FastFood.ma"))
    if P6:
        q = P6["qualite"]
        a(para(f"Le graphe compte {n(P6['nb_sommets'])} sommets (" + ", ".join(f"{k} : {n(v)}" for k, v in P6["sommets_par_type"].items()) +
               f") et {n(P6['nb_aretes'])} arêtes. Contrôles avant construction : {q['customer_null']} client nul, {q['restaurant_null']} "
               f"restaurant nul, {q['restaurants_hors_referentiel']} restaurant absent du référentiel, {q['courier_null_apres_prise_en_charge']} "
               f"livreur manquant après prise en charge et {P6['aretes_orphelines']} arête orpheline."))
        a(h2("6.2 GraphFrames : degrés et motifs"))
        tr, tl = P6["top_restaurants"][:5], P6["top_livreurs"][:5]
        a(table(["Restaurant", "Ville", "Commandes", "Livreur", "Ville", "Commandes"],
                [[r["label"], r["city"], n(r["inDegree"]), l["label"], l["city"], n(l["inDegree"])] for r, l in zip(tr, tl)],
                [1500, 1600, 1350, 1500, 1600, 1521], "Restaurants et livreurs associés au plus grand nombre de commandes (inDegree)"))
        a(para(f"`find(\"(c)-[e1]->(o); (o)-[e2]->(r)\")` filtré sur PLACED et FROM_RESTAURANT renvoie {n(P6['motif_client_commande_restaurant'])} "
               f"parcours client, commande, restaurant. `find(\"(o)-[e]->(l)\")` filtré sur HANDLED_BY renvoie {n(P6['motif_commande_livreur'])} "
               "parcours commande, livreur."))
        mv = P6["motifs_par_ville"]
        a(table(["Ville", "Parcours", "Clients", "Livrées", "Annulées", "Livreurs", "Commandes par livreur"],
                [[r["city"], n(r["parcours_client_resto"]), n(r["clients"]), n(r["livrees"]), n(r["annulees"]), r["livreurs"], fr(r["commandes_par_livreur"], 1)] for r in mv],
                [1500, 1250, 1200, 1200, 1250, 1200, 1471], "Répartition des motifs par ville"))
        cc = P6["concentrations"][:6]
        if cc:
            a(table(["Type", "Ville", "Entité", "Commandes", "z-score"], [[r["entite"], r["city"], r["id"], n(r["n"]), fr(r["zscore"])] for r in cc],
                    [1600, 1700, 2000, 1800, 1971], "Concentrations à vérifier (z-score supérieur à 3 dans la ville)"))
    a(figure("figures/p6_livreurs_par_ville.png", "Commandes prises en charge par chaque livreur, par ville", 16))
    a(figure("figures/p6_motif_livreur.png", "Motif client, commande, restaurant et livreur autour du livreur le plus sollicité", 12))
    if P6C:
        a(h2("6.3 GraphX : degrés, composantes connexes et PageRank"))
        a(para("`graphx/GraphXAnalysis.scala` relit les Parquet `gold/graph_analysis/vertices` et `edges`. Chaque identifiant texte reçoit un "
               "`VertexId` Long unique avec `zipWithUniqueId` (pas de hachage, donc pas de collision), les arêtes sont jointes à cette table de "
               "correspondance, puis le script crée `Graph(verticesRDD, edgesRDD)` et calcule `degrees`, `connectedComponents()` et `pageRank(0.001)`."))
        comp = P6C["composantes"]
        rows = []
        for t, lst in P6C["pagerank_top_par_type"].items():
            if t in ("restaurant", "courier"):
                rows += [[t, r["id"], r["city"], fr(r["pagerank"], 1)] for r in lst[:3]]
        a(table(["Type", "Sommet", "Ville", "PageRank"], rows, [1800, 3200, 2000, 2071], "Sommets les plus centraux selon PageRank (GraphX)"))
        a(para("Les arêtes vont du client vers la commande puis vers le restaurant ou le livreur : le PageRank s'accumule donc sur les restaurants "
               "et les livreurs, et le tableau ne montre que ces deux types. R-001, le restaurant le plus commandé, et L-MAR-03, le livreur "
               "surchargé par le générateur, arrivent en tête."))
        a(para(f"GraphX trouve {n(comp['nombre'])} composante connexe de {n(comp['plus_grandes'][0])} sommets : tout le graphe est relié. "
               "Nous attendions une composante par ville. L'explication vient du générateur : à chaque lancement en mode Kafka, il tire au hasard "
               "la ville de chaque client, si bien qu'un même identifiant de client a commandé dans plusieurs villes entre la Partie 4 et la "
               "Partie 5. Ces clients relient les villes entre elles. Dans des données réelles, un tel client multi-villes serait lui aussi un cas "
               "à vérifier."))
        a(h2("6.4 Comparaison GraphX et GraphFrames"))
        c, tg, tx = P6C["comparaison"], P6C["timings_graphframes"], P6C["timings_graphx"]
        a(table(["Mesure (sous-graphe de Rabat)", "GraphFrames", "GraphX"], [
            ["Sommets", n(c["sommets_graphframes"]), n(c["sommets_graphx"])],
            ["Somme des degrés", n(c["somme_degres_gf"]), n(c["somme_degres_gx"])],
            ["Sommets dont le degré diffère", c["ecarts_degree"], c["ecarts_degree"]],
            ["Degrés du sous-graphe + écriture Parquet", f"{fr(tg['gf_degrees_subset_rabat'])} s", f"{fr(tx['graphx_degrees_subset_rabat'])} s"],
            ["Temps des degrés, graphe complet", f"{fr(tg['gf_degrees_full'])} s", f"{fr(tx['graphx_degrees_full'])} s"],
            ["connectedComponents / pageRank", "-", f"{fr(tx['graphx_connected_components'])} s / {fr(tx['graphx_pagerank'])} s"]],
            [4000, 2535, 2536], "Degrés et temps sur un sous-ensemble identique"))
        a(para("GraphFrames manipule des DataFrames (`id`, `src`, `dst`) avec des identifiants texte : les degrés sont des `groupBy` optimisés par "
               "Catalyst et `find()` traduit un motif en jointures, le tout en PySpark. GraphX est une API Scala sur RDD : elle impose des `VertexId` "
               "Long, d'où l'étape de correspondance, partitionne les arêtes et fournit le modèle Pregel (`aggregateMessages`) utilisé par PageRank et "
               "les composantes connexes, mais pas de recherche de motifs. Sur le même sous-graphe, les deux bibliothèques donnent les mêmes degrés pour les "
               f"{n(c['sommets_communs'])} sommets. Les temps incluent l'écriture du résultat dans MinIO et ont été pris sur un PC chargé : "
               "ils donnent un ordre de grandeur, pas un classement."))
    a(h2("6.5 Versions et limites d'interprétation"))
    a(para("GraphFrames 0.8.4-spark3.5-s_2.12 vient du dépôt spark-packages et correspond à Spark 3.5 et Scala 2.12. Son module Python est lu "
           "depuis le jar, ajouté au `PYTHONPATH` de l'image. GraphX est inclus dans Spark 3.5.3. Certains algorithmes GraphFrames exigent un "
           "répertoire de checkpoint (`sc.setCheckpointDir`)."))
    a(para("Les données sont simulées et le générateur force volontairement un livreur (L-MAR-03) et un client (C-00777) très sollicités. Une forte "
           "centralité ou un z-score élevé désigne une concentration à vérifier : un livreur surchargé, un client professionnel ou un restaurant "
           "populaire. Elle ne prouve ni fraude ni retard, car le graphe ne contient ni la durée de livraison ni la position des livreurs."))
    a(h2("Conclusion du chapitre"))
    a(para("Les sommets, arêtes, classements et motifs sont exportés en Parquet sous `lake/gold/graph_analysis/`. Les deux bibliothèques "
           "s'accordent sur les degrés et désignent les mêmes entités atypiques."))

    # ---------------- Chapitre 7
    a(h1("Interface web de suivi", 7))
    a(h2("Introduction"))
    a(para("Ce chapitre présente l'interface web ajoutée au projet. Elle rassemble les résultats des chapitres précédents dans un tableau de bord "
           "et montre les règles du flux en direct, sans démarrer la pile Docker."))
    a(h2("7.1 Fonctionnement et lancement"))
    a(para("Le serveur `interface/app.py` n'utilise que la bibliothèque standard de Python et la page `interface/index.html` dessine les graphiques "
           "sans bibliothèque externe. Il n'écoute que sur le PC local. L'interface se lance depuis le terminal de VS Code, à la racine du projet, "
           "puis s'ouvre à l'adresse http://localhost:8600 :"))
    a(console("python interface/app.py"))
    a(table(["Écran", "Contenu", "Source des données"], [
        ["Vue d'ensemble", "CA, commandes livrées, panier moyen, annulations", "Historique recalculé en Python"],
        ["Temps réel", "Fenêtres de 10 minutes, doublons, retards", "Simulation en mémoire"],
        ["Fiabilité", "Retard Kafka, table Gold, versions Delta", "Résultats Spark de outputs/"],
        ["Graphe", "Classements et activité par ville", "Résultats Spark de outputs/"],
        ["Services", "État de Kafka, Spark, MinIO et JupyterLab", "Test des ports du PC"],
    ], [1900, 4171, 3000], "Écrans de l'interface et origine des données"))
    a(h2("7.2 Vue d'ensemble"))
    a(para("Cet écran relit l'historique des 50 000 événements et applique les règles du chapitre 2. Il retrouve le même chiffre d'affaires et le même "
           "nombre de commandes livrées par ville. Deux filtres, ville et catégorie, recalculent tous les graphiques."))
    a(figure("captures/p7_interface_vue.png", "Interface web, écran Vue d'ensemble", 15.5))
    a(h2("7.3 Temps réel"))
    a(para("Cet écran est une simulation : il appelle le générateur de `producer/producer.py` et applique en mémoire le dédoublonnage sur (order_id, status), "
           "le watermark de 10 minutes et les fenêtres tumbling de 10 minutes. Il n'utilise ni Kafka ni Spark. Le temps y est accéléré 30 fois : une fenêtre de "
           "10 minutes passe en 20 secondes. Les fenêtres fermées par le watermark sont en violet foncé, celles qui peuvent encore changer en violet clair."))
    a(figure("captures/p7_interface_temps_reel.png", "Interface web, écran Temps réel pendant une simulation", 15.5))
    a(h2("7.4 Fiabilité et graphe"))
    a(para("Ces deux écrans affichent les résultats Spark enregistrés. Le premier montre le retard Kafka revenu à zéro après la reprise et les versions de la "
           "table Delta. Le second classe les livreurs, les clients et les restaurants, avec en rouge les deux profils atypiques du chapitre 6."))
    a(figure("captures/p7_interface_fiabilite.png", "Interface web, écran Fiabilité", 14.5))
    a(figure("captures/p7_interface_graphe.png", "Interface web, écran Graphe", 14.5))
    a(h2("Conclusion du chapitre"))
    a(para("L'interface permet de présenter le projet sur un PC sans Docker. Elle ne remplace pas le pipeline : elle ne lit pas la table Gold en direct. "
           "La brancher sur cette table serait la prochaine étape."))

    # ---------------- Conclusion generale
    a(h1("Conclusion générale"))
    a(gpara("Le pipeline livré suit l'énoncé de bout en bout : un cluster Spark de deux Workers, un historique analysé en RDD puis en DataFrame, "
           "un flux Kafka nettoyé et dédoublonné, des indicateurs par ville dans une table Delta et un graphe des commandes exploitable en PySpark "
           "et en Scala. La reprise après arrêt a été vérifiée sur un batch interrompu, rejoué avec les mêmes offsets."))
    a(gpara("Plusieurs points restent à améliorer. L'état de dédoublonnage n'est jamais purgé et devrait passer à `dropDuplicatesWithinWatermark`. "
           "Les mesures de temps ont été prises sur un seul PC où d'autres conteneurs tournaient ; elles comparent des ordres de grandeur, pas des "
           "performances de production. Enfin, le graphe gagnerait à porter la durée réelle de livraison pour relier la centralité des livreurs aux "
           "retards."))
    return "".join(b)


# ----------------------------------------------------------------------------- assemblage
def build():
    z = zipfile.ZipFile(TEMPLATE)
    files = {nme: z.read(nme) for nme in z.namelist()}
    doc = files["word/document.xml"].decode("utf-8")
    head, rest = doc.split("<w:body>", 1)
    bodyx, tail = rest.rsplit("</w:body>", 1)
    final_sect = re.findall(r"<w:sectPr(?:(?!<w:sectPr).)*?</w:sectPr>\s*$", bodyx, re.S)[0]
    # page de garde = tout jusqu'au premier saut de section
    first_sect_end = bodyx.index("</w:sectPr>") + len("</w:sectPr>")
    cover = bodyx[:bodyx.index("</w:p>", first_sect_end - 20) + 6] if bodyx.find("</w:p>", first_sect_end) == -1 else bodyx[:bodyx.index("</w:p>", first_sect_end) + 6]
    cover = (cover.replace("projet d'IA générative textuelle", "projet Écosystème Big Data 2")
             .replace("mini-projet Processus décisionnel Big Data", "projet Écosystème Big Data 2")
             .replace("Observatoire des crues de l'oued Souss : pipeline Apache Spark temps réel",
                      "FastFood.ma : pipeline temps réel avec Spark et Kafka et analyse de graphes")
             .replace("GymBuddy AI : chatbot coach de sport et de nutrition",
                      "FastFood.ma : pipeline temps réel avec Spark et Kafka et analyse de graphes"))
    # encadrant
    if SUPERVISOR:
        cover = cover.replace("Dr. Hasnâ CHAABI", SUPERVISOR).replace("Pr. Boubker SBIHI", SUPERVISOR)
        cover = re.sub(r"<w:p [^>]*>(?:(?!<w:p ).)*?Pr\. Ghizlane BOUAHOUAT.*?</w:p>", "", cover, flags=re.S)
    else:
        cover = _drop_textbox(cover, "Encadré par")
    # etudiants
    cover = cover.replace("BOUHMALA Achraf", STUDENTS[0])
    if len(STUDENTS) > 1:
        cover = cover.replace("LAMSALLEM Mohammed Nizar", STUDENTS[1])
    else:
        cover = re.sub(r"<w:p [^>]*>(?:(?!<w:p ).)*?LAMSALLEM Mohammed Nizar.*?</w:p>", "", cover, flags=re.S)
    assert all(k not in cover for k in ("GymBuddy", "Observatoire", "SBIHI", "BOUAHOUAT")), "texte du modele restant"

    global BULLET_NUM
    BULLET_NUM = _bullet_num(files["word/numbering.xml"].decode("utf-8"))
    new_doc = head + "<w:body>" + cover + body() + final_sect + "</w:body>" + tail

    rels = files["word/_rels/document.xml.rels"].decode("utf-8")
    rels = re.sub(r'<Relationship Id="rId\d+" Type="[^"]+/image" Target="media/[^"]+"/>', "", rels)
    rels = rels.replace("</Relationships>", "".join(
        f'<Relationship Id="{rid}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/image" Target="media/{nm}"/>'
        for rid, nm, _ in IMAGES) + "</Relationships>")
    files = {k: v for k, v in files.items() if not (k.startswith("word/media/") and k not in _header_media(files))}
    files["word/document.xml"] = new_doc.encode("utf-8")
    files["word/_rels/document.xml.rels"] = rels.encode("utf-8")
    for _, nm, data in IMAGES:
        files[f"word/media/{nm}"] = data
    ct = files["[Content_Types].xml"].decode("utf-8")
    if 'Extension="png"' not in ct:
        ct = ct.replace("<Default ", '<Default Extension="png" ContentType="image/png"/><Default ', 1)
    files["[Content_Types].xml"] = ct.encode("utf-8")
    st = files["word/settings.xml"].decode("utf-8")
    st = re.sub(r"<w:updateFields[^>]*/>", "", st)   # pas d'invite a l'ouverture : Word met a jour via word_finalize.ps1
    files["word/settings.xml"] = st.encode("utf-8")
    core = files["docProps/core.xml"].decode("utf-8")
    core = re.sub(r"<dc:title>.*?</dc:title>", "<dc:title>Rapport FastFood.ma Big Data</dc:title>", core)
    files["docProps/core.xml"] = core.encode("utf-8")
    os.makedirs(os.path.dirname(DEST), exist_ok=True)
    with zipfile.ZipFile(DEST, "w", zipfile.ZIP_DEFLATED) as out:
        for k, v in files.items():
            out.writestr(k, v)
    print(DEST, f"{FIG[0]} figures, {TAB[0]} tableaux, {len(IMAGES)} images")


def _drop_textbox(xml, marker):
    """Supprime l'ancre (zone de texte) qui contient `marker`."""
    i = xml.find(marker)
    if i < 0:
        return xml
    s = xml.rfind("<w:r>", 0, xml.rfind("<mc:AlternateContent", 0, i))
    s2 = xml.rfind("<w:r ", 0, xml.rfind("<mc:AlternateContent", 0, i))
    s = max(s, s2)
    e = xml.find("</mc:AlternateContent>", i) + len("</mc:AlternateContent>")
    e = xml.find("</w:r>", e) + len("</w:r>")
    return xml[:s] + xml[e:]


def _bullet_num(numbering):
    # premier numId dont le niveau 0 est une puce
    abs_bullet = None
    for m in re.finditer(r'<w:abstractNum [^>]*w:abstractNumId="(\d+)".*?</w:abstractNum>', numbering, re.S):
        lvl0 = re.search(r'<w:lvl w:ilvl="0".*?</w:lvl>', m.group(0), re.S)
        if lvl0 and 'w:numFmt w:val="bullet"' in lvl0.group(0):
            abs_bullet = m.group(1)
            break
    for m in re.finditer(r'<w:num w:numId="(\d+)"[^>]*>\s*<w:abstractNumId w:val="(\d+)"/>', numbering):
        if m.group(2) == abs_bullet:
            return m.group(1)
    return "1"


def _header_media(files):
    keep = set()
    for k, v in files.items():
        if re.match(r"word/_rels/(header|footer)\d*\.xml\.rels", k):
            keep |= {"word/" + t for t in re.findall(r'Target="(media/[^"]+)"', v.decode("utf-8"))}
    return keep


if __name__ == "__main__":
    build()
