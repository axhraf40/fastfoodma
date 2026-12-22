"""Genere Guide_Deploiement_FastFood.docx (meme mise en page que le rapport) :
explication du projet, deploiement, lancement des six parties, verification, depannage.

Usage : python report/build_guide_docx.py   puis   .\\scripts\\word_finalize.ps1 -Docx report\\Guide_Deploiement_FastFood.docx
"""
import os
import zipfile

import build_docx as bd
from build_docx import (PB, bullets, console, figure, figures_side, gpara, h1, h2, para,
                        plain_title, rpara, table, toc)

DEST = os.path.join(bd.ROOT, "report", "Guide_Deploiement_FastFood.docx")


def cmd(c, title=None):
    return console(c, title, 17)


def body():
    b = []
    a = b.append

    a(plain_title("Résumé"))
    a(rpara("Ce guide explique le projet FastFood.ma, puis montre comment l'installer et le lancer sur un PC Windows avec Docker "
            "Desktop. Chaque étape donne la commande exacte à taper dans PowerShell, ce qu'elle fait et ce qu'on doit voir à l'écran. "
            "Les captures viennent des exécutions réelles du projet sur ce PC."))
    a(rpara("Le projet suit des commandes de repas en temps réel : un générateur envoie les commandes dans Kafka, Spark les "
            "nettoie et calcule des indicateurs par ville, MinIO stocke les résultats en trois couches, et une analyse de graphe "
            "repère les livreurs et les clients qui concentrent l'activité."))
    a(PB)
    a(toc('TOC \\o "1-2" \\h \\z \\u', "Table des matières :"))
    a(PB)
    a(toc('TOC \\h \\z \\t "Légende figure,1"', "Liste des figures :"))

    # ------------------------------------------------------------------ Intro
    a(h1("Introduction générale"))
    a(gpara("Ce document sert à refaire le projet de A à Z et à le présenter en soutenance. Le chapitre 1 explique le projet "
            "simplement. Le chapitre 2 installe l'environnement, le chapitre 3 démarre les services, le chapitre 4 lance les six "
            "parties de l'énoncé une par une, le chapitre 5 montre où lire les résultats et le chapitre 6 règle les problèmes "
            "rencontrés sur ce PC."))
    a(gpara("Toutes les commandes se tapent dans PowerShell, depuis le dossier du projet."))

    # ------------------------------------------------------------------ Ch1
    a(h1("Comprendre le projet", 1))
    a(h2("Introduction"))
    a(para("Avant de taper la moindre commande, ce chapitre décrit le problème, le chemin des données et le rôle de chaque outil."))
    a(h2("1.1 Le problème"))
    a(para("FastFood.ma est une plateforme fictive de livraison de repas à Casablanca, Rabat, Marrakech et Tanger. La direction "
           "veut savoir, presque en direct, combien de commandes arrivent dans chaque ville, combien elles rapportent et où les "
           "livraisons prennent du retard, pour envoyer des livreurs là où il en manque."))
    a(figure("figures/guide_cycle_commande.png", "Cycle de vie d'une commande", 15.5))
    a(para("Chaque commande passe par CREATED, puis PICKED_UP, puis DELIVERED ou CANCELLED. Chaque changement d'état est un "
           "message JSON. Le générateur `producer/producer.py` imite un vrai flux : environ 5 % des messages arrivent jusqu'à "
           "15 minutes en retard et environ 2 % arrivent en double."))
    a(h2("1.2 Le chemin des données"))
    a(figure("figures/guide_architecture.png", "Architecture du pipeline FastFood.ma", 16))
    a(para("Le générateur publie dans Kafka. Spark lit Kafka en continu et écrit dans MinIO, sur trois couches : Bronze garde les "
           "messages bruts, Silver garde les commandes nettoyées et sans doublons, Gold garde les indicateurs par ville et par "
           "tranche de 10 minutes. Le dossier `checkpoints` garde la progression de Spark, ce qui lui permet de reprendre au bon "
           "endroit après un arrêt."))
    a(h2("1.3 Les outils avec une image simple"))
    a(table(["Outil", "Rôle dans le projet", "Image"], [
        ["Kafka", "reçoit les messages et les garde dans l'ordre, numérotés (offsets)", "une boîte aux lettres qui numérote le courrier"],
        ["Spark", "lit, nettoie et calcule en répartissant le travail sur 2 Workers", "une cuisine : un chef (driver) et deux cuisiniers"],
        ["MinIO", "stocke les fichiers comme Amazon S3, dans le bucket lake", "un entrepôt à étages"],
        ["Bronze / Silver / Gold", "données brutes, nettoyées, résumées", "ingrédients, préparation, plats servis"],
        ["Delta Lake", "table Gold qui garde l'historique de chaque écriture", "un registre daté et numéroté"],
        ["Docker Compose", "démarre tous les services avec une commande", "le plan de montage de la cuisine"],
        ["GraphFrames / GraphX", "analyse du graphe clients, commandes, restaurants, livreurs", "une carte des relations"],
    ], [2100, 3900, 3071], "Les outils du projet"))
    a(h2("1.4 Les six parties de l'énoncé"))
    a(table(["Partie", "Ce qu'on fait", "Script"], [
        ["1", "démarrer le cluster et vérifier Spark", "src/part1_cluster.py"],
        ["2", "calculer CA et panier moyen par ville avec les RDD", "src/part2_rdd.py"],
        ["3", "refaire le calcul en DataFrame et SQL, lire les plans", "src/part3_sql.py"],
        ["4", "lire Kafka en temps réel, watermark de 10 min", "src/part4_streaming.py"],
        ["5", "pipeline fiable : Silver, fenêtres, Gold Delta, reprise", "src/part5_pipeline.py"],
        ["6", "graphe GraphFrames (Python) et GraphX (Scala)", "src/part6_graphframes.py, graphx/GraphXAnalysis.scala"],
    ], [900, 4300, 3871], "Les six parties et leurs scripts"))
    a(h2("Conclusion du chapitre"))
    a(para("Les données vont du générateur à Kafka, puis à Spark, puis à MinIO. Le chapitre suivant installe ce dont on a besoin."))

    # ------------------------------------------------------------------ Ch2
    a(h1("Installer l'environnement", 2))
    a(h2("Introduction"))
    a(para("Spark, Kafka et MinIO tournent dans des conteneurs Docker : rien d'autre n'est à installer pour eux. Python sous "
           "Windows sert seulement au générateur lancé depuis Windows et au rapport."))
    a(h2("2.1 Prérequis"))
    a(table(["Élément", "Version utilisée", "Remarque"], [
        ["Windows 11 + WSL 2", "-", "nécessaire pour Docker Desktop"],
        ["Docker Desktop", "29.4", "au moins 6 Go de RAM libres pour sa machine virtuelle"],
        ["Espace disque", "8 Go", "image Spark (3,2 Go), Kafka, MinIO"],
        ["Python (facultatif)", "3.11", "générateur depuis Windows, rapport Word"],
        ["Microsoft Word (facultatif)", "2016", "export PDF du rapport"],
    ], [2700, 1900, 4471], "Prérequis"))
    a(para("Arrêtez les autres conteneurs avant de commencer. Sur ce PC, Airflow et Airbyte redémarrent avec Docker et prennent "
           "environ 5 Go : sans les arrêter, Docker sature pendant les Parties 5 et 6."))
    a(cmd('docker stop $(docker ps -q --filter "name=airflow-docker")\ndocker stop $(docker ps -q --filter "name=airbyte")',
          "Arrêter les conteneurs qui prennent la mémoire (rien n'est supprimé)"))
    a(h2("2.2 Ouvrir le dossier du projet"))
    a(cmd('git clone https://github.com/axhraf40/fastfoodma.git\ncd fastfoodma\ncopy .env.example .env'))
    a(para("Ouvrez ensuite `.env` et choisissez les identifiants de MinIO. Ce fichier reste sur votre PC."))
    a(table(["Dossier ou fichier", "Contenu"], [
        ["docker-compose.yml", "les 8 services : Kafka, MinIO, Spark Master, 2 Workers, Jupyter, initialisations"],
        ["docker/spark/", "l'image Spark 3.5.3 et sa configuration (S3A, Delta)"],
        ["producer/producer.py", "le générateur de commandes"],
        ["src/", "les scripts PySpark des six parties"],
        ["graphx/", "le code Scala GraphX"],
        ["outputs/", "les sorties de chaque exécution (preuves)"],
        ["report/", "le rapport, les captures et les figures"],
    ], [2700, 6371], "Organisation du dossier"))
    a(h2("2.3 Environnement Python sous Windows (facultatif)"))
    a(cmd("python -m venv .venv\n.\\.venv\\Scripts\\pip install -r requirements.txt", "Créer l'environnement et installer les paquets"))
    a(para("Les paquets installés sont kafka-python, Pillow, pypdfium2, pandas, pyarrow, matplotlib et networkx. Sur ce PC, "
           "l'environnement `.venv` est déjà prêt : la commande répond « Requirement already satisfied »."))
    a(h2("Conclusion du chapitre"))
    a(para("Docker Desktop tourne, la mémoire est libre et le dossier est ouvert. On peut démarrer les services."))

    # ------------------------------------------------------------------ Ch3
    a(h1("Démarrer les services", 3))
    a(h2("Introduction"))
    a(para("Une seule commande construit l'image Spark et démarre tous les conteneurs."))
    a(h2("3.1 Construire et démarrer la pile"))
    a(cmd("docker compose up -d --build"))
    a(para("La première fois, Docker télécharge Spark 3.5.3 et ajoute les bibliothèques Kafka, S3A, Delta Lake 3.2.1 et "
           "GraphFrames 0.8.4 (environ 10 minutes). Les fois suivantes, il réutilise le cache et démarre en moins d'une minute."))
    a(cmd(" ✔ Image fastfood-spark:3.5.3      Built\n ✔ Container fastfood-minio        Healthy\n ✔ Container kafka                 Healthy\n"
          " ✔ Container spark-master          Started\n ✔ Container spark-worker-1        Started\n ✔ Container spark-worker-2        Started\n"
          " ✔ Container jupyter               Started\n ✔ Container fastfood-minio-init-1 Started\n ✔ Container fastfood-kafka-init-1 Started",
          "Résultat attendu de docker compose up"))
    a(para("`kafka-init` crée le topic `orders` avec 3 partitions, puis s'arrête. `minio-init` crée le bucket `lake`, puis "
           "s'arrête. Pour vérifier l'état :"))
    a(cmd("docker compose ps"))
    a(h2("3.2 Les interfaces web"))
    a(table(["Interface", "Adresse", "Ce qu'on y voit"], [
        ["Spark Master", "http://localhost:8090", "les 2 Workers et les applications"],
        ["Spark UI", "http://localhost:4050", "DAG, stages et plans du job en cours"],
        ["Console MinIO", "http://localhost:9101", "le bucket lake (identifiants du fichier .env)"],
        ["JupyterLab", "http://localhost:8888", "les fichiers du projet, un terminal, des notebooks"],
        ["History Server", "http://localhost:18080", "les jobs terminés (option --profile history)"],
    ], [2000, 2700, 4371], "Adresses des interfaces"))
    a(figure("captures/guide_spark_master.png", "Spark Master UI : 2 Workers ALIVE, 4 cœurs", 15.5, (0, 0, 1400, 420)))
    a(figure("captures/guide_jupyterlab.png", "JupyterLab : le dossier du projet monté dans le conteneur", 14, (0, 0, 1400, 680)))
    a(figure("captures/p1_minio_bucket.png", "Console MinIO : le bucket lake", 12, (250, 90, 1400, 210)))
    a(para("Les ports 8090 et 9101 remplacent 8080 et 9001, déjà utilisés sur ce PC. Dans le réseau Docker, les services gardent "
           "leurs ports habituels (7077, 8080, 9000)."))
    a(h2("Conclusion du chapitre"))
    a(para("Le cluster voit ses deux Workers, Kafka a son topic et MinIO son bucket. Le chapitre 4 lance les traitements."))

    # ------------------------------------------------------------------ Ch4
    a(h1("Lancer les six parties", 4))
    a(h2("Introduction"))
    a(para("Toutes les commandes Spark passent par `docker exec jupyter`, parce que le conteneur Jupyter porte le driver. Pour les "
           "Parties 4 et 5, ouvrez deux fenêtres PowerShell : une pour le générateur, une pour Spark."))
    a(h2("4.1 Partie 1 : vérifier le cluster"))
    a(cmd("docker exec jupyter spark-submit src/part1_cluster.py"))
    a(cmd("spark_version         : 3.5.3\nmaster                : spark://spark-master:7077\napp_name              : FastFood-Part1-Cluster\n"
          "default_parallelism   : 4\nexecutor_hosts        : ['spark-worker-1', 'spark-worker-2']\nbucket_lake_exists    : True",
          "Sortie de la Partie 1"))
    a(h2("4.2 Préparer l'historique"))
    a(cmd("docker exec jupyter python3 producer/producer.py --mode restaurants\n"
          "docker exec jupyter python3 producer/producer.py --mode file --n 50000"))
    a(cmd('docker compose run --rm minio-init \'mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD && '
          'mc cp /opt/project/data/orders_history.jsonl local/lake/bronze/history/ && '
          'mc cp /opt/project/data/restaurants.json local/lake/bronze/referentiel/\'', "Copier l'historique dans la couche Bronze"))
    a(h2("4.3 Parties 2 et 3 : traitement batch"))
    a(cmd("docker exec jupyter spark-submit src/part2_rdd.py\ndocker exec jupyter spark-submit src/part3_sql.py"))
    a(para("La Partie 2 affiche le chiffre d'affaires et le panier moyen par ville (Casablanca : 936 862 MAD, panier de "
           "147,77 MAD), le top 5 des restaurants et le lineage. La Partie 3 refait le calcul en DataFrame et en SQL, joint les "
           "restaurants, compare une UDF et `when/otherwise`, et écrit la couche Silver (49 094 lignes, 906 doublons retirés)."))
    a(figures_side([("captures/p2_dag_job1_reduceByKey.png", (0, 230, 700, 670)), ("captures/p3_sql_join_broadcast.png", (0, 60, 720, 1290))],
                   "Spark UI pendant les Parties 2 et 3 : DAG du reduceByKey et plan de la jointure"))
    a(h2("4.4 Partie 4 : temps réel"))
    a(para("Fenêtre 1, le générateur (20 événements par seconde) :"))
    a(cmd("docker exec jupyter python3 producer/producer.py --mode kafka --rate 20"))
    a(para("Fenêtre 2, la requête Spark (ici 18 minutes) :"))
    a(cmd("docker exec jupyter spark-submit src/part4_streaming.py --duration 1080"))
    a(para("La fenêtre 2 affiche un bloc « Batch: N » toutes les 10 secondes : le flux brut, puis le comptage par ville et par "
           "statut. Les événements arrivés plus de 10 minutes après les autres sont écartés par le watermark. Arrêtez ensuite le "
           "générateur dans la fenêtre 2 :"))
    a(cmd('docker exec jupyter pkill -f "producer.py --mode kafka"'))
    a(figure("captures/p4_streaming_queries.png", "Spark UI : les requêtes streaming actives de la Partie 4", 15.5, (0, 0, 1400, 520)))
    a(h2("4.5 Partie 5 : pipeline, arrêt et reprise"))
    a(para("Fenêtre 1, le générateur accéléré (`--accel 5` : 10 minutes métier passent en 2 minutes) :"))
    a(cmd("docker exec jupyter python3 producer/producer.py --mode kafka --rate 20 --accel 5"))
    a(para("Fenêtre 2, le premier lancement (15 minutes), puis l'arrêt automatique :"))
    a(cmd("docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 900 --tag run1"))
    a(para("Attendez 2 minutes, générateur toujours actif, puis regardez le retard accumulé :"))
    a(cmd("docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-pipeline"))
    a(cmd("GROUP              TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG\n"
          "fastfood-pipeline  orders  0          33194           34221           1027\n"
          "fastfood-pipeline  orders  1          33631           34663           1032\n"
          "fastfood-pipeline  orders  2          33435           34415           980", "LAG pendant l'arrêt (démo du 1er décembre)"))
    a(para("Relancez : le premier batch repart exactement des offsets 33 194, 33 631 et 33 435 grâce au checkpoint."))
    a(cmd("docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 600 --tag run2"))
    a(para("Arrêtez le générateur (première commande), laissez le pipeline vider le topic, puis vérifiez la table Delta, son historique et l'absence "
           "de doublons :"))
    a(cmd("docker exec jupyter pkill -f \"producer.py --mode kafka\"\n"
          "docker exec jupyter spark-submit src/part5_pipeline.py --run-seconds 300 --tag run3_drain\n"
          "docker exec jupyter spark-submit src/part5_verify.py --tag apres_redemarrage"))
    a(h2("4.6 Partie 6 : graphes"))
    a(cmd("docker exec jupyter spark-submit src/part6_graphframes.py\n"
          "docker exec jupyter spark-shell --master spark://spark-master:7077 -i /opt/project/graphx/GraphXAnalysis.scala\n"
          "docker exec jupyter spark-submit src/part6_compare_viz.py"))
    a(para("Le premier script construit le graphe et cherche les motifs, le second calcule en Scala les composantes connexes et "
           "le PageRank, le troisième compare les degrés des deux bibliothèques (0 écart) et dessine les figures."))
    a(figure("figures/p6_livreurs_par_ville.png", "Commandes par livreur et par ville : L-MAR-03 ressort à Marrakech", 16))
    a(h2("Conclusion du chapitre"))
    a(para("Les six parties ont produit leurs résultats dans MinIO et dans `outputs/`. Le chapitre suivant montre comment les lire."))

    # ------------------------------------------------------------------ Ch5
    a(h1("Lire les résultats", 5))
    a(h2("Introduction"))
    a(para("Les résultats sont à deux endroits : le lac MinIO pour les données, le dossier `outputs/` pour les preuves texte."))
    a(h2("5.1 Le contenu du lac"))
    a(cmd('docker compose run --rm minio-init \'mc alias set local http://minio:9000 $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD >/dev/null && mc ls --recursive local/lake/\''))
    a(table(["Chemin", "Contenu", "Partie"], [
        ["bronze/history/", "historique de 50 000 événements", "2"],
        ["bronze/orders_raw/", "messages Kafka bruts en JSON", "4"],
        ["silver/orders_history/", "historique nettoyé, Parquet partitionné par ville", "3"],
        ["silver/orders_clean/", "flux nettoyé et enrichi, Parquet par ville et date", "5"],
        ["gold/kpi_city_10min/", "Delta Lake : commandes et CA par ville et par 10 min", "5"],
        ["gold/cancel_rate_sliding/", "taux d'annulation, fenêtre glissante", "5"],
        ["gold/courier_sessions/", "sessions de travail des livreurs", "5"],
        ["gold/graph_analysis/", "sommets, arêtes, degrés, motifs, PageRank", "6"],
        ["checkpoints/", "progression des requêtes streaming", "4 et 5"],
    ], [2900, 4900, 1271], "Organisation du bucket lake"))
    a(h2("5.2 Le dossier outputs"))
    a(para("Chaque script écrit ses chiffres dans un fichier JSON (`part2_rdd.json`, `part5_verify_apres_redemarrage.json`...) et sa "
           "sortie console dans un fichier texte. Le rapport lit ces fichiers : `python report/build_docx.py modele.docx` (modèle Word non fourni) puis "
           "`.\\scripts\\word_finalize.ps1` le régénèrent avec les derniers chiffres."))
    a(h2("Conclusion du chapitre"))
    a(para("Bronze, Silver, Gold et les checkpoints sont visibles dans MinIO, et chaque chiffre du rapport a son fichier de preuve."))

    # ------------------------------------------------------------------ Ch6
    a(h1("Arrêter, relancer et dépanner", 6))
    a(h2("Introduction"))
    a(para("Ce chapitre regroupe les commandes de fin de séance et les problèmes rencontrés sur ce PC, avec leur solution."))
    a(h2("6.1 Arrêter et relancer"))
    a(cmd("docker compose stop", "Arrêter en gardant les données"))
    a(cmd("docker compose start", "Relancer plus tard"))
    a(cmd("docker compose down -v", "Tout supprimer, lac MinIO compris"))
    a(h2("6.2 Problèmes connus"))
    a(table(["Symptôme", "Cause", "Solution"], [
        ["Docker Desktop : « remove ...\\dockerInference : The file cannot be accessed by the system »",
         "fichier socket laissé par un plantage", "quitter Docker, renommer %LOCALAPPDATA%\\Docker\\run et %LOCALAPPDATA%\\docker-secrets-engine, relancer"],
        ["« No resolvable bootstrap urls » ou erreurs 500 de Docker", "mémoire de la VM Docker saturée", "arrêter Airflow et Airbyte, relancer la requête"],
        ["« Lost executor ... Not receiving heartbeat »", "Workers sans mémoire", "même solution ; Spark recalcule les partitions perdues"],
        ["Word affiche « Document Recovery »", "export interrompu", "choisir « Yes, view later » puis OK"],
        ["Port déjà utilisé", "autre projet sur le même port", "changer la partie gauche de « ports » dans docker-compose.yml"],
    ], [3100, 2500, 3471], "Problèmes rencontrés et solutions", size=18))
    a(h2("Conclusion du chapitre"))
    a(para("Avec la mémoire libérée et les sockets de Docker remis à zéro, la pile démarre en moins d'une minute."))

    a(h1("Conclusion générale"))
    a(gpara("Le projet se lance en trois temps : libérer la mémoire, `docker compose up -d --build`, puis un `spark-submit` par "
            "partie. Les captures de ce guide montrent ce qu'on doit voir à chaque étape. Pour la soutenance, la démonstration "
            "la plus parlante est la Partie 5 : arrêter le pipeline, montrer le LAG avec `kafka-consumer-groups.sh`, relancer et "
            "montrer que le premier batch repart des mêmes offsets."))
    return "".join(b)


if __name__ == "__main__":
    bd.body = body
    bd.DEST = DEST
    bd.build()
    # titre de la page de garde
    z = zipfile.ZipFile(DEST)
    files = {k: z.read(k) for k in z.namelist()}
    z.close()
    doc = files["word/document.xml"].decode("utf-8").replace(
        '<w:t xml:space="preserve">Rapport de </w:t>', '<w:t xml:space="preserve">Guide de déploiement : </w:t>')
    files["word/document.xml"] = doc.encode("utf-8")
    with zipfile.ZipFile(DEST, "w", zipfile.ZIP_DEFLATED) as out:
        for k, v in files.items():
            out.writestr(k, v)
    print(DEST)
