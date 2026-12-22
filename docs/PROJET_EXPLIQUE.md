# Le projet FastFood.ma expliqué simplement

Ce document sert à préparer la soutenance. Il dit ce que fait le projet, dans quel ordre les données circulent et quel fichier ouvrir pour chaque partie.

## 1. Le problème en une phrase

FastFood.ma livre des repas dans quatre villes (Casablanca, Rabat, Marrakech, Tanger). La direction veut voir, presque en direct, combien de commandes arrivent, combien d'argent elles rapportent et où les livraisons prennent du retard, pour envoyer des livreurs là où il en manque.

## 2. Le chemin d'une commande

```mermaid
flowchart LR
  P["producer.py<br/>20 événements/s<br/>5 % en retard, 2 % en double"] --> K["Kafka<br/>topic orders, 3 partitions"]
  K --> S["Spark Structured Streaming<br/>Master + 2 Workers"]
  S --> B["Bronze<br/>JSON brut"]
  S --> SI["Silver<br/>Parquet nettoyé, sans doublons,<br/>avec la catégorie du restaurant"]
  S --> G["Gold<br/>Delta Lake : KPI par ville et par 10 min"]
  SI --> GR["Partie 6 : graphe<br/>GraphFrames (Python) et GraphX (Scala)"]
```

Une commande peut prendre quatre états : **CREATED** (le client commande), **PICKED_UP** (un livreur la prend), **DELIVERED** (livrée) ou **CANCELLED** (annulée, avant ou après la prise en charge). Chaque changement d'état est un message JSON envoyé dans Kafka.

## 3. Les outils, avec une image simple

| Outil | Rôle dans le projet | Image |
|---|---|---|
| **Kafka** | reçoit les messages et les garde dans l'ordre, numérotés (les *offsets*) | une boîte aux lettres qui garde tout le courrier numéroté |
| **Spark** | lit les messages, calcule et écrit les résultats, en répartissant le travail sur 2 Workers | une cuisine avec un chef (le driver) et deux cuisiniers (les executors) |
| **MinIO** | stocke les fichiers comme Amazon S3, dans le bucket `lake` | un entrepôt à trois étages |
| **Bronze / Silver / Gold** | les trois étages du lac : brut, nettoyé, résumé | ingrédients bruts, ingrédients préparés, plats servis |
| **Delta Lake** | format de table qui garde l'historique de chaque écriture | un registre où chaque écriture est datée et numérotée |
| **Docker Compose** | démarre tous ces services avec une seule commande | le plan de montage de la cuisine |

## 4. Les six parties, une par une

### Partie 1 : monter le cluster
Fichiers : `docker-compose.yml`, `src/part1_cluster.py`.
On démarre Kafka, MinIO, un Spark Master, deux Workers et Jupyter. Le script vérifie que Spark voit bien 4 cœurs. À retenir : le **driver** organise le travail, le **Master** distribue les ressources, les **executors** calculent. Spark garde les données en mémoire entre les étapes, alors que MapReduce les réécrit sur disque à chaque étape, et MapReduce ne sait pas traiter un flux continu.

### Partie 2 : calculer avec les RDD
Fichier : `src/part2_rdd.py`.
On lit 50 000 événements d'historique et on calcule le chiffre d'affaires et le panier moyen par ville (Casablanca : 936 862 MAD, panier ≈ 148 MAD), puis le top 5 des restaurants. À retenir : les **transformations** (`map`, `filter`, `reduceByKey`) ne calculent rien tout de suite ; seules les **actions** (`collect`, `count`, `takeOrdered`) lancent le calcul. `reduceByKey` provoque un **shuffle** : Spark regroupe sur une même machine toutes les valeurs d'une même ville, ce qui coupe le job en 2 stages. Le **lineage** (la recette de calcul) permet de recalculer une partition perdue.

### Partie 3 : refaire le calcul avec les DataFrames et le SQL
Fichier : `src/part3_sql.py`.
Même calcul, mais avec un schéma déclaré et du SQL. On joint les commandes aux 200 restaurants pour avoir le CA par catégorie. Catalyst, l'optimiseur de Spark, pousse le filtre au moment de la lecture, ne lit que les colonnes utiles et choisit un **BroadcastHashJoin** : la petite table des restaurants est copiée sur chaque machine. Une UDF Python est environ 4 fois plus lente qu'un `when/otherwise` (1,51 s contre 0,40 s), car chaque ligne doit sortir de la JVM vers Python.

### Partie 4 : passer au temps réel
Fichier : `src/part4_streaming.py`.
Spark lit Kafka toutes les 10 secondes (un **micro-batch**), affiche le flux dans la console, l'archive en Bronze et compte les commandes par ville et par statut. Le **watermark de 10 minutes** fixe la limite de retard acceptée : un événement arrivé 14 minutes en retard est ignoré par les calculs de fenêtres. Les trois modes de sortie : *append* (nouvelles lignes), *update* (lignes modifiées), *complete* (toute la table).

### Partie 5 : rendre le pipeline fiable
Fichiers : `src/part5_pipeline.py`, `src/part5_verify.py`.
Le pipeline supprime les doublons, ajoute la catégorie du restaurant, écrit le Silver en Parquet, puis calcule trois fenêtres :
- **tumbling** de 10 minutes : commandes et CA par ville, écrits en Delta (Gold) ;
- **sliding** de 10 minutes toutes les 5 minutes : taux d'annulation ;
- **session** : temps de travail d'un livreur, terminé après 5 minutes sans activité.

La preuve de fiabilité : on arrête le pipeline, le producteur continue, puis on relance. Spark relit son **checkpoint** et rejoue le batch interrompu avec exactement les mêmes offsets. Résultat final : 89 179 lignes Silver, 0 doublon, et un retard (LAG) de 0 sur les 3 partitions Kafka. C'est la garantie **exactly-once** : source rejouable (Kafka), checkpoint, et sink qui n'écrit pas deux fois (Parquet et Delta).

### Partie 6 : analyser le graphe des commandes
Fichiers : `src/part6_graphframes.py`, `graphx/GraphXAnalysis.scala`, `src/part6_compare_viz.py`.
On construit un graphe : client → commande → restaurant, et commande → livreur (71 047 sommets). GraphFrames (Python) compte les liens de chaque sommet et cherche des motifs ; GraphX (Scala) calcule les composantes connexes et le PageRank. Les deux donnent les mêmes degrés sur Rabat. L'analyse retrouve les deux anomalies placées volontairement par le générateur : le livreur **L-MAR-03** (2 584 commandes, environ six fois plus que la moyenne des autres livreurs de Marrakech) et le client **C-00777** (196 commandes). Une valeur élevée signale un cas à vérifier, pas une fraude.

## 5. Questions probables en soutenance

| Question | Réponse courte |
|---|---|
| Pourquoi Spark plutôt que MapReduce ? | mémoire entre les étapes et traitement en flux |
| Différence transformation / action ? | la transformation décrit, l'action exécute |
| Qu'est-ce qu'un shuffle ? | redistribution des données par clé entre machines, coûteuse, crée un nouveau stage |
| Pourquoi un schéma explicite ? | pas de lecture en plus pour deviner les types, types garantis |
| Pourquoi when/otherwise est plus rapide qu'une UDF ? | reste dans la JVM et Catalyst peut l'optimiser |
| Que devient un événement arrivé après le watermark ? | ignoré par les agrégats, mais visible dans Bronze |
| Comment le pipeline reprend après un arrêt ? | il relit les offsets dans le checkpoint et rejoue le batch non terminé |
| Pourquoi la console n'est pas exactly-once ? | elle n'a ni journal ni transaction : un batch rejoué est réaffiché |
| GraphX ou GraphFrames ? | GraphFrames : Python, DataFrames, motifs ; GraphX : Scala, RDD, PageRank et Pregel |

## 6. Limites honnêtes

- Les données sont simulées par `producer/producer.py`.
- Les temps ont été mesurés sur un PC où d'autres conteneurs tournaient : ils donnent un ordre de grandeur.
- Une mise en veille du PC a fait sauter l'horloge accélérée du producteur ; la table Gold ne contient que les fenêtres de 13 h 50 à 14 h 40.
- L'état de dédoublonnage n'est jamais purgé ; `dropDuplicatesWithinWatermark` réglerait ce point.

Pour l'installation et les commandes, voir [GUIDE_DEPLOIEMENT.md](GUIDE_DEPLOIEMENT.md).
