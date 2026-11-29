# Rapport — Jalon 1 (Parties 1 à 3) : réponses théoriques et trame

> À reprendre dans le PDF (10 pages max pour les 6 parties). Les valeurs entre `[...]` sont à remplacer par vos mesures
> (`results/timings.json`, captures Spark UI). Environnement : Spark 3.5.10 standalone, 1 Master + 2 Workers (2 cœurs, 2 Go chacun),
> driver dans le conteneur Jupyter, MinIO (S3A), Kafka 3.8 KRaft, Docker Compose.

---
## Partie 1 — Cluster et positionnement (1 page)

### Rôles dans notre déploiement
| Composant | Rôle chez nous |
|---|---|
| **Driver** | Le processus Python du notebook Jupyter. Il exécute le programme PySpark, construit le plan (lineage / DAG), le découpe en jobs → stages → tâches, planifie les tâches et collecte les résultats. Il héberge la Spark UI (port 4040). |
| **SparkContext / SparkSession** | Point d'entrée du driver : se connecte au Master `spark://spark-master:7077`, négocie les ressources, crée les RDD / DataFrames. `SparkSession` encapsule le `SparkContext` et ajoute l'API SQL/DataFrame. |
| **Cluster Manager** | Le **Spark Standalone Master** (`spark-master`) : connaît les Workers, alloue les cœurs et la mémoire à l'application (`spark.cores.max=4`) et lance les executors. Il ne traite aucune donnée. |
| **Workers** | `spark-worker-1/2` (2 cœurs, 2 Go) : démons qui lancent les executors pour l'application. |
| **Executors** | Processus JVM (1 par Worker, 2 cœurs, 1 Go) qui exécutent les tâches (dont les workers Python), stockent les partitions en cache et écrivent/lisent MinIO via S3A. |

Flux : le notebook (driver) → demande des ressources au Master → le Master démarre des executors sur les Workers →
le driver envoie les tâches directement aux executors → les executors lisent/écrivent `s3a://lake`.

### Deux limites de MapReduce / Hadoop corrigées par Spark (reliées au projet)
1. **Écritures disque entre chaque étape.** MapReduce persiste sur HDFS le résultat de chaque job ; un pipeline en plusieurs étapes
   (parser → filtrer → agréger → joindre → dédoublonner) devient une chaîne de jobs lents. Spark garde les données intermédiaires
   en mémoire (RDD/DataFrames, `cache()`), et optimise l'ensemble en un seul DAG. Ici, `delivered.cache()` est réutilisé pour le CA,
   le panier moyen et le top 5 sans relire ni reparser le fichier.
2. **Pas de traitement itératif ni temps réel, API verbeuse.** MapReduce est strictement batch (un job = lecture → map → reduce → écriture) :
   impossible de traiter le flux `orders` de Kafka en micro-batchs (Parties 4-5) ni de faire les algorithmes itératifs de graphes
   (PageRank, composantes connexes, Partie 6). Spark offre Structured Streaming, GraphX/GraphFrames et une API unifiée (RDD, SQL, DataFrames)
   avec un optimiseur (Catalyst) que MapReduce n'a pas.

---
## Partie 2 — RDD

### Captures / résultats
- Tableau CA et panier moyen par ville, top 5 restaurants : sortie du notebook `part2_rdd`.
- DAG : Spark UI → *Jobs* → job `collect` (CA par ville) → *DAG Visualization* ; nombre de stages : **[2]** par job de `reduceByKey`.

### Transformations vs actions
| Transformations (lazy) | Actions (déclenchent un job) |
|---|---|
| `textFile`, `map`, `filter`, `reduceByKey`, `aggregateByKey`, `mapValues`, `cache` (marquage) | `count`, `first`, `collect`, `takeOrdered`, `take` |

Rien ne s'exécute avant la première action : Spark construit d'abord le **lineage** (graphe de dépendances), puis le DAG scheduler le découpe en stages.

### Shuffle provoqué par `reduceByKey`
`reduceByKey` est une **dépendance large (wide)** : pour sommer le CA d'une même ville, toutes les valeurs d'une clé doivent se retrouver
dans la même partition, alors qu'elles sont réparties sur les 8 partitions d'entrée. Le Stage 0 applique une **combinaison locale (map-side combine)**
dans chaque partition, écrit les résultats partiels sur disque (shuffle write) répartis par `hash(clé) % nb_partitions`, puis le Stage 1 les lit à
travers le réseau (shuffle read) et finit la réduction. Le shuffle est l'opération coûteuse (disque + réseau + sérialisation) : `reduceByKey` est préféré à
`groupByKey` car il réduit les données **avant** de les transférer. Dans `toDebugString()`, c'est le changement d'indentation `+-(8) PairwiseRDD / ShuffledRDD`.

### Lineage et tolérance aux pannes
Chaque RDD mémorise **comment** il a été calculé à partir de son parent (le lineage), pas les données. Si un executor tombe et perd des partitions,
Spark rejoue uniquement les transformations nécessaires pour **recalculer les partitions perdues** à partir de la source (fichier dans MinIO) — sans réplication
des données intermédiaires. Les dépendances étroites (`map`, `filter`) se recalculent partition par partition ; après un shuffle, il faut relire les sorties de shuffle
(conservées sur les Workers) ou rejouer le stage précédent.

### Note sur les doublons
L'historique contient ~2 % de doublons (même `order_id` + `status`) : **[994 doublons sur 50 000 = 1,99 %]**. Les agrégats de la Partie 2 les incluent (le sujet ne demande pas de les retirer) ;
la Partie 3 les supprime en couche Silver.

---
## Partie 3 — Spark SQL / DataFrames

### RDD vs DataFrame vs Dataset
| | RDD | DataFrame | Dataset |
|---|---|---|---|
| Structure | Objets opaques (ici dicts Python) | Lignes avec **schéma** (colonnes nommées et typées) | DataFrame **typé** à la compilation (`Dataset[T]`) |
| Typage | Aucun côté Spark | À l'exécution (vérifié à l'analyse) | À la compilation (Scala/Java uniquement) |
| Optimisation | Aucune : les lambdas sont opaques | **Catalyst** (plan logique → optimisé → physique) + **Tungsten** (format binaire hors tas, génération de code) | Catalyst + Tungsten (encodeurs) |
| PySpark | oui | oui (c'est l'API principale) | **non disponible** (un DataFrame = `Dataset[Row]`) |
| Cas d'usage | Logique bas niveau, données non structurées | Analytique structurée, SQL, jointures | Pipelines Scala exigeant du typage fort |

Temps mesurés sur le même calcul (CA par ville, 50 000 événements) : RDD **[0,67 s]**, DataFrame **[0,60 s]**, SQL **[0,47 s]** (`results/timings.json`).
Commentaire : l'écart est faible à 50 000 lignes (surcoût fixe de planification des jobs dominant) ; il se creuse avec le volume
(régénérer avec `--n 500000`) car le DataFrame évite la sérialisation Python ligne par ligne (les agrégations s'exécutent dans la JVM) et bénéficie du
*column pruning* et du *predicate pushdown*.

### Catalyst et `explain(True)`
La sortie contient 4 plans : **Parsed** (requête telle qu'écrite) → **Analyzed** (colonnes et types résolus via le catalogue) → **Optimized** (règles Catalyst :
filtre `status = DELIVERED` poussé vers la source, *column pruning* : seules `restaurant_id, city, amount_mad, category` sont lues, ajout de `isnotnull`) →
**Physical** (choix de la stratégie : `BroadcastHashJoin`, `HashAggregate` partiel puis final séparés par un `Exchange`).
Stratégie de jointure : **BroadcastHashJoin** car `restaurants` (200 lignes) est sous le seuil `spark.sql.autoBroadcastJoinThreshold` (10 Mo) : la petite table est
diffusée à tous les executors, ce qui évite de mélanger (shuffle) la grande table `orders`. Forcé en `SortMergeJoin` (broadcast désactivé), les deux tables sont
redistribuées par clé puis triées : plus coûteux.

### UDF vs `when/otherwise`
Version UDF : mesurée **[0,55 s]** ; version native : **[0,36 s]** (soit ~1,5x) — l'écart augmente avec le volume.
- L'UDF Python est une **boîte noire** pour Catalyst (pas d'optimisation possible dessus) et exige, pour chaque ligne, un aller-retour **JVM → processus Python → JVM**
  (sérialisation/désérialisation) : nœud `BatchEvalPython` dans le plan.
- `when/otherwise` est une expression native Spark : Catalyst la voit, l'optimise et Tungsten génère du code JVM (`CASE WHEN`) évalué directement,
  sans quitter la JVM ni sérialiser vers Python.

### Parquet partitionné
`lake/silver/orders_history/city=<ville>/part-*.parquet` : format colonnaire compressé (lecture des seules colonnes utiles, statistiques min/max par bloc) et
**partition pruning** : un filtre `city = 'Rabat'` ne lit que le dossier `city=Rabat`.

### Preuves à joindre (jalon 1)
- [ ] Spark Master UI : 2 Workers *ALIVE* (http://localhost:8080)
- [ ] Console MinIO : bucket `lake` ; `mc ls --recursive local/lake/` (bronze/history, bronze/reference, silver/orders_history/city=...)
- [ ] Spark UI : DAG + stages du job `reduceByKey` (Partie 2) et onglet SQL (Partie 3)
- [ ] Sortie complète de `explain(True)` (Partie 3)
