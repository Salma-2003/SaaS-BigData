HEAD
# Plateforme Big Data pour un SaaS multi-tenant — Jalon 1 (Parties 1 à 3)

Chaîne : `producer.py` → Kafka (topic `orders`) → Spark → MinIO (Bronze / Silver / Gold).
Ce dépôt couvre le **jalon 1** (batch) : cluster Docker, RDD, Spark SQL / DataFrames.

## Versions (à reporter dans le rapport)

| Composant | Version |
|---|---|
| Apache Spark | **3.5.10** (distribution `bin-hadoop3`, Scala 2.12) |
| Hadoop / connecteur S3A | hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 |
| Java / Python | OpenJDK 17 / Python 3.11 |
| Kafka | apache/kafka 3.8.1 (mode KRaft) |
| MinIO | pgsty/minio (fork communautaire ; `minio/minio` n'est plus publié sur Docker Hub) |

## Prérequis
Docker + Docker Compose v2, **8 Go de RAM** alloués à Docker (2 workers x 2 Go + driver + Kafka + MinIO).

## Lancement

```bash
# 1. Générer les données (hôte, Python 3 suffit)
python producer/producer.py --mode file --n 50000        # -> data/orders_history.jsonl + data/restaurants.json

# 2. Construire l'image Spark puis démarrer
docker compose build
docker compose up -d
docker compose ps                                         # kafka-init et minio-init se terminent seuls (Exited 0)

# 3. Charger les données dans MinIO
docker compose run --rm mc -c "mc cp /data/orders_history.jsonl local/lake/bronze/history/ && mc cp /data/restaurants.json local/lake/bronze/reference/ && mc ls --recursive local/lake/"
```

| Interface | URL |
|---|---|
| Spark Master (2 Workers attendus) | http://localhost:8080 |
| Worker 1 / Worker 2 | http://localhost:8081 / http://localhost:8082 |
| Spark UI de l'application (DAG, stages, SQL) | http://localhost:4040 (seulement tant que la SparkSession est active) |
| JupyterLab | http://localhost:8888 |
| Console MinIO (minioadmin / minioadmin123) | http://localhost:9001 |

## Exécution des parties
Dans JupyterLab, ouvrir et exécuter dans l'ordre : `notebooks/part1_cluster_check.ipynb`, `part2_rdd.ipynb`, `part3_dataframes.ipynb`.
Les mêmes codes existent en scripts (`src/`) : `docker compose exec jupyter spark-submit /workspace/src/part2_rdd.py`

Régénérer les notebooks après modification d'un script : `python scripts/build_notebooks.py`.

## Vérifications utiles
```bash
docker compose run --rm mc -c "mc ls --recursive local/lake/"
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
```

## Dépannage
| Symptôme | Cause / solution |
|---|---|
| `docker compose build` : 404 sur le tarball Spark | Vérifier le numéro exact sur https://archive.apache.org/dist/spark/ et ajuster `SPARK_VERSION` (Dockerfile + docker-compose.yml) |
| `Initial job has not accepted any resources` | Workers absents sur http://localhost:8080 ou RAM insuffisante : `docker compose logs spark-worker-1` |
| Les tâches échouent / executors perdus | Le driver n'est pas joignable : vérifier `SPARK_DRIVER_HOST=jupyter` et les ports 7001/7002 |
| Lien « Application UI » du Master inaccessible | Il pointe vers le nom `jupyter` : ouvrir http://localhost:4040 directement |
| `pull access denied for minio/minio` | MinIO a retiré ses images de Docker Hub : utiliser `pgsty/minio` et `pgsty/mc` (déjà configurés ici) |
| `NoSuchBucket` / 403 | `docker compose logs minio-init` ; relancer `docker compose up -d minio-init` |
| UI 4040 occupée (app précédente encore active) | Redémarrer le noyau Jupyter (Kernel > Restart) pour libérer le port |
=======
# SaaS-BigData
 1c89ad57ac509ae6d7f954341c3f7c27326b37fa
