# %% [markdown]
# # Partie 1 — Cluster Spark, MinIO, Kafka : vérifications
# Objectif : prouver que le cluster tourne (2 Workers actifs), que le bucket `lake` existe
# et que le topic `orders` a 3 partitions.

# %%
import os, socket
from common import get_spark, LAKE

spark = get_spark("SaaS-Part1-Cluster")
sc = spark.sparkContext

# %% [markdown]
# ## 1. Informations de la SparkSession (exigées par le sujet)

# %%
print("Version de Spark       :", spark.version)
print("Master                 :", sc.master)
print("appName                :", sc.appName)
print("defaultParallelism     :", sc.defaultParallelism, "(= coeurs disponibles pour l'application)")
print("Spark UI du driver     : http://localhost:4040")
print("Python driver          :", sc.pythonVer)

# %% [markdown]
# ## 2. Preuve de la distribution : sur quels Workers s'exécutent les tâches ?

# %%
hosts = (sc.parallelize(range(1000), 8)
           .map(lambda _: socket.gethostname())
           .distinct()
           .collect())
print("Hôtes des executors ayant exécuté des tâches :", sorted(hosts))

# %% [markdown]
# ## 3. MinIO : écriture / lecture Parquet via S3A dans le bucket `lake`

# %%
spark.range(5).write.mode("overwrite").parquet(f"{LAKE}/_healthcheck")
print("Lecture depuis MinIO :", spark.read.parquet(f"{LAKE}/_healthcheck").count(), "lignes")

# %% [markdown]
# ## 4. Kafka : le topic `orders` existe avec 3 partitions

# %%
try:
    from kafka import KafkaConsumer
    c = KafkaConsumer(bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    print("Topics :", sorted(c.topics()))
    print("Partitions de `orders` :", sorted(c.partitions_for_topic("orders") or []))
    c.close()
except Exception as e:
    print("Vérification Kafka ignorée :", e)

# %% [markdown]
# > Ne pas faire `spark.stop()` avant d'avoir pris les captures : la Spark UI (4040) disparaît avec la session.
